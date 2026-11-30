"""Lógica del consumidor, solo con la biblioteca estándar.

Recibe los mensajes y la base de datos a través de protocolos (Msg, Db), así
que se prueba con dobles. Los adaptadores reales están en db.py y main.py.

Garantía: el ack se envía solo después del COMMIT en PostgreSQL. Si el proceso
muere entre ambos, JetStream reentrega el mensaje y la clave primaria absorbe
el duplicado (entrega at-least-once + escritura idempotente). Lo mismo vale
para los descartes: el term se envía después de guardar el rechazo en
events_rechazados.

Sin límite de velocidad, cada lote se guarda en una sola transacción (un
COMMIT por lote). Si PostgreSQL rechaza un dato del lote, se reintenta de a un
mensaje para aislar al culpable.
"""
from __future__ import annotations

import json
import logging
import math
import time
import uuid
from collections import deque
from dataclasses import dataclass
from typing import Awaitable, Callable, Iterable, Protocol, Sequence

log = logging.getLogger("consumer")

# Límites (en segundos) del histograma de latencia extremo a extremo.
E2E_BUCKETS = (0.001, 0.002, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0)

_MONTO_MAX = 10**10  # numeric(12,2)
_BIGINT_MIN, _BIGINT_MAX = -(2**63), 2**63 - 1
_TEXT_MAX = 200
PAYLOAD_MAX = 8192  # bytes del mensaje original que se guardan con un rechazo
RELLENO_MAX = 1 << 20  # = max_payload de NATS
VENTANA_NS = 5_000_000_000  # latencia "reciente" para el gráfico: últimos 5 s


class InvalidEvent(Exception):
    """El mensaje nunca podrá guardarse (JSON inválido, campos faltantes...)."""


class DbError(Exception):
    """Falla de la base de datos, posiblemente transitoria."""


@dataclass
class Event:
    event_id: str
    tipo: str
    cliente: str
    monto: float
    enviado_ns: int
    prueba_id: str | None = None
    datos: dict | None = None    # objeto JSON propio de la prueba (carga personalizada)
    relleno: str | None = None   # relleno hasta el tamaño pedido
    bytes: int = 0               # tamaño del mensaje original


@dataclass
class Rejected:
    """Un mensaje que no se guardará nunca, con el motivo (tabla events_rechazados)."""
    stream_seq: int
    origen: str  # "term" | "max_deliver"
    motivo: str
    entregas: int
    payload: bytes | None
    prueba_id: str | None


def _text(obj: dict, key: str) -> str:
    v = obj.get(key)
    if not isinstance(v, str) or not v or len(v) > _TEXT_MAX or "\x00" in v:
        raise InvalidEvent(f"campo {key!r} inválido")
    return v


def parse_event(data: bytes) -> Event:
    """Decodifica y valida un evento. Lanza InvalidEvent si no es guardable."""
    try:
        obj = json.loads(data)
    except (ValueError, UnicodeDecodeError, RecursionError) as e:
        # RecursionError: anidamiento extremo. Sin capturarlo, tumbaría el
        # consumidor en cada entrega hasta agotar max_deliver.
        raise InvalidEvent(f"JSON inválido: {type(e).__name__}: {str(e)[:120]}") from None
    if not isinstance(obj, dict):
        raise InvalidEvent("el evento debe ser un objeto JSON")
    for key in ("event_id", "tipo", "cliente", "monto", "enviado_ns"):
        if key not in obj:
            raise InvalidEvent(f"falta el campo {key!r}")

    raw_id = obj["event_id"]
    if not isinstance(raw_id, str):
        raise InvalidEvent("event_id debe ser un UUID")
    try:
        event_id = str(uuid.UUID(raw_id))
    except ValueError:
        raise InvalidEvent("event_id no es un UUID") from None

    monto = obj["monto"]
    if isinstance(monto, bool) or not isinstance(monto, (int, float)) \
            or not math.isfinite(monto) or abs(monto) >= _MONTO_MAX:
        raise InvalidEvent("monto inválido")

    enviado_ns = obj["enviado_ns"]
    if isinstance(enviado_ns, bool) or not isinstance(enviado_ns, int) \
            or not _BIGINT_MIN <= enviado_ns <= _BIGINT_MAX:
        raise InvalidEvent("enviado_ns inválido")

    prueba_id = obj.get("prueba_id")
    if prueba_id is not None:
        if not isinstance(prueba_id, str):
            raise InvalidEvent("prueba_id debe ser un UUID")
        try:
            prueba_id = str(uuid.UUID(prueba_id))
        except ValueError:
            raise InvalidEvent("prueba_id no es un UUID") from None

    datos = obj.get("datos")
    if datos is not None:
        if not isinstance(datos, dict):
            raise InvalidEvent("datos debe ser un objeto JSON")
        if not _jsonb_ok(datos):
            raise InvalidEvent("datos contiene el carácter NUL o un número no finito (PostgreSQL no lo admite)")
    relleno = obj.get("relleno")
    if relleno is not None and (not isinstance(relleno, str) or len(relleno) > RELLENO_MAX
                                or "\x00" in relleno):
        raise InvalidEvent("relleno inválido")

    return Event(event_id=event_id, tipo=_text(obj, "tipo"), cliente=_text(obj, "cliente"),
                 monto=float(monto), enviado_ns=enviado_ns, prueba_id=prueba_id,
                 datos=datos, relleno=relleno, bytes=len(data))


def _jsonb_ok(value) -> bool:
    """Sin NUL en textos ni claves y sin números no finitos (jsonb los rechaza).
    Iterativo: el anidamiento no tiene límite de recursión."""
    pending = [value]
    while pending:
        v = pending.pop()
        if isinstance(v, str):
            if "\x00" in v:
                return False
        elif isinstance(v, float):
            if not math.isfinite(v):
                return False
        elif isinstance(v, dict):
            for k, e in v.items():
                if "\x00" in k:
                    return False
                pending.append(e)
        elif isinstance(v, list):
            pending.extend(v)
    return True


def prueba_id_of(data: bytes | None) -> str | None:
    """prueba_id de un payload, si se puede leer (para registrar rechazos)."""
    try:
        v = json.loads(data).get("prueba_id")
        return str(uuid.UUID(v)) if isinstance(v, str) else None
    except Exception:  # noqa: BLE001 - payload arbitrario
        return None


def rejected_from(msg: "Msg", origen: str, motivo: str) -> Rejected:
    return Rejected(stream_seq=msg.stream_seq, origen=origen, motivo=motivo.replace("\x00", "")[:500],
                    entregas=msg.num_delivered, payload=bytes(msg.data[:PAYLOAD_MAX]),
                    prueba_id=prueba_id_of(msg.data))


class Db(Protocol):
    async def insert_event(self, ev: Event, stream_seq: int) -> bool:
        """True si insertó, False si ya existía. Hace COMMIT antes de volver.
        Lanza DbError ante fallas (o InvalidEvent si la base rechaza el dato)."""

    async def insert_batch(self, items: Sequence[tuple[Event, int]]) -> list[bool]:
        """Inserta todo el lote en una transacción y hace COMMIT. Devuelve, en
        orden, True para cada mensaje que insertó una fila nueva. Si un
        event_id se repite dentro del lote, solo la primera aparición cuenta.
        Lanza DbError (nada quedó guardado) o InvalidEvent (un dato inválido)."""

    async def insert_rejected(self, r: Rejected) -> bool:
        """Guarda el rechazo y hace COMMIT. False si ya estaba registrado."""


class Msg(Protocol):
    data: bytes
    num_delivered: int
    stream_seq: int

    async def ack(self) -> None: ...
    async def nak(self, delay: float) -> None: ...
    async def term(self) -> None: ...


# Por mensajes: afectan a los próximos `cantidad` mensajes.
MODOS_CANTIDAD = ("sin_ack", "crash", "db_error")
# Por tiempo: duran `segundos`.
#   red_bd: se corta la red entre el consumidor y PostgreSQL (los paquetes se
#           pierden: sin RST, las conexiones se cuelgan hasta el timeout).
#   zombi:  el bucle de consumo se cuelga con un lote tomado; la API sigue
#           respondiendo, pero no se procesa nada.
MODOS_TIEMPO = ("red_bd", "zombi")
MODOS = ("ninguno",) + MODOS_CANTIDAD + MODOS_TIEMPO
_CANTIDAD_MAX = 1_000_000
SEGUNDOS_MAX = 600
_VELOCIDAD_MAX = 100_000
LOTE_MAX = 100  # = max_ack_pending del durable


def _check_int(name: str, v, lo: int, hi: int) -> None:
    if isinstance(v, bool) or not isinstance(v, int) or not lo <= v <= hi:
        raise ValueError(f"{name} debe ser un entero entre {lo} y {hi}")


class Faults:
    """Fallas inyectables. Hay una activa a la vez: las de MODOS_CANTIDAD
    afectan a los próximos `cantidad` mensajes; las de MODOS_TIEMPO duran
    `segundos` (reloj monotónico, inyectable para las pruebas)."""

    def __init__(self, clock: Callable[[], float] = time.monotonic) -> None:
        self._clock = clock
        self.modo = "ninguno"
        self.restantes = 0
        self._hasta = 0.0

    def set(self, modo: str, cantidad: int = 0, segundos: int | None = None) -> None:
        if modo not in MODOS:
            raise ValueError(f"modo desconocido: {modo!r} (válidos: {', '.join(MODOS)})")
        if modo in MODOS_TIEMPO:
            _check_int("segundos", segundos, 1, SEGUNDOS_MAX)
            self.modo, self.restantes, self._hasta = modo, 0, self._clock() + segundos
            return
        _check_int("cantidad", cantidad, 0, _CANTIDAD_MAX)
        if modo == "ninguno" or cantidad == 0:
            self.modo, self.restantes = "ninguno", 0
        else:
            self.modo, self.restantes = modo, cantidad

    def take(self, modo: str) -> bool:
        if self.modo != modo or self.restantes <= 0:
            return False
        self.restantes -= 1
        if self.restantes == 0:
            self.modo = "ninguno"
        return True

    def activa(self, modo: str) -> bool:
        """True si la falla por tiempo `modo` está en curso (al vencer se quita)."""
        if self.modo != modo or modo not in MODOS_TIEMPO:
            return False
        if self._clock() < self._hasta:
            return True
        self.modo = "ninguno"
        return False

    def estado(self) -> dict:
        if self.modo in MODOS_TIEMPO and self.activa(self.modo):
            return {"modo": self.modo, "restantes": math.ceil(self._hasta - self._clock()),
                    "unidad": "s"}
        return {"modo": self.modo, "restantes": self.restantes}


def _check_lote(n) -> None:
    if isinstance(n, bool) or not isinstance(n, int) or not 1 <= n <= LOTE_MAX:
        raise ValueError(f"lote debe ser un entero entre 1 y {LOTE_MAX}")


class Controls:
    """Controles de consumo: pausa, límite de velocidad (msg/s, 0 = sin límite),
    tamaño de lote (mensajes por fetch) y COMMIT por lote o por mensaje."""

    def __init__(self, lote: int = 10, commit_lote: bool = True) -> None:
        _check_lote(lote)
        self.paused = False
        self.rate = 0
        self.lote = lote
        self.commit_lote = commit_lote

    def set_rate(self, n: int) -> None:
        if isinstance(n, bool) or not isinstance(n, int) or not 0 <= n <= _VELOCIDAD_MAX:
            raise ValueError(f"velocidad debe ser un entero entre 0 (sin límite) y {_VELOCIDAD_MAX}")
        self.rate = n

    def set_lote(self, n: int) -> None:
        _check_lote(n)
        self.lote = n

    def fetch_size(self) -> int:
        # Con límite de velocidad, lotes de ~1 s como mucho para no superar ack_wait.
        return self.lote if self.rate == 0 else max(1, min(self.lote, self.rate))

    def estado(self) -> dict:
        return {"pausado": self.paused, "velocidad": self.rate, "lote": self.lote,
                "commit_lote": self.commit_lote}


def _nearest_rank(sorted_vals: Sequence[float], p: float) -> float:
    n = len(sorted_vals)
    if n == 0:
        return 0.0
    k = max(1, min(n, math.ceil(p * n / 100 - 1e-9)))
    return sorted_vals[k - 1]


class Metrics:
    """Contadores del consumidor y latencia extremo a extremo."""

    COUNTERS = ("inserted", "duplicates_absorbed", "redelivered", "acked", "naked", "termed",
                "errors", "rejected", "max_deliveries", "batch_commits", "batch_fallbacks")

    def __init__(self) -> None:
        self.inserted = 0
        self.duplicates_absorbed = 0
        self.redelivered = 0
        self.acked = 0
        self.naked = 0
        self.termed = 0
        self.errors = 0
        self.rejected = 0         # rechazos (term) guardados en events_rechazados
        self.max_deliveries = 0   # mensajes que agotaron max_deliver, guardados
        self.batch_commits = 0    # transacciones de lote confirmadas
        self.batch_fallbacks = 0  # lotes reintentados de a uno por un dato inválido
        self.last_ack_ns = 0
        # (ts_ns, ms) de las últimas 1000 inserciones, para la página.
        self._window: deque[tuple[int, float]] = deque(maxlen=1000)
        # Histograma acumulativo (segundos), para Prometheus.
        self.hist_buckets = [0] * len(E2E_BUCKETS)
        self.hist_count = 0
        self.hist_sum = 0.0

    def record_latency(self, ms: float, ts_ns: int | None = None) -> None:
        self._window.append((time.time_ns() if ts_ns is None else ts_ns, ms))
        sec = ms / 1000.0
        for i, bound in enumerate(E2E_BUCKETS):
            if sec <= bound:
                self.hist_buckets[i] += 1
        self.hist_count += 1
        self.hist_sum += sec

    def snapshot(self, now_ns: int | None = None) -> dict:
        now_ns = time.time_ns() if now_ns is None else now_ns
        vals = sorted(ms for _, ms in self._window)
        recent = sorted(ms for ts, ms in self._window if ts >= now_ns - VENTANA_NS)
        out = {name: getattr(self, name) for name in self.COUNTERS}
        out.update(
            last_ack_ns=self.last_ack_ns,
            muestras=len(vals),
            p50=_nearest_rank(vals, 50),
            p95=_nearest_rank(vals, 95),
            p99=_nearest_rank(vals, 99),
            ventana_5s={"muestras": len(recent), "p50": _nearest_rank(recent, 50),
                        "p95": _nearest_rank(recent, 95)},
        )
        return out


async def _safe(metrics: Metrics, what: str, coro: Awaitable) -> bool:
    """Ejecuta ack/nak/term sin propagar errores de NATS (el mensaje se
    reentregará al vencer ack_wait)."""
    try:
        await coro
        return True
    except Exception as e:  # noqa: BLE001 - cualquier falla de red cuenta igual
        metrics.errors += 1
        log.warning("%s falló: %s", what, e)
        return False


def _count_delivery(msg: Msg, metrics: Metrics) -> None:
    if msg.num_delivered > 1:
        metrics.redelivered += 1


async def _reject(msg: Msg, db: Db, metrics: Metrics, motivo: str, nak_delay: float) -> str:
    """Mensaje que nunca podrá guardarse: registra el rechazo y, después del
    COMMIT, envía term (no se reentrega nunca). Si el registro falla, nak."""
    try:
        if await db.insert_rejected(rejected_from(msg, "term", motivo)):
            metrics.rejected += 1
    except Exception as e:  # noqa: BLE001 - PostgreSQL caído: reintentar más tarde
        metrics.errors += 1
        log.warning("no se pudo registrar el rechazo de seq=%s, nak(%ss): %s", msg.stream_seq, nak_delay, e)
        await _safe(metrics, "nak", msg.nak(nak_delay))
        metrics.naked += 1
        return "naked"
    log.warning("mensaje seq=%s descartado (term): %s", msg.stream_seq, motivo)
    await _safe(metrics, "term", msg.term())
    metrics.termed += 1
    return "termed"


async def _nak_db_error(msg: Msg, metrics: Metrics, nak_delay: float, err: object) -> str:
    metrics.errors += 1
    log.warning("error de base de datos en seq=%s, nak(%ss): %s", msg.stream_seq, nak_delay, err)
    await _safe(metrics, "nak", msg.nak(nak_delay))
    metrics.naked += 1
    return "naked"


async def _after_commit(msg: Msg, ev: Event, inserted: bool, faults: Faults, metrics: Metrics,
                        now_ns: Callable[[], int], crash: Callable[[], None]) -> str:
    """El mensaje ya tiene COMMIT: cuenta, aplica crash/sin_ack y hace ack."""
    if inserted:
        metrics.inserted += 1
        ts = now_ns()
        metrics.record_latency((ts - ev.enviado_ns) / 1e6, ts)
    else:
        metrics.duplicates_absorbed += 1

    if faults.take("crash"):
        log.error("falla inyectada crash: muero entre el COMMIT y el ack (seq=%s)", msg.stream_seq)
        crash()
        return "sin_ack"  # solo se llega aquí en pruebas (crash no termina el proceso)
    if faults.take("sin_ack"):
        log.info("falla inyectada sin_ack: seq=%s guardado sin ack", msg.stream_seq)
        return "sin_ack"

    if not await _safe(metrics, "ack", msg.ack()):
        return "sin_ack"
    metrics.acked += 1
    metrics.last_ack_ns = now_ns()
    return "acked"


async def _store_one(msg: Msg, ev: Event, db: Db, faults: Faults, metrics: Metrics,
                     now_ns: Callable[[], int], crash: Callable[[], None], nak_delay: float) -> str:
    try:
        if faults.take("db_error"):
            raise DbError("falla inyectada db_error")
        inserted = await db.insert_event(ev, msg.stream_seq)
    except InvalidEvent as e:
        return await _reject(msg, db, metrics, f"PostgreSQL rechazó el dato: {e}", nak_delay)
    except Exception as e:  # DbError o cualquier falla inesperada: reintentar
        return await _nak_db_error(msg, metrics, nak_delay, e)
    return await _after_commit(msg, ev, inserted, faults, metrics, now_ns, crash)


async def handle_message(msg: Msg, db: Db, faults: Faults, metrics: Metrics,
                         now_ns: Callable[[], int], crash: Callable[[], None],
                         nak_delay: float = 2.0) -> str:
    """Procesa un mensaje con su propio COMMIT.
    Devuelve "acked" | "naked" | "termed" | "sin_ack"."""
    _count_delivery(msg, metrics)
    try:
        ev = parse_event(msg.data)
    except InvalidEvent as e:
        return await _reject(msg, db, metrics, str(e), nak_delay)
    return await _store_one(msg, ev, db, faults, metrics, now_ns, crash, nak_delay)


async def _nak_all(msgs: Sequence[Msg], metrics: Metrics, delay: float) -> None:
    for msg in msgs:
        await _safe(metrics, "nak", msg.nak(delay))
        metrics.naked += 1


async def _process_tx(msgs: Sequence[Msg], db: Db, faults: Faults, metrics: Metrics,
                      now_ns: Callable[[], int], crash: Callable[[], None],
                      nak_delay: float) -> None:
    """Un COMMIT para todo el lote; después, ack de cada mensaje."""
    valid: list[tuple[Msg, Event]] = []
    for msg in msgs:
        _count_delivery(msg, metrics)
        try:
            ev = parse_event(msg.data)
        except InvalidEvent as e:
            await _reject(msg, db, metrics, str(e), nak_delay)
            continue
        if faults.take("db_error"):
            await _nak_db_error(msg, metrics, nak_delay, "falla inyectada db_error")
            continue
        valid.append((msg, ev))
    if not valid:
        return

    try:
        flags = await db.insert_batch([(ev, msg.stream_seq) for msg, ev in valid])
    except InvalidEvent as e:
        # Nada quedó guardado. Se reintenta de a uno para term solo al culpable.
        metrics.batch_fallbacks += 1
        log.warning("PostgreSQL rechazó un dato del lote (%s); reintento de a un mensaje", e)
        for msg, ev in valid:
            await _store_one(msg, ev, db, faults, metrics, now_ns, crash, nak_delay)
        return
    except Exception as e:  # noqa: BLE001 - DbError: nada quedó guardado
        metrics.errors += 1
        log.warning("error de base de datos en un lote de %d, nak(%ss): %s", len(valid), nak_delay, e)
        await _nak_all([m for m, _ in valid], metrics, nak_delay)
        return

    metrics.batch_commits += 1
    for (msg, ev), inserted in zip(valid, flags):
        await _after_commit(msg, ev, inserted, faults, metrics, now_ns, crash)


async def process_batch(msgs: Iterable[Msg], db: Db, faults: Faults, metrics: Metrics,
                        controls: Controls, now_ns: Callable[[], int], crash: Callable[[], None],
                        sleep: Callable[[float], Awaitable[None]], nak_delay: float = 2.0,
                        db_ok: Callable[[], bool] = lambda: True) -> None:
    """Procesa un lote.

    - Pausado al empezar: todo el lote vuelve a la cola con nak(0).
    - Sin límite de velocidad y con commit_lote: una transacción por lote
      (_process_tx). La pausa se mira antes de la transacción; lo que ya tiene
      COMMIT se confirma con ack.
    - Con velocidad > 0 o commit_lote desactivado: un COMMIT por mensaje. Si se
      pausa a mitad de lote, el resto recibe nak(0) sin ackear ninguno; con
      velocidad > 0, espera 1/velocidad después de cada mensaje. Si un mensaje
      recibe nak y db_ok() dice que la base está caída, el resto del lote
      recibe nak(nak_delay) sin intentarse: así no se gastan entregas
      (max_deliver) ni se supera ack_wait esperando timeouts uno por uno.
    """
    msgs = list(msgs)
    if not msgs:
        return
    if controls.paused:
        await _nak_all(msgs, metrics, 0)
        return
    if controls.commit_lote and controls.rate == 0 and len(msgs) > 1:
        await _process_tx(msgs, db, faults, metrics, now_ns, crash, nak_delay)
        return
    for i, msg in enumerate(msgs):
        if controls.paused:
            await _nak_all(msgs[i:], metrics, 0)
            return
        result = await handle_message(msg, db, faults, metrics, now_ns, crash, nak_delay)
        if result == "naked" and not db_ok():
            await _nak_all(msgs[i + 1:], metrics, nak_delay)
            return
        if controls.rate > 0:
            await sleep(1.0 / controls.rate)


async def handle_advisory(msg: Msg, db: Db, metrics: Metrics,
                          get_payload: Callable[[int], Awaitable[bytes | None]],
                          nak_delay: float = 2.0) -> str:
    """Aviso de JetStream de un mensaje que agotó max_deliver (capturado en el
    stream EVENTS_DLQ). Guarda el rechazo con el payload original y hace ack
    después del COMMIT. Devuelve "acked" | "naked" | "termed"."""
    try:
        adv = json.loads(msg.data)
        seq = adv["stream_seq"]
        if isinstance(seq, bool) or not isinstance(seq, int) or seq < 1:
            raise ValueError("stream_seq inválido")
        entregas = adv.get("deliveries")
        entregas = entregas if isinstance(entregas, int) and not isinstance(entregas, bool) else None
    except (ValueError, TypeError, KeyError, AttributeError) as e:
        log.warning("aviso max_deliver ilegible (term): %s", e)
        await _safe(metrics, "term", msg.term())
        return "termed"

    try:
        payload = await get_payload(seq)
    except Exception as e:  # noqa: BLE001 - el mensaje pudo expirar (MaxAge)
        log.info("no se pudo leer el mensaje seq=%s del stream: %s", seq, e)
        payload = None
    rej = Rejected(stream_seq=seq, origen="max_deliver",
                   motivo=f"agotó max_deliver ({entregas if entregas is not None else '?'} entregas sin ack)",
                   entregas=entregas or 0,
                   payload=None if payload is None else bytes(payload[:PAYLOAD_MAX]),
                   prueba_id=prueba_id_of(payload))
    try:
        if await db.insert_rejected(rej):
            metrics.max_deliveries += 1
    except Exception as e:  # noqa: BLE001
        metrics.errors += 1
        log.warning("no se pudo registrar el aviso de seq=%s, nak(%ss): %s", seq, nak_delay, e)
        await _safe(metrics, "nak", msg.nak(nak_delay))
        return "naked"
    log.warning("seq=%s agotó max_deliver; registrado en events_rechazados", seq)
    await _safe(metrics, "ack", msg.ack())
    return "acked"


def _bad(msg: str) -> tuple[int, dict]:
    return 400, {"error": msg}


def apply_consumo(controls: Controls, body) -> tuple[int, dict]:
    """POST /api/consumo: {"pausado": bool, "velocidad": int >= 0, "lote": 1..100,
    "commit_lote": bool} (todos opcionales). Valida todo antes de cambiar nada."""
    if not isinstance(body, dict):
        return _bad("se esperaba un objeto JSON con 'pausado', 'velocidad', 'lote' y/o 'commit_lote'")
    extra = set(body) - {"pausado", "velocidad", "lote", "commit_lote"}
    if extra:
        return _bad(f"claves desconocidas: {', '.join(sorted(extra))}")
    for key in ("pausado", "commit_lote"):
        if key in body and not isinstance(body[key], bool):
            return _bad(f"{key} debe ser true o false")
    try:
        probe = Controls()  # valida sin tocar el estado
        if "velocidad" in body:
            probe.set_rate(body["velocidad"])
        if "lote" in body:
            probe.set_lote(body["lote"])
    except ValueError as e:
        return _bad(str(e))
    if "velocidad" in body:
        controls.set_rate(body["velocidad"])
    if "lote" in body:
        controls.set_lote(body["lote"])
    if "commit_lote" in body:
        controls.commit_lote = body["commit_lote"]
    if "pausado" in body:
        controls.paused = body["pausado"]
    return 200, controls.estado()


def apply_fallas(faults: Faults, body) -> tuple[int, dict]:
    """POST /api/fallas:
    {"modo": "ninguno|sin_ack|crash|db_error", "cantidad": int >= 0} o
    {"modo": "red_bd|zombi", "segundos": 1..600}."""
    if not isinstance(body, dict) or "modo" not in body:
        return _bad("se esperaba {\"modo\": ..., \"cantidad\": ...} o {\"modo\": ..., \"segundos\": ...}")
    extra = set(body) - {"modo", "cantidad", "segundos"}
    if extra:
        return _bad(f"claves desconocidas: {', '.join(sorted(extra))}")
    modo = body["modo"]
    if modo in MODOS_TIEMPO and "segundos" not in body:
        return _bad(f"la falla {modo} dura un tiempo: se esperaba \"segundos\" (1 a {SEGUNDOS_MAX})")
    if modo not in MODOS_TIEMPO and "cantidad" not in body:
        return _bad("se esperaba {\"modo\": ..., \"cantidad\": ...}")
    try:
        if modo in MODOS_TIEMPO:
            faults.set(modo, segundos=body["segundos"])
        else:
            faults.set(modo, body["cantidad"])
    except (ValueError, TypeError) as e:
        return _bad(str(e))
    return 200, faults.estado()
