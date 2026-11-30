"""Consumidor: pull durable pg-writer -> PostgreSQL, con API HTTP de control.

También consume el stream EVENTS_DLQ (durable dlq-writer), donde JetStream deja
los avisos de mensajes que agotaron max_deliver, y los registra en
events_rechazados.

Variables de entorno: NATS_URL, PG_DSN, ACK_WAIT_S y MAX_DELIVER (solo al crear
el durable; después mandan los valores guardados en JetStream, que la página
cambia con POST /api/cola/config), NAK_DELAY_S, BATCH (lote inicial),
COMMIT_LOTE (1 = un COMMIT por lote, 0 = uno por mensaje), ESTANCADO_S
(segundos sin latido del bucle de consumo para que /healthz dé 503), LISTEN.

El escritor y el lector hablan con PostgreSQL a través de un proxy TCP local
(netfault.TcpProxy) para poder cortar la red (falla red_bd). La verificación
va directa: sigue funcionando durante el corte.
"""
from __future__ import annotations

import asyncio
import contextlib
import json
import logging
import os
import signal
import socket
import time
import uuid

import nats
import nats.errors
import nats.js.errors
from aiohttp import web
from nats.js.api import AckPolicy, ConsumerConfig, DeliverPolicy
from psycopg.conninfo import conninfo_to_dict, make_conninfo

from .core import (LOTE_MAX, Controls, Faults, Metrics, apply_consumo, apply_fallas,
                   handle_advisory, process_batch)
from .db import PgDb
from .netfault import TcpProxy
from .prom import render_prometheus

log = logging.getLogger("consumer")

STREAM = "EVENTS"
SUBJECT = "poc.events.>"
DURABLE = "pg-writer"
MAX_DELIVER = 10
# El productor crea EVENTS_DLQ, que captura estos avisos de JetStream.
DLQ_STREAM = "EVENTS_DLQ"
DLQ_SUBJECT = f"$JS.EVENT.ADVISORY.CONSUMER.MAX_DELIVERIES.{STREAM}.*"
DLQ_DURABLE = "dlq-writer"
INICIO_NS = time.time_ns()
INSTANCIA = socket.gethostname()


def env_int(key: str, default: int) -> int:
    try:
        return int(os.environ.get(key, default))
    except ValueError:
        raise SystemExit(f"{key} debe ser un entero") from None


class NatsMsg:
    """Adapta nats.aio.msg.Msg al protocolo core.Msg."""

    __slots__ = ("_m", "data", "num_delivered", "stream_seq")

    def __init__(self, m) -> None:
        self._m = m
        self.data = m.data
        md = m.metadata
        self.num_delivered = md.num_delivered
        self.stream_seq = md.sequence.stream

    async def ack(self) -> None:
        await self._m.ack()

    async def nak(self, delay: float) -> None:
        await self._m.nak(delay=delay or None)

    async def term(self) -> None:
        await self._m.term()


async def read_json(request: web.Request):
    try:
        return await request.json()
    except (json.JSONDecodeError, UnicodeDecodeError):
        return None


class State:
    """Estado compartido entre el bucle de consumo y la API.

    latido_ns: última vuelta del bucle de consumo (None = aún no empezó). Si
    pasa más de `estancado_s` sin latido, el bucle está colgado (proceso
    zombi): la API responde, pero no se procesa nada.
    """

    def __init__(self, estancado_s: float = 20.0) -> None:
        self.nc = None
        self.proxy: TcpProxy | None = None
        self.latido_ns: int | None = None
        self.estancado_s = estancado_s

    def nats_ok(self) -> bool:
        return self.nc is not None and self.nc.is_connected

    def latido(self) -> None:
        self.latido_ns = time.time_ns()

    def latido_hace_s(self, now_ns: int | None = None) -> float | None:
        if self.latido_ns is None:
            return None
        return ((now_ns or time.time_ns()) - self.latido_ns) / 1e9

    def bucle_ok(self) -> bool:
        hace = self.latido_hace_s()
        return hace is None or hace < self.estancado_s


def build_app(writer: PgDb, reader: PgDb, verifier: PgDb, metrics: Metrics, faults: Faults,
              controls: Controls, state: State | None = None) -> web.Application:
    state = state or State()

    async def consumidor(_request):
        try:
            filas = await reader.recent(10)
            total = await reader.count()
            tamano = await reader.storage_sizes()
            ok = True
        except Exception as e:  # noqa: BLE001
            log.warning("no se pudo leer PostgreSQL: %s", e)
            filas, total, tamano, ok = [], None, None, False
        return web.json_response({"filas": filas, "total_filas": total, "tamano_bd": tamano,
                                  "pausado": controls.paused, "velocidad": controls.rate,
                                  "conectado_pg": ok})

    async def consumo(request):
        code, body = apply_consumo(controls, await read_json(request))
        if code == 200:
            log.info("consumo: %s", body)
        return web.json_response(body, status=code)

    async def metricas(_request):
        snap = metrics.snapshot()
        snap["fallas"] = faults.estado()
        snap.update(controls.estado())
        snap.update(inicio_ns=INICIO_NS, instancia=INSTANCIA)
        hace = state.latido_hace_s()
        snap["bucle"] = {"ok": state.bucle_ok(), "latido_hace_s": None if hace is None else round(hace, 1),
                         "estancado_s": state.estancado_s}
        snap["red_bd_cortada"] = bool(state.proxy and state.proxy.cortado)
        return web.json_response(snap)

    async def verificacion(request):
        try:
            prueba_id = str(uuid.UUID(request.match_info["prueba_id"]))
        except ValueError:
            return web.json_response({"error": "prueba_id debe ser un UUID"}, status=400)
        latencia = request.query.get("latencia", "1") not in ("0", "false", "no")
        try:
            return web.json_response(await verifier.verify(prueba_id, latencia))
        except Exception as e:  # noqa: BLE001
            log.warning("verificación de %s falló: %s", prueba_id, e)
            return web.json_response({"error": f"no se pudo leer PostgreSQL: {e}"}, status=503)

    async def rechazados(_request):
        try:
            return web.json_response(await reader.rejected(10))
        except Exception as e:  # noqa: BLE001
            return web.json_response({"error": f"no se pudo leer PostgreSQL: {e}"}, status=503)

    async def fallas(request):
        code, body = apply_fallas(faults, await read_json(request))
        if code == 200:
            log.info("fallas: %s", body)
        return web.json_response(body, status=code)

    async def borrar_bd(_request):
        try:
            res = await verifier.clear_tables()
            log.warning("base de datos borrada: %s", res)
            return web.json_response(res)
        except Exception as e:  # noqa: BLE001
            log.warning("no se pudo borrar la base de datos: %s", e)
            return web.json_response({"error": f"no se pudo borrar PostgreSQL: {e}"}, status=503)

    async def trazabilidad(request):
        body = await read_json(request)
        if not isinstance(body, dict):
            return web.json_response({"error": "se esperaba un objeto JSON con 'seqs' y 'event_ids'"}, status=400)
        raw_seqs = body.get("seqs", [])
        raw_ids = body.get("event_ids", [])
        if not isinstance(raw_seqs, list) or not isinstance(raw_ids, list):
            return web.json_response({"error": "seqs y event_ids deben ser listas"}, status=400)
        seqs: list[int] = []
        for s in raw_seqs[:50]:
            if isinstance(s, int) and not isinstance(s, bool) and s > 0:
                seqs.append(s)
        event_ids: list[str] = []
        for eid in raw_ids[:50]:
            if isinstance(eid, str) and eid:
                try:
                    event_ids.append(str(uuid.UUID(eid)))
                except ValueError:
                    pass
        if not seqs and not event_ids:
            return web.json_response({"en_pg": [], "rechazados": []})
        try:
            return web.json_response(await verifier.trace(seqs, event_ids))
        except Exception as e:  # noqa: BLE001
            log.warning("trazabilidad falló: %s", e)
            return web.json_response({"error": f"no se pudo leer PostgreSQL: {e}"}, status=503)

    async def prometheus(_request):
        text = render_prometheus(metrics, controls, writer.connected,
                                 latido_hace_s=state.latido_hace_s())
        return web.Response(body=text.encode(),
                            headers={"Content-Type": "text/plain; version=0.0.4; charset=utf-8"})

    async def healthz(_request):
        # Sano = hay conexión con NATS y el bucle de consumo da vueltas (que la
        # API responda no basta: un bucle colgado no procesa nada). PostgreSQL
        # se informa aparte: si cae, el consumidor sigue vivo y deja de leer.
        body = {"nats": state.nats_ok(), "pg": writer.connected, "bucle": state.bucle_ok()}
        return web.json_response(body, status=200 if body["nats"] and body["bucle"] else 503)

    app = web.Application(client_max_size=16384)
    app.router.add_get("/api/consumidor", consumidor)
    app.router.add_post("/api/consumo", consumo)
    app.router.add_get("/api/metricas", metricas)
    app.router.add_post("/api/fallas", fallas)
    app.router.add_get("/api/verificacion/{prueba_id}", verificacion)
    app.router.add_get("/api/rechazados", rechazados)
    app.router.add_post("/api/bd/borrar", borrar_bd)
    app.router.add_post("/api/trazabilidad", trazabilidad)
    app.router.add_get("/metrics", prometheus)
    app.router.add_get("/healthz", healthz)
    return app


async def connect_nats(url: str):
    wait = 0.5
    while True:
        try:
            return await nats.connect(
                url, name="poc-consumer", max_reconnect_attempts=-1, reconnect_time_wait=1,
                connect_timeout=3)
        except Exception as e:  # noqa: BLE001
            log.warning("esperando a NATS (%s); reintento en %.1fs", e, wait)
            await asyncio.sleep(wait)
            wait = min(wait * 2, 5)


async def subscribe(js, stream: str, subject: str, durable: str, ack_wait: int,
                    max_deliver: int = MAX_DELIVER, max_ack_pending: int = LOTE_MAX):
    config = ConsumerConfig(
        durable_name=durable, ack_policy=AckPolicy.EXPLICIT, deliver_policy=DeliverPolicy.ALL,
        ack_wait=ack_wait, max_deliver=max_deliver, max_ack_pending=max_ack_pending,
        filter_subject=subject)
    while True:
        try:
            return await js.pull_subscribe(subject, durable=durable, stream=stream, config=config)
        except (nats.js.errors.NotFoundError, nats.errors.TimeoutError, nats.js.errors.APIError) as e:
            log.warning("el stream %s aún no existe o no responde (%s); reintento en 1s", stream, e)
            await asyncio.sleep(1)


async def dlq_loop(js, writer: PgDb, metrics: Metrics, nak_delay: float, stopping: asyncio.Event,
                   ack_wait: int) -> None:
    """Registra en events_rechazados los mensajes que agotaron max_deliver."""
    sub = await subscribe(js, DLQ_STREAM, DLQ_SUBJECT, DLQ_DURABLE, ack_wait,
                          max_deliver=-1, max_ack_pending=10)
    log.info("registrando avisos max_deliver desde %s (durable %s)", DLQ_STREAM, DLQ_DURABLE)

    async def get_payload(seq: int) -> bytes | None:
        return (await js.get_msg(STREAM, seq)).data

    while not stopping.is_set():
        # Ping propio: con el consumo pausado, el bucle principal no reconecta.
        if not writer.connected and not await writer.ping():
            await asyncio.sleep(1)
            continue
        try:
            msgs = await sub.fetch(10, timeout=1)
        except (nats.errors.TimeoutError, asyncio.TimeoutError):
            continue
        except Exception as e:  # noqa: BLE001
            log.warning("fetch de %s falló: %s", DLQ_STREAM, e)
            await asyncio.sleep(1)
            continue
        for m in msgs:
            await handle_advisory(NatsMsg(m), writer, metrics, get_payload, nak_delay)


async def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    nats_url = os.environ.get("NATS_URL", "nats://127.0.0.1:4222")
    dsn = os.environ.get("PG_DSN", "postgresql://poc:poc@127.0.0.1:5432/poc")
    ack_wait = env_int("ACK_WAIT_S", 10)
    max_deliver = env_int("MAX_DELIVER", MAX_DELIVER)
    nak_delay = float(env_int("NAK_DELAY_S", 2))
    batch = min(LOTE_MAX, max(1, env_int("BATCH", 10)))
    commit_lote = os.environ.get("COMMIT_LOTE", "1") not in ("0", "false", "no")
    host, _, port = os.environ.get("LISTEN", "0.0.0.0:8090").rpartition(":")

    metrics, faults, controls = Metrics(), Faults(), Controls(lote=batch, commit_lote=commit_lote)
    state = State(estancado_s=float(env_int("ESTANCADO_S", 20)))

    # Proxy de la falla red_bd entre el consumidor y PostgreSQL.
    pg = conninfo_to_dict(dsn)
    proxy = TcpProxy(pg.get("host") or "localhost", int(pg.get("port") or 5432))
    proxy_port = await proxy.start()
    state.proxy = proxy
    dsn_red = make_conninfo(dsn, host="127.0.0.1", port=str(proxy_port))
    log.info("PostgreSQL vía proxy 127.0.0.1:%d -> %s:%s", proxy_port, proxy.target_host, proxy.target_port)

    writer = PgDb(dsn_red, ensure_schema=True)
    reader, verifier = PgDb(dsn_red, timeout=2.0), PgDb(dsn)

    runner = web.AppRunner(build_app(writer, reader, verifier, metrics, faults, controls, state),
                           access_log=None)
    await runner.setup()
    await web.TCPSite(runner, host or "0.0.0.0", int(port)).start()
    log.info("API en %s:%s", host or "0.0.0.0", port)

    stopping = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGTERM, signal.SIGINT):
        loop.add_signal_handler(sig, stopping.set)

    if not await writer.ping():
        log.warning("PostgreSQL aún no responde; se reintentará con cada mensaje")
    nc = await connect_nats(nats_url)
    state.nc = nc
    js = nc.jetstream()
    # Si el durable ya existe, nats-py lo usa tal cual: mandan ack_wait y
    # max_deliver guardados en JetStream (los que cambia la página).
    sub = await subscribe(js, STREAM, SUBJECT, DURABLE, ack_wait, max_deliver=max_deliver)
    log.info("consumiendo %s con el durable %s (lote=%d, commit_lote=%s)",
             SUBJECT, DURABLE, batch, commit_lote)
    dlq_task = asyncio.create_task(dlq_loop(js, writer, metrics, nak_delay, stopping, ack_wait))

    async def vigilar_red() -> None:
        while not stopping.is_set():
            proxy.set_cortado(faults.activa("red_bd"))
            await asyncio.sleep(0.2)

    red_task = asyncio.create_task(vigilar_red())

    def crash() -> None:
        logging.shutdown()
        os._exit(137)

    async def zombi() -> None:
        """Falla zombi: toma un lote y se cuelga sin procesarlo ni dar latido.
        La API sigue respondiendo; lo tomado vuelve a entregarse al vencer
        ack_wait (a otro consumidor, si lo hay). Al terminar la falla procesa
        lo que tenía: si ya se reentregó, PostgreSQL absorbe el duplicado."""
        held = []
        with contextlib.suppress(Exception):
            held = await sub.fetch(controls.fetch_size(), timeout=1)
        log.error("falla zombi: el bucle de consumo se cuelga con %d mensaje(s) tomado(s) sin ack",
                  len(held))
        while faults.activa("zombi") and not stopping.is_set():
            await asyncio.sleep(0.2)
        log.info("falla zombi terminada: el bucle de consumo sigue")
        if held:
            await process_batch([NatsMsg(m) for m in held], writer, faults, metrics, controls,
                                time.time_ns, crash, asyncio.sleep, nak_delay,
                                db_ok=lambda: writer.connected)

    while not stopping.is_set():
        state.latido()
        if faults.activa("zombi"):
            await zombi()
            continue
        if controls.paused:
            await asyncio.sleep(0.2)
            continue
        if not writer.connected:
            # PostgreSQL caído: no se leen mensajes (no gastan entregas) hasta que vuelva.
            if not await writer.ping():
                await asyncio.sleep(1)
                continue
            log.info("PostgreSQL disponible")
        try:
            msgs = await sub.fetch(controls.fetch_size(), timeout=1)
        except (nats.errors.TimeoutError, asyncio.TimeoutError):
            continue
        except Exception as e:  # noqa: BLE001 - p. ej. NATS reconectando
            log.warning("fetch falló: %s", e)
            await asyncio.sleep(1)
            continue
        await process_batch([NatsMsg(m) for m in msgs], writer, faults, metrics, controls,
                            time.time_ns, crash, asyncio.sleep, nak_delay,
                            db_ok=lambda: writer.connected)

    log.info("apagando")
    dlq_task.cancel()
    red_task.cancel()
    await proxy.close()
    try:
        await asyncio.wait_for(nc.drain(), 5)
    except Exception:  # noqa: BLE001
        pass
    await writer.close()
    await reader.close()
    await verifier.close()
    await runner.cleanup()


if __name__ == "__main__":
    asyncio.run(main())
