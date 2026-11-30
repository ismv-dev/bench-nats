"""Adaptador PostgreSQL (psycopg 3, asíncrono). Implementa core.Db."""
from __future__ import annotations

import asyncio
import contextlib
import logging
from decimal import Decimal

import psycopg
from psycopg.types.json import Jsonb

from .core import DbError, Event, InvalidEvent, Rejected

log = logging.getLogger("consumer.db")

# Esquema idempotente: es el mismo de infra/init.sql, y se aplica al conectar
# para que un volumen pg-data creado con una versión anterior quede al día.
SCHEMA_SQL = """
SELECT pg_advisory_xact_lock(4242);
CREATE TABLE IF NOT EXISTS events (
    event_id     uuid PRIMARY KEY,
    stream_seq   bigint,
    tipo         text NOT NULL,
    cliente      text NOT NULL,
    monto        numeric(12,2),
    enviado_ns   bigint,
    prueba_id    uuid,
    datos        jsonb,
    relleno      text,
    bytes        integer,
    insertado_en timestamptz NOT NULL DEFAULT clock_timestamp()
);
ALTER TABLE events ADD COLUMN IF NOT EXISTS prueba_id uuid;
ALTER TABLE events ADD COLUMN IF NOT EXISTS datos jsonb;
ALTER TABLE events ADD COLUMN IF NOT EXISTS relleno text;
ALTER TABLE events ADD COLUMN IF NOT EXISTS bytes integer;
CREATE INDEX IF NOT EXISTS events_insertado_idx ON events (insertado_en DESC);
CREATE INDEX IF NOT EXISTS events_prueba_idx ON events (prueba_id);
CREATE TABLE IF NOT EXISTS events_rechazados (
    id           bigserial PRIMARY KEY,
    stream_seq   bigint NOT NULL,
    origen       text NOT NULL CHECK (origen IN ('term', 'max_deliver')),
    motivo       text NOT NULL,
    entregas     integer,
    prueba_id    uuid,
    payload      bytea,
    rechazado_en timestamptz NOT NULL DEFAULT now(),
    UNIQUE (stream_seq, origen)
);
CREATE INDEX IF NOT EXISTS events_rechazados_prueba_idx ON events_rechazados (prueba_id);
"""

# Comprobación barata en el catálogo. El esquema solo se aplica si falta algo:
# ALTER TABLE ... ADD COLUMN IF NOT EXISTS toma ACCESS EXCLUSIVE y
# CREATE INDEX IF NOT EXISTS toma SHARE aunque ya existan, y bloquearían las
# escrituras del otro consumidor (y las lecturas) en cada reconexión.
SCHEMA_OK_SQL = """
SELECT to_regclass('public.events_rechazados') IS NOT NULL
   AND to_regclass('public.events_insertado_idx') IS NOT NULL
   AND to_regclass('public.events_prueba_idx') IS NOT NULL
   AND to_regclass('public.events_rechazados_prueba_idx') IS NOT NULL
   AND (SELECT count(*) FROM pg_attribute
        WHERE attrelid = to_regclass('public.events') AND NOT attisdropped
          AND attname IN ('prueba_id', 'datos', 'relleno', 'bytes')) = 4
"""

_COLS = ("event_id, stream_seq, tipo, cliente, monto, enviado_ns, prueba_id, datos, relleno, bytes, "
         "insertado_en")
_ROW = "(%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, clock_timestamp())"
INSERT_SQL = f"INSERT INTO events ({_COLS}) VALUES {_ROW} ON CONFLICT (event_id) DO NOTHING"
REJECT_SQL = (
    "INSERT INTO events_rechazados (stream_seq, origen, motivo, entregas, prueba_id, payload) "
    "VALUES (%s, %s, %s, %s, %s, %s) ON CONFLICT (stream_seq, origen) DO NOTHING"
)
RECENT_SQL = (
    "SELECT event_id::text, stream_seq, tipo, cliente, monto, enviado_ns, prueba_id::text, datos, "
    "CASE WHEN length(relleno) > 200 THEN left(relleno, 200) || '… (' || length(relleno) || ' chars)' ELSE relleno END, "
    "bytes, datos IS NOT NULL, insertado_en "
    "FROM events ORDER BY insertado_en DESC, stream_seq DESC LIMIT %s"
)
# Latencia extremo a extremo de una prueba, calculada en la base: desde que el
# productor creó el evento (enviado_ns) hasta que se insertó la fila.
VERIFY_SQL = """
SELECT count(*), min(insertado_en), max(insertado_en),
       percentile_disc(ARRAY[0.5, 0.95, 0.99]) WITHIN GROUP (ORDER BY lat), max(lat), sum(bytes)
FROM (SELECT insertado_en, bytes,
             extract(epoch FROM insertado_en) * 1000 - enviado_ns / 1e6 AS lat
      FROM events WHERE prueba_id = %s) t
"""
VERIFY_COUNT_SQL = ("SELECT count(*), min(insertado_en), max(insertado_en), NULL, NULL, sum(bytes) "
                    "FROM events WHERE prueba_id = %s")
VERIFY_REJ_SQL = "SELECT origen, count(*) FROM events_rechazados WHERE prueba_id = %s GROUP BY origen"
REJ_TOTALS_SQL = "SELECT origen, count(*) FROM events_rechazados GROUP BY origen"
REJ_RECENT_SQL = (
    "SELECT stream_seq, origen, motivo, entregas, prueba_id, payload, rechazado_en "
    "FROM events_rechazados ORDER BY id DESC LIMIT %s"
)
STORAGE_SQL = """
SELECT pg_total_relation_size('public.events'),
       pg_relation_size('public.events'),
       pg_indexes_size('public.events'),
       pg_total_relation_size('public.events_rechazados'),
       pg_relation_size('public.events_rechazados'),
       pg_indexes_size('public.events_rechazados'),
       pg_database_size(current_database())
"""
TRACE_EVENTS_SQL = """
SELECT event_id::text, stream_seq, tipo, cliente, monto, enviado_ns, prueba_id::text, datos,
       CASE WHEN length(relleno) > 200 THEN left(relleno, 200) || '… (' || length(relleno) || ' chars)' ELSE relleno END,
       bytes, insertado_en,
       extract(epoch FROM insertado_en) * 1000 - enviado_ns / 1e6 AS lat_ms
FROM events
WHERE stream_seq = ANY(%s) OR event_id = ANY(%s::uuid[])
"""
TRACE_REJ_SQL = """
SELECT stream_seq, origen, motivo, entregas, prueba_id::text, payload, rechazado_en
FROM events_rechazados
WHERE stream_seq = ANY(%s)
"""


def _row(ev: Event, stream_seq: int) -> tuple:
    return (ev.event_id, stream_seq, ev.tipo, ev.cliente, Decimal(repr(ev.monto)), ev.enviado_ns,
            ev.prueba_id, None if ev.datos is None else Jsonb(ev.datos), ev.relleno, ev.bytes or None)


def _preview(payload: bytes | None) -> str | None:
    if payload is None:
        return None
    text = bytes(payload[:300]).decode("utf-8", "replace")
    return text if len(payload) <= 300 else text + "…"


class PgDb:
    """Una conexión, serializada con un candado. Ante cualquier falla se
    descarta y se vuelve a abrir en la siguiente llamada.

    `timeout` es del lado del cliente: si PostgreSQL deja de responder
    (p. ej. `podman pause`), statement_timeout no sirve porque el servidor no
    contesta; sin este límite el consumidor quedaría colgado.
    """

    def __init__(self, dsn: str, timeout: float = 5.0, connect_timeout: int = 3,
                 ensure_schema: bool = False) -> None:
        self.dsn = dsn
        self.timeout = timeout
        self.connect_timeout = connect_timeout
        self.ensure_schema = ensure_schema
        self._conn: psycopg.AsyncConnection | None = None
        self._lock = asyncio.Lock()

    @property
    def connected(self) -> bool:
        return self._conn is not None and not self._conn.closed and not self._conn.broken

    async def _get(self) -> psycopg.AsyncConnection:
        if not self.connected:
            conn = await psycopg.AsyncConnection.connect(
                self.dsn, connect_timeout=self.connect_timeout, autocommit=False,
                application_name="poc-consumer")
            if self.ensure_schema:
                try:
                    async with conn.cursor() as cur:
                        await cur.execute(SCHEMA_OK_SQL)
                        (ok,) = await cur.fetchone()
                        if not ok:
                            log.info("aplicando el esquema (falta una tabla, columna o índice)")
                            await cur.execute("SET LOCAL lock_timeout = '3s'")
                            await cur.execute(SCHEMA_SQL)
                    await conn.commit()
                except BaseException:
                    with contextlib.suppress(Exception):
                        await conn.close()
                    raise
                self.ensure_schema = False  # una vez por proceso basta
            self._conn = conn
        return self._conn

    async def _discard(self) -> None:
        conn, self._conn = self._conn, None
        if conn is not None:
            with contextlib.suppress(Exception):
                await asyncio.wait_for(conn.close(), 1.0)

    async def _run(self, op, what: str, timeout: float | None = None):
        async with self._lock:
            try:
                return await asyncio.wait_for(op(), timeout or self.timeout)
            except psycopg.errors.DataError as e:
                # Clase 22: el dato nunca entrará (p. ej. desbordamiento numérico).
                with contextlib.suppress(Exception):
                    await self._conn.rollback()
                raise InvalidEvent(f"PostgreSQL rechazó el dato: {e}") from e
            except (psycopg.Error, OSError, asyncio.TimeoutError) as e:
                await self._discard()
                kind = "timeout" if isinstance(e, asyncio.TimeoutError) else type(e).__name__
                raise DbError(f"{what}: {kind}: {e}") from e

    async def insert_event(self, ev: Event, stream_seq: int) -> bool:
        async def op() -> bool:
            conn = await self._get()
            async with conn.cursor() as cur:
                await cur.execute(INSERT_SQL, _row(ev, stream_seq))
                inserted = cur.rowcount == 1
            await conn.commit()
            return inserted

        return await self._run(op, "insert")

    async def insert_batch(self, items) -> list[bool]:
        """Un INSERT de varias filas y un COMMIT. ON CONFLICT DO NOTHING también
        salta los event_id repetidos dentro del mismo INSERT; RETURNING dice
        cuáles entraron."""
        items = list(items)
        if not items:
            return []

        async def op() -> list[bool]:
            conn = await self._get()
            sql = (f"INSERT INTO events ({_COLS}) VALUES " + ", ".join([_ROW] * len(items)) +
                   " ON CONFLICT (event_id) DO NOTHING RETURNING event_id")
            # Orden fijo por event_id: dos consumidores que insertan claves
            # repetidas en lotes distintos toman los bloqueos en el mismo orden
            # (sin interbloqueos).
            ordered = sorted(items, key=lambda it: it[0].event_id)
            params = [v for ev, seq in ordered for v in _row(ev, seq)]
            async with conn.cursor() as cur:
                await cur.execute(sql, params)
                new_ids = {str(r[0]) for r in await cur.fetchall()}
            await conn.commit()
            flags = []
            for ev, _ in items:
                flags.append(ev.event_id in new_ids)
                new_ids.discard(ev.event_id)  # una repetición en el lote es duplicado
            return flags

        return await self._run(op, "insert_batch")

    async def insert_rejected(self, r: Rejected) -> bool:
        async def op() -> bool:
            conn = await self._get()
            async with conn.cursor() as cur:
                await cur.execute(REJECT_SQL, (r.stream_seq, r.origen, r.motivo, r.entregas,
                                               r.prueba_id, r.payload))
                inserted = cur.rowcount == 1
            await conn.commit()
            return inserted

        try:
            return await self._run(op, "insert_rejected")
        except InvalidEvent as e:  # p. ej. un byte NUL en el motivo: no debería pasar
            raise DbError(str(e)) from e

    async def verify(self, prueba_id: str, latencia: bool = True) -> dict:
        """Filas y rechazos de una prueba y, con latencia=True, su latencia
        extremo a extremo (ordena todas las filas de la prueba: es lo caro)."""
        async def op() -> dict:
            conn = await self._get()
            async with conn.cursor() as cur:
                await cur.execute("SET LOCAL statement_timeout = '20s'")
                await cur.execute(VERIFY_SQL if latencia else VERIFY_COUNT_SQL, (prueba_id,))
                n, first, last, pct, mx, nbytes = await cur.fetchone()
                await cur.execute(VERIFY_REJ_SQL, (prueba_id,))
                rej = dict(await cur.fetchall())
            await conn.rollback()
            lat = None
            if n and pct is not None:
                lat = {"p50": float(pct[0]), "p95": float(pct[1]), "p99": float(pct[2]),
                       "max": float(mx)}
            return {"prueba_id": prueba_id, "en_pg": int(n), "bytes": int(nbytes or 0),
                    "rechazados": {"term": int(rej.get("term", 0)),
                                   "max_deliver": int(rej.get("max_deliver", 0))},
                    "primera": first.isoformat() if first else None,
                    "ultima": last.isoformat() if last else None,
                    "lat_e2e_ms": lat}

        return await self._run(op, "verify", timeout=25.0)

    async def rejected(self, limit: int = 10) -> dict:
        async def op() -> dict:
            conn = await self._get()
            async with conn.cursor() as cur:
                await cur.execute(REJ_TOTALS_SQL)
                totals = dict(await cur.fetchall())
                await cur.execute(REJ_RECENT_SQL, (limit,))
                rows = await cur.fetchall()
            await conn.rollback()
            return {
                "total": {"term": int(totals.get("term", 0)),
                          "max_deliver": int(totals.get("max_deliver", 0))},
                "ultimos": [
                    {"stream_seq": seq, "origen": origen, "motivo": motivo, "entregas": entregas,
                     "prueba_id": str(pid) if pid else None, "payload": _preview(payload),
                     "rechazado_en": at.isoformat()}
                    for seq, origen, motivo, entregas, pid, payload, at in rows
                ],
            }

        return await self._run(op, "rejected")

    async def recent(self, limit: int = 10) -> list[dict]:
        async def op() -> list[dict]:
            conn = await self._get()
            async with conn.cursor() as cur:
                await cur.execute(RECENT_SQL, (limit,))
                rows = await cur.fetchall()
            await conn.rollback()  # termina la transacción de solo lectura
            return [
                {"event_id": eid, "stream_seq": seq, "tipo": tipo, "cliente": cliente,
                 "monto": float(monto) if monto is not None else None,
                 "enviado_ns": enviado_ns, "prueba_id": prueba_id,
                 "datos": datos, "relleno": relleno,
                 "bytes": nbytes, "con_datos": con_datos,
                 "insertado_en": insertado.isoformat()}
                for eid, seq, tipo, cliente, monto, enviado_ns, prueba_id, datos, relleno, nbytes, con_datos, insertado in rows
            ]

        return await self._run(op, "recent")

    async def count(self) -> int:
        async def op() -> int:
            conn = await self._get()
            async with conn.cursor() as cur:
                await cur.execute("SELECT count(*) FROM events")
                (n,) = await cur.fetchone()
            await conn.rollback()
            return int(n)

        return await self._run(op, "count")

    async def storage_sizes(self) -> dict:
        """Tamaño en bytes de las tablas (datos + índices) y la base de datos."""
        async def op() -> dict:
            conn = await self._get()
            async with conn.cursor() as cur:
                await cur.execute(STORAGE_SQL)
                ev_tot, ev_tbl, ev_idx, rej_tot, rej_tbl, rej_idx, db_tot = await cur.fetchone()
            await conn.rollback()
            return {
                "events_total": int(ev_tot or 0),
                "events_table": int(ev_tbl or 0),
                "events_indexes": int(ev_idx or 0),
                "rechazados_total": int(rej_tot or 0),
                "rechazados_table": int(rej_tbl or 0),
                "rechazados_indexes": int(rej_idx or 0),
                "db_total": int(db_tot or 0),
            }

        return await self._run(op, "storage_sizes")

    async def clear_tables(self) -> dict:
        """Vacía events y events_rechazados conservando esquema e índices."""
        async def op() -> dict:
            conn = await self._get()
            async with conn.cursor() as cur:
                await cur.execute("SET LOCAL lock_timeout = '5s'")
                await cur.execute("SELECT count(*) FROM events")
                (ev_n,) = await cur.fetchone()
                await cur.execute("SELECT count(*) FROM events_rechazados")
                (rej_n,) = await cur.fetchone()
                await cur.execute("TRUNCATE TABLE events, events_rechazados RESTART IDENTITY")
            await conn.commit()
            return {"ok": True, "events_borrados": int(ev_n), "rechazados_borrados": int(rej_n)}

        return await self._run(op, "clear_tables", timeout=10.0)

    async def trace(self, seqs: list[int], event_ids: list[str]) -> dict:
        """Busca mensajes por stream_seq o event_id en events y events_rechazados."""
        async def op() -> dict:
            conn = await self._get()
            async with conn.cursor() as cur:
                await cur.execute(TRACE_EVENTS_SQL, (seqs, event_ids))
                ev_rows = await cur.fetchall()
                await cur.execute(TRACE_REJ_SQL, (seqs,))
                rej_rows = await cur.fetchall()
            await conn.rollback()
            return {
                "en_pg": [
                    {"event_id": eid, "stream_seq": seq, "tipo": tipo, "cliente": cliente,
                     "monto": float(monto) if monto is not None else None,
                     "enviado_ns": enviado_ns, "prueba_id": prueba_id,
                     "datos": datos, "relleno": relleno,
                     "bytes": nbytes, "insertado_en": at.isoformat(),
                     "lat_ms": float(lat) if lat is not None else None}
                    for eid, seq, tipo, cliente, monto, enviado_ns, prueba_id, datos, relleno, nbytes, at, lat in ev_rows
                ],
                "rechazados": [
                    {"stream_seq": seq, "origen": origen, "motivo": motivo,
                     "entregas": entregas, "prueba_id": pid, "payload": _preview(payload),
                     "rechazado_en": at.isoformat()}
                    for seq, origen, motivo, entregas, pid, payload, at in rej_rows
                ],
            }

        return await self._run(op, "trace", timeout=5.0)

    async def ping(self) -> bool:
        """SELECT 1: abre la conexión si hace falta. True si PostgreSQL responde."""
        async def op() -> None:
            conn = await self._get()
            async with conn.cursor() as cur:
                await cur.execute("SELECT 1")
            await conn.rollback()

        try:
            await self._run(op, "ping")
            return True
        except (DbError, InvalidEvent):
            return False

    async def close(self) -> None:
        await self._discard()
