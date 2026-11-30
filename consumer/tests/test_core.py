"""Pruebas de la lógica del consumidor (solo stdlib, con dobles de Msg y Db)."""
import asyncio
import json
import logging
import unittest
import uuid

from app.core import (
    Controls,
    DbError,
    Event,
    Faults,
    InvalidEvent,
    Metrics,
    apply_consumo,
    apply_fallas,
    handle_advisory,
    handle_message,
    parse_event,
    process_batch,
    prueba_id_of,
)

logging.getLogger("consumer").setLevel(logging.CRITICAL)

NOW_NS = 1_700_000_000_000_000_000


def payload(**over):
    ev = {
        "event_id": str(uuid.uuid4()),
        "tipo": "order.created",
        "cliente": "c-0042",
        "monto": 12.34,
        "enviado_ns": NOW_NS - 5_000_000,  # 5 ms antes de "ahora"
    }
    ev.update(over)
    return json.dumps(ev).encode()


class FakeMsg:
    def __init__(self, data=None, log=None, num_delivered=1, stream_seq=1):
        self.data = payload() if data is None else data
        self.num_delivered = num_delivered
        self.stream_seq = stream_seq
        self.log = [] if log is None else log
        self.acks = 0
        self.naks = []
        self.terms = 0

    async def ack(self):
        self.acks += 1
        self.log.append("ack")

    async def nak(self, delay=None):
        self.naks.append(delay)
        self.log.append("nak")

    async def term(self):
        self.terms += 1
        self.log.append("term")


class FakeDb:
    """insert_event: un COMMIT por mensaje. insert_batch: un COMMIT por lote
    (con batch_error lanza sin guardar nada). poison: event_id que la base
    rechaza con InvalidEvent."""

    def __init__(self, log=None, result=True, error=None, batch_error=None, poison=None,
                 reject_error=None):
        self.log = [] if log is None else log
        self.result = result
        self.error = error
        self.batch_error = batch_error
        self.poison = poison
        self.reject_error = reject_error
        self.inserted = []
        self.rejected = []
        self.batches = 0

    async def insert_event(self, ev, stream_seq):
        if self.error is not None:
            raise self.error
        if ev.event_id == self.poison:
            raise InvalidEvent("numeric field overflow")
        self.inserted.append((ev, stream_seq))
        self.log.append("commit")
        return self.result

    async def insert_batch(self, items):
        err = self.batch_error or self.error
        if err is None and any(ev.event_id == self.poison for ev, _ in items):
            err = InvalidEvent("numeric field overflow")
        if err is not None:
            raise err
        self.batches += 1
        flags, seen = [], set()
        for ev, seq in items:
            self.inserted.append((ev, seq))
            flags.append(self.result and ev.event_id not in seen)
            seen.add(ev.event_id)
        self.log.append("commit")
        return flags

    async def insert_rejected(self, r):
        if self.reject_error is not None:
            raise self.reject_error
        self.rejected.append(r)
        self.log.append("reject")
        return True


def run(coro):
    return asyncio.run(coro)


def handle(msg, db, faults=None, metrics=None, crash=None):
    return run(handle_message(msg, db, faults or Faults(), metrics or Metrics(),
                              lambda: NOW_NS, crash or (lambda: None)))


class ParseEventTest(unittest.TestCase):
    def test_parse_event_ok(self):
        eid = str(uuid.uuid4())
        ev = parse_event(payload(event_id=eid))
        self.assertIsInstance(ev, Event)
        self.assertEqual(ev.event_id, eid)
        self.assertEqual(ev.tipo, "order.created")
        self.assertEqual(ev.cliente, "c-0042")
        self.assertAlmostEqual(ev.monto, 12.34)
        self.assertEqual(ev.enviado_ns, NOW_NS - 5_000_000)

    def test_parse_event_invalid_json_raises(self):
        for data in (b"nope", b"", b"\xff\xfe", b"[1,2]", b'"texto"', b"null"):
            with self.assertRaises(InvalidEvent, msg=data):
                parse_event(data)

    def test_parse_event_missing_field_raises(self):
        for field in ("event_id", "tipo", "cliente", "monto", "enviado_ns"):
            obj = json.loads(payload())
            del obj[field]
            with self.assertRaises(InvalidEvent, msg=field):
                parse_event(json.dumps(obj).encode())

    def test_parse_event_bad_uuid_raises(self):
        for bad in ("no-es-uuid", "", 123, None):
            with self.assertRaises(InvalidEvent, msg=bad):
                parse_event(payload(event_id=bad))

    def test_parse_event_prueba_id(self):
        pid = str(uuid.uuid4())
        self.assertEqual(parse_event(payload(prueba_id=pid)).prueba_id, pid)
        self.assertIsNone(parse_event(payload()).prueba_id)  # opcional
        self.assertIsNone(parse_event(payload(prueba_id=None)).prueba_id)
        for bad in ("x", 5, ""):
            with self.assertRaises(InvalidEvent, msg=bad):
                parse_event(payload(prueba_id=bad))

    def test_parse_event_custom_payload(self):
        datos = {"origen": "erp", "lineas": [1, 2.5, {"sku": "ñ-01"}], "vacío": None}
        data = payload(datos=datos, relleno="x" * 5000)
        ev = parse_event(data)
        self.assertEqual(ev.datos, datos)
        self.assertEqual(ev.relleno, "x" * 5000)
        self.assertEqual(ev.bytes, len(data))
        plain = parse_event(payload())
        self.assertEqual((plain.datos, plain.relleno), (None, None))

    def test_parse_event_rejects_payload_postgres_cannot_store(self):
        for over in ({"datos": [1]}, {"datos": "x"}, {"datos": {"a": "x\x00"}},
                     {"datos": {"a\x00": 1}}, {"datos": {"a": [{"b": float("inf")}]}},
                     {"relleno": 5}, {"relleno": "a\x00"}):
            with self.assertRaises(InvalidEvent, msg=over):
                parse_event(payload(**over))

    def test_parse_event_deep_nesting_is_invalid_not_a_crash(self):
        deep = b'{"datos":' + b"[" * 100_000 + b"]" * 100_000 + b"}"
        with self.assertRaises(InvalidEvent):
            parse_event(deep)
        # Anidamiento profundo pero legible: la validación no es recursiva.
        nested = {"a": 1}
        for _ in range(500):
            nested = {"n": nested}
        self.assertIsNotNone(parse_event(payload(datos=nested)).datos)

    def test_prueba_id_of_is_best_effort(self):
        pid = str(uuid.uuid4())
        self.assertEqual(prueba_id_of(payload(prueba_id=pid)), pid)
        for data in (b"nope", None, b"[]", payload(prueba_id="x"), payload()):
            self.assertIsNone(prueba_id_of(data), data)

    def test_parse_event_bad_types_raise(self):
        # Valores que PostgreSQL rechazaría siempre: no deben llegar a la base
        # (se reentregarían en bucle con nak).
        for over in ({"monto": "12"}, {"monto": True}, {"monto": 1e12}, {"monto": float("nan")},
                     {"enviado_ns": "1"}, {"enviado_ns": 2**63}, {"tipo": ""}, {"cliente": 5},
                     {"cliente": "a\x00b"}):
            with self.assertRaises(InvalidEvent, msg=over):
                parse_event(payload(**over))


class HandleMessageTest(unittest.TestCase):
    def test_ack_happens_after_commit(self):
        log = []
        msg = FakeMsg(log=log)
        self.assertEqual(handle(msg, FakeDb(log=log)), "acked")
        self.assertEqual(log, ["commit", "ack"])

    def test_db_error_naks_without_ack(self):
        msg, metrics = FakeMsg(), Metrics()
        result = handle(msg, FakeDb(error=DbError("caída")), metrics=metrics)
        self.assertEqual(result, "naked")
        self.assertEqual(msg.naks, [2.0])
        self.assertEqual(msg.acks, 0)
        self.assertEqual(metrics.errors, 1)
        self.assertEqual(metrics.naked, 1)

    def test_unexpected_db_exception_naks(self):
        msg, metrics = FakeMsg(), Metrics()
        self.assertEqual(handle(msg, FakeDb(error=RuntimeError("bug")), metrics=metrics), "naked")
        self.assertEqual(msg.acks, 0)
        self.assertEqual(metrics.errors, 1)

    def test_db_rejects_data_is_termed(self):
        msg, metrics = FakeMsg(), Metrics()
        db = FakeDb(error=InvalidEvent("dato"))
        self.assertEqual(handle(msg, db, metrics=metrics), "termed")
        self.assertEqual((msg.terms, msg.acks, msg.naks), (1, 0, []))
        self.assertEqual(len(db.rejected), 1)
        self.assertIn("PostgreSQL rechazó", db.rejected[0].motivo)

    def test_duplicate_is_absorbed_and_acked(self):
        msg, metrics = FakeMsg(), Metrics()
        self.assertEqual(handle(msg, FakeDb(result=False), metrics=metrics), "acked")
        self.assertEqual(msg.acks, 1)
        self.assertEqual(metrics.duplicates_absorbed, 1)
        self.assertEqual(metrics.inserted, 0)

    def test_redelivery_counted(self):
        metrics = Metrics()
        handle(FakeMsg(num_delivered=2), FakeDb(), metrics=metrics)
        handle(FakeMsg(num_delivered=1), FakeDb(), metrics=metrics)
        self.assertEqual(metrics.redelivered, 1)

    def test_invalid_message_is_termed(self):
        log = []
        msg, db, metrics = FakeMsg(data=b"nope", log=log, stream_seq=7), FakeDb(log=log), Metrics()
        self.assertEqual(handle(msg, db, metrics=metrics), "termed")
        self.assertEqual(msg.terms, 1)
        self.assertEqual(db.inserted, [])
        self.assertEqual((msg.acks, msg.naks), (0, []))
        self.assertEqual(metrics.termed, 1)
        # El rechazo queda guardado antes del term (term después del COMMIT).
        self.assertEqual(log, ["reject", "term"])
        r = db.rejected[0]
        self.assertEqual((r.stream_seq, r.origen, r.payload, r.entregas), (7, "term", b"nope", 1))
        self.assertIn("JSON", r.motivo)
        self.assertEqual(metrics.rejected, 1)

    def test_invalid_message_naks_if_rejection_cannot_be_saved(self):
        msg, metrics = FakeMsg(data=b"nope"), Metrics()
        db = FakeDb(reject_error=DbError("caída"))
        self.assertEqual(handle(msg, db, metrics=metrics), "naked")
        self.assertEqual((msg.terms, msg.naks), (0, [2.0]))
        self.assertEqual(metrics.errors, 1)

    def test_rejection_keeps_prueba_id(self):
        pid = str(uuid.uuid4())
        db = FakeDb(poison="11111111-1111-4111-8111-111111111111")
        msg = FakeMsg(data=payload(event_id=db.poison, prueba_id=pid))
        self.assertEqual(handle(msg, db), "termed")
        self.assertEqual(db.rejected[0].prueba_id, pid)

    def test_fault_sin_ack(self):
        faults, log = Faults(), []
        faults.set("sin_ack", 2)
        db = FakeDb(log=log)
        msgs = [FakeMsg(log=log) for _ in range(3)]
        results = [handle(m, db, faults=faults) for m in msgs]
        self.assertEqual(results, ["sin_ack", "sin_ack", "acked"])
        self.assertEqual([(m.acks, m.naks) for m in msgs], [(0, []), (0, []), (1, [])])
        self.assertEqual(log, ["commit", "commit", "commit", "ack"])
        self.assertEqual(faults.estado()["modo"], "ninguno")

    def test_fault_crash_runs_after_commit_before_ack(self):
        faults, log = Faults(), []
        faults.set("crash", 1)
        msg = FakeMsg(log=log)
        handle(msg, FakeDb(log=log), faults=faults, crash=lambda: log.append("crash"))
        self.assertEqual(log, ["commit", "crash"])
        self.assertEqual(msg.acks, 0)

    def test_fault_db_error_skips_commit(self):
        faults, log = Faults(), []
        faults.set("db_error", 1)
        msg = FakeMsg(log=log)
        self.assertEqual(handle(msg, FakeDb(log=log), faults=faults), "naked")
        self.assertNotIn("commit", log)
        self.assertEqual(msg.naks, [2.0])
        # La falla se consumió: el siguiente mensaje se guarda.
        self.assertEqual(handle(FakeMsg(log=log), FakeDb(log=log), faults=faults), "acked")

    def test_ack_failure_does_not_raise(self):
        class BadAck(FakeMsg):
            async def ack(self):
                raise ConnectionError("NATS caído")
        metrics = Metrics()
        self.assertEqual(handle(BadAck(), FakeDb(), metrics=metrics), "sin_ack")
        self.assertEqual(metrics.errors, 1)

    def test_latency_recorded_in_ms(self):
        metrics = Metrics()
        handle(FakeMsg(), FakeDb(), metrics=metrics)
        snap = metrics.snapshot()
        self.assertAlmostEqual(snap["p50"], 5.0)
        self.assertEqual(snap["inserted"], 1)
        self.assertEqual(snap["acked"], 1)
        self.assertEqual(metrics.last_ack_ns, NOW_NS)

    def test_percentiles_nearest_rank(self):
        metrics = Metrics()
        for ms in range(100, 0, -1):
            metrics.record_latency(float(ms))
        snap = metrics.snapshot()
        self.assertEqual((snap["p50"], snap["p95"], snap["p99"]), (50.0, 95.0, 99.0))

    def test_latency_window_bounded(self):
        metrics = Metrics()
        for i in range(5000):
            metrics.record_latency(float(i))
        self.assertEqual(metrics.snapshot()["muestras"], 1000)

    def test_recent_window_only_last_5s(self):
        metrics = Metrics()
        for i in range(10):
            metrics.record_latency(100.0, ts_ns=NOW_NS - 60 * 10**9)  # hace 1 min
        for ms in (1.0, 2.0, 3.0, 4.0):
            metrics.record_latency(ms, ts_ns=NOW_NS - 10**9)
        snap = metrics.snapshot(now_ns=NOW_NS)
        self.assertEqual(snap["muestras"], 14)
        self.assertEqual(snap["ventana_5s"], {"muestras": 4, "p50": 2.0, "p95": 4.0})
        self.assertEqual(Metrics().snapshot()["ventana_5s"]["muestras"], 0)


class BatchTest(unittest.TestCase):
    def test_pause_naks_remaining_in_batch(self):
        controls = Controls(commit_lote=False)  # COMMIT por mensaje
        log = []

        class PausingDb(FakeDb):
            async def insert_event(self, ev, seq):
                controls.paused = True  # el usuario pausa mientras se procesa el 1.º
                return await super().insert_event(ev, seq)

        msgs = [FakeMsg(log=log) for _ in range(5)]
        run(process_batch(msgs, PausingDb(log=log), Faults(), Metrics(), controls,
                          lambda: NOW_NS, lambda: None, self._nosleep))
        self.assertEqual(msgs[0].acks, 1)
        self.assertEqual(sum(m.acks for m in msgs), 1)
        self.assertEqual([m.naks for m in msgs[1:]], [[0], [0], [0], [0]])
        self.assertEqual(log.count("commit"), 1)

    def test_paused_before_batch_naks_all(self):
        controls = Controls()
        controls.paused = True
        msgs = [FakeMsg() for _ in range(3)]
        run(process_batch(msgs, FakeDb(), Faults(), Metrics(), controls,
                          lambda: NOW_NS, lambda: None, self._nosleep))
        self.assertEqual([m.naks for m in msgs], [[0], [0], [0]])
        self.assertEqual(sum(m.acks for m in msgs), 0)

    def test_rate_limit_sleeps(self):
        controls = Controls()
        controls.set_rate(10)
        sleeps = []

        async def sleep(s):
            sleeps.append(s)

        msgs = [FakeMsg() for _ in range(4)]
        run(process_batch(msgs, FakeDb(), Faults(), Metrics(), controls,
                          lambda: NOW_NS, lambda: None, sleep))
        self.assertGreaterEqual(len(sleeps), 3)
        self.assertTrue(all(abs(s - 0.1) < 1e-9 for s in sleeps), sleeps)
        self.assertEqual(sum(m.acks for m in msgs), 4)

    def test_db_down_naks_rest_of_batch(self):
        # Review Focus 2: con PostgreSQL caído no se intenta cada mensaje del lote.
        db = FakeDb(error=DbError("caída"))
        msgs = [FakeMsg() for _ in range(5)]
        metrics = Metrics()
        run(process_batch(msgs, db, Faults(), metrics, Controls(), lambda: NOW_NS, lambda: None,
                          self._nosleep, nak_delay=2.0, db_ok=lambda: False))
        self.assertEqual([m.naks for m in msgs], [[2.0]] * 5)
        self.assertEqual(sum(m.acks for m in msgs), 0)
        self.assertEqual(metrics.errors, 1)  # solo se intentó el primero
        self.assertEqual(metrics.naked, 5)

    def test_injected_db_error_keeps_batch_going(self):
        faults = Faults()
        faults.set("db_error", 1)
        msgs = [FakeMsg() for _ in range(3)]
        run(process_batch(msgs, FakeDb(), faults, Metrics(), Controls(), lambda: NOW_NS,
                          lambda: None, self._nosleep, db_ok=lambda: True))
        self.assertEqual([(m.acks, m.naks) for m in msgs], [(0, [2.0]), (1, []), (1, [])])

    def test_no_rate_no_sleep(self):
        sleeps = []

        async def sleep(s):
            sleeps.append(s)

        run(process_batch([FakeMsg(), FakeMsg()], FakeDb(), Faults(), Metrics(), Controls(),
                          lambda: NOW_NS, lambda: None, sleep))
        self.assertEqual(sleeps, [])

    @staticmethod
    async def _nosleep(_s):
        return None


def batch(msgs, db, faults=None, metrics=None, controls=None, crash=None, db_ok=lambda: True):
    run(process_batch(msgs, db, faults or Faults(), metrics or Metrics(), controls or Controls(),
                      lambda: NOW_NS, crash or (lambda: None), BatchTest._nosleep,
                      nak_delay=2.0, db_ok=db_ok))


class BatchCommitTest(unittest.TestCase):
    """Un COMMIT por lote (commit_lote=True y sin límite de velocidad)."""

    def test_one_commit_then_acks(self):
        log, metrics = [], Metrics()
        db = FakeDb(log=log)
        msgs = [FakeMsg(log=log, stream_seq=i) for i in range(1, 6)]
        batch(msgs, db, metrics=metrics)
        self.assertEqual(log, ["commit"] + ["ack"] * 5)
        self.assertEqual(db.batches, 1)
        self.assertEqual([seq for _, seq in db.inserted], [1, 2, 3, 4, 5])
        self.assertEqual((metrics.inserted, metrics.acked, metrics.batch_commits), (5, 5, 1))

    def test_duplicate_inside_batch_counts_once(self):
        data = payload()
        msgs = [FakeMsg(data=data), FakeMsg(data=data), FakeMsg()]
        metrics = Metrics()
        batch(msgs, FakeDb(), metrics=metrics)
        self.assertEqual(sum(m.acks for m in msgs), 3)
        self.assertEqual((metrics.inserted, metrics.duplicates_absorbed), (2, 1))

    def test_db_down_naks_whole_batch(self):
        msgs, metrics = [FakeMsg() for _ in range(4)], Metrics()
        batch(msgs, FakeDb(error=DbError("caída")), metrics=metrics, db_ok=lambda: False)
        self.assertEqual([m.naks for m in msgs], [[2.0]] * 4)
        self.assertEqual(sum(m.acks for m in msgs), 0)
        self.assertEqual((metrics.errors, metrics.naked, metrics.batch_commits), (1, 4, 0))

    def test_bad_value_falls_back_to_one_by_one(self):
        # PostgreSQL rechaza un dato: nada del lote quedó guardado; se reintenta
        # de a uno y solo el culpable recibe term.
        poison = str(uuid.uuid4())
        db, metrics = FakeDb(poison=poison), Metrics()
        msgs = [FakeMsg(), FakeMsg(data=payload(event_id=poison)), FakeMsg()]
        batch(msgs, db, metrics=metrics)
        self.assertEqual([(m.acks, m.terms) for m in msgs], [(1, 0), (0, 1), (1, 0)])
        self.assertEqual((metrics.batch_fallbacks, metrics.inserted, metrics.termed), (1, 2, 1))
        self.assertEqual(db.rejected[0].origen, "term")

    def test_invalid_json_is_rejected_and_rest_committed(self):
        log = []
        db = FakeDb(log=log)
        msgs = [FakeMsg(log=log), FakeMsg(data=b"{", log=log), FakeMsg(log=log)]
        batch(msgs, db)
        self.assertEqual(log, ["reject", "term", "commit", "ack", "ack"])
        self.assertEqual(len(db.inserted), 2)

    def test_injected_db_error_naks_only_that_message(self):
        faults = Faults()
        faults.set("db_error", 1)
        msgs = [FakeMsg() for _ in range(3)]
        batch(msgs, FakeDb(), faults=faults)
        self.assertEqual([(m.acks, m.naks) for m in msgs], [(0, [2.0]), (1, []), (1, [])])

    def test_crash_after_batch_commit(self):
        log, faults = [], Faults()
        faults.set("crash", 2)  # el 1.º muere... (en pruebas crash no termina)
        msgs = [FakeMsg(log=log) for _ in range(3)]
        batch(msgs, FakeDb(log=log), faults=faults, crash=lambda: log.append("crash"))
        self.assertEqual(log, ["commit", "crash", "crash", "ack"])

    def test_sin_ack_after_batch_commit(self):
        faults = Faults()
        faults.set("sin_ack", 2)
        msgs = [FakeMsg() for _ in range(3)]
        batch(msgs, FakeDb(), faults=faults)
        self.assertEqual([m.acks for m in msgs], [0, 0, 1])

    def test_pause_during_transaction_still_acks_committed(self):
        controls = Controls()

        class PausingDb(FakeDb):
            async def insert_batch(self, items):
                controls.paused = True
                return await super().insert_batch(items)

        msgs = [FakeMsg() for _ in range(3)]
        batch(msgs, PausingDb(), controls=controls)
        self.assertEqual([(m.acks, m.naks) for m in msgs], [(1, [])] * 3)

    def test_rate_limit_uses_one_commit_per_message(self):
        log = []
        controls = Controls()
        controls.set_rate(1000)
        batch([FakeMsg(log=log) for _ in range(3)], FakeDb(log=log), controls=controls)
        self.assertEqual(log, ["commit", "ack"] * 3)

    def test_commit_lote_off_uses_one_commit_per_message(self):
        log = []
        batch([FakeMsg(log=log) for _ in range(3)], FakeDb(log=log),
              controls=Controls(commit_lote=False))
        self.assertEqual(log, ["commit", "ack"] * 3)

    def test_redelivery_counted_in_batch(self):
        metrics = Metrics()
        batch([FakeMsg(num_delivered=3), FakeMsg()], FakeDb(), metrics=metrics)
        self.assertEqual(metrics.redelivered, 1)


class AdvisoryTest(unittest.TestCase):
    """Avisos de max_deliver (stream EVENTS_DLQ) -> events_rechazados."""

    @staticmethod
    def advisory(seq=42, deliveries=10):
        return json.dumps({"type": "io.nats.jetstream.advisory.v1.max_deliver", "stream": "EVENTS",
                           "consumer": "pg-writer", "stream_seq": seq,
                           "deliveries": deliveries}).encode()

    def handle(self, msg, db, get_payload=None, metrics=None):
        async def default_get(seq):
            return self.original

        return run(handle_advisory(msg, db, metrics or Metrics(), get_payload or default_get))

    def setUp(self):
        self.pid = str(uuid.uuid4())
        self.original = payload(prueba_id=self.pid)

    def test_records_original_and_acks_after_commit(self):
        log, metrics = [], Metrics()
        db = FakeDb(log=log)
        msg = FakeMsg(data=self.advisory(), log=log)
        self.assertEqual(self.handle(msg, db, metrics=metrics), "acked")
        self.assertEqual(log, ["reject", "ack"])
        r = db.rejected[0]
        self.assertEqual((r.stream_seq, r.origen, r.entregas, r.prueba_id),
                         (42, "max_deliver", 10, self.pid))
        self.assertEqual(r.payload, self.original)
        self.assertEqual(metrics.max_deliveries, 1)

    def test_missing_original_still_recorded(self):
        async def gone(seq):
            raise LookupError("no message found")

        db = FakeDb()
        self.assertEqual(self.handle(FakeMsg(data=self.advisory()), db, get_payload=gone), "acked")
        self.assertIsNone(db.rejected[0].payload)
        self.assertIsNone(db.rejected[0].prueba_id)

    def test_db_down_naks(self):
        msg = FakeMsg(data=self.advisory())
        self.assertEqual(self.handle(msg, FakeDb(reject_error=DbError("caída"))), "naked")
        self.assertEqual((msg.acks, msg.naks), (0, [2.0]))

    def test_unreadable_advisory_is_termed(self):
        for data in (b"nope", b"{}", b'{"stream_seq": "x"}', b'{"stream_seq": 0}', b"[]"):
            msg = FakeMsg(data=data)
            self.assertEqual(self.handle(msg, FakeDb()), "termed", data)
            self.assertEqual(msg.terms, 1)


class ControlsAndFaultsTest(unittest.TestCase):
    def test_controls_set_rate(self):
        c = Controls()
        c.set_rate(5)
        self.assertEqual(c.rate, 5)
        with self.assertRaises(ValueError):
            c.set_rate(-1)

    def test_controls_lote_and_fetch_size(self):
        c = Controls(lote=50)
        self.assertEqual(c.fetch_size(), 50)
        c.set_rate(20)
        self.assertEqual(c.fetch_size(), 20)  # lotes de ~1 s con límite de velocidad
        for bad in (0, 101, True, "5"):
            with self.assertRaises(ValueError, msg=bad):
                c.set_lote(bad)
        with self.assertRaises(ValueError):
            Controls(lote=0)

    def test_faults_validation(self):
        f = Faults()
        with self.assertRaises(ValueError):
            f.set("otro", 1)
        with self.assertRaises(ValueError):
            f.set("crash", -1)
        f.set("crash", 2)
        self.assertFalse(f.take("sin_ack"))
        self.assertTrue(f.take("crash"))
        self.assertEqual(f.estado(), {"modo": "crash", "restantes": 1})

    def test_apply_consumo_validation(self):
        c = Controls()
        for body in ({"velocidad": -1}, {"velocidad": "5"}, {"velocidad": True}, {"pausado": "si"},
                     {"otra": 1}, [], None):
            code, out = apply_consumo(c, body)
            self.assertEqual(code, 400, body)
            self.assertIn("error", out)
        code, out = apply_consumo(c, {"pausado": True})
        self.assertEqual((code, out["pausado"]), (200, True))
        code, out = apply_consumo(c, {"velocidad": 50, "pausado": False})
        self.assertEqual((code, out), (200, {"pausado": False, "velocidad": 50, "lote": 10,
                                             "commit_lote": True}))
        code, out = apply_consumo(c, {"lote": 100, "commit_lote": False})
        self.assertEqual((code, out["lote"], out["commit_lote"]), (200, 100, False))
        for body in ({"lote": 0}, {"lote": 101}, {"commit_lote": 1}):
            self.assertEqual(apply_consumo(c, body)[0], 400, body)
        # Una petición inválida no cambia nada a medias.
        apply_consumo(c, {"pausado": True, "velocidad": -3})
        apply_consumo(c, {"pausado": True, "commit_lote": True, "lote": 500})
        self.assertFalse(c.paused)
        self.assertEqual((c.lote, c.commit_lote, c.rate), (100, False, 50))

    def test_apply_fallas_validation(self):
        f = Faults()
        for body in ({"modo": "desconocido", "cantidad": 1}, {"modo": "crash", "cantidad": -1},
                     {"modo": "crash", "cantidad": "2"}, {"modo": "crash"}, {}, "x"):
            code, out = apply_fallas(f, body)
            self.assertEqual(code, 400, body)
            self.assertIn("error", out)
        code, out = apply_fallas(f, {"modo": "sin_ack", "cantidad": 5})
        self.assertEqual((code, out), (200, {"modo": "sin_ack", "restantes": 5}))
        code, out = apply_fallas(f, {"modo": "ninguno", "cantidad": 0})
        self.assertEqual((code, out), (200, {"modo": "ninguno", "restantes": 0}))

    def test_timed_faults(self):
        now = [100.0]
        f = Faults(clock=lambda: now[0])
        for body in ({"modo": "red_bd"}, {"modo": "red_bd", "cantidad": 5}, {"modo": "zombi", "segundos": 0},
                     {"modo": "zombi", "segundos": 601}, {"modo": "zombi", "segundos": "5"},
                     {"modo": "zombi", "segundos": 5, "otra": 1}):
            code, out = apply_fallas(f, body)
            self.assertEqual(code, 400, body)
            self.assertIn("error", out)
        code, out = apply_fallas(f, {"modo": "red_bd", "segundos": 10})
        self.assertEqual((code, out), (200, {"modo": "red_bd", "restantes": 10, "unidad": "s"}))
        self.assertTrue(f.activa("red_bd"))
        self.assertFalse(f.activa("zombi"))
        self.assertFalse(f.take("red_bd"))  # las de tiempo no se consumen por mensaje
        now[0] += 4.5
        self.assertEqual(f.estado()["restantes"], 6)
        now[0] += 6
        self.assertFalse(f.activa("red_bd"))
        self.assertEqual(f.estado(), {"modo": "ninguno", "restantes": 0})
        # Una falla nueva reemplaza a la activa; "ninguno" la quita.
        apply_fallas(f, {"modo": "zombi", "segundos": 30})
        apply_fallas(f, {"modo": "db_error", "cantidad": 2})
        self.assertFalse(f.activa("zombi"))
        apply_fallas(f, {"modo": "zombi", "segundos": 30})
        self.assertEqual(apply_fallas(f, {"modo": "ninguno", "cantidad": 0})[0], 200)
        self.assertFalse(f.activa("zombi"))


class TcpProxyTest(unittest.TestCase):
    """El proxy de la falla red_bd: reenvía, y durante el corte retiene todo."""

    def test_forwards_and_holds_during_cut(self):
        from app.netfault import TcpProxy

        async def scenario():
            async def echo(reader, writer):
                while data := await reader.read(1024):
                    writer.write(data)
                    await writer.drain()
                writer.close()

            server = await asyncio.start_server(echo, "127.0.0.1", 0)
            port = server.sockets[0].getsockname()[1]
            proxy = TcpProxy("127.0.0.1", port)
            pport = await proxy.start()
            r, w = await asyncio.open_connection("127.0.0.1", pport)
            w.write(b"hola")
            self.assertEqual(await asyncio.wait_for(r.read(4), 2), b"hola")

            proxy.set_cortado(True)
            w.write(b"retenido")
            with self.assertRaises(asyncio.TimeoutError):
                await asyncio.wait_for(r.read(8), 0.3)  # sin respuesta ni cierre
            # Conexión nueva durante el corte: se acepta, pero no llega al servidor.
            r2, w2 = await asyncio.open_connection("127.0.0.1", pport)
            w2.write(b"x")
            with self.assertRaises(asyncio.TimeoutError):
                await asyncio.wait_for(r2.read(1), 0.3)

            proxy.set_cortado(False)
            self.assertEqual(await asyncio.wait_for(r.readexactly(8), 2), b"retenido")
            self.assertEqual(await asyncio.wait_for(r2.read(1), 2), b"x")
            self.assertEqual(proxy.conexiones, 2)
            for wr in (w, w2):
                wr.close()
            await proxy.close()
            server.close()
            await server.wait_closed()

        run(scenario())


if __name__ == "__main__":
    unittest.main()
