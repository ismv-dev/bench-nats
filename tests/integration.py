"""Pruebas de integración contra el stack levantado con podman-compose.

Uso:  python3 tests/integration.py -v
Solo stdlib. Si http://127.0.0.1:8080 no responde, todas se saltan (SkipTest).
Usan `podman` para detener, pausar y medir contenedores.
"""
import json
import re
import subprocess
import time
import unittest
import urllib.error
import urllib.request

WEB = "http://127.0.0.1:8080"
PRODUCER = "http://127.0.0.1:8091"
CONSUMER = "http://127.0.0.1:8090"
CONSUMER_2 = "http://127.0.0.1:8092"   # solo con compose.escala.yaml
PROMETHEUS = "http://127.0.0.1:9090"
ACK_WAIT_S = 10
MAX_DELIVER = 10
BASE_BUDGET = 400_000_000          # compose.yaml (o con compose.escala.yaml)
FULL_BUDGET = 587_000_000          # compose.yaml + compose.observability.yaml (560 MiB)
BASE_SERVICES = {"postgres", "nats", "producer", "consumer", "consumer-2", "web"}


# ---------------------------------------------------------------- HTTP

def http(method, url, body=None, timeout=5):
    data = None if body is None else json.dumps(body).encode()
    req = urllib.request.Request(url, data=data, method=method,
                                 headers={"Content-Type": "application/json"} if data else {})
    try:
        with urllib.request.urlopen(req, timeout=timeout) as res:
            raw = res.read()
            status = res.status
    except urllib.error.HTTPError as e:
        raw, status = e.read(), e.code
        e.close()
    text = raw.decode("utf-8", "replace")
    try:
        return status, json.loads(text) if text else None
    except ValueError:
        return status, text


def up(url, path="/", timeout=2):
    try:
        status, _ = http("GET", url + path, timeout=timeout)
        return status == 200
    except OSError:
        return False


def wait_for(cond, timeout, step=0.5, what="condición"):
    deadline = time.monotonic() + timeout
    last = None
    while time.monotonic() < deadline:
        try:
            last = cond()
            if last:
                return last
        except OSError:
            pass
        time.sleep(step)
    raise AssertionError(f"tiempo agotado ({timeout}s) esperando {what}; último valor: {last!r}")


# ---------------------------------------------------------------- helpers de la API

def lanzar(**params):
    body = {"eventos": 100, "tasa": 0, "duplicar_cada": 0, "duplicar_sin_msgid": False}
    body.update(params)
    status, data = http("POST", WEB + "/api/prueba", body)
    assert status == 201, (status, data)
    return data["id"]


def esperar_fin(test_id, timeout=120):
    def done():
        status, s = http("GET", f"{WEB}/api/prueba/{test_id}")
        return s if status == 200 and s["estado"] != "corriendo" else None
    return wait_for(done, timeout, what=f"fin de la prueba {test_id}")


def cola():
    status, q = http("GET", WEB + "/api/cola")
    assert status == 200, (status, q)
    return q


def esperar_cola_vacia(timeout=60):
    """Espera dos lecturas seguidas con 0 pendientes y 0 sin ack."""
    zeros = 0
    deadline = time.monotonic() + timeout
    q = None
    while time.monotonic() < deadline:
        try:
            q = cola()
            zeros = zeros + 1 if q["num_pending"] == 0 and q["num_ack_pending"] == 0 else 0
            if zeros >= 2:
                return q
        except (OSError, AssertionError):
            zeros = 0
        time.sleep(0.5)
    raise AssertionError(f"la cola no se vació en {timeout}s: {q}")


def filas():
    status, c = http("GET", WEB + "/api/consumidor", timeout=8)
    assert status == 200 and c["total_filas"] is not None, (status, c)
    return c["total_filas"]


def metricas():
    status, m = http("GET", WEB + "/api/metricas")
    assert status == 200, (status, m)
    return m


def consumidor_listo(timeout=90):
    wait_for(lambda: http("GET", WEB + "/api/consumidor", timeout=3)[0] == 200, timeout,
             what="el consumidor")


def reset_consumidor(base=WEB):
    body = {"pausado": False, "velocidad": 0, "lote": 10, "commit_lote": True}
    assert http("POST", base + "/api/consumo", body)[0] == 200
    assert http("POST", base + "/api/fallas", {"modo": "ninguno", "cantidad": 0})[0] == 200


def durable(**cambios):
    status, s = http("POST", WEB + "/api/cola/config", cambios)
    assert status == 200, (status, s)
    return s


def reset_durable():
    durable(ack_wait_s=ACK_WAIT_S, max_deliver=MAX_DELIVER)


def verificacion(test_id):
    status, v = http("GET", f"{WEB}/api/verificacion/{test_id}", timeout=30)
    assert status == 200, (status, v)
    return v


def rechazados():
    status, r = http("GET", WEB + "/api/rechazados")
    assert status == 200, (status, r)
    return r["total"]


def prom_value(text, name):
    m = re.search(rf"(?m)^{re.escape(name)} (\S+)$", text)
    assert m, f"no aparece {name}"
    return float(m.group(1))


# ---------------------------------------------------------------- podman

def podman(*args, check=True, timeout=60):
    return subprocess.run(["podman", *args], check=check, capture_output=True, text=True,
                          timeout=timeout).stdout.strip()


def container(service):
    names = podman("ps", "-a", "--filter", f"label=io.podman.compose.service={service}",
                   "--format", "{{.Names}}").splitlines()
    assert names, f"no hay contenedor para el servicio {service}"
    return names[0]


def escala_activa():
    return "consumer-2" in services_running()


def services_running():
    out = podman("ps", "--format", '{{.Names}}\t{{index .Labels "io.podman.compose.service"}}')
    return dict(reversed(line.split("\t")) for line in out.splitlines() if "\t" in line)


_UNITS = {"": 1, "b": 1, "kb": 10**3, "mb": 10**6, "gb": 10**9,
          "kib": 2**10, "mib": 2**20, "gib": 2**30, "k": 10**3, "m": 10**6, "g": 10**9}


def parse_size(text):
    m = re.fullmatch(r"\s*([\d.]+)\s*([a-zA-Z]*)\s*", text)
    assert m, f"tamaño no reconocido: {text!r}"
    return float(m.group(1)) * _UNITS[m.group(2).lower()]


def memory_by_service():
    by_name = services_running()
    out = podman("stats", "--no-stream", "--format", "json", *by_name.values(), timeout=90)
    usage = {}
    for row in json.loads(out):
        name = row.get("name") or row.get("Name")
        raw = row.get("mem_usage") or row.get("MemUsage")
        service = next(s for s, n in by_name.items() if n == name)
        usage[service] = parse_size(raw.split("/")[0])
    return usage


# ---------------------------------------------------------------- pruebas

def setUpModule():
    if not up(WEB):
        raise unittest.SkipTest(f"{WEB} no responde: levanta el stack con `podman-compose up -d --build`")


def tearDownModule():
    if up(CONSUMER_2, "/healthz"):
        reset_consumidor(CONSUMER_2)  # no dejar consumer-2 pausado


class Integration(unittest.TestCase):
    def setUp(self):
        consumidor_listo()
        for svc in ("postgres",):
            if podman("inspect", "--format", "{{.State.Status}}", container(svc)) == "paused":
                podman("unpause", container(svc))
        http("POST", WEB + "/api/prueba/detener", timeout=15)
        wait_for(lambda: http("GET", WEB + "/api/cola", timeout=3)[0] == 200, 60, what="NATS")
        reset_consumidor()
        reset_durable()
        if escala_activa():
            # Las pruebas leen los contadores de un consumidor: consumer-2 queda
            # pausado salvo en test_two_consumers_share_load.
            wait_for(lambda: up(CONSUMER_2, "/healthz"), 90, what="consumer-2")
            reset_consumidor(CONSUMER_2)
            assert http("POST", CONSUMER_2 + "/api/consumo", {"pausado": True})[0] == 200
        esperar_cola_vacia(90)

    def test_nats_deduplicates_by_msg_id(self):
        antes = filas()
        s = esperar_fin(lanzar(eventos=100, duplicar_cada=5))
        self.assertEqual(s["publicados"], 100)
        self.assertEqual(s["duplicados_enviados"], 20)
        self.assertEqual(s["duplicados_descartados"], 20)
        esperar_cola_vacia()
        self.assertEqual(filas() - antes, 100)

    def test_postgres_absorbs_duplicates_when_nats_does_not(self):
        antes, m0 = filas(), metricas()
        s = esperar_fin(lanzar(eventos=100, duplicar_cada=5, duplicar_sin_msgid=True))
        self.assertEqual((s["duplicados_enviados"], s["duplicados_descartados"]), (20, 0))
        esperar_cola_vacia()
        self.assertEqual(filas() - antes, 100)
        wait_for(lambda: metricas()["duplicates_absorbed"] - m0["duplicates_absorbed"] >= 20, 10,
                 what="20 duplicados absorbidos")
        self.assertEqual(metricas()["duplicates_absorbed"] - m0["duplicates_absorbed"], 20)

    def test_consumer_down_queue_grows_then_drains(self):
        antes = filas()
        podman("stop", "-t", "10", container("consumer"))
        try:
            s = esperar_fin(lanzar(eventos=200))
            self.assertEqual(s["publicados"], 200)
            q = wait_for(lambda: (lambda q: q if q["num_pending"] >= 200 else None)(cola()), 10,
                         what="200 pendientes")
            self.assertGreaterEqual(q["num_pending"], 200)
        finally:
            podman("start", container("consumer"))
        t0 = time.monotonic()
        consumidor_listo()
        esperar_cola_vacia(120)
        print(f"\n  cola vaciada {time.monotonic() - t0:.1f}s después de `podman start`")
        self.assertEqual(filas() - antes, 200)

    def test_fault_between_commit_and_ack(self):
        antes, m0 = filas(), metricas()
        self.assertEqual(http("POST", WEB + "/api/fallas", {"modo": "sin_ack", "cantidad": 5})[0], 200)
        esperar_fin(lanzar(eventos=50))
        esperar_cola_vacia(ACK_WAIT_S * 6)
        m1 = metricas()
        self.assertEqual(filas() - antes, 50)
        self.assertGreaterEqual(m1["redelivered"] - m0["redelivered"], 5)
        self.assertGreaterEqual(m1["duplicates_absorbed"] - m0["duplicates_absorbed"], 5)

    def test_crash_after_commit_recovers(self):
        antes = filas()
        name = container("consumer")
        restarts0 = int(podman("inspect", "--format", "{{.RestartCount}}", name) or 0)
        self.assertEqual(http("POST", WEB + "/api/fallas", {"modo": "crash", "cantidad": 1})[0], 200)
        esperar_fin(lanzar(eventos=30))
        wait_for(lambda: int(podman("inspect", "--format", "{{.RestartCount}}", name) or 0) > restarts0,
                 60, what="el reinicio del consumidor")
        consumidor_listo()
        esperar_cola_vacia(120)
        self.assertEqual(filas() - antes, 30)

    def test_pg_paused_naks_and_recovers(self):
        antes, m0 = filas(), metricas()
        test_id = lanzar(eventos=300, tasa=20)  # ~15 s de tráfico
        time.sleep(2)
        pg = container("postgres")
        podman("pause", pg)
        try:
            time.sleep(15)
        finally:
            podman("unpause", pg)
        s = esperar_fin(test_id)
        esperar_cola_vacia(180)
        m1 = metricas()
        self.assertEqual(filas() - antes, s["publicados"], "se perdieron mensajes")
        self.assertGreater(m1["errors"] - m0["errors"], 0)

    def test_memory_under_400_mb(self):
        usage = memory_by_service()
        base = sum(v for k, v in usage.items() if k in BASE_SERVICES)
        detail = ", ".join(f"{k}={v / 1e6:.1f}MB" for k, v in sorted(usage.items()))
        print(f"\n  memoria: {detail}; base={base / 1e6:.1f}MB")
        self.assertLess(base, BASE_BUDGET)
        if set(usage) - BASE_SERVICES:
            total = sum(usage.values())
            print(f"  con observabilidad: {total / 1e6:.1f}MB (presupuesto {FULL_BUDGET / 1e6:.0f}MB)")
            self.assertLess(total, FULL_BUDGET)
            for svc in set(usage) - BASE_SERVICES:
                oom = podman("inspect", "--format", "{{.State.OOMKilled}} {{.RestartCount}}", container(svc))
                self.assertEqual(oom, "false 0", f"{svc} murió por memoria o se reinició")

    def test_memory_limits_applied(self):
        expected = {"postgres": 128, "nats": 64, "consumer": 80, "producer": 32, "web": 16}
        if escala_activa():
            expected.update(consumer=64, **{"consumer-2": 64})
        for svc, mib in expected.items():
            got = int(podman("inspect", "--format", "{{.HostConfig.Memory}}", container(svc)))
            self.assertEqual(got, mib * 2**20, svc)

    def test_metrics_endpoints_expose_counters(self):
        def read():
            _, p = http("GET", PRODUCER + "/metrics")
            _, c = http("GET", CONSUMER + "/metrics")
            return prom_value(p, "poc_producer_published_total"), prom_value(c, "poc_consumer_inserted_total")
        p0, c0 = read()
        esperar_fin(lanzar(eventos=20))
        esperar_cola_vacia()
        p1, c1 = wait_for(lambda: (lambda v: v if v[1] - c0 >= 20 else None)(read()), 10,
                          what="contadores de /metrics")
        self.assertEqual(p1 - p0, 20)
        self.assertEqual(c1 - c0, 20)

    def test_api_rejects_bad_input_and_busy(self):
        status, body = http("POST", WEB + "/api/prueba", {"eventos": 0})
        self.assertEqual(status, 400)
        self.assertIn("eventos", body["error"])
        self.assertEqual(http("POST", WEB + "/api/prueba", {"eventos": 10, "tasa": 10_001})[0], 400)
        self.assertEqual(http("POST", WEB + "/api/consumo", {"velocidad": -1})[0], 400)
        self.assertEqual(http("POST", WEB + "/api/fallas", {"modo": "x", "cantidad": 1})[0], 400)
        self.assertEqual(http("POST", WEB + "/api/consumo", {"lote": 0})[0], 400)
        self.assertEqual(http("POST", WEB + "/api/consumo", {"commit_lote": "si"})[0], 400)
        self.assertEqual(http("GET", WEB + "/api/verificacion/" + "0" * 36)[0], 400)
        self.assertEqual(http("GET", WEB + "/api/verificacion/no-es-uuid")[0], 404)  # nginx
        lanzar(eventos=1000, tasa=100)
        try:
            self.assertEqual(http("POST", WEB + "/api/prueba", {"eventos": 10})[0], 409)
        finally:
            self.assertEqual(http("POST", WEB + "/api/prueba/detener", timeout=15)[0], 204)

    def test_poison_message_is_termed(self):
        # Review Focus 1: mensajes inválidos publicados por fuera del productor
        # (con nats-py desde el contenedor del consumidor). Deben recibir term,
        # sin insertar ni reentregarse en bucle.
        antes, m0, r0 = filas(), metricas(), rechazados()
        script = (
            "import asyncio, nats\n"
            "async def main():\n"
            "    nc = await nats.connect('nats://nats:4222')\n"
            "    js = nc.jetstream()\n"
            "    await js.publish('poc.events.order.paid', b'no-es-json')\n"
            "    await js.publish('poc.events.order.paid', b'{\"event_id\": \"x\"}')\n"
            "    await nc.close()\n"
            "asyncio.run(main())\n"
        )
        podman("exec", container("consumer"), "python", "-c", script)
        wait_for(lambda: metricas()["termed"] - m0["termed"] >= 2, 20, what="term de los 2 mensajes")
        esperar_cola_vacia()
        time.sleep(ACK_WAIT_S + 2)  # si no hubiera term, volverían a entregarse
        m1 = metricas()
        self.assertEqual(m1["termed"] - m0["termed"], 2)
        self.assertEqual(m1["redelivered"] - m0["redelivered"], 0)
        self.assertEqual(filas(), antes)
        # Los dos quedaron registrados (con el payload) antes del term.
        self.assertEqual(rechazados()["term"] - r0["term"], 2)
        _, r = http("GET", WEB + "/api/rechazados")
        payloads = {x["payload"] for x in r["ultimos"] if x["origen"] == "term"}
        self.assertIn("no-es-json", payloads)

    def test_verification_counts_every_published_event(self):
        # Mejora 1.1: cada evento lleva prueba_id; la verificación cuenta sus filas.
        s = esperar_fin(lanzar(eventos=300, duplicar_cada=7, duplicar_sin_msgid=True))
        esperar_cola_vacia()
        v = verificacion(s["id"])
        self.assertEqual(v["en_pg"], s["publicados"])
        self.assertEqual(v["rechazados"], {"term": 0, "max_deliver": 0})
        self.assertIsNotNone(v["lat_e2e_ms"])
        self.assertGreaterEqual(v["lat_e2e_ms"]["p99"], v["lat_e2e_ms"]["p50"])
        # Solo conteos (lo que pide la página mientras la prueba está en tránsito).
        status, solo = http("GET", f"{WEB}/api/verificacion/{s['id']}?latencia=0")
        self.assertEqual(status, 200)
        self.assertEqual((solo["en_pg"], solo["lat_e2e_ms"]), (s["publicados"], None))

    def test_custom_payload_reaches_postgres(self):
        # Carga personalizada: datos propios (jsonb) y tamaño exacto con relleno.
        datos = {"origen": "integración", "n": 7, "lineas": [{"sku": "A-1", "cant": 2.5}]}
        s = esperar_fin(lanzar(eventos=200, tamano_bytes=8192, datos=datos))
        self.assertEqual((s["publicados"], s["tamano_medio"], s["bytes_publicados"]), (200, 8192, 200 * 8192))
        esperar_cola_vacia()
        v = verificacion(s["id"])
        self.assertEqual((v["en_pg"], v["bytes"]), (200, 200 * 8192))
        row = podman("exec", container("postgres"), "psql", "-U", "poc", "-d", "poc", "-Atc",
                     f"SELECT datos->>'origen', datos->'lineas'->0->>'cant', bytes, length(relleno) > 7000 "
                     f"FROM events WHERE prueba_id = '{s['id']}' LIMIT 1")
        self.assertEqual(row, "integración|2.5|8192|t")
        for bad in ({"datos": [1]}, {"tamano_bytes": 16385}, {"datos": {"a": "x\u0000"}}):
            status, body = http("POST", WEB + "/api/prueba", {"eventos": 1, **bad})
            self.assertEqual(status, 400, (bad, body))

    def test_max_deliver_goes_to_rejected(self):
        # Mejora 1.2: db_error en todas las entregas de 3 mensajes -> agotan
        # max_deliver, JetStream avisa (stream EVENTS_DLQ) y el consumidor los
        # registra en events_rechazados con su prueba_id.
        r0 = rechazados()
        cantidad = 3 * cola()["max_deliver"]
        self.assertEqual(http("POST", WEB + "/api/fallas", {"modo": "db_error", "cantidad": cantidad})[0], 200)
        s = esperar_fin(lanzar(eventos=3))
        v = wait_for(lambda: (lambda v: v if v["rechazados"]["max_deliver"] >= 3 else None)(verificacion(s["id"])),
                     90, step=1, what="3 mensajes agotados")
        self.assertEqual(v["en_pg"], 0)
        self.assertEqual(rechazados()["max_deliver"] - r0["max_deliver"], 3)
        self.assertEqual(metricas()["fallas"]["modo"], "ninguno")
        esperar_cola_vacia()

    def test_durable_config_roundtrip(self):
        # ack_wait y max_deliver se cambian en JetStream y se leen en /api/cola.
        self.assertEqual(durable(ack_wait_s=15, max_deliver=25), {"ack_wait_s": 15, "max_deliver": 25})
        q = cola()
        self.assertEqual((q["ack_wait_s"], q["max_deliver"]), (15, 25))
        self.assertEqual(durable(max_deliver=-1)["max_deliver"], -1)
        for bad in ({"ack_wait_s": 0}, {"max_deliver": 0}, {}, {"otra": 1}):
            self.assertEqual(http("POST", WEB + "/api/cola/config", bad)[0], 400, bad)
        reset_durable()
        self.assertEqual(cola()["max_deliver"], MAX_DELIVER)

    def test_db_error_with_high_max_deliver_is_saved(self):
        # Con max_deliver alto, una falla de escritura larga ya no manda a Rechazados.
        r0 = rechazados()
        durable(max_deliver=50)
        self.assertEqual(http("POST", WEB + "/api/fallas", {"modo": "db_error", "cantidad": 3 * MAX_DELIVER})[0], 200)
        s = esperar_fin(lanzar(eventos=3))
        wait_for(lambda: verificacion(s["id"])["en_pg"] == 3, 120, step=1, what="los 3 guardados")
        self.assertEqual(rechazados()["max_deliver"], r0["max_deliver"])
        esperar_cola_vacia()

    def test_network_cut_to_pg_is_lossless(self):
        m0 = metricas()
        test_id = lanzar(eventos=200, tasa=20)  # ~10 s de tráfico
        time.sleep(2)
        status, f = http("POST", WEB + "/api/fallas", {"modo": "red_bd", "segundos": 12})
        self.assertEqual((status, f["modo"], f.get("unidad")), (200, "red_bd", "s"))
        wait_for(lambda: metricas()["red_bd_cortada"], 5, what="la red cortada")
        # La verificación va directa a PostgreSQL: funciona durante el corte.
        self.assertEqual(http("GET", f"{WEB}/api/verificacion/{test_id}?latencia=0", timeout=10)[0], 200)
        s = esperar_fin(test_id)
        wait_for(lambda: not metricas()["red_bd_cortada"], 20, what="la red restablecida")
        esperar_cola_vacia(120)
        self.assertEqual(verificacion(s["id"])["en_pg"], s["publicados"])
        self.assertGreater(metricas()["errors"] - m0["errors"], 0)

    def test_zombie_loop_detected_and_recovers(self):
        self.assertEqual(http("POST", WEB + "/api/fallas", {"modo": "zombi", "segundos": 30})[0], 200)
        test_id = lanzar(eventos=60, tasa=20)
        # La API sigue respondiendo, pero el bucle no da vueltas: /healthz -> 503.
        wait_for(lambda: http("GET", CONSUMER + "/healthz")[0] == 503, 30, step=1, what="/healthz 503")
        m = metricas()
        self.assertFalse(m["bucle"]["ok"])
        self.assertGreater(cola()["num_pending"] + cola()["num_ack_pending"], 0)
        s = esperar_fin(test_id)
        wait_for(lambda: http("GET", CONSUMER + "/healthz")[0] == 200, 30, step=1, what="/healthz 200")
        esperar_cola_vacia(120)
        self.assertEqual(verificacion(s["id"])["en_pg"], 60)

    def test_nats_restart_kill_recovers(self):
        status, n0 = http("GET", WEB + "/api/nats")
        if status == 501:
            self.skipTest("el productor no tiene NATS_CONTROL_URL")
        self.assertEqual(status, 200, n0)
        test_id = lanzar(eventos=300, tasa=30)  # ~10 s
        time.sleep(2)
        status, body = http("POST", WEB + "/api/nats/reiniciar", {"modo": "kill", "caida_s": 3})
        self.assertEqual(status, 202, body)
        self.assertEqual(http("POST", WEB + "/api/nats/reiniciar", {"modo": "kill", "caida_s": 3})[0], 409)
        wait_for(lambda: (lambda r: r[0] == 200 and r[1]["arranques"] > n0["arranques"] and not r[1]["reiniciando"])(
            http("GET", WEB + "/api/nats")), 60, step=1, what="NATS de vuelta")
        s = esperar_fin(test_id)
        wait_for(lambda: http("GET", WEB + "/api/cola", timeout=3)[0] == 200, 60, what="la cola legible")
        esperar_cola_vacia(180)
        v = verificacion(s["id"])
        print(f"\n  reinicio de NATS: publicados={s['publicados']} fallidos={s['fallidos']} en_pg={v['en_pg']}")
        # Nada confirmado se pierde; los PubAck fallidos pueden haber llegado igual.
        self.assertGreaterEqual(v["en_pg"], s["publicados"])
        self.assertLessEqual(v["en_pg"], s["publicados"] + s["fallidos"])

    def test_lost_puback_is_deduplicated(self):
        s = esperar_fin(lanzar(eventos=100, sin_puback_cada=10))
        self.assertEqual((s["publicados"], s["sin_puback"], s["reenvios_descartados"]), (100, 10, 10))
        esperar_cola_vacia()
        self.assertEqual(verificacion(s["id"])["en_pg"], 100)

    def test_periodic_bursts(self):
        t0 = time.monotonic()
        s = esperar_fin(lanzar(eventos=30, rafaga_eventos=10, rafaga_cada_s=1))
        self.assertGreaterEqual(time.monotonic() - t0, 1.8)
        self.assertEqual((s["publicados"], s["rafagas"]), (30, 3))
        esperar_cola_vacia()
        self.assertEqual(verificacion(s["id"])["en_pg"], 30)

    def test_commit_modes_are_lossless(self):
        # Mejora 2.1: COMMIT por mensaje y por lote (con lote grande) dan el mismo resultado.
        for body in ({"commit_lote": False, "lote": 10}, {"commit_lote": True, "lote": 100}):
            with self.subTest(**body):
                m0 = metricas()
                self.assertEqual(http("POST", WEB + "/api/consumo", body)[0], 200)
                s = esperar_fin(lanzar(eventos=500, duplicar_cada=10, duplicar_sin_msgid=True))
                esperar_cola_vacia()
                self.assertEqual(verificacion(s["id"])["en_pg"], 500)
                m1 = metricas()
                self.assertEqual(m1["duplicates_absorbed"] - m0["duplicates_absorbed"], 50)
                commits = m1["batch_commits"] - m0["batch_commits"]
                if body["commit_lote"]:
                    self.assertGreater(commits, 0)
                    self.assertLess(commits, 550)  # menos COMMITs que mensajes
                else:
                    self.assertEqual(commits, 0)

    def test_healthchecks_report_healthy(self):
        for svc in ("postgres", "producer", "consumer"):
            status = wait_for(lambda: (lambda st: st if st == "healthy" else None)(
                podman("inspect", "--format", "{{.State.Health.Status}}", container(svc))), 90,
                step=2, what=f"{svc} healthy")
            self.assertEqual(status, "healthy", svc)

    def test_two_consumers_share_load(self):
        if not escala_activa():
            self.skipTest("consumer-2 no está corriendo (overlay compose.escala.yaml apagado)")
        self.assertEqual(http("POST", CONSUMER_2 + "/api/consumo", {"pausado": False})[0], 200)
        _, a0 = http("GET", CONSUMER + "/api/metricas")
        _, b0 = http("GET", CONSUMER_2 + "/api/metricas")
        s = esperar_fin(lanzar(eventos=3000, tasa=1000))
        esperar_cola_vacia()
        _, a1 = http("GET", CONSUMER + "/api/metricas")
        _, b1 = http("GET", CONSUMER_2 + "/api/metricas")
        da, db = a1["inserted"] - a0["inserted"], b1["inserted"] - b0["inserted"]
        print(f"\n  reparto: consumer={da}, consumer-2={db}")
        self.assertEqual(da + db, 3000)
        self.assertGreater(da, 0)
        self.assertGreater(db, 0)
        self.assertEqual(verificacion(s["id"])["en_pg"], 3000)

    def test_prometheus_targets_up(self):
        if not up(PROMETHEUS, "/-/ready"):
            self.skipTest("Prometheus no responde (overlay de observabilidad apagado)")

        def all_up():
            _, data = http("GET", PROMETHEUS + "/api/v1/targets")
            targets = data["data"]["activeTargets"]
            health = {t["labels"]["job"]: t["health"] for t in targets}
            return health if len(health) == 4 and set(health.values()) == {"up"} else None
        health = wait_for(all_up, 30, step=2, what="los 4 objetivos de Prometheus en up")
        self.assertEqual(set(health), {"producer", "consumer", "nats", "postgres"})


if __name__ == "__main__":
    unittest.main()
