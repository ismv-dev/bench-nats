"""Pruebas estáticas del presupuesto de memoria y de la configuración (solo stdlib).

Se ejecutan sin podman: leen compose.yaml, compose.observability.yaml,
compose.escala.yaml, infra/nats.conf, infra/init.sql, el esquema que aplica el
consumidor, web/nginx.tpl, observability/prometheus.yml y el dashboard de
Grafana.
"""
import json
import re
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
BASE = ROOT / "compose.yaml"
OBS = ROOT / "compose.observability.yaml"
ESCALA = ROOT / "compose.escala.yaml"
BASE_SERVICES = ("postgres", "nats", "consumer", "producer", "web")
OBS_SERVICES = ("prometheus", "grafana", "nats-exporter", "postgres-exporter")

UNITS = {"b": 1, "k": 1024, "m": 1024**2, "g": 1024**3}


def to_bytes(value: str) -> int:
    m = re.fullmatch(r"(\d+)([bkmg]?)", value.strip().strip("\"'").lower())
    if not m:
        raise ValueError(f"mem_limit no reconocido: {value!r}")
    return int(m.group(1)) * UNITS[m.group(2) or "b"]


def services(path: Path) -> dict[str, str]:
    """Devuelve {servicio: bloque de texto} para el bloque `services:` del archivo."""
    blocks: dict[str, list[str]] = {}
    in_services = False
    current = None
    for line in path.read_text(encoding="utf-8").splitlines():
        if re.match(r"^\S", line):  # clave de primer nivel
            in_services = line.startswith("services:")
            current = None
            continue
        if not in_services:
            continue
        m = re.match(r"^  ([A-Za-z0-9_.-]+):\s*$", line)
        if m:
            current = m.group(1)
            blocks[current] = []
        elif current is not None:
            blocks[current].append(line)
    return {name: "\n".join(lines) + "\n" for name, lines in blocks.items()}


def mem_limit(block: str) -> int | None:
    m = re.search(r"^\s+mem_limit:\s*(\S+)", block, re.M)
    return to_bytes(m.group(1)) if m else None


def published_ports(block: str) -> list[str]:
    m = re.search(r"^    ports:\s*\n((?:^      - .*\n?)+)", block, re.M)
    if not m:
        return []
    return [re.sub(r"^\s*-\s*", "", line).strip().strip("\"'") for line in m.group(1).splitlines() if line.strip()]


class BaseComposeBudget(unittest.TestCase):
    def setUp(self):
        self.assertTrue(BASE.exists(), "no existe compose.yaml")
        self.svcs = services(BASE)

    def test_every_service_has_mem_limit(self):
        for name in BASE_SERVICES:
            self.assertIn(name, self.svcs, f"falta el servicio {name}")
            self.assertIsNotNone(mem_limit(self.svcs[name]), f"{name} sin mem_limit")

    def test_memswap_equals_mem_limit(self):
        for name in BASE_SERVICES:
            m = re.search(r"^\s+memswap_limit:\s*(\S+)", self.svcs[name], re.M)
            self.assertIsNotNone(m, f"{name} sin memswap_limit")
            self.assertEqual(to_bytes(m.group(1)), mem_limit(self.svcs[name]), name)

    def test_sum_of_mem_limits_under_400_mb(self):
        total = sum(mem_limit(self.svcs[n]) for n in BASE_SERVICES)
        self.assertLess(total, 400 * 10**6)
        self.assertEqual(total, 320 * 1024**2)

    def test_base_stack_unchanged_under_400_mb(self):
        # Solo compose.yaml: el overlay de observabilidad no debe colarse en el base.
        for name in OBS_SERVICES:
            self.assertNotIn(name, self.svcs)
        total = sum(mem_limit(b) or 0 for b in self.svcs.values())
        self.assertLess(total, 400 * 10**6)

    def test_ports_bound_to_localhost(self):
        found = 0
        for name, block in self.svcs.items():
            for port in published_ports(block):
                found += 1
                self.assertTrue(port.startswith("127.0.0.1:"), f"{name}: {port}")
        self.assertGreaterEqual(found, 3)

    def test_nats_persists_to_disk(self):
        conf = (ROOT / "infra" / "nats.conf").read_text(encoding="utf-8")
        self.assertIn("store_dir", conf)
        self.assertRegex(self.svcs["nats"], r"nats-data:/data")
        self.assertRegex(BASE.read_text(encoding="utf-8"), r"(?m)^volumes:\s*\n(?:.*\n)*?\s+nats-data:")

    def test_nats_runs_under_natsvisor(self):
        # La falla "reinicio de NATS" necesita el supervisor como PID 1.
        nats = self.svcs["nats"]
        self.assertRegex(nats, r"context: \./natsvisor")
        self.assertIn('command: ["/nats-server", "-c", "/etc/nats/nats.conf"]', nats)
        self.assertNotRegex(nats, r"8223:")  # API de control solo en la red interna
        cf = (ROOT / "natsvisor" / "Containerfile").read_text(encoding="utf-8")
        self.assertIn("FROM docker.io/library/nats:latest", cf)
        self.assertIn('ENTRYPOINT ["/natsvisor"]', cf)
        self.assertRegex(self.svcs["producer"], r"NATS_CONTROL_URL: http://nats:8223")

    def test_consumer_durable_settings(self):
        for env in ("ACK_WAIT_S", "MAX_DELIVER", "ESTANCADO_S"):
            self.assertRegex(self.svcs["consumer"], rf"{env}:", env)

    def test_consumer_not_restart_always(self):
        self.assertNotRegex(self.svcs["consumer"], r"restart:\s*always")


    def test_healthchecks_for_producer_and_consumer(self):
        self.assertRegex(self.svcs["producer"], r'healthcheck:\s*\n\s+test: \["CMD", "/producer", "-healthcheck"\]')
        self.assertRegex(self.svcs["consumer"], r"healthcheck:\s*\n\s+test: .*healthcheck\.py")
        self.assertRegex(self.svcs["postgres"], r"healthcheck:")

    def test_producer_caps_throughput_for_nats_memory(self):
        # NATS con 64 MiB muere por OOM desde ~8 MiB/s sostenidos (ver MEJORAS.md).
        self.assertRegex(self.svcs["producer"], r'CAUDAL_MAX_MIB: "4"')
        self.assertEqual(mem_limit(self.svcs["nats"]), 64 * 1024**2)

    def test_startup_order_waits_for_health(self):
        self.assertRegex(self.svcs["consumer"], r"postgres:\s*\n\s+condition: service_healthy")
        for dep in ("producer", "consumer"):
            self.assertRegex(self.svcs["web"], rf"{dep}:\s*\n\s+condition: service_healthy")


class ScaleOverlay(unittest.TestCase):
    """compose.escala.yaml: dos consumidores en el mismo durable, bajo 400 MB."""

    def setUp(self):
        self.assertTrue(ESCALA.exists(), "no existe compose.escala.yaml")
        self.base = services(BASE)
        self.over = services(ESCALA)

    def merged_limits(self) -> dict[str, int]:
        limits = {name: mem_limit(block) for name, block in self.base.items()}
        for name, block in self.over.items():
            limits[name] = mem_limit(block) or limits.get(name)
        return limits

    def test_two_consumers_fit_in_400_mb(self):
        limits = self.merged_limits()
        self.assertEqual((limits["consumer"], limits["consumer-2"]), (64 * 1024**2, 64 * 1024**2))
        total = sum(limits.values())
        self.assertEqual(total, 368 * 1024**2)
        self.assertLess(total, 400 * 10**6)

    def test_memswap_equals_mem_limit(self):
        for name, block in self.over.items():
            m = re.search(r"^\s+memswap_limit:\s*(\S+)", block, re.M)
            self.assertIsNotNone(m, f"{name} sin memswap_limit")
            self.assertEqual(to_bytes(m.group(1)), mem_limit(block), name)

    def test_second_consumer_same_image_and_durable_settings(self):
        c2 = self.over["consumer-2"]
        self.assertIn("image: localhost/nats-poc-consumer:latest", c2)
        for env in ("ACK_WAIT_S", "MAX_DELIVER", "NAK_DELAY_S", "BATCH", "COMMIT_LOTE", "ESTANCADO_S",
                    "PG_DSN", "NATS_URL"):
            self.assertRegex(c2, rf"{env}:", env)
        self.assertEqual(published_ports(c2), ["127.0.0.1:8092:8090"])
        self.assertRegex(c2, r"restart:\s*on-failure")


class SchemaAndProxy(unittest.TestCase):
    def test_init_sql_matches_consumer_schema(self):
        # El consumidor aplica el mismo esquema al conectar (volúmenes viejos).
        def statements(text: str) -> set[str]:
            text = re.sub(r"--[^\n]*", "", text)
            out = set()
            for stmt in text.split(";"):
                norm = " ".join(stmt.split())
                if norm and not norm.startswith("SELECT pg_advisory_xact_lock"):
                    out.add(norm)
            return out

        init_sql = (ROOT / "infra" / "init.sql").read_text(encoding="utf-8")
        db_py = (ROOT / "consumer" / "app" / "db.py").read_text(encoding="utf-8")
        schema = re.search(r'SCHEMA_SQL = """(.*?)"""', db_py, re.S).group(1)
        self.assertEqual(statements(init_sql), statements(schema))
        self.assertIn("prueba_id", init_sql)
        self.assertIn("events_rechazados", init_sql)

    def test_nginx_routes_new_endpoints_to_consumer(self):
        conf = (ROOT / "web" / "nginx.tpl").read_text(encoding="utf-8")
        self.assertRegex(conf, r"consumidor\|consumo\|metricas\|fallas\|rechazados")
        # Productor: pruebas, cola (y config del durable) y control de NATS.
        self.assertIn("location ~ ^/api/(prueba|cola|nats)(/|$)", conf)
        # Con llaves en la regex, nginx exige comillas.
        self.assertIn('location ~ "^/api/verificacion/[0-9a-fA-F-]{36}$"', conf)


class ObservabilityOverlay(unittest.TestCase):
    def setUp(self):
        self.assertTrue(OBS.exists(), "no existe compose.observability.yaml")
        self.svcs = services(OBS)

    def test_observability_overlay_has_mem_limits(self):
        for name in OBS_SERVICES:
            self.assertIn(name, self.svcs, f"falta el servicio {name}")
            self.assertIsNotNone(mem_limit(self.svcs[name]), f"{name} sin mem_limit")

    def test_observability_overlay_is_368_mib(self):
        total = sum(mem_limit(self.svcs[n]) for n in OBS_SERVICES)
        self.assertEqual(total, 368 * 1024**2)

    def test_grafana_disables_unused_plugins(self):
        # Sin esto Grafana 13 no cabe en 128 MiB (un proceso por plugin backend).
        self.assertRegex(self.svcs["grafana"], r"GF_PLUGINS_DISABLE_PLUGINS:\s*\S*cloudwatch")
        self.assertNotRegex(self.svcs["grafana"], r"GF_PLUGINS_DISABLE_PLUGINS:.*\bprometheus\b")

    def test_observability_ports_bound_to_localhost(self):
        for name, block in self.svcs.items():
            for port in published_ports(block):
                self.assertTrue(port.startswith("127.0.0.1:"), f"{name}: {port}")

    def test_dashboard_json_valid(self):
        path = ROOT / "observability" / "grafana" / "dashboards" / "poc-nats.json"
        dash = json.loads(path.read_text(encoding="utf-8"))
        panels = [p for p in dash["panels"] if p.get("type") != "row"]
        self.assertGreaterEqual(len(panels), 8)
        prefixes = ("poc_", "rate(poc_", "sum(poc_", "histogram_quantile(",
                    "nats_", "gnatsd_", "jetstream_", "pg_")
        for panel in panels:
            exprs = [t.get("expr", "") for t in panel.get("targets", [])]
            self.assertTrue(any(e.startswith(prefixes) for e in exprs),
                            f"panel {panel.get('title')!r} sin expr válida: {exprs}")

    def test_prometheus_scrapes_four_targets(self):
        text = (ROOT / "observability" / "prometheus.yml").read_text(encoding="utf-8")
        for target in ("producer:8091", "consumer:8090", "nats-exporter:7777", "postgres-exporter:9187"):
            self.assertRegex(text, re.escape(target))
        self.assertRegex(text, r"scrape_interval:\s*5s")


if __name__ == "__main__":
    unittest.main()
