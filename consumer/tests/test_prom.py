"""Pruebas del texto de Prometheus del consumidor (solo stdlib)."""
import re
import unittest

from app.core import Controls, Metrics
from app.prom import E2E_BUCKETS, render_prometheus


def samples(text: str, name: str) -> list[tuple[str, float]]:
    out = []
    for m in re.finditer(rf"(?m)^{re.escape(name)}(\{{[^}}]*\}})? (\S+)$", text):
        out.append((m.group(1) or "", float(m.group(2))))
    return out


class PromTest(unittest.TestCase):
    def test_histogram_buckets_cumulative(self):
        metrics = Metrics()
        for ms in (0.5, 3, 3, 40, 6000):
            metrics.record_latency(ms)
        text = render_prometheus(metrics, Controls(), True)
        buckets = samples(text, "poc_consumer_e2e_latency_seconds_bucket")
        self.assertEqual(len(buckets), len(E2E_BUCKETS) + 1)
        values = [v for _, v in buckets]
        self.assertEqual(values, sorted(values), "los buckets deben ser no decrecientes")
        self.assertEqual(buckets[-1], ('{le="+Inf"}', 5.0))
        self.assertEqual(samples(text, "poc_consumer_e2e_latency_seconds_count"), [("", 5.0)])
        self.assertEqual(dict(buckets)['{le="0.001"}'], 1.0)
        self.assertEqual(dict(buckets)['{le="0.005"}'], 3.0)
        self.assertEqual(dict(buckets)['{le="5"}'], 4.0)
        (_, total), = samples(text, "poc_consumer_e2e_latency_seconds_sum")
        self.assertAlmostEqual(total, 6.0465)

    def test_render_counters_and_gauges(self):
        metrics = Metrics()
        metrics.inserted, metrics.duplicates_absorbed, metrics.errors = 7, 2, 1
        controls = Controls()
        controls.paused = True
        controls.set_rate(20)
        text = render_prometheus(metrics, controls, False)
        self.assertIn("poc_consumer_inserted_total 7\n", text)
        self.assertIn("poc_consumer_duplicates_absorbed_total 2\n", text)
        self.assertIn("poc_consumer_errors_total 1\n", text)
        self.assertIn("poc_consumer_paused 1\n", text)
        self.assertIn("poc_consumer_rate_limit 20\n", text)
        self.assertIn("poc_consumer_pg_connected 0\n", text)
        text = render_prometheus(Metrics(), Controls(), True)
        self.assertIn("poc_consumer_paused 0\n", text)
        self.assertIn("poc_consumer_pg_connected 1\n", text)

    def test_render_has_type_lines(self):
        text = render_prometheus(Metrics(), Controls(), True)
        declared = dict(re.findall(r"(?m)^# TYPE (\S+) (counter|gauge|histogram)$", text))
        expected = ["poc_consumer_inserted_total", "poc_consumer_duplicates_absorbed_total",
                    "poc_consumer_redelivered_total", "poc_consumer_acked_total",
                    "poc_consumer_naked_total", "poc_consumer_termed_total", "poc_consumer_errors_total",
                    "poc_consumer_e2e_latency_seconds", "poc_consumer_paused",
                    "poc_consumer_rate_limit", "poc_consumer_pg_connected",
                    "poc_consumer_rejected_total", "poc_consumer_max_deliveries_total",
                    "poc_consumer_batch_commits_total", "poc_consumer_batch_fallbacks_total",
                    "poc_consumer_batch_size", "poc_consumer_batch_commit"]
        for name in expected:
            self.assertIn(name, declared)
        for line in text.splitlines():
            if line.startswith("#") or not line:
                continue
            name = re.match(r"[a-z0-9_]+", line).group(0)
            base = re.sub(r"_(bucket|sum|count)$", "", name)
            self.assertTrue(name in declared or declared.get(base) == "histogram", line)

    def test_render_batch_controls(self):
        text = render_prometheus(Metrics(), Controls(lote=50, commit_lote=False), True)
        self.assertIn("poc_consumer_batch_size 50\n", text)
        self.assertIn("poc_consumer_batch_commit 0\n", text)


if __name__ == "__main__":
    unittest.main()
