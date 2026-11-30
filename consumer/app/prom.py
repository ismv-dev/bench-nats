"""Métricas del consumidor en formato de texto de Prometheus 0.0.4 (a mano)."""
from __future__ import annotations

from .core import E2E_BUCKETS, Controls, Metrics

__all__ = ["E2E_BUCKETS", "render_prometheus"]

_COUNTERS = (
    ("inserted", "poc_consumer_inserted_total", "Filas insertadas en PostgreSQL."),
    ("duplicates_absorbed", "poc_consumer_duplicates_absorbed_total",
     "Mensajes cuyo event_id ya existía (ON CONFLICT DO NOTHING)."),
    ("redelivered", "poc_consumer_redelivered_total", "Mensajes recibidos con num_delivered > 1."),
    ("acked", "poc_consumer_acked_total", "Mensajes confirmados (ack) tras el COMMIT."),
    ("naked", "poc_consumer_naked_total", "Mensajes devueltos a la cola (nak)."),
    ("termed", "poc_consumer_termed_total", "Mensajes descartados para siempre (term)."),
    ("errors", "poc_consumer_errors_total", "Errores de base de datos o de NATS."),
    ("rejected", "poc_consumer_rejected_total",
     "Mensajes inválidos registrados en events_rechazados antes del term."),
    ("max_deliveries", "poc_consumer_max_deliveries_total",
     "Mensajes que agotaron max_deliver, registrados desde EVENTS_DLQ."),
    ("batch_commits", "poc_consumer_batch_commits_total", "Transacciones de lote confirmadas (COMMIT)."),
    ("batch_fallbacks", "poc_consumer_batch_fallbacks_total",
     "Lotes reintentados de a un mensaje porque PostgreSQL rechazó un dato."),
)


def _num(v: float) -> str:
    if isinstance(v, bool):
        return "1" if v else "0"
    if isinstance(v, int) or float(v).is_integer():
        return str(int(v))
    return repr(float(v))


def render_prometheus(metrics: Metrics, controls: Controls, pg_connected: bool,
                      latido_hace_s: float | None = None) -> str:
    lines: list[str] = []

    def metric(name: str, typ: str, help_: str) -> None:
        lines.append(f"# HELP {name} {help_}")
        lines.append(f"# TYPE {name} {typ}")

    for attr, name, help_ in _COUNTERS:
        metric(name, "counter", help_)
        lines.append(f"{name} {_num(getattr(metrics, attr))}")

    h = "poc_consumer_e2e_latency_seconds"
    metric(h, "histogram", "Latencia desde que el productor envía hasta el COMMIT en PostgreSQL.")
    for bound, count in zip(E2E_BUCKETS, metrics.hist_buckets):
        lines.append(f'{h}_bucket{{le="{_num(bound)}"}} {count}')
    lines.append(f'{h}_bucket{{le="+Inf"}} {metrics.hist_count}')
    lines.append(f"{h}_sum {_num(metrics.hist_sum)}")
    lines.append(f"{h}_count {metrics.hist_count}")

    metric("poc_consumer_paused", "gauge", "1 si el consumo está pausado.")
    lines.append(f"poc_consumer_paused {_num(bool(controls.paused))}")
    metric("poc_consumer_rate_limit", "gauge", "Límite de velocidad en msg/s (0 = sin límite).")
    lines.append(f"poc_consumer_rate_limit {controls.rate}")
    metric("poc_consumer_batch_size", "gauge", "Mensajes pedidos por fetch.")
    lines.append(f"poc_consumer_batch_size {controls.lote}")
    metric("poc_consumer_batch_commit", "gauge", "1 si se hace un COMMIT por lote, 0 si uno por mensaje.")
    lines.append(f"poc_consumer_batch_commit {_num(bool(controls.commit_lote))}")
    metric("poc_consumer_pg_connected", "gauge", "1 si hay conexión abierta con PostgreSQL.")
    lines.append(f"poc_consumer_pg_connected {_num(bool(pg_connected))}")
    if latido_hace_s is not None:
        metric("poc_consumer_loop_heartbeat_age_seconds", "gauge",
               "Segundos desde la última vuelta del bucle de consumo (crece si se cuelga).")
        lines.append(f"poc_consumer_loop_heartbeat_age_seconds {_num(round(latido_hace_s, 3))}")
    return "\n".join(lines) + "\n"
