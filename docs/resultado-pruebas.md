# Resultados de pruebas — PoC NATS JetStream

Resumen de las pruebas ejecutadas sobre el stack de la PoC (`Go producer -> NATS JetStream -> Python consumer -> PostgreSQL 17`) según el plan definido en [pruebas.md](pruebas.md), con sus parámetros, métricas obtenidas e interpretación técnica.

## Entorno de ejecución

- **Stack base (`1 024 MiB`):** `postgres` `384 MiB` (`shared_buffers=96MB`, `work_mem=4MB`, `max_connections=30`), `nats` `256 MiB` (`GOMEMLIMIT=200MiB`, JetStream en disco `EVENTS` de `256 MiB`), `consumer` `256 MiB`, `producer` `96 MiB` (`CAUDAL_MAX_MIB=16`), `web` `32 MiB`.
- **Durable:** `pg-writer` (pull, ack explícito, `ack_wait=15 s`, `max_deliver=10`).
- **Evidencias:** capturas en [pruebas/](pruebas/).

---

## Tabla resumen de resultados

| Prueba | Parámetros clave | Resultados | Interpretación | Estado |
|---|---|---|---|---|
| **1. Soak (5 min)** | 75 000 ev · 250 ev/s · 2 KiB · sin límite (lote 25) | 75 000/75 000 (0 perd.) · cola máx. 6 · PubAck p99 0.44 ms · E2E p99 1.47 ms | Operación sostenida estable y sub-2 ms sin acumulación ni errores. | Aprobada |
| **2. Ráfagas** | 18 000 ev · 80 ev/s + 6×1 500 c/20 s · 2 KiB · cons. 200 msg/s | 18 000/18 000 (0 perd.) · cola máx. 1 878 · PubAck p99 0.41 ms · E2E p99 12.0 s | JetStream absorbe picos en dientes de sierra sin frenar al productor y drena a 0. | Aprobada |
| **3. Corte BD (`red_bd`)** | 18 000 ev · 150 ev/s · 2 KiB · corte PG 30 s · lote 25 | 18 000/18 000 (0 perd.) · cola máx. 4 481 · drenado ~5 100 msg/s · 1 nak / 0 DLQ · PubAck p99 0.47 ms | Retiene en disco durante la caída, evita falsos DLQ y recupera el atraso en ~1 s. | Aprobada |

---

## Conclusiones clave

1. **Desacoplamiento real del productor:** en las tres pruebas (operación normal, saturación por ráfagas y caída total de PostgreSQL durante 30 s), la latencia de confirmación del broker (`PubAck p99`) permaneció constante entre **`0.41 ms` y `0.47 ms`** con **`0` publicaciones fallidas**.
2. **Cero pérdida de datos (`111 000 / 111 000` eventos verificados):** todas las filas publicadas en las tres corridas quedaron confirmadas en PostgreSQL sin pérdidas ni envíos indebidos a DLQ.
3. **Capacidad de recuperación rápida:** con `COMMIT por lote` (`lote 25`), tras un corte de 30 s de base de datos el consumidor drenó `4 481` mensajes de `2 KiB` a **~`5 100 msg/s`** (~`10 MiB/s`), poniéndose al día en aproximadamente 1 segundo.
4. **Protección frente a fallas de BD:** el freno automático de lectura ante errores de PostgreSQL evitó consumir los reintentos de `max_deliver` (`1` solo `nak` durante 30 s de corte), impidiendo que tráfico sano terminara en `events_rechazados`.

---

## Evidencias

- **Prueba 1:** [prueba-1.1.png](pruebas/prueba-1.1.png) (configuración), [prueba-1.2.png](pruebas/prueba-1.2.png)–[prueba-1.4.png](pruebas/prueba-1.4.png) (en curso), [prueba-1.5.png](pruebas/prueba-1.5.png)–[prueba-1.7.png](pruebas/prueba-1.7.png) (cierre y verificación final).
- **Prueba 2:** [prueba-2.1.png](pruebas/prueba-2.1.png) (configuración), [prueba-2.2.png](pruebas/prueba-2.2.png)–[prueba-2.4.png](pruebas/prueba-2.4.png) (dientes de sierra, métricas y verificación final).
- **Prueba 3:** [prueba-3.1.png](pruebas/prueba-3.1.png)–[prueba-3.2.png](pruebas/prueba-3.2.png) (configuración y falla `red_bd` 30 s), [prueba-3.3.png](pruebas/prueba-3.3.png)–[prueba-3.5.png](pruebas/prueba-3.5.png) (acumulación, drenado y verificación final).
