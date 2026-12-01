# Plan de pruebas realistas para NATS JetStream

Este documento propone **perfiles de carga, parámetros y escenarios** para evaluar NATS JetStream en condiciones lo más parecidas posible a un entorno real, respetando los límites y capacidades de la arquitectura actual (`Go producer -> NATS JetStream -> Python consumer -> PostgreSQL`).

> Para los botones rápidos de demostración de la UI, ver [escenarios.md](escenarios.md). Para los límites de memoria y detalles internos, ver [ARQUITECTURA_Y_CONFIGURACION.md](ARQUITECTURA_Y_CONFIGURACION.md).

---

## 1. Envolvente operativa de la arquitectura actual

Antes de definir las pruebas, conviene tener presentes los techos reales del stack para no diseñar cargas artificiales o fuera de presupuesto:

| Componente / Recurso | Límite actual | Impacto en las pruebas |
|---|---|---|
| **Memoria stack base** | 320 MiB (`compose.yaml`) | Uso típico ~160–170 MB; con `compose.escala.yaml` sube a 368 MiB; con `compose.observability.yaml` añade 240 MiB. |
| **NATS (`mem_limit: 64m`)** | Caudal sostenido **≤ 4 MiB/s** (`CAUDAL_MAX_MIB=4`) | Por encima de ~4 MiB/s sostenidos con lectura y escritura simultáneas, JetStream (bloques de 8 MB) puede sufrir OOM. El productor frena automáticamente la tasa para no superarlo. |
| **Stream `EVENTS`** | `MaxBytes = 256 MiB`, `MaxAge = 24h`, `DiscardOld` | Si el consumo se pausa o atrasa y el backlog supera 256 MiB, JetStream descarta los mensajes más viejos. Para pruebas de acumulación, mantener el backlog ≤ 80 % (~204 MiB). |
| **Deduplicación NATS** | `Duplicates = 2m` (`Nats-Msg-Id`) | Reenvíos dentro de 2 minutos los descarta NATS; pasado ese tiempo, la segunda línea de defensa es la PK de PostgreSQL (`ON CONFLICT DO NOTHING`). |
| **Payload del evento** | `tamano_bytes`: `0..16 384 B` · `datos`: JSON ≤ `8 KiB` | Sin relleno ocupa ~190 B (~283 B en JetStream con cabeceras y metadatos). |
| **Durable `pg-writer`** | `ack_wait`: 10 s · `max_deliver`: 10 · `max_ack_pending`: 100 | `ack_wait` (1–600 s) y `max_deliver` (-1 o 1–10 000) son ajustables en caliente vía `POST /api/cola/config`. |
| **Consumidor Python** | `lote`: `1..100` · `commit_lote`: `true/false` | Con `commit_lote=true` y `velocidad=0`, drena hasta ~4 200 msg/s (lote 10) y ~11 700 msg/s (lote 100). Con `commit_lote=false` o `velocidad > 0`, hace 1 COMMIT/msg (~780 msg/s de techo). |
| **PostgreSQL 17** | `128 MiB`, `shared_buffers=24MB`, `max_connections=10`, `statement_timeout=5s` | Soporta bien 1 o 2 consumidores, pero `max_connections=10` y 128 MiB hacen visible la contención con payloads grandes o lotes muy altos. |

### Referencia rápida: tamaño del evento vs. tasa máxima y capacidad en cola

| Tamaño (`tamano_bytes`) | Tope de tasa por 4 MiB/s | Eventos máx. en backlog (80 % de 256 MiB)* |
|---:|---:|---:|
| `0` (~190 B) | Sin tope (hasta 10 000 ev/s) | ~750 000 |
| `512` B | ~8 192 ev/s | ~350 000 |
| `1024` B (1 KiB) | ~4 096 ev/s | ~190 000 |
| `2048` B (2 KiB) | ~2 048 ev/s | ~100 000 |
| `4096` B (4 KiB) | ~1 024 ev/s | ~51 000 |
| `8192` B (8 KiB) | ~512 ev/s | ~25 000 |
| `16384` B (16 KiB) | ~256 ev/s | ~12 800 |

\* Considerando ~90–100 B adicionales por mensaje en disco dentro de JetStream (subject, cabeceras y metadatos).

---

## 2. Perfiles de carga realistas

En lugar de probar solo mensajes vacíos de 190 B, conviene usar perfiles que representen cargas reales de producción:

### Perfil A — Telemetría / Eventos de usuario (alta frecuencia, payload chico)
- **Caso de uso:** clickstream, eventos de auditoría ligera, sensores IoT.
- **Parámetros base:**
  - `tamano_bytes`: `512`
  - `datos`: `{"origen":"web-app","region":"sa-east-1","version":"2.4.1","canal":"mobile"}`
  - `tasa`: `500` a `1500` ev/s (~0,25–0,75 MiB/s)

### Perfil B — Transaccional / E-commerce / Pagos (equilibrado, el más representativo)
- **Caso de uso:** creación de órdenes, confirmación de pagos, movimientos contables.
- **Parámetros base:**
  - `tamano_bytes`: `2048` (2 KiB)
  - `datos`: `{"origen":"checkout","pais":"CL","moneda":"CLP","medio_pago":"tarjeta","sucursal":"SCL-04","items":3,"prioridad":"alta"}`
  - `tasa`: `150` a `400` ev/s (~0,3–0,8 MiB/s)
  - Duplicación ocasional realista: `duplicar_cada: 50`, `sin_puback_cada: 100`

### Perfil C — Integración ERP / Facturación / Documentos (payload mediano-grande, ráfagas)
- **Caso de uso:** sincronización de facturas, remitos, pedidos mayoristas o lotes nocturnos.
- **Parámetros base:**
  - `tamano_bytes`: `8192` (8 KiB)
  - `datos`: `{"origen":"erp","sociedad":"CL01","documento":"factura_electronica","folio":984120,"lote_contable":"2026-11","reintentable":true}`
  - `tasa`: `50` a `200` ev/s (~0,4–1,6 MiB/s), con ráfagas periódicas.

### Perfil D — Techo de ancho de banda y memoria (estrés controlado)
- **Caso de uso:** límite de capacidad del nodo NATS de 64 MiB y de PostgreSQL de 128 MiB.
- **Parámetros base:**
  - `tamano_bytes`: `16384` (16 KiB)
  - `datos`: `{"origen":"migracion","formato":"payload_completo","comprimido":false}`
  - `tasa`: `256` ev/s (~4 MiB/s, en el borde del tope de caudal).

---

## 3. Topologías recomendadas para probar

1. **Estándar + Observabilidad (recomendada para medir latencia y memoria en el tiempo):**
   ```bash
   podman-compose -f compose.yaml -f compose.observability.yaml up -d --build
   ```
   Permite ver tendencias en Grafana (`http://127.0.0.1:3000`) y Prometheus (`http://127.0.0.1:9090`).

2. **Alta disponibilidad de consumidores + Observabilidad (escenarios de failover y escalado):**
   ```bash
   podman-compose -f compose.yaml -f compose.escala.yaml -f compose.observability.yaml up -d --build
   ```
   Activa `consumer` (`:8090`) y `consumer-2` (`:8092`) compartiendo el durable `pg-writer`.

---

## 4. Escenarios de prueba realistas

Cada escenario incluye la configuración previa, el comando `curl` listo para ejecutar contra `http://127.0.0.1:8080` (también replicable desde la UI) y los criterios de aceptación.

---

### Escenario 1 — Operación estacionaria prolongada (Soak Test)

- **Objetivo:** validar estabilidad de memoria, latencia E2E y ausencia de degradación durante varios minutos continuos de operación normal (Perfil B).
- **Topología:** base + observabilidad (1 consumidor, o 2 con `compose.escala.yaml`).
- **Configuración previa:**
  ```bash
  curl -s -XPOST http://127.0.0.1:8080/api/fallas -H 'Content-Type: application/json' -d '{"modo":"ninguno","cantidad":0}'
  curl -s -XPOST http://127.0.0.1:8080/api/consumo -H 'Content-Type: application/json' -d '{"pausado":false,"velocidad":0,"lote":25,"commit_lote":true}'
  curl -s -XPOST http://127.0.0.1:8080/api/cola/config -H 'Content-Type: application/json' -d '{"ack_wait_s":15,"max_deliver":10}'
  ```
- **Carga (5 minutos a 250 ev/s = 75 000 eventos de 2 KiB, ~0,5 MiB/s):**
  ```bash
  curl -s -XPOST http://127.0.0.1:8080/api/prueba -H 'Content-Type: application/json' \
    -d '{
      "eventos": 75000,
      "tasa": 250,
      "tamano_bytes": 2048,
      "datos": {"origen":"checkout","pais":"CL","moneda":"CLP","medio_pago":"tarjeta"},
      "duplicar_cada": 0,
      "duplicar_sin_msgid": false
    }'
  ```
- **Qué observar / Criterios de éxito:**
  - `verificacion`: `75 000` en PostgreSQL, `0` perdidos, `0` rechazados.
  - Cola (`num_pending + num_ack_pending`) estable cerca de `0` durante toda la corrida.
  - Latencia E2E `p99` estable (sin deriva creciente conforme crece la tabla `events`).
  - `podman stats`: ningún contenedor se acerca a OOM ni se reinicia (`OOMKilled=false`).

---

### Escenario 2 — Tráfico con picos (Flash Sale / Cierres periódicos)

- **Objetivo:** comprobar cómo JetStream absorbe picos que superan temporalmente la capacidad de escritura del consumidor y luego drena sin pérdida ni backpressure al productor.
- **Topología:** base + observabilidad.
- **Configuración previa:** simular un consumidor con techo realista de procesamiento (ej. `velocidad: 200` msg/s o procesamiento externo lento):
  ```bash
  curl -s -XPOST http://127.0.0.1:8080/api/consumo -H 'Content-Type: application/json' -d '{"pausado":false,"velocidad":200,"lote":20,"commit_lote":true}'
  ```
- **Carga (~2 minutos: base de 80 ev/s + ráfagas de 1 500 eventos cada 20 s, total 18 000 eventos de 2 KiB):**
  ```bash
  curl -s -XPOST http://127.0.0.1:8080/api/prueba -H 'Content-Type: application/json' \
    -d '{
      "eventos": 18000,
      "tasa": 80,
      "rafaga_eventos": 1500,
      "rafaga_cada_s": 20,
      "tamano_bytes": 2048,
      "datos": {"origen":"flash-sale","campana":"cyber","prioridad":"alta"}
    }'
  ```
- **Qué observar / Criterios de éxito:**
  - El productor mantiene `PubAck` rápido incluso durante las ráfagas (NATS desacopla al productor del consumidor).
  - La cola forma dientes de sierra claros (~1 500 de pico) y se vacía antes de la siguiente ráfaga (`(1500) / (200 - 80) = 12,5 s < 20 s`).
  - Verificación: `18 000` de `18 000`, `0` perdidos.
- **Variante de saturación:** bajar `velocidad` a `120` msg/s (la cola ya no alcanza a vaciarse entre ráfagas) y luego quitar el límite (`velocidad: 0`) para medir la recuperación.

---

### Escenario 3 — Corte prolongado de red hacia PostgreSQL bajo carga (`red_bd`)

- **Objetivo:** simular un microcorte o caída de red/firewall hacia la base de datos durante 60 s con tráfico activo, verificando que los mensajes **no se pierdan ni se manden a DLQ por error**.
- **Topología:** base + observabilidad.
- **Configuración previa:**
  ```bash
  curl -s -XPOST http://127.0.0.1:8080/api/consumo -H 'Content-Type: application/json' -d '{"pausado":false,"velocidad":0,"lote":25,"commit_lote":true}'
  curl -s -XPOST http://127.0.0.1:8080/api/cola/config -H 'Content-Type: application/json' -d '{"ack_wait_s":15,"max_deliver":10}'
  ```
- **Carga (2 minutos a 150 ev/s = 18 000 eventos de 2 KiB):**
  ```bash
  curl -s -XPOST http://127.0.0.1:8080/api/prueba -H 'Content-Type: application/json' \
    -d '{
      "eventos": 18000,
      "tasa": 150,
      "tamano_bytes": 2048,
      "datos": {"origen":"pagos","critico":true}
    }'
  ```
- **Falla a los 15 s de iniciada la prueba:**
  ```bash
  sleep 15
  curl -s -XPOST http://127.0.0.1:8080/api/fallas -H 'Content-Type: application/json' -d '{"modo":"red_bd","segundos":60}'
  ```
- **Qué observar / Criterios de éxito:**
  - Durante los 60 s de corte, se acumulan ~9 000 eventos (~18 MiB) en `EVENTS`.
  - El consumidor detecta el timeout de 5 s, hace `nak` con espera de 2 s y frena la lectura hasta que vuelva PostgreSQL (no agota `max_deliver`).
  - Al restablecerse la red, la cola de ~9 000 mensajes se drena en pocos segundos.
  - Verificación: `18 000` en PG, `0` rechazados, `0` perdidos.

---

### Escenario 4 — Failover de consumidores en alta disponibilidad (`compose.escala.yaml`)

- **Objetivo:** validar el reparto de carga entre 2 consumidores sobre `pg-writer` y la conmutación automática ante la caída abrupta de uno de ellos.
- **Topología:** `compose.yaml` + `compose.escala.yaml` + `compose.observability.yaml`.
- **Configuración previa (en ambos consumidores):**
  ```bash
  curl -s -XPOST http://127.0.0.1:8090/api/consumo -H 'Content-Type: application/json' -d '{"pausado":false,"velocidad":0,"lote":25,"commit_lote":true}'
  curl -s -XPOST http://127.0.0.1:8092/api/consumo -H 'Content-Type: application/json' -d '{"pausado":false,"velocidad":0,"lote":25,"commit_lote":true}'
  curl -s -XPOST http://127.0.0.1:8080/api/cola/config -H 'Content-Type: application/json' -d '{"ack_wait_s":10,"max_deliver":10}'
  ```
- **Carga (90 s a 400 ev/s = 36 000 eventos de 2 KiB):**
  ```bash
  curl -s -XPOST http://127.0.0.1:8080/api/prueba -H 'Content-Type: application/json' \
    -d '{
      "eventos": 36000,
      "tasa": 400,
      "tamano_bytes": 2048,
      "datos": {"origen":"pedidos","entorno":"ha-2-consumers"}
    }'
  ```
- **Acciones durante la corrida:**
  1. A los 25 s: detener abruptamente `consumer`:
     ```bash
     podman stop bench-nats_consumer_1
     ```
  2. Observar durante 30 s cómo `consumer-2` (`:8092`) absorbe el 100 % de la tasa sin que crezca el backlog, y cómo los mensajes sin ack del caído se reentregan al vencer `ack_wait_s` (10 s).
  3. A los 55 s: levantar de nuevo `consumer`:
     ```bash
     podman start bench-nats_consumer_1
     ```
- **Qué observar / Criterios de éxito:**
  - Antes de la caída, ambos consumidores reparten mensajes (~50/50 en `/api/metricas`).
  - Durante la caída, el procesamiento no se detiene; solo hay un pequeño pico de latencia en los mensajes en vuelo del consumidor caído (~10 s por `ack_wait`).
  - Al terminar: `36 000` en PG, `0` perdidos, duplicados por reentrega absorbidos por PG.

---

### Escenario 5 — Reinicio de NATS en operación: `kill` vs. `term`

- **Objetivo:** evaluar durabilidad en disco (`FileStorage`), reconexión automática de productor/consumidor y diferencia entre apagado abrupto (`SIGKILL`) y ordenado (`SIGTERM`).
- **Topología:** base + observabilidad.
- **Carga (60 s a 200 ev/s = 12 000 eventos de 2 KiB):**
  ```bash
  curl -s -XPOST http://127.0.0.1:8080/api/prueba -H 'Content-Type: application/json' \
    -d '{
      "eventos": 12000,
      "tasa": 200,
      "tamano_bytes": 2048,
      "datos": {"origen":"resiliencia","prueba":"reinicio-nats"}
    }'
  ```
- **Falla a los 15 s (correr primero con `kill`, luego repetir la prueba con `term`):**
  ```bash
  # Corrida A: muerte abrupta con 10 s de caída
  sleep 15
  curl -s -XPOST http://127.0.0.1:8080/api/nats/reiniciar -H 'Content-Type: application/json' -d '{"modo":"kill","caida_s":10}'

  # Corrida B (en una segunda ejecución): apagado ordenado con 10 s de caída
  sleep 15
  curl -s -XPOST http://127.0.0.1:8080/api/nats/reiniciar -H 'Content-Type: application/json' -d '{"modo":"term","caida_s":10}'
  ```
- **Qué observar / Criterios de éxito:**
  - NATS recupera el stream `EVENTS` y el durable `pg-writer` desde `/data` sin pérdida de mensajes ya confirmados (`PubAck`).
  - Durante los 10 s de caída, el productor registra publicaciones `fallidos` (timeout de `PubAck` de 5 s).
  - Todo lo confirmado (`publicados`) está en PostgreSQL; puede aparecer algún evento "de más" si NATS alcanzó a persistirlo justo antes de morir sin devolver el `PubAck`.
  - Comparar cuántos `fallidos` y tiempos de reconexión ocurren con `kill` frente a `term`.

---

### Escenario 6 — Productor inestable: pérdida de PubAck y reintentos duplicados

- **Objetivo:** simular un productor detrás de una red con pérdidas o reinicios que reenvía eventos (at-least-once en publicación), probando ambas defensas: deduplicación en NATS (`Nats-Msg-Id`) e idempotencia en PostgreSQL.
- **Topología:** base + observabilidad.
- **Corrida 6A — Con `Nats-Msg-Id` (escenario recomendado en producción):**
  ```bash
  curl -s -XPOST http://127.0.0.1:8080/api/prueba -H 'Content-Type: application/json' \
    -d '{
      "eventos": 20000,
      "tasa": 300,
      "tamano_bytes": 1024,
      "duplicar_cada": 20,
      "sin_puback_cada": 25,
      "duplicar_sin_msgid": false,
      "datos": {"origen":"gateway-pagos","reintentos":true}
    }'
  ```
  - **Esperado:** `1 000` duplicados enviados y `1 000` descartados por NATS; `800` `sin_puback` y `800` reenvíos descartados por NATS. PostgreSQL recibe exactamente `20 000` filas sin carga extra de duplicados.
- **Corrida 6B — Sin `Nats-Msg-Id` (o reenvío fuera de la ventana de 2 min):**
  Repetir con `"duplicar_sin_msgid": true`.
  - **Esperado:** los `1 800` duplicados atraviesan NATS y llegan al consumidor, pero PostgreSQL los absorbe vía `ON CONFLICT (event_id) DO NOTHING`. Verificar incremento en `duplicados` del consumidor y `20 000` filas exactas en `events`.

---

### Escenario 7 — Consumidor colgado / Proceso zombi y detección de salud

- **Objetivo:** simular un bloqueo del worker (deadlock, llamada bloqueante, GC extremo) donde el contenedor sigue vivo y su API responde, pero deja de procesar mensajes.
- **Topología:** probar primero con 1 consumidor (`compose.yaml`) y luego con 2 consumidores (`compose.escala.yaml`).
- **Configuración previa:** `ack_wait_s: 10`, `ESTANCADO_S: 20` (valor por defecto del compose).
- **Carga + falla (iniciar `zombi` por 45 s en `consumer` y lanzar 10 000 eventos a 150 ev/s):**
  ```bash
  curl -s -XPOST http://127.0.0.1:8090/api/fallas -H 'Content-Type: application/json' -d '{"modo":"zombi","segundos":45}'
  curl -s -XPOST http://127.0.0.1:8080/api/prueba -H 'Content-Type: application/json' \
    -d '{
      "eventos": 10000,
      "tasa": 150,
      "tamano_bytes": 1024,
      "datos": {"origen":"worker-test","falla":"zombi"}
    }'
  ```
- **Qué observar / Criterios de éxito:**
  - A los 20 s sin latido, `GET http://127.0.0.1:8090/healthz` devuelve `503` (`"bucle": false`), permitiendo que un orquestador real (Kubernetes/systemd) lo reinicie.
  - **Con 1 consumidor:** la cola crece durante los 45 s y luego drena todo; los mensajes retenidos en el lote zombi se reentregan tras `ack_wait_s` y se absorben como duplicados.
  - **Con 2 consumidores:** `consumer-2` sigue procesando el tráfico y además retoma los mensajes que `consumer` dejó sin ack al vencer `ack_wait_s` (10 s). Verificación final: `10 000` de `10 000`.

---

### Escenario 8 — Fallos de escritura transitorios vs. persistentes y calibración de `max_deliver` / DLQ

- **Objetivo:** validar el equilibrio entre tolerar errores temporales en PostgreSQL y aislar mensajes irrecuperables en `EVENTS_DLQ` -> `events_rechazados`.
- **Topología:** base + observabilidad.
- **Corrida 8A — Error transitorio (debe recuperarse sin ir a DLQ):**
  1. Configurar `max_deliver: 15`, `ack_wait_s: 10`.
  2. Inyectar `db_error` por `30` intentos sobre un flujo de 500 eventos a 50 ev/s (con `lote: 10`):
     ```bash
     curl -s -XPOST http://127.0.0.1:8080/api/cola/config -H 'Content-Type: application/json' -d '{"ack_wait_s":10,"max_deliver":15}'
     curl -s -XPOST http://127.0.0.1:8080/api/fallas -H 'Content-Type: application/json' -d '{"modo":"db_error","cantidad":30}'
     curl -s -XPOST http://127.0.0.1:8080/api/prueba -H 'Content-Type: application/json' \
       -d '{"eventos":500,"tasa":50,"tamano_bytes":1024,"datos":{"origen":"dlq-test","caso":"transitorio"}}'
     ```
  - **Esperado:** los mensajes reintentan y eventualmente se guardan (`500` en PG, `0` en `events_rechazados`).
- **Corrida 8B — Error persistente (debe derivar a DLQ con trazabilidad):**
  1. Configurar `max_deliver: 5`.
  2. Inyectar `db_error` por `100` intentos y lanzar 20 eventos a 20 ev/s:
     ```bash
     curl -s -XPOST http://127.0.0.1:8080/api/cola/config -H 'Content-Type: application/json' -d '{"ack_wait_s":5,"max_deliver":5}'
     curl -s -XPOST http://127.0.0.1:8080/api/fallas -H 'Content-Type: application/json' -d '{"modo":"db_error","cantidad":100}'
     curl -s -XPOST http://127.0.0.1:8080/api/prueba -H 'Content-Type: application/json' \
       -d '{"eventos":20,"tasa":20,"tamano_bytes":2048,"datos":{"origen":"dlq-test","caso":"persistente"}}'
     ```
  - **Esperado:** los 20 eventos agotan sus 5 entregas, JetStream emite los avisos a `EVENTS_DLQ`, `dlq-writer` los registra en `events_rechazados` (`origen='max_deliver'`) con payload y `prueba_id`, y la verificación reporta `0 en PG + 20 rechazados · 0 perdidos`.

---

### Escenario 9 — Recuperación tras caída larga: drenado de backlog masivo

- **Objetivo:** medir cuánto tarda el sistema en ponerse al día tras una caída prolongada de consumidores (ej. mantenimiento o incidente), comparando tamaño de lote y 1 vs. 2 consumidores.
- **Topología:** ejecutar primero en base (1 consumidor) y luego en `compose.escala.yaml` (2 consumidores).
- **Procedimiento:**
  1. Pausar el consumo (en ambos consumidores si usa escala):
     ```bash
     curl -s -XPOST http://127.0.0.1:8090/api/consumo -H 'Content-Type: application/json' -d '{"pausado":true,"velocidad":0,"lote":50,"commit_lote":true}'
     ```
  2. Acumular ~80 MiB de backlog realista (20 000 eventos de 4 KiB, Perfil C):
     ```bash
     curl -s -XPOST http://127.0.0.1:8080/api/prueba -H 'Content-Type: application/json' \
       -d '{"eventos":20000,"tasa":0,"tamano_bytes":4096,"datos":{"origen":"erp","caso":"drenado-backlog"}}'
     ```
  3. Esperar a que termine la publicación y verificar `stream_bytes` en `GET /api/cola`.
  4. Reanudar el consumo y medir tiempo de drenado (en `GET /api/verificacion/{id}`, diferencia entre `primera` y `ultima`):
     ```bash
     curl -s -XPOST http://127.0.0.1:8090/api/consumo -H 'Content-Type: application/json' -d '{"pausado":false}'
     ```
- **Comparativa sugerida:** repetir cambiando `commit_lote: false` (`lote: 10`), `commit_lote: true` (`lote: 10`, `50`, `100`) y 2 consumidores (`lote: 50`).

---

### Escenario 10 — Estrés de caudal y memoria al límite del presupuesto (4 MiB/s)

- **Objetivo:** validar el comportamiento del stack completo al borde del techo real de NATS (`64 MiB`) y PostgreSQL (`128 MiB`) con payloads grandes (8 KiB y 16 KiB).
- **Topología:** base + observabilidad.
- **Configuración previa:**
  ```bash
  curl -s -XPOST http://127.0.0.1:8080/api/consumo -H 'Content-Type: application/json' -d '{"pausado":false,"velocidad":0,"lote":50,"commit_lote":true}'
  ```
- **Corrida 10A — 8 KiB a 512 ev/s durante 60 s (~30 720 eventos, ~240 MiB transferidos):**
  ```bash
  curl -s -XPOST http://127.0.0.1:8080/api/prueba -H 'Content-Type: application/json' \
    -d '{"eventos":30720,"tasa":512,"tamano_bytes":8192,"datos":{"origen":"erp","estres":"8kib-4mibs"}}'
  ```
- **Corrida 10B — 16 KiB a 256 ev/s durante 60 s (~15 360 eventos, ~240 MiB transferidos):**
  ```bash
  curl -s -XPOST http://127.0.0.1:8080/api/prueba -H 'Content-Type: application/json' \
    -d '{"eventos":15360,"tasa":256,"tamano_bytes":16384,"datos":{"origen":"migracion","estres":"16kib-4mibs"}}'
  ```
- **Qué observar / Criterios de éxito:**
  - Confirmar en `GET /api/prueba/{id}` si `tasa_maxima` actuó para proteger a NATS.
  - Monitorear `podman stats` cada 2 s: NATS rondará 55–64 MB sin OOMKilled; PostgreSQL < 110 MB; consumidor < 70 MB.
  - Verificación en PG: `0` perdidos.
  - *Nota:* si además se quiere probar cómo responde el sistema con más memoria en NATS (ej. 8–16 MiB/s), hay que subir juntos `mem_limit`/`memswap_limit` de `nats` (ej. `128m`), `GOMEMLIMIT` (`96MiB`) y `CAUDAL_MAX_MIB` en `compose.yaml`.

---

## 5. Matriz de ajuste de parámetros (Tuning)

Para comparar configuraciones de forma controlada, variar **un solo parámetro por vez** sobre el Perfil B (`2048 B`, `300 ev/s`, `15 000 eventos`):

| Parámetro | Valores a probar | Trade-off que permite medir |
|---|---|---|
| `commit_lote` + `lote` | `(false, 10)` · `(true, 10)` · `(true, 50)` · `(true, 100)` | Throughput máximo y carga de WAL/fsync en PostgreSQL vs. cantidad de mensajes a reentregar si el consumidor crashea antes del ack. |
| `ack_wait_s` | `5` · `10` · `30` | Rapidez de failover ante consumidor caído/zombi vs. riesgo de reentregas prematuras si un lote grande tarda en cometer en PG. |
| `max_deliver` | `5` · `10` · `30` · `-1` | Tolerancia a microcortes de BD vs. tiempo hasta detectar mensajes envenenados en `events_rechazados`. |
| `tamano_bytes` | `0` (~190 B) · `1024` · `4096` · `8192` · `16384` | Impacto en latencia E2E (`p95`/`p99`), uso de RAM en NATS/PG y volumen de disco en `/data` y `pg-data`. |
| Consumidores | `1` (`compose.yaml`) · `2` (`compose.escala.yaml`) | Escalado horizontal de lectura/parsing vs. contención en PostgreSQL (`max_connections=10`, `128 MiB`). |

---

## 6. Benchmarks automatizados con carga realista (`bench/run.py`)

Para obtener informes reproducibles (`.md` y `.json` en `bench/resultados/`) con los perfiles anteriores y muestreo automático de memoria con `podman stats`:

```bash
# Perfil A — Telemetría (512 B)
python3 bench/run.py --tamano 512 --datos '{"origen":"web-app","region":"sa-east-1"}'

# Perfil B — Transaccional (2 KiB)
python3 bench/run.py --tamano 2048 --datos '{"origen":"checkout","pais":"CL","moneda":"CLP"}'

# Perfil C — ERP / Documentos (8 KiB)
python3 bench/run.py --tamano 8192 --datos '{"origen":"erp","documento":"factura"}'

# Perfil D — Payload máximo (16 KiB, modo rápido)
python3 bench/run.py --rapido --tamano 16384 --datos '{"origen":"migracion"}'
```

> `bench/run.py` ajusta automáticamente la cantidad de eventos del drenado para no superar el 80 % de los 256 MiB del stream `EVENTS`.

---

## 7. Checklist de verificación y registro de resultados

Al finalizar cada escenario, registrar estos datos para poder comparar corridas:

1. **Integridad de datos (`GET /api/verificacion/{prueba_id}`):**
   - `en_pg`, `rechazados` (`term` y `max_deliver`), `perdidos` (debe ser `0`).
   - En pruebas con `kill` de NATS, anotar `fallidos` del productor vs. eventos "de más" en PG.
2. **Latencia:**
   - Publicación (`lat_ack_ms` en `GET /api/prueba/{id}`): `p50`, `p95`, `p99`, `max`.
   - Extremo a extremo (`lat_e2e_ms` en `GET /api/verificacion/{id}`): `p50`, `p95`, `p99`, `max`.
3. **Rendimiento:**
   - `tasa_real` (ev/s) y volumen (`MiB/s`).
   - En drenado: `msg/s` calculado desde `primera` y `ultima` inserción en PG y total de `batch_commits`.
4. **Salud y recursos:**
   - Pico de RAM por contenedor (`podman stats --no-stream` o Grafana).
   - Verificar que ningún contenedor sufrió OOM:
     ```bash
     podman inspect --format '{{.Name}}: OOMKilled={{.State.OOMKilled}} Restarts={{.RestartCount}}' \
       bench-nats_nats_1 bench-nats_postgres_1 bench-nats_consumer_1 bench-nats_producer_1
     ```
5. **Estado limpio entre escenarios:**
   - Restablecer controles (`pausado=false`, `velocidad=0`, fallas=`ninguno`) y confirmar cola vacía (`num_pending=0`, `num_ack_pending=0`) antes de iniciar el siguiente escenario.
   - Si se acumularon cientos de miles de filas entre corridas de estrés y se quiere medir con tabla limpia, reiniciar volúmenes con `podman-compose down -v`.
