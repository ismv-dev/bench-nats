# Mejoras sobre la primera versión de la PoC

Fecha: 2026-11-25. Cada mejora indica qué cambia, por qué, dónde está y cómo se prueba. El uso está en el [README](../README.md) y el detalle técnico en [ARQUITECTURA_Y_CONFIGURACION.md](ARQUITECTURA_Y_CONFIGURACION.md).

| # | Mejora | Prueba que la cubre |
|---|---|---|
| 1.1 | Verificación de cada prueba en PostgreSQL (`prueba_id`) | `test_verification_counts_every_published_event` |
| 1.2 | Registro de rechazados: `term` y `max_deliver` (stream `EVENTS_DLQ`) | `test_poison_message_is_termed`, `test_max_deliver_goes_to_rejected`, `AdvisoryTest` |
| 2.1 | Un COMMIT por lote, con lote y modo ajustables en caliente | `test_commit_modes_are_lossless`, `BatchCommitTest` |
| 2.2 | Benchmark reproducible (`bench/run.py`) | ejecución propia: informe sin pérdidas |
| 3 | UI: escenarios, registro, marcas, tooltips, latencia, pestaña de rechazados, memoria de formularios, sin sondeo en segundo plano | capturas en Chromium (1440, 1100 y 390 px), sin errores de consola |
| 4.1 | Healthchecks del productor y el consumidor, y arranque ordenado | `test_healthchecks_report_healthy`, `test_healthchecks_for_producer_and_consumer`, `test_startup_order_waits_for_health` |
| 4.2 | Dos consumidores sobre el mismo durable (`compose.escala.yaml`) | `test_two_consumers_share_load`, `ScaleOverlay` |
| 4.3 | Verificación del entorno Fedora (`scripts/verificar-fedora.sh`) | ejecución propia |
| 5 | `.gitignore` | — |
| 6 | Carga personalizada: tamaño del evento y datos propios, con tope de caudal | `test_custom_payload_reaches_postgres`, `TestPayloadSizeIsExact`, `TestBigEventsAreThrottledToMaxCaudal`, `test_parse_event_custom_payload` |

Estado de las pruebas al cerrar: 21 estáticas, 58 del consumidor, todas las de Go
y 18 de integración. Las de integración se corrieron en dos configuraciones:

- **base + observabilidad:** 17 pasan y se salta la de dos consumidores;
- **base + escala:** 16 pasan y se salta la de Prometheus (corrida antes de
  añadir la carga personalizada).

---

## 1.1 Verificación de cada prueba

**Antes.** "No se perdió nada" se comprobaba a mano, restando filas antes y después.

**Ahora.**

- **Productor:** cada evento lleva el `prueba_id` de la prueba que lo generó.
- **PostgreSQL:** lo guarda en `events.prueba_id`, que tiene índice.
- **Consumidor:** `GET /api/verificacion/{prueba_id}` devuelve cuántas filas y
  cuántos rechazos tiene la prueba. También calcula, en la base, la latencia
  extremo a extremo (de `enviado_ns` a `insertado_en`, con `percentile_disc`).
- **Página:** la tarjeta "Última prueba" muestra el resultado y se actualiza sola:

  | Estado | Cuándo |
  |---|---|
  | en tránsito: N de M | mientras la cola no está vacía |
  | completa: N en PostgreSQL · 0 perdidos | en verde, si llegaron todos |
  | completa: … + R rechazados | en ámbar, si alguno se rechazó |
  | faltan N con la cola vacía | en rojo, tras 3 lecturas seguidas, para descartar una carrera |

- **Compatibilidad:** `prueba_id` es opcional en el consumidor. Los eventos sin
  ese campo (versiones anteriores o publicados a mano) se siguen aceptando; si
  viene y no es un UUID, el mensaje es inválido.
- `insertado_en` ahora usa `clock_timestamp()` al insertar, en vez del `now()`
  de la transacción, para que la latencia medida en la base sea por fila.

**Archivos:**

- `producer/internal/runner/runner.go` (`encodeEvent`);
- `consumer/app/core.py` (`parse_event`);
- `consumer/app/db.py` (`verify`, `SCHEMA_SQL`);
- `consumer/app/main.py`;
- `infra/init.sql`;
- `web/nginx.tpl`;
- `web/app.js` (`pollVerificacion`).

## 1.2 Registro de rechazados

**Antes.** Los mensajes inválidos (`term`) y los que agotaban `max_deliver=10`
desaparecían sin rastro.

**Ahora.** Tabla `events_rechazados` (motivo, entregas, `prueba_id` y el
mensaje original hasta 8 KiB), con clave única `(stream_seq, origen)`.

- **`term`:** el rechazo se guarda **antes** del `term`, con la misma regla que el
  ack: primero el COMMIT y después la confirmación a JetStream. Si PostgreSQL no
  responde, el mensaje recibe `nak` y se reintenta, en vez de descartarse sin
  registro.
- **`max_deliver`:** el productor crea el stream `EVENTS_DLQ`, que captura los
  avisos `$JS.EVENT.ADVISORY.CONSUMER.MAX_DELIVERIES.EVENTS.*`. Que el aviso quede
  en un stream lo protege de perderse si el consumidor está caído en ese momento;
  una suscripción simple a esos avisos no lo haría. El consumidor lo procesa así:
  1. lo lee con el durable `dlq-writer`;
  2. recupera el mensaje original con `get_msg`;
  3. guarda el rechazo;
  4. hace ack del aviso.
- `GET /api/rechazados`: totales por origen y los 10 últimos.
- La página muestra los rechazados en la pestaña **Rechazados**, con el número en
  la pestaña y el mensaje original al pasar el ratón por la fila.
- Grafana tiene el panel "Rechazados (events_rechazados)".
- **Escenario 6** (`db_error` × 50 y 5 eventos): los 5 mensajes fallan en sus 10
  entregas y aparecen como `max_deliver` con su `prueba_id`.

**Comprobado en vivo:**

- Un `no-es-json` publicado a mano queda como `term` con su payload.
- Los 5 mensajes del escenario 6 llegan a la tabla unos 20 s después de
  publicarse (10 entregas con `nak` de 2 s).

**Nota.** Un mensaje que agota `max_deliver` deja de contar como "sin ack" en
JetStream. Por eso suma en "Confirmados" en `/api/cola`; la verificación lo
muestra aparte como rechazado.

**Archivos:**

- `consumer/app/core.py` (`_reject`, `handle_advisory`, `Rejected`);
- `consumer/app/db.py` (`insert_rejected`, `rejected`);
- `consumer/app/main.py` (`dlq_loop`);
- `producer/internal/natsx/natsx.go` (`EnsureStream`);
- `infra/init.sql`.

## 2.1 Un COMMIT por lote

**Antes.** Un `INSERT` y un `COMMIT` por mensaje, unos 800 msg/s como techo.

**Ahora.** Sin límite de velocidad, el lote entero va en un
`INSERT … VALUES (…), (…) ON CONFLICT DO NOTHING RETURNING event_id`, seguido de un
`COMMIT` y de los acks.

- **Duplicados dentro del lote:** un `event_id` repetido en el mismo lote cuenta
  una sola vez. `ON CONFLICT DO NOTHING` lo salta dentro del mismo INSERT, y
  `RETURNING` dice cuál entró.
- **Dato rechazado:** si PostgreSQL rechaza un dato (clase 22), no queda nada
  guardado. El lote se reintenta de a un mensaje y solo el culpable recibe `term`.
- **Fallas:** `db_error` se aplica por mensaje antes de la transacción;
  `crash` y `sin_ack`, por mensaje después del COMMIT. La semántica de las fallas
  no cambia.
- **Pausa:** se mira antes de la transacción. Lo que ya tiene COMMIT recibe ack.
  Con límite de velocidad (escenario 2) se sigue usando un COMMIT por mensaje,
  así que la pausa a mitad de lote y el ritmo fino funcionan como antes.
- **Ajustes en caliente:** `POST /api/consumo` acepta `lote` (1–100) y
  `commit_lote`. La página los muestra en el panel Consumo. Los valores iniciales
  vienen de las variables `BATCH` y `COMMIT_LOTE`.
- **Métricas nuevas:** `poc_consumer_batch_commits_total`,
  `poc_consumer_batch_fallbacks_total`, `poc_consumer_batch_size` y
  `poc_consumer_batch_commit`. Grafana tiene el panel "COMMITs a PostgreSQL".

**Archivos:**

- `consumer/app/core.py` (`_process_tx`, `process_batch`, `Controls`);
- `consumer/app/db.py` (`insert_batch`);
- `consumer/app/prom.py`;
- `web/index.html` y `web/app.js`.

## 2.2 Benchmark reproducible

`bench/run.py` está escrito solo con la biblioteca estándar y corre contra el stack
levantado. Hace tres cosas:

- **Drenado.** Con el consumo pausado, publica N eventos. Al reanudar, mide el
  ritmo de inserción con las marcas de tiempo de PostgreSQL, no con el sondeo.
- **Latencia a tasa fija.** Para cada tasa, mide la latencia extremo a extremo en
  la base.
- **Memoria.** Toma el pico de cada contenedor con `podman stats` en un hilo
  aparte.

Cada prueba se verifica (1.1). Al final, el consumidor vuelve a su configuración
inicial. El informe se guarda en `bench/resultados/` (Markdown y JSON).

### Resultados del benchmark

`python3 bench/run.py` (completo), 2026-11-25. WSL2 con Fedora 44, i7-14700K y
podman 5.8.9 rootless, con el overlay de observabilidad encendido.

**Drenado** de 20 000 eventos en cola:

| COMMIT | Lote | msg/s | Tiempo | COMMITs | Perdidos |
|---|---:|---:|---:|---:|---:|
| por mensaje | 10 | 782 | 25,6 s | — | 0 |
| por lote | 10 | 4 236 | 4,7 s | 2 000 | 0 |
| por lote | 50 | 10 038 | 2,0 s | 400 | 0 |
| por lote | 100 | **11 763** | 1,7 s | 200 | 0 |

COMMIT por lote con lote 100: **×15** respecto de COMMIT por mensaje. El
productor publica a 4 900–5 900 ev/s, con un PubAck síncrono por evento
(p50 0,15 ms, p99 0,4–0,5 ms). Con lote 50 o 100, el consumidor drena
más rápido de lo que el productor publica.

**Latencia extremo a extremo** a tasa fija, sin pérdidas en ninguna:

| Tasa | p50 | p95 | p99 |
|---:|---:|---:|---:|
| 100 ev/s | 0,8 ms | 1,5 ms | 4,9 ms |
| 500 ev/s | 0,6 ms | 2,4 ms | 5,0 ms |
| 1 000 ev/s | 1,3 ms | 3,6 ms | 6,1 ms |
| 2 000 ev/s | 1,6 ms | 4,6 ms | 6,9 ms |

**Memoria pico** durante el benchmark: suma del stack base 169,7 MB (presupuesto
400 MB).

| Servicio | Pico (MB) | Límite |
|---|---:|---:|
| consumer | 51,4 | 80 MiB |
| postgres | 52,7 | 128 MiB |
| nats | 49,8 | 64 MiB |
| producer | 11,1 | 32 MiB |
| web | 4,7 | 16 MiB |

## 3. Interfaz

- **Escenarios:** un botón por paso del guion (1 a 6) y **↺ Restablecer**. Cada
  uno encadena las llamadas a la API, rellena el formulario de la prueba y deja
  su descripción como mensaje. Los escenarios 3, 4 y 6 esperan a que la cola esté
  vacía antes de aplicar la falla.
  - Este punto salió de las capturas: con mensajes viejos en la cola, las 50
    fallas `db_error` del escenario 6 se gastaban en ellos y los 5 eventos nuevos
    se guardaban normalmente.
- **Registro:** las acciones y los cambios de estado detectados, con hora y color.
  Se detectan:
  - productor o consumidor caído y de vuelta;
  - PostgreSQL sin respuesta;
  - reinicio del consumidor (cambia `inicio_ns`);
  - falla agotada;
  - rechazos nuevos;
  - verificación.

  Las respuestas de sondeos lanzados antes de la última acción se descartan, para
  no anotar cambios falsos. El registro dura lo que la pestaña (`sessionStorage`).
- **Gráficos:**
  - Las acciones del registro aparecen como marcas (línea punteada y triángulo).
  - Al pasar el ratón se ven la hora, los valores y las acciones de ese instante.
  - El eje X ahora es temporal: las pausas del sondeo cortan la línea en vez de
    comprimirla.
  - Los conteos usan marcas enteras en el eje Y.
- **Tercer gráfico:** latencia E2E p50/p95 de los últimos 5 s (`ventana_5s` del
  consumidor).
- **Pestañas:** "Últimas filas en PostgreSQL" y "Rechazados", con su contador.
- **Consumo:** velocidad, lote y COMMIT por lote en el mismo formulario. La
  etiqueta muestra el modo activo (p. ej. "sin límite · lote 10").
- **Memoria de la página:** los formularios y la última prueba se guardan en
  `localStorage`. Al recargar, vuelve la verificación de la última prueba.
- **Sin sondeo en segundo plano:** con la pestaña oculta no se sondea.
- **Barra lateral:** solo queda fija si los cuatro paneles caben en la ventana; si
  no, acompaña a la página, así nunca queda cortada.

**Archivos:** `web/index.html`, `web/style.css` y `web/app.js`.

## 4.1 Healthchecks y arranque ordenado

- **Productor:** `/producer -healthcheck`, porque la imagen `scratch` no tiene
  curl. `/healthz` responde 503 si no hay conexión con NATS.
- **Consumidor:** `python -I -S /srv/app/healthcheck.py`, que solo usa `socket` y
  arranca rápido con unos 10 MB transitorios. `/healthz` devuelve
  `{"nats", "pg"}` y responde 503 sin NATS. PostgreSQL caído no lo marca como
  enfermo.
- **Orden de arranque:** `consumer` espera a `postgres` sano, y `web` espera a
  `producer` y `consumer` sanos.

**Archivos:**

- `compose.yaml`;
- `producer/cmd/producer/main.go`;
- `producer/internal/api/server.go` (`HealthChecker`);
- `producer/internal/natsx/natsx.go` (`Healthy`);
- `consumer/app/healthcheck.py`;
- `consumer/app/main.py`.

## 4.2 Dos consumidores

`compose.escala.yaml` añade `consumer-2` (puerto 8092) sobre el mismo durable. En la
prueba, 3000 eventos se repartieron 1514 / 1486, y la verificación dio 3000.

Para seguir bajo 400 MB, los dos consumidores bajan a 64 MiB: el total es
368 MiB = 385,9 MB. Usan unos 40 MB cada uno.

Limitaciones:

- La página y los escenarios controlan solo `consumer`.
- Prometheus no raspa `consumer-2`, para no tener un objetivo caído cuando el
  overlay está apagado.

## 4.3 Verificación del entorno Fedora

`scripts/verificar-fedora.sh [--stack]` revisa:

- **Sistema:** Fedora y SELinux en modo Enforcing.
- **podman:** rootless, cgroups v2 con el controlador `memory` delegado y systemd
  como gestor de cgroups, que hace falta para los healthchecks.
- **Puertos:** solo en 127.0.0.1.
- **Configuración estática:** pasan las pruebas de `tests/test_compose_budget.py`.
- **Con el stack levantado:**
  - límites de memoria aplicados;
  - estado de los healthchecks;
  - etiqueta `container_file_t` de los archivos montados con `:Z`;
  - que `web` pueda leer su montaje;
  - denegaciones AVC, con `sudo -n ausearch`.

No usa `awk`, que no viene en Fedora mínimo. En WSL se ejecutó sin fallas y con 2
avisos: SELinux no está disponible ahí, así que **la verificación con SELinux real
sigue pendiente en un Fedora nativo**.

## 5. `.gitignore`

Ignora lo siguiente:

- cachés de Python y Go;
- `bench/resultados/` (para versionar uno, `git add -f`);
- `.env` y `.claude/settings.local.json`;
- archivos de editores y de Windows/OneDrive (`desktop.ini`, `Thumbs.db`).

## 6. Carga personalizada

**Qué se puede definir.** Cada prueba (página, API o `bench/run.py --tamano/--datos`)
admite dos campos nuevos:

- **`tamano_bytes`** (0–16 384): el evento se completa con `relleno` hasta medir
  exactamente ese tamaño. El relleno son caracteres aleatorios, tomados de un bloque
  generado una vez por prueba.
- **`datos`**: un objeto JSON propio de hasta 8 KiB que viaja en cada evento.

Los dos son opcionales y los eventos sin ellos siguen como antes.

**Dónde se valida.**

- **Productor:** comprueba que `datos` sea un objeto, que no tenga el carácter NUL
  y que sus números quepan en un float64. Si no, responde 400 con un mensaje claro.
- **Consumidor:** vuelve a validar, por si alguien publica por fuera. Guarda
  `datos` como `jsonb`, `relleno` como `text` y el tamaño del mensaje en
  `events.bytes`.

**Qué muestra.**

- `/api/verificacion` suma los bytes de la prueba.
- El resumen de la prueba muestra el tamaño medio y el volumen (MiB y MiB/s).
- El benchmark añade una columna MiB/s.

**Hallazgo NATS y el caudal.** Las pruebas de esfuerzo con eventos grandes
mostraron que **con 64 MiB, NATS se reinicia por OOM desde ~8 MiB/s sostenidos**
con el consumidor leyendo a la vez:

| Configuración | Resultado |
|---|---|
| 64 MiB, 16 MiB/s | se reinicia |
| 64 MiB, 8 MiB/s | se reinicia (también con `GOMEMLIMIT` más bajo) |
| 112 MiB, 32 MiB/s | se reinicia |
| 64 MiB, 2 y 4 MiB/s | estable |

La memoria de NATS depende del caudal en bytes/s (bloques de 8 MB del stream en
memoria), no del tamaño del evento ni del número de mensajes. En ningún caso se
perdieron eventos, porque JetStream guarda en disco, pero el servicio se cortaba.
La solución no toca el presupuesto de memoria del plan:

- **Tope de caudal en el productor:** `CAUDAL_MAX_MIB`, 4 MiB/s por defecto. Con
  eventos grandes, la tasa se frena sola (16 KiB → 256 ev/s) y el resumen lo indica.
- **Eventos de hasta 16 KiB:** con 64 KiB, el consumidor llegó a 72 MB de sus 80 MiB
  y PostgreSQL a 107 MB.

**Benchmark completo de verificación** con eventos de 16 KiB y `datos`
(2026-11-26), con NATS en 64 MiB y el tope de 4 MiB/s:

- **Drenado** (13 107 eventos, los que caben en el 80 % del stream):

  | COMMIT | Lote | msg/s | MiB/s |
  |---|---:|---:|---:|
  | por mensaje | 10 | 399 | 6,2 |
  | por lote | 10 | 1 013 | 15,8 |
  | por lote | 50 | 2 972 | 46,4 |
  | por lote | 100 | **3 799** | **59,4** |

- **Tasas pedidas** de 500, 1000 y 2000 ev/s: el tope las frenó a 256 ev/s. La
  latencia E2E p50 fue de 3,6 ms y la p99 de 9 ms.
- **Resultado:** 0 PubAck fallidos, 0 perdidos, **0 reinicios de NATS**.
- **Memoria pico:** NATS 65,7 MB (de 67,1: ya está en su techo normal), consumidor
  51 MB y PostgreSQL 80 MB.

**Arreglo de paso.** Un JSON con anidamiento extremo lanzaba `RecursionError`, que
no se capturaba. Habría tumbado al consumidor en cada entrega hasta agotar
`max_deliver`. Ahora es un mensaje inválido: se registra y recibe `term`.

## Revisión de código (errores lógicos corregidos)

Revisión del código completo después de las mejoras. Cada arreglo se comprobó en
vivo.

1. **El esquema bloqueaba la tabla en cada reconexión.**
   - **Problema:** `ALTER TABLE … ADD COLUMN IF NOT EXISTS` pide ACCESS EXCLUSIVE y
     `CREATE INDEX IF NOT EXISTS` pide SHARE, aunque todo ya exista. En el banco de
     pruebas, los dos esperaron a una transacción abierta (`lock timeout`).
   - **Efecto:** cada reconexión del consumidor detenía hasta 5 s
     (`statement_timeout`) las escrituras del otro consumidor y las lecturas. Además,
     no podía reconectarse mientras corría una verificación larga.
   - **Arreglo:** primero se revisa el catálogo, sin bloqueos. El esquema solo se
     aplica si falta algo, con `lock_timeout` de 3 s y una vez por proceso.
   - **Comprobado:** con una escritura abierta sobre `events`, el consumidor se
     reinicia e inserta 50/50 en 7 s. Al borrar un índice, lo vuelve a crear.
2. **La verificación ordenaba todas las filas de la prueba cada 2 s.**
   - **Problema:** la página la pedía durante todo el envío, y una prueba de 1 M
     eventos significaba un ordenamiento en disco por cada consulta (`work_mem`
     1 MB).
   - **Arreglo:** `?latencia=0` (solo conteos) mientras está en tránsito; la
     latencia se pide una vez, al completarse.
3. **El panel «Insertadas» de Grafana no era el total de la tabla.**
   - **Problema:** mostraba `poc_consumer_inserted_total`, que vuelve a cero con
     cada reinicio del consumidor (118 000 frente a 305 000 filas).
   - **Arreglo:** ahora es «Filas en events» (`pg_stat_user_tables_n_live_tup`), y
     la tarjeta de la página dice «Insertados desde el arranque».
4. **Los avisos de `max_deliver` no se registraban con el consumo pausado.**
   - **Problema:** solo el bucle principal reconectaba con PostgreSQL. Con el
     consumo pausado, tras una caída de la base, los avisos quedaban sin registrar
     hasta reanudar.
   - **Arreglo:** el bucle de avisos hace su propio ping.
   - **Comprobado:** con el consumo pausado y PostgreSQL reiniciado, el aviso se
     registra.
5. **La página no avisaba si el productor olvidaba la prueba en curso.**
   - **Problema:** si el productor se reiniciaba durante una prueba, la página la
     abandonaba sin decir nada, porque el mensaje se evaluaba después de borrar el
     estado.
   - **Arreglo:** ahora avisa en el panel y en el registro.
6. **Posible interbloqueo entre dos consumidores.**
   - **Problema:** dos consumidores podían insertar las mismas claves (duplicados
     sin `Nats-Msg-Id` reentregados) en orden opuesto. PostgreSQL resolvía el
     interbloqueo con un error y `nak`.
   - **Arreglo:** el lote se inserta ordenado por `event_id`.

**Limitaciones conocidas que quedan:**

- **Doble conteo en la verificación (raro).** Puede pasar si un COMMIT llegó a la
  base pero su respuesta no, y luego ese mensaje agotó `max_deliver`: estaría a la
  vez en `events` y en `events_rechazados`. La página lo muestra como «de más», no
  como pérdida. Para que fuera exacto, haría falta guardar `event_id` en
  `events_rechazados`.
- **Rechazos de una secuencia ya usada.** Si se borra solo el volumen de NATS (no
  el de PostgreSQL), las secuencias vuelven a empezar, y la clave única
  `(stream_seq, origen)` descartaría rechazos nuevos con una secuencia ya
  registrada. `podman-compose down -v` borra los dos volúmenes.

## Hallazgos

- **NATS crece con el tamaño del stream.** Con unos 180 000 mensajes guardados,
  usó 52–61 MB de sus 64 MiB:
  - 41 MB anónimos;
  - el resto, caché de archivos que el kernel recupera.

  Sin OOM. Cerca de `MaxBytes` (256 MiB) el margen se achica. Las salidas posibles
  están en ARQUITECTURA ("Hallazgo: con 64 MiB, NATS no aguanta…"). Con la carga
  personalizada, esto se volvió el límite principal (ver más abajo).
- **El productor es ahora el cuello de botella** del flujo completo, con unos
  5 000 ev/s por publicar de forma síncrona. El siguiente paso sería publicar de
  forma asíncrona con una ventana de PubAcks pendientes (`PublishAsync`).
- **Grafana sigue en el límite** (128 de 134 MB), como antes.
