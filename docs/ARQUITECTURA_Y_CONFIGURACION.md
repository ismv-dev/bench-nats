# Arquitectura y configuración de la PoC

## Alcance

Un solo nodo de NATS con JetStream (1 réplica, `storage: file`) y un PostgreSQL 17.
**El clúster de 3 nodos de NATS queda fuera de la PoC por memoria.** Tres
servidores con JetStream (≥ 64 MiB cada uno) no caben junto al resto en el
presupuesto de 400 MB. La alta disponibilidad se evalúa aparte. Lo que sí se
prueba es la del consumidor: dos instancias sobre el mismo durable
(`compose.escala.yaml`).

## Flujo y garantías

1. El productor publica cada evento en `poc.events.<tipo>` con la cabecera
   `Nats-Msg-Id = event_id`. JetStream descarta los duplicados dentro de
   `duplicate_window` (2 min). Cada evento lleva el `prueba_id` de la prueba que
   lo generó.
2. El consumidor `pg-writer` lee lotes de `lote` mensajes (10 por defecto,
   ajustable entre 1 y 100). Es un consumidor pull, durable, con
   `ack_policy: explicit`, `ack_wait: 10s`, `max_deliver: 10` y
   `max_ack_pending: 100`.
3. **COMMIT por lote** (por defecto, sin límite de velocidad): un
   `INSERT … VALUES (…), (…) ON CONFLICT (event_id) DO NOTHING RETURNING event_id`
   para todo el lote, un `COMMIT` y **después** un `ack` por mensaje.
   **COMMIT por mensaje** (con límite de velocidad o `commit_lote=false`): un
   INSERT, un COMMIT y un ack por mensaje.
   En los dos casos la entrega es at-least-once y la escritura idempotente, así
   que el efecto es exactly-once en la tabla.
4. Inválidos: se guardan en `events_rechazados` y, después del COMMIT, reciben
   `term`. Error de base: `nak` con 2 s de espera, y el lector se detiene hasta que
   PostgreSQL vuelve. Si un dato del lote es rechazado por PostgreSQL (clase 22,
   p. ej. desbordamiento numérico), el lote se reintenta de a un mensaje para
   aislar al culpable.
5. Mensajes que agotan `max_deliver`: JetStream publica
   `$JS.EVENT.ADVISORY.CONSUMER.MAX_DELIVERIES.EVENTS.pg-writer`. El stream
   `EVENTS_DLQ` captura ese aviso y el consumidor lo lee con el durable
   `dlq-writer`. Recupera el mensaje original del stream con `get_msg` y lo
   guarda en `events_rechazados` (origen `max_deliver`). Hace ack del aviso después
   del COMMIT, así que el registro también es at-least-once (y la clave única
   `(stream_seq, origen)` lo hace idempotente).

## Formato del evento

```json
{"event_id": "<uuid>", "prueba_id": "<uuid>", "tipo": "order.created", "cliente": "c-0042",
 "monto": 423.34, "enviado_ns": 1795653585862165748,
 "datos": {"origen": "erp"},          // opcional: carga personalizada (objeto, ≤ 8 KiB)
 "relleno": "Xk3_…"}                  // opcional: completa hasta tamano_bytes (≤ 16 KiB)
```

Sin campos opcionales, el evento ocupa 187–193 bytes; en JetStream, unos 283 por
mensaje, con el subject, la cabecera y los metadatos. El relleno sale de un
bloque de caracteres aleatorios que se genera una vez por prueba, tomado desde un
desplazamiento al azar. Así no se repite dentro del evento (no se comprime de
más) y no cuesta generar aleatorios por evento.

**Tope de caudal del productor** (`CAUDAL_MAX_MIB`, 4 por defecto). Si la tasa
pedida, o "sin pausa", superaría ese caudal con el tamaño de evento de la prueba,
el productor la baja a `caudal / tamaño`. El resumen lo informa en
`tasa_maxima`. Con eventos de menos de ~420 bytes el tope supera las 10 000 ev/s
y no se aplica.

## Stream y consumidores

| Parámetro | Valor |
|---|---|
| Stream | `EVENTS`, subjects `poc.events.>` |
| Almacenamiento | `FileStorage`, 1 réplica, `LimitsPolicy`, `DiscardOld` |
| Retención | `MaxAge 24h`, `MaxBytes 256 MiB` |
| Deduplicación | `Duplicates 2m` |
| Consumidor | `pg-writer`, pull durable, ack explícito |
| `ack_wait` / `max_deliver` / `max_ack_pending` | 10 s / 10 / 100 |
| Stream de avisos | `EVENTS_DLQ`, subject `$JS.EVENT.ADVISORY.CONSUMER.MAX_DELIVERIES.EVENTS.*`, `FileStorage`, `MaxAge 7d`, `MaxBytes 16 MiB` |
| Consumidor de avisos | `dlq-writer`, pull durable, ack explícito, sin límite de entregas |
| JetStream (servidor) | `max_memory_store 16MB`, `max_file_store 1GB`, `store_dir /data` |

El productor crea los dos streams al arrancar (`CreateOrUpdateStream`). El
consumidor crea sus dos durables.

## Esquema de PostgreSQL

`infra/init.sql` crea el esquema en un volumen nuevo. Al conectar por primera vez,
el consumidor revisa el catálogo (`to_regclass`, `pg_attribute`); esa consulta no
toma bloqueos sobre las tablas. Si falta alguna pieza, aplica el mismo esquema:

- `CREATE … IF NOT EXISTS` y `ADD COLUMN IF NOT EXISTS`;
- bajo `pg_advisory_xact_lock`, para que dos consumidores no choquen;
- con `lock_timeout` de 3 s.

Así, un volumen `pg-data` de una versión anterior queda al día sin borrarlo. Se
revisa antes porque esas sentencias bloquean aunque todo ya exista: `ADD COLUMN IF
NOT EXISTS` pide ACCESS EXCLUSIVE y `CREATE INDEX IF NOT EXISTS` pide SHARE.
Aplicadas en cada reconexión, frenarían las escrituras del otro consumidor.
`tests/test_compose_budget.py` comprueba que los dos esquemas sean idénticos.

| Tabla | Columnas clave | Índices |
|---|---|---|
| `events` | `event_id uuid PK`, `stream_seq`, `tipo`, `cliente`, `monto numeric(12,2)`, `enviado_ns`, `prueba_id uuid`, `datos jsonb`, `relleno text`, `bytes integer` (tamaño del mensaje), `insertado_en` (`clock_timestamp()` al insertar) | `insertado_en DESC`, `prueba_id` |
| `events_rechazados` | `stream_seq`, `origen` (`term` \| `max_deliver`), `motivo`, `entregas`, `prueba_id`, `payload bytea` (hasta 8 KiB), `rechazado_en`; `UNIQUE (stream_seq, origen)` | `prueba_id` |

**Verificación de una prueba** (`GET /api/verificacion/{prueba_id}`). Cuenta las
filas de `events` y de `events_rechazados` con ese `prueba_id`, y calcula la
latencia extremo a extremo de la prueba en la propia base:

```
insertado_en − enviado_ns  →  percentile_disc(0.5, 0.95, 0.99) y máx.
```

Usa una conexión propia con `statement_timeout` de 20 s, para que una prueba de
un millón de filas no bloquee las lecturas de la página. Con `?latencia=0` solo
cuenta filas, sin ordenar. Es lo que pide la página mientras la prueba está en
tránsito; la latencia la pide una sola vez, cuando la prueba está completa. La página la considera
completa cuando `en_pg + rechazados = publicados`.

## Límites de recursos

`mem_limit` igual a `memswap_limit` (sin swap). Suma del PoC base: **320 MiB = 335,5 MB** (< 400 MB).

| Servicio | Imagen | Límite | Ajustes | Uso medido* |
|---|---|---|---|---|
| postgres | `postgres:17-alpine` | 128 MiB | `shared_buffers=24MB`, `max_connections=10`, `work_mem=1MB`, `statement_timeout=5000` | 32–64 MB |
| nats | `nats:latest` | 64 MiB | `GOMEMLIMIT=48MiB` | 37–61 MB (ver hallazgo) |
| consumer | `python:3.12-slim` | 80 MiB | `MALLOC_ARENA_MAX=2` | 39–47 MB |
| producer | `scratch` (Go estático) | 32 MiB | `GOMEMLIMIT=24MiB` | 7–10 MB |
| web | `nginx:alpine` | 16 MiB | `worker_processes 1` | 2,5–3,5 MB |

Overlay de observabilidad (`compose.observability.yaml`), con presupuesto aparte: **240 MiB**. Con el base, 560 MiB = 587 MB.

| Servicio | Límite | Uso medido* |
|---|---|---|
| prometheus | 64 MiB (`GOMEMLIMIT=48MiB`, retención 6 h) | 51–58 MB |
| grafana | 128 MiB (`GOMEMLIMIT=100MiB`, plugins backend sin usar desactivados) | 124–133 MB (en el límite: con el dashboard abierto en un navegador toca `memory.max`, sin OOM) |
| nats-exporter | 24 MiB | 15–20 MB |
| postgres-exporter | 24 MiB | 11–17 MB |

Overlay de escala (`compose.escala.yaml`): `consumer` y `consumer-2` a 64 MiB
cada uno. Total **368 MiB = 385,9 MB** (< 400 MB). Medido: 39 y 40 MB.

\* `podman stats` en WSL2 (Fedora 44) con podman 5.8.9 rootless, 2026-11-25,
durante las pruebas de integración y el benchmark.

Grafana 13 arranca un proceso por cada plugin backend incluido, de 20 a 40 MB cada
uno. Con todos activos murió por OOM en 128 MiB al cargar el dashboard. Con
`GF_PLUGINS_DISABLE_PLUGINS`, solo `prometheus` queda activo y aguantó 420 consultas.
Si en otra máquina se reinicia, se sube a 192 MiB / `GOMEMLIMIT=160MiB` (overlay de 304 MiB).

**Hallazgo: con 64 MiB, NATS no aguanta más de ~4 MiB/s sostenidos.** Su memoria
depende del caudal en bytes/s, no del número de mensajes ni del tamaño del
evento.

- **Causa:** el almacenamiento en disco de JetStream trabaja con bloques de 8 MB
  y mantiene en memoria el que escribe y los que lee el consumidor.
- **Estado normal:** en reposo y a caudal bajo, NATS ronda 52–64 MB (el heap de Go
  crece hasta `GOMEMLIMIT=48MiB`, más el runtime y la caché de archivos).

Con escritura y lectura a la vez (el consumidor activo), medido con eventos de
16 KiB:

| Caudal sostenido | 64 MiB (actual) | 112 MiB (prueba) |
|---|---|---|
| 2 MiB/s (128 ev/s), 60 s | sin reinicios | — |
| 4 MiB/s (256 ev/s), 60 s | sin reinicios (pico de 64 MB) | — |
| 8 MiB/s (512 ev/s), 60 s | 4 reinicios por OOM en cada corrida (también con `GOMEMLIMIT=36MiB`) | — |
| 16 MiB/s | reinicios por OOM | — |
| 32 MiB/s | — | reinicios por OOM |

Publicar con el consumo pausado no lo tumbó, ni siquiera a 75 MB/s. Tampoco se
perdió ningún evento: JetStream guarda en disco, el productor cuenta como
«fallidos» los PubAck que no llegaron y la verificación dio completa. Aun así, un
OOM corta el servicio varios segundos.

Por eso el productor limita el caudal a 4 MiB/s (`CAUDAL_MAX_MIB`) y cada evento
a 16 KiB. Para probar caudales mayores hay que subir `nats`. Por ejemplo, 112 MiB
(`GOMEMLIMIT=88MiB`) deja el stack base en 368 MiB = 385,9 MB, todavía bajo
400 MB, pero entonces `compose.escala.yaml` ya no cabe sin bajar otros límites.

## Healthchecks y orden de arranque

| Servicio | Healthcheck | Sano cuando |
|---|---|---|
| postgres | `pg_isready` | acepta conexiones |
| producer | `/producer -healthcheck` (la imagen es `scratch`: el binario hace el GET) | `/healthz` 200: hay conexión con NATS |
| consumer | `python -I -S /srv/app/healthcheck.py` (solo `socket`, ~10 MB transitorios) | `/healthz` 200: hay conexión con NATS |

`consumer` espera a `postgres` sano y `web` espera a `producer` y `consumer` sanos
(`depends_on … condition: service_healthy`, soportado por podman-compose ≥ 1.1).
PostgreSQL caído no marca al consumidor como enfermo: sigue vivo, deja de leer y
lo informa en `/healthz` (`"pg": false`).

Los healthchecks de podman rootless se programan con temporizadores de systemd. Sin
systemd (p. ej. WSL sin `systemd=true`) no se ejecutan solos, los servicios no
llegan a `healthy` y `web` no arrancaría. `scripts/verificar-fedora.sh` lo comprueba.

## Versiones fijadas

- `nats.go v1.49.0`: es la última que declara `go 1.24`. Desde v1.50 se exige
  Go ≥ 1.25 y desde v1.54, Go ≥ 1.26, así que `go mod tidy` sin versión fijada
  falla con `golang:1.24`.
- Consumidor: `nats-py>=2.7,<3`, `psycopg[binary]>=3.1,<4`, `aiohttp>=3.9,<4`
  (probado con 2.17.0, 3.3.9 y 3.14.5).

## Endpoints

Publicados solo en `127.0.0.1`.

| Puerto | Servicio | Rutas |
|---|---|---|
| 8080 | web (nginx) | `/` (página); `/api/prueba*` y `/api/cola` → productor; `/api/consumidor`, `/api/consumo`, `/api/metricas`, `/api/fallas`, `/api/rechazados`, `/api/verificacion/{uuid}` → consumidor |
| 8091 | producer | `POST /api/prueba`, `GET /api/prueba/{id}`, `POST /api/prueba/detener`, `GET /api/cola`, `GET /metrics`, `GET /healthz` |
| 8090 | consumer | `GET /api/consumidor`, `POST /api/consumo`, `GET /api/metricas`, `POST /api/fallas`, `GET /api/verificacion/{prueba_id}`, `GET /api/rechazados`, `GET /metrics`, `GET /healthz` |
| 8092 | consumer-2 (overlay de escala) | las mismas que 8090 |
| 9090 | prometheus (overlay) | UI y API |
| 3000 | grafana (overlay) | dashboard "PoC NATS" |

Internos (sin publicar): NATS 4222 (cliente) y 8222 (monitorización),
PostgreSQL 5432, nats-exporter 7777, postgres-exporter 9187.

nginx usa `resolver <DNS del contenedor> valid=2s` con `proxy_pass $up`. El
comando del servicio toma el DNS de `/etc/resolv.conf` y lo escribe en la
plantilla `web/nginx.tpl` (`/etc/nginx/nginx.conf` completo, para fijar
`worker_processes 1`). Así nginx vuelve a resolver si un servicio se reinicia
con otra IP. La ruta de verificación tiene `proxy_read_timeout 30s` y su regex
va entre comillas, porque contiene llaves (`{36}`).

## Métricas nuevas del consumidor

| Métrica | Tipo | Qué cuenta |
|---|---|---|
| `poc_consumer_rejected_total` | counter | inválidos registrados antes del term |
| `poc_consumer_max_deliveries_total` | counter | mensajes que agotaron max_deliver, registrados desde `EVENTS_DLQ` |
| `poc_consumer_batch_commits_total` | counter | transacciones de lote confirmadas |
| `poc_consumer_batch_fallbacks_total` | counter | lotes reintentados de a uno por un dato inválido |
| `poc_consumer_batch_size` | gauge | mensajes por fetch |
| `poc_consumer_batch_commit` | gauge | 1 = COMMIT por lote, 0 = por mensaje |
