# PoC NATS JetStream (Go → NATS → Python → PostgreSQL) Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Un stack podman-compose de menos de 400 MB donde un productor Go publica en JetStream, un consumidor Python guarda en PostgreSQL con ack tras el commit, y una página web lanza pruebas, pausa el consumo y grafica la cola en vivo. Un archivo compose aparte agrega Prometheus y Grafana (con exportadores de NATS y PostgreSQL) para más métricas y visualizaciones.

**Architecture:** La lógica de cada servicio vive en un módulo sin dependencias de terceros (`internal/runner` en Go, `app/core.py` en Python) detrás de interfaces (`Publisher`, `Db`, `Msg`). Eso permite probarla aquí con dobles. Los adaptadores finos con `nats.go`, `nats-py`, `psycopg` y `aiohttp` se verifican en Fedora con las pruebas de integración. La cola se lee desde el productor (independiente del consumidor) para que siga visible cuando el consumidor está caído.

**Tech Stack:** Go 1.24 (`nats.go` paquete `jetstream`), Python 3.12 (`nats-py`, `psycopg[binary]`, `aiohttp`), PostgreSQL 17, NATS server, nginx, podman-compose; solo en el archivo de observabilidad: Prometheus, Grafana, `prometheus-nats-exporter`, `postgres-exporter`.

**Spec:** `docs/superpowers/specs/2026-11-25-poc-spec.md` (diseño de contexto: `docs/superpowers/specs/2026-11-25-nats-jetstream-evaluation-design.md` y `ARQUITECTURA_Y_CONFIGURACION.md`).

## Global Constraints

- Todo en contenedores con `podman-compose`; Fedora, podman rootless, montajes con `:Z`.
- Menos de 400 MB de RAM **para el PoC base** (`compose.yaml`): la suma de `mem_limit` es 320 MiB = 335,5 MB (postgres 128m, nats 64m, consumer 80m, producer 32m, web 16m).
- Observabilidad opcional en `compose.observability.yaml`, con presupuesto propio (decisión del usuario): prometheus 64m, grafana 128m, nats-exporter 24m, postgres-exporter 24m = 240 MiB. Con todo encendido son 560 MiB = 587 MB. Se activa con `podman-compose -f compose.yaml -f compose.observability.yaml up -d`.
- NATS con JetStream y persistencia en disco (`storage: file`), 1 nodo, 1 réplica. PostgreSQL.
- Stream `EVENTS`, subjects `poc.events.>`; evento publicado en `poc.events.<tipo>` con tipo en {`user.signup`, `order.created`, `order.paid`}; durable pull `pg-writer`; tabla `events`.
- Productor Go: publica con `Nats-Msg-Id` (deduplicación de JetStream, `duplicate_window` 2 min).
- Consumidor Python: durable de tipo pull, ack explícito, **ack solo después del commit**; entrega at-least-once.
- Idempotencia en PostgreSQL: `event_id uuid PRIMARY KEY` + `INSERT … ON CONFLICT (event_id) DO NOTHING`.
- Puertos solo en `127.0.0.1`: web 8080, productor 8091, consumidor 8090.
- Sin commits ni push salvo que el usuario lo pida (el proyecto no es un repo git).
- Aquí no hay acceso a los registros de paquetes ni a podman: solo se pueden ejecutar pruebas que usen la biblioteca estándar de Go y Python.

## Review Focus

1. Mensaje con JSON inválido o campos faltantes (poison message): no debe reentregarse en bucle. Se espera `term`, sin insertar. → Task 4.
2. PostgreSQL caído o con timeout durante un lote: el consumidor no se cae, hace `nak` con espera y no pierde mensajes. → Task 4 y Task 8.
3. Pausa con un lote ya leído: los mensajes restantes del lote vuelven a la cola (`nak`), ninguno se ackea. → Task 4.
4. Lanzar una segunda prueba mientras otra corre, o parámetros extremos: se espera 409 o 400, no un fallo. → Tasks 2 y 3.
5. Prueba grande sin pausa (`tasa = 0`, 1 000 000 de eventos): el productor no acumula memoria sin límite (tope 32 MiB). → Task 2.

---

## File Structure

```
compose.yaml
infra/nats.conf            infra/init.sql
producer/go.mod            producer/Containerfile
producer/cmd/producer/main.go
producer/internal/runner/{runner.go,runner_test.go}     # lógica de pruebas (sin deps)
producer/internal/api/{server.go,server_test.go}        # HTTP (sin deps)
producer/internal/natsx/natsx.go                        # adaptador nats.go (Publisher, QueueReader)
consumer/Containerfile     consumer/requirements.txt
consumer/app/core.py       consumer/app/db.py           consumer/app/main.py
consumer/tests/test_core.py
web/nginx.tpl              web/index.html  web/app.js  web/style.css
tests/test_compose_budget.py   tests/integration.py
README.md
compose.observability.yaml                              # Prometheus, Grafana y exportadores (opcional)
observability/prometheus.yml
observability/grafana/provisioning/{datasources,dashboards}/*.yml
observability/grafana/dashboards/poc-nats.json
producer/internal/api/metrics.go (+ metrics_test.go)    # GET /metrics del productor
consumer/app/prom.py  consumer/tests/test_prom.py       # GET /metrics del consumidor
```

---

### Task 1: Compose, NATS, PostgreSQL y presupuesto de memoria

**Files:**
- Create: `compose.yaml`, `infra/nats.conf`, `infra/init.sql`
- Test: `tests/test_compose_budget.py`

**Interfaces:**
- Produces (lo usan todas las tareas): servicios `nats`, `postgres`, `producer`, `consumer`, `web`; variables de entorno `NATS_URL=nats://nats:4222`, `PG_DSN=postgresql://poc:poc@postgres:5432/poc`, `ACK_WAIT_S=10`, `NAK_DELAY_S=2`, `BATCH=10`, `LISTEN` (`:8091` productor, `0.0.0.0:8090` consumidor); tabla `events(event_id uuid PRIMARY KEY, stream_seq bigint, tipo text NOT NULL, cliente text NOT NULL, monto numeric(12,2), enviado_ns bigint, insertado_en timestamptz NOT NULL DEFAULT now())` con índice `events_insertado_idx` sobre `insertado_en DESC`.

- [ ] **Step 1: Escribir las pruebas de presupuesto** en `tests/test_compose_budget.py` (stdlib, extrae `mem_limit` de `compose.yaml` con regex por servicio):
  - `test_every_service_has_mem_limit`: los 5 servicios tienen `mem_limit`.
  - `test_sum_of_mem_limits_under_400_mb`: suma en bytes `< 400 * 10**6`.
  - `test_ports_bound_to_localhost`: todo puerto publicado empieza con `127.0.0.1:`.
  - `test_nats_persists_to_disk`: `infra/nats.conf` contiene `store_dir` y un volumen `nats-data` montado en `/data`.
- [ ] **Step 2: Verificar que falla.** Run: `python3 -m unittest tests.test_compose_budget -v`. Expected: FAIL (no existe `compose.yaml`).
- [ ] **Step 3: Escribir `compose.yaml`** con `mem_limit` y `memswap_limit` iguales: postgres `128m` (imagen `docker.io/library/postgres:17-alpine`, comando `-c shared_buffers=24MB -c max_connections=10 -c work_mem=1MB -c statement_timeout=5000`, `init.sql` en `/docker-entrypoint-initdb.d/` con `:ro,Z`, volumen `pg-data`), nats `64m` (`docker.io/library/nats:latest`, `-c /etc/nats/nats.conf`, `GOMEMLIMIT=48MiB`, volumen `nats-data:/data:Z`), consumer `80m` (`MALLOC_ARENA_MAX=2`, `restart: on-failure`), producer `32m` (`GOMEMLIMIT=24MiB`), web `16m` (`docker.io/library/nginx:alpine`, ver Task 6). Pruebas de caída usan `podman stop`, así que `consumer` no debe depender de `restart: always`.
- [ ] **Step 4: Escribir `infra/nats.conf`** (`listen 0.0.0.0:4222`, `http 0.0.0.0:8222`, `jetstream { store_dir: /data, max_memory_store: 16MB, max_file_store: 1GB }`) y `infra/init.sql` con la tabla de Interfaces.
- [ ] **Step 5: Verificar.** Run: `python3 -m unittest tests.test_compose_budget -v`. Expected: 4 tests PASS.

---

### Task 2: Productor Go — lógica de pruebas (`internal/runner`)

**Files:**
- Create: `producer/go.mod` (`module nats-poc/producer`, `go 1.24`), `producer/internal/runner/runner.go`
- Test: `producer/internal/runner/runner_test.go`

**Interfaces:**
- Produces:
  - `type Publisher interface { Publish(ctx context.Context, subject, msgID string, data []byte, sendMsgID bool) (PubResult, error) }`
  - `type PubResult struct { Seq uint64; Duplicate bool }`
  - `type Params struct { Eventos, Tasa, DuplicarCada int; DuplicarSinMsgID bool }`; `func (p Params) Validate() error` (Eventos 1..1_000_000; Tasa 0..10_000 con 0 = sin pausa; DuplicarCada >= 0).
  - `type Percentiles struct { P50, P95, P99, Max float64 }` (milisegundos, nearest-rank).
  - `type Summary struct { ID, Estado string; Solicitados, Publicados, DuplicadosEnviados, DuplicadosDescartados, Fallidos, MuestrasLatencia int; TasaReal float64; LatAck Percentiles; InicioNs, FinNs int64 }` con `Estado` en {`corriendo`,`terminada`,`detenida`}.
  - `var ErrBusy = errors.New("ya hay una prueba en curso")`
  - `func NewManager(pub Publisher) *Manager`; `func (m *Manager) Start(p Params) (string, error)`; `func (m *Manager) Stop()`; `func (m *Manager) Get(id string) (Summary, bool)`.
  - Payload JSON de cada evento: `{"event_id","tipo","cliente","monto","enviado_ns"}`; subject `poc.events.<tipo>`.

- [ ] **Step 1: Escribir las pruebas** (`fakePublisher` que registra llamadas, marca `Duplicate=true` cuando se repite un `msgID` con `sendMsgID=true`, y admite error cada N llamadas o bloqueo):
  - `TestValidate`: rechaza Eventos=0, Eventos=1_000_001, Tasa=-1, Tasa=10_001, DuplicarCada=-1; acepta Eventos=100, Tasa=0.
  - `TestPublishesAllEventsWithUniqueMsgIDs`: Eventos=100, Tasa=0 → 100 publicaciones con 100 `msgID` distintos, `Publicados==100`, `Estado=="terminada"`.
  - `TestSubjectFormat`: cada subject coincide con `^poc\.events\.(user\.signup|order\.created|order\.paid)$`.
  - `TestPayloadShape`: JSON con `event_id` UUID v4, `cliente` `^c-\d{4}$`, `monto` entre 0 y 1000 con 2 decimales, `enviado_ns > 0`, `event_id == msgID`.
  - `TestDuplicateEveryN`: Eventos=100, DuplicarCada=5 → 120 llamadas, `DuplicadosEnviados==20`, `DuplicadosDescartados==20`, `Publicados==100`.
  - `TestDuplicateWithoutMsgID`: DuplicarSinMsgID=true → `DuplicadosEnviados==20`, `DuplicadosDescartados==0`, y los 20 extras repiten el `event_id` de su original.
  - `TestFailedPublishCounted`: error cada 10 llamadas con Eventos=100 → `Fallidos==10`, `Publicados==90`, la prueba termina.
  - `TestBusyReturnsErrBusy`: con un publicador bloqueado, `Start` devuelve `ErrBusy`; tras `Stop`, un nuevo `Start` funciona y el estado previo queda `detenida`.
  - `TestPacing`: Tasa=200, Eventos=40 → duración >= 150 ms y < 2 s.
  - `TestPercentiles`: latencias 1..100 ms → P50=50, P95=95, P99=99, Max=100.
  - `TestLatencySamplesBounded`: Eventos=60_000, Tasa=0 → `MuestrasLatencia <= 50_000` (reservorio acotado).
- [ ] **Step 2: Verificar que falla.** Run: `cd producer && go test ./internal/runner/ -v`. Expected: FAIL de compilación (paquete sin implementar).
- [ ] **Step 3: Implementar** las firmas de Interfaces en `runner.go`. Una prueba a la vez (un mutex en `Manager`). UUID v4 con `crypto/rand` (sin dependencias). Ritmo por agenda absoluta (`inicio + i*intervalo`), sin acumular eventos en memoria: se generan y publican de a uno. Latencias en un reservorio de 50 000 muestras.
- [ ] **Step 4: Verificar.** Run: `cd producer && go test ./internal/runner/ -v && gofmt -l .`. Expected: todas PASS, `gofmt` sin salida.

---

### Task 3: Productor Go — API HTTP, adaptador NATS e imagen

**Files:**
- Create: `producer/internal/api/server.go`, `producer/internal/natsx/natsx.go`, `producer/cmd/producer/main.go`, `producer/Containerfile`
- Test: `producer/internal/api/server_test.go`

**Interfaces:**
- Consumes: `runner.Manager`, `runner.Params`, `runner.Summary`, `runner.ErrBusy` (Task 2).
- Produces:
  - `type QueueInfo struct { StreamMsgs, LastSeq, NumPending, Confirmados uint64; NumAckPending, NumRedelivered int; ConsumerExiste bool; TsNs int64 }` y `type QueueReader interface { Queue(ctx context.Context) (QueueInfo, error) }`.
  - `func NewHandler(m *runner.Manager, q QueueReader) http.Handler` con rutas: `POST /api/prueba` (201 `{"id"}`, 400 con `{"error"}` en español, 409 si `ErrBusy`), `GET /api/prueba/{id}` (200 `Summary` / 404), `POST /api/prueba/detener` (204), `GET /api/cola` (200 `QueueInfo`), `GET /healthz`. Claves JSON del `POST`: `eventos`, `tasa`, `duplicar_cada`, `duplicar_sin_msgid`.
  - Adaptador `natsx`: `func Connect(url string) (*Adapter, error)` (reintenta con espera hasta 60 s), `func (a *Adapter) EnsureStream(ctx) error` (`EVENTS`, `poc.events.>`, `FileStorage`, `Replicas 1`, `LimitsPolicy`, `MaxAge 24h`, `MaxBytes 256 MiB`, `Duplicates 2m`), `Publish` (usa `jetstream.WithMsgID` solo si `sendMsgID`, timeout 5 s) y `Queue` (consumidor `pg-writer` ausente → `ConsumerExiste=false` con ceros).
  - `Confirmados = LastSeq - NumPending - NumAckPending`, nunca negativo.

- [ ] **Step 1: Escribir las pruebas** con `httptest` y dobles de `Publisher` y `QueueReader`:
  - `TestPostPruebaCreated`: cuerpo válido → 201 y `id` no vacío.
  - `TestPostPruebaValidation`: `eventos=0` → 400 con mensaje que menciona "eventos"; JSON roto → 400.
  - `TestPostPruebaBusy`: segunda prueba con la primera en curso → 409.
  - `TestGetPruebaNotFound`: id inexistente → 404.
  - `TestGetColaConfirmados`: `LastSeq=100, NumPending=30, NumAckPending=10` → `Confirmados==60`; `NumPending>LastSeq` → `Confirmados==0`.
  - `TestGetColaWithoutConsumer`: lector con `ConsumerExiste=false` → 200 y `NumPending==0`.
- [ ] **Step 2: Verificar que falla.** Run: `cd producer && go test ./internal/api/ -v`. Expected: FAIL de compilación.
- [ ] **Step 3: Implementar `server.go`** con `net/http` (patrones de ruta de Go 1.22+). La conversión a `Confirmados` vive en `server.go` para poder probarla sin NATS.
- [ ] **Step 4: Verificar.** Run: `cd producer && go test ./internal/... -v && gofmt -l .`. Expected: PASS y `gofmt` sin salida.
- [ ] **Step 5: Escribir `natsx.go`, `main.go` y `Containerfile`.** `main.go`: lee `NATS_URL` y `LISTEN` (por defecto `:8091`), conecta, `EnsureStream`, sirve `NewHandler`. `Containerfile` multi-stage: `golang:1.24-alpine` con `go mod tidy` y `CGO_ENABLED=0 go build -ldflags="-s -w"`, imagen final `scratch`. Esta parte no se puede compilar aquí (falta `nats.go`); se verifica en Task 8. Verificación local: `gofmt -e producer/internal/natsx/natsx.go producer/cmd/producer/main.go` sin errores de sintaxis.

---

### Task 4: Consumidor Python — lógica (`app/core.py`)

**Files:**
- Create: `consumer/app/core.py`
- Test: `consumer/tests/test_core.py`

**Interfaces:**
- Produces (stdlib únicamente):
  - `class InvalidEvent(Exception)`, `class DbError(Exception)`.
  - `@dataclass class Event: event_id: str; tipo: str; cliente: str; monto: float; enviado_ns: int` y `def parse_event(data: bytes) -> Event` (lanza `InvalidEvent` si el JSON es inválido, falta un campo o `event_id` no es UUID).
  - `class Faults`: `set(modo: str, cantidad: int)` con modos `ninguno`, `sin_ack`, `crash`, `db_error` (otro modo o cantidad < 0 → `ValueError`); `take(modo: str) -> bool` consume una unidad si el modo activo coincide; `estado() -> dict`.
  - `class Controls`: atributos `paused: bool`, `rate: int` (0 = sin límite); `set_rate(n: int)` (n < 0 → `ValueError`).
  - `class Metrics`: contadores `inserted, duplicates_absorbed, redelivered, acked, naked, termed, errors`, `last_ack_ns`; `record_latency(ms: float)` (últimas 1000); `snapshot() -> dict` con `p50, p95, p99` por nearest-rank.
  - Protocolos: `Db.insert_event(ev: Event, stream_seq: int) -> bool` (`True` si insertó, `False` si ya existía; hace `COMMIT` antes de volver; lanza `DbError`); `Msg` con `data: bytes`, `num_delivered: int`, `stream_seq: int`, `async ack()`, `async nak(delay: float)`, `async term()`.
  - `async def handle_message(msg, db, faults, metrics, now_ns, crash, nak_delay=2.0) -> str` devuelve `"acked" | "naked" | "termed" | "sin_ack"`. Orden: parsear (inválido → `term`) → `faults.take("db_error")` o `DbError` (→ `nak(nak_delay)`) → `insert_event` → métricas → `crash()` si `faults.take("crash")` → sin `ack` si `faults.take("sin_ack")` → `ack`.
  - `async def process_batch(msgs, db, faults, metrics, controls, now_ns, crash, sleep, nak_delay=2.0) -> None`: antes de cada mensaje, si `controls.paused`, hace `nak(0)` a todos los restantes y termina; si `controls.rate > 0`, espera `sleep(1/rate)` entre mensajes.
  - `def apply_consumo(controls, body: dict) -> tuple[int, dict]` y `def apply_fallas(faults, body: dict) -> tuple[int, dict]`: validan y devuelven `(200, estado)` o `(400, {"error": ...})`. Claves de `apply_consumo`: `pausado` (bool), `velocidad` (int >= 0).

- [ ] **Step 1: Escribir las pruebas** (`unittest` + `asyncio.run`, con `FakeMsg`, `FakeDb` que añade `"commit"` a un `log` compartido y `FakeMsg.ack` que añade `"ack"`):
  - `test_parse_event_ok`, `test_parse_event_invalid_json_raises`, `test_parse_event_missing_field_raises`, `test_parse_event_bad_uuid_raises`.
  - `test_ack_happens_after_commit`: `log == ["commit", "ack"]`.
  - `test_db_error_naks_without_ack`: `DbError` → `nak(delay=2.0)`, sin `ack`, `metrics.errors == 1`, resultado `"naked"`.
  - `test_duplicate_is_absorbed_and_acked`: `insert_event` devuelve `False` → igual hay `ack`, `duplicates_absorbed == 1`, `inserted == 0`.
  - `test_redelivery_counted`: `num_delivered=2` → `redelivered == 1`.
  - `test_invalid_message_is_termed`: `data=b"nope"` → `term()` llamado, sin inserción, sin `ack` ni `nak`, `termed == 1` (Review Focus 1).
  - `test_fault_sin_ack`: `set("sin_ack", 2)` con 3 mensajes → los dos primeros hacen `commit` sin `ack` ni `nak` (resultado `"sin_ack"`), el tercero se ackea.
  - `test_fault_crash_runs_after_commit_before_ack`: `log == ["commit", "crash"]` y sin `ack`.
  - `test_fault_db_error_skips_commit`: `set("db_error", 1)` → `log` no contiene `"commit"` y el mensaje recibe `nak`.
  - `test_latency_recorded_in_ms` y `test_percentiles_nearest_rank` (1..100 → p50=50, p95=95, p99=99).
  - `test_pause_naks_remaining_in_batch`: el `Controls.paused` pasa a `True` tras el primer mensaje de un lote de 5 → 1 `ack`, 4 `nak(0)`, ningún otro `ack` (Review Focus 3).
  - `test_rate_limit_sleeps`: `rate=10` → `sleep` llamado con `0.1` entre mensajes.
  - `test_apply_consumo_validation`: `velocidad=-1` → 400; `{"pausado": True}` → 200 con `pausado: True`.
  - `test_apply_fallas_validation`: modo desconocido → 400; `{"modo":"sin_ack","cantidad":5}` → 200.
- [ ] **Step 2: Verificar que falla.** Run: `cd consumer && python3 -m unittest discover -s tests -v`. Expected: FAIL (`ModuleNotFoundError: app.core`).
- [ ] **Step 3: Implementar `core.py`** con las firmas de Interfaces. `crash` y `sleep` se inyectan (en producción: `os._exit(137)` y `asyncio.sleep`).
- [ ] **Step 4: Verificar.** Run: `cd consumer && python3 -m unittest discover -s tests -v`. Expected: todas PASS.

---

### Task 5: Consumidor Python — PostgreSQL, NATS, HTTP e imagen

**Files:**
- Create: `consumer/app/db.py`, `consumer/app/main.py`, `consumer/requirements.txt`, `consumer/Containerfile`

**Interfaces:**
- Consumes: todo `core.py` (Task 4); tabla `events` (Task 1).
- Produces:
  - `class PgDb(dsn: str)` que implementa `Db`: `insert_event` ejecuta `INSERT INTO events (event_id, stream_seq, tipo, cliente, monto, enviado_ns) VALUES (…) ON CONFLICT (event_id) DO NOTHING`, hace `commit` y devuelve `cursor.rowcount == 1`; ante `psycopg.Error` hace `rollback`, descarta la conexión (se reabre en la siguiente llamada) y lanza `DbError`. También `async recent(limit: int = 10) -> list[dict]` (`stream_seq, tipo, cliente, monto, insertado_en`, más recientes primero) y `async count() -> int`.
  - HTTP (`aiohttp`, `0.0.0.0:8090`): `GET /api/consumidor` → `{"filas": [...], "total_filas", "pausado", "velocidad", "conectado_pg"}`; `POST /api/consumo` (`apply_consumo`); `GET /api/metricas` → `Metrics.snapshot()` más `fallas`; `POST /api/fallas` (`apply_fallas`); `GET /healthz`.
  - Bucle principal: `pull_subscribe("poc.events.>", durable="pg-writer", stream="EVENTS", config=ConsumerConfig(ack_policy=EXPLICIT, ack_wait=ACK_WAIT_S, max_deliver=10, max_ack_pending=100))`; espera con reintento si el stream aún no existe; `fetch(BATCH, timeout=1)` ignorando `TimeoutError`; si `controls.paused`, duerme 0,2 s sin leer; llama `process_batch`.

- [ ] **Step 1: Escribir `requirements.txt`** (`nats-py>=2.7`, `psycopg[binary]>=3.1`, `aiohttp>=3.9`) y `Containerfile` (`python:3.12-slim`, `pip install --no-cache-dir`, `PYTHONUNBUFFERED=1`, `CMD ["python","-m","app.main"]`).
- [ ] **Step 2: Implementar `db.py` y `main.py`** según Interfaces. `main.py` lee `NATS_URL`, `PG_DSN`, `ACK_WAIT_S`, `NAK_DELAY_S`, `BATCH`. El campo `monto` se envía como `Decimal`. `crash=lambda: os._exit(137)`.
- [ ] **Step 3: Verificar lo verificable aquí.** Run: `cd consumer && python3 -m py_compile app/core.py app/db.py app/main.py && python3 -m unittest discover -s tests -v`. Expected: sin errores y todas PASS. La ejecución real (`nats-py`, `psycopg`, `aiohttp`) se verifica en Task 8.

---

### Task 6: Página web (nginx)

**Files:**
- Create: `web/nginx.tpl`, `web/index.html`, `web/app.js`, `web/style.css`
- Modify: `compose.yaml` (servicio `web`: `command` que sustituye el servidor DNS)

**Interfaces:**
- Consumes: endpoints del productor (`POST /api/prueba`, `GET /api/prueba/{id}`, `POST /api/prueba/detener`, `GET /api/cola`) y del consumidor (`GET /api/consumidor`, `POST /api/consumo`, `GET /api/metricas`, `POST /api/fallas`).
- Produces: proxy nginx en `:80` (publicado en `127.0.0.1:8080`). `/api/prueba*` y `/api/cola` van a `producer:8091`; `/api/consumidor`, `/api/consumo`, `/api/metricas`, `/api/fallas` a `consumer:8090`. Las rutas usan `set $up …; proxy_pass $up;` con `resolver __NS__ valid=2s;`. El `command` del servicio toma el DNS de `/etc/resolv.conf`, sustituye `__NS__` en `nginx.tpl`, lo escribe en `/etc/nginx/conf.d/default.conf` y arranca nginx. Así el proxy sigue funcionando si el consumidor se detiene y vuelve con otra IP.

- [ ] **Step 1: Escribir `index.html`/`style.css`** con: formulario "Lanzar prueba" (eventos, tasa, duplicar cada N, casilla "duplicar sin Msg-Id", Lanzar, Detener, barra de progreso y resumen); "Consumo" (velocidad, Cambiar velocidad, Pausar/Reanudar, estado); "Fallas" (modo `sin_ack`/`crash`/`db_error`, cantidad, Aplicar); número grande de mensajes en la cola con pico de los últimos 3 min; dos gráficos de canvas (cola = pendientes + sin ack; ritmo = publicados/s y confirmados/s); tabla "Últimas filas en PostgreSQL".
- [ ] **Step 2: Escribir `app.js`** (sin librerías externas). Sondeo cada 1 s de `/api/cola` (conserva 180 muestras); `publicados/s = Δ LastSeq`, `confirmados/s = Δ Confirmados`; sondeo de `/api/consumidor` cada 2 s. Si el consumidor no responde (502/timeout), muestra "consumidor caído" y la cola sigue graficándose. Los errores 400/409 de la API se muestran como texto.
- [ ] **Step 3: Escribir `nginx.tpl` y el `command` del servicio `web`.**
- [ ] **Step 4: Verificar lo verificable aquí.** Run: `node --check web/app.js` si hay `node`; si no, revisión de sintaxis con `python3 -c "import html.parser,sys; html.parser.HTMLParser().feed(open('web/index.html').read())"`. Expected: sin errores. El comportamiento visual se verifica en Task 8.

---

### Task 7: Observabilidad opcional (Prometheus + Grafana)

**Files:**
- Create: `compose.observability.yaml`, `observability/prometheus.yml`, `observability/grafana/provisioning/datasources/prometheus.yml`, `observability/grafana/provisioning/dashboards/dashboards.yml`, `observability/grafana/dashboards/poc-nats.json`, `producer/internal/api/metrics.go`, `consumer/app/prom.py`
- Modify: `producer/internal/runner/runner.go` (totales acumulados), `producer/internal/api/server.go` (ruta `GET /metrics`), `consumer/app/core.py` (histograma en `Metrics`), `consumer/app/main.py` (ruta `GET /metrics`), `web/index.html` (enlace a Grafana), `tests/test_compose_budget.py`
- Test: `producer/internal/runner/runner_test.go`, `producer/internal/api/metrics_test.go`, `consumer/tests/test_prom.py`, `tests/test_compose_budget.py`

**Interfaces:**
- Consumes: `runner.Manager`, `QueueInfo`, `QueueReader` (Tasks 2 y 3); `Metrics`, `Controls` (Task 4).
- Produces (Go):
  - `type Totals struct { Publicados, DuplicadosEnviados, DuplicadosDescartados, Fallidos uint64; AckBuckets []uint64; AckSum float64; AckCount uint64 }` y `func (m *Manager) Totals() Totals`. Los contadores acumulan entre pruebas y no dependen del reservorio de 50 000 muestras. `AckBuckets` es acumulativo y tiene un elemento por cada valor de `var AckBucketBounds = []float64{0.001, 0.002, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1}` (segundos).
  - `func RenderMetrics(t runner.Totals, q QueueInfo, qErr error) string` (formato de texto de Prometheus 0.0.4) y ruta `GET /metrics` con `Content-Type: text/plain; version=0.0.4`.
  - Métricas del productor: `poc_producer_published_total`, `poc_producer_duplicates_sent_total`, `poc_producer_duplicates_discarded_total`, `poc_producer_failed_total`, `poc_producer_ack_latency_seconds` (histograma); gauges `poc_queue_up`, `poc_stream_messages`, `poc_stream_last_seq`, `poc_queue_messages{state="pending"|"ack_pending"}`, `poc_queue_redelivered`, `poc_queue_confirmed`.
- Produces (Python): `E2E_BUCKETS = (0.001, 0.002, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0)` y `def render_prometheus(metrics: Metrics, controls: Controls, pg_connected: bool) -> str`. Métricas: `poc_consumer_inserted_total`, `poc_consumer_duplicates_absorbed_total`, `poc_consumer_redelivered_total`, `poc_consumer_acked_total`, `poc_consumer_naked_total`, `poc_consumer_termed_total`, `poc_consumer_errors_total`, `poc_consumer_e2e_latency_seconds` (histograma); gauges `poc_consumer_paused`, `poc_consumer_rate_limit`, `poc_consumer_pg_connected`. `Metrics.record_latency` alimenta también el histograma.
- Produces (compose): `compose.observability.yaml`, que se suma al base con `podman-compose -f compose.yaml -f compose.observability.yaml up -d`. Servicios: `prometheus` (`docker.io/prom/prometheus`, `64m`, `--storage.tsdb.retention.time=6h`, `127.0.0.1:9090`), `grafana` (`docker.io/grafana/grafana`, `128m`, `GOMEMLIMIT=100MiB`, `GF_SECURITY_ADMIN_PASSWORD=poc`, `GF_AUTH_ANONYMOUS_ENABLED=true`, `GF_AUTH_ANONYMOUS_ORG_ROLE=Viewer`, `127.0.0.1:3000`), `nats-exporter` (`docker.io/natsio/prometheus-nats-exporter`, `24m`, argumentos `-varz -jsz=all http://nats:8222`, puerto 7777), `postgres-exporter` (`quay.io/prometheuscommunity/postgres-exporter`, `24m`, `DATA_SOURCE_NAME=postgresql://poc:poc@postgres:5432/poc?sslmode=disable`, puerto 9187). Total 240 MiB. Prometheus raspa cada 5 s `producer:8091`, `consumer:8090`, `nats-exporter:7777` y `postgres-exporter:9187`. El productor y el consumidor publican su puerto de métricas en el mismo puerto de su API.
- Dashboard "PoC NATS" (provisionado): Cola (pendientes y sin ack), Ritmo (publicados/s vs confirmados/s con `rate()`), Latencia extremo a extremo p50/p95/p99 (`histogram_quantile` sobre `poc_consumer_e2e_latency_seconds_bucket`), Latencia de ack del productor p50/p95/p99, Redeliveries y duplicados absorbidos, Errores y mensajes descartados (`term`), JetStream (almacenamiento y conexiones del exportador de NATS), PostgreSQL (filas insertadas por segundo y conexiones del exportador).

- [ ] **Step 1: Escribir las pruebas del productor.** En `runner_test.go`: `TestTotalsAccumulateAcrossRuns` (dos pruebas de 50 eventos → `Publicados==100`, `AckCount==100`, `AckBuckets` no decreciente, último valor == `AckCount` con un doble de publicación instantáneo). En `metrics_test.go`: `TestRenderMetricsCounters` (contiene `poc_producer_published_total 100`, `# TYPE poc_producer_ack_latency_seconds histogram`, `poc_producer_ack_latency_seconds_bucket{le="+Inf"} 100` y `poc_producer_ack_latency_seconds_count 100`), `TestRenderMetricsQueueGauges` (`poc_queue_messages{state="pending"} 30`), `TestRenderMetricsQueueError` (con `qErr != nil` imprime `poc_queue_up 0`, conserva los contadores y omite los gauges de cola), `TestMetricsRoute` (`GET /metrics` → 200 y `Content-Type` `text/plain`).
- [ ] **Step 2: Escribir las pruebas del consumidor** en `consumer/tests/test_prom.py`: `test_histogram_buckets_cumulative` (latencias 0,5 ms, 3 ms, 3 ms, 40 ms y 6 s → buckets no decrecientes, `+Inf == count == 5`), `test_render_counters_and_gauges` (`paused=True` → `poc_consumer_paused 1`; `rate=20` → `poc_consumer_rate_limit 20`), `test_render_has_type_lines` (cada métrica tiene su línea `# TYPE`).
- [ ] **Step 3: Verificar que fallan.** Run: `cd producer && go test ./internal/... -v` y `cd consumer && python3 -m unittest discover -s tests -v`. Expected: FAIL (no implementado).
- [ ] **Step 4: Implementar** `Totals` y `AckBucketBounds` en `runner.go` (contadores por bucket actualizados en cada medición de ack), `metrics.go` y la ruta `GET /metrics`; `prom.py`, el histograma en `Metrics.record_latency` y la ruta `GET /metrics` en `main.py`. Sin dependencias nuevas: el texto de Prometheus se escribe a mano.
- [ ] **Step 5: Verificar.** Run: `cd producer && go test ./internal/... -v && gofmt -l .` y `cd consumer && python3 -m unittest discover -s tests -v`. Expected: todas PASS, `gofmt` sin salida.
- [ ] **Step 6: Escribir el overlay y la configuración.** `compose.observability.yaml`, `observability/prometheus.yml`, aprovisionamiento de Grafana (fuente de datos `http://prometheus:9090` y carpeta de dashboards) y `poc-nats.json`. Se usa un archivo aparte (no `profiles:`) porque la combinación de varios `-f` es lo más estable en `podman-compose`. Añadir en `web/index.html` un enlace "Abrir Grafana" a `http://127.0.0.1:3000`.
- [ ] **Step 7: Ampliar `tests/test_compose_budget.py`:** `test_base_stack_unchanged_under_400_mb` (solo `compose.yaml`), `test_observability_overlay_has_mem_limits` y `test_observability_overlay_is_240_mib`, `test_observability_ports_bound_to_localhost`, `test_dashboard_json_valid` (el JSON se carga y cada panel tiene al menos un `expr` que empieza por `poc_`, `rate(poc_`, `histogram_quantile(`, `nats_`/`gnatsd_`, `jetstream_` o `pg_`), `test_prometheus_scrapes_four_targets` (regex sobre `prometheus.yml`).
- [ ] **Step 8: Verificar.** Run: `python3 -m unittest tests.test_compose_budget -v`. Expected: todas PASS.

---

### Task 8: Pruebas de integración, README, documentación y verificación final

**Files:**
- Create: `tests/integration.py`, `README.md`
- Modify: `ARQUITECTURA_Y_CONFIGURACION.md` (límites de recursos, alcance de la PoC y overlay de observabilidad)

**Interfaces:**
- Consumes: la API completa por `http://127.0.0.1:8080` y `podman` (contenedores localizados con `podman ps --filter label=io.podman.compose.service=<servicio> --format {{.Names}}`).

- [ ] **Step 1: Escribir `tests/integration.py`** (`unittest`, stdlib; salta todo con `SkipTest` si `http://127.0.0.1:8080` no responde). Helpers: `lanzar(**params) -> id`, `esperar_fin(id)`, `esperar_cola_vacia(timeout)`, `filas() -> int`, `metricas()`. Pruebas:
  - `test_nats_deduplicates_by_msg_id`: 100 eventos con `duplicar_cada=5` → `duplicados_descartados == 20`; las filas suben exactamente 100.
  - `test_postgres_absorbs_duplicates_when_nats_does_not`: `duplicar_sin_msgid=true` → las filas suben 100 y `duplicados_absorbidos` sube 20.
  - `test_consumer_down_queue_grows_then_drains`: `podman stop` del consumidor, 200 eventos, `NumPending >= 200`; `podman start`, la cola vuelve a 0 en <= 120 s; las filas suben 200; imprime los segundos de vaciado.
  - `test_fault_between_commit_and_ack`: `POST /api/fallas {"modo":"sin_ack","cantidad":5}` y 50 eventos → tras el `ack_wait` las filas suben exactamente 50, `redelivered >= 5`, `duplicados_absorbidos >= 5`, cola 0.
  - `test_crash_after_commit_recovers`: `{"modo":"crash","cantidad":1}` y 30 eventos → el contenedor se reinicia, las filas suben exactamente 30 y la cola llega a 0.
  - `test_pg_paused_naks_and_recovers`: `podman pause` de postgres 15 s con tráfico, luego `unpause` → ninguna pérdida (filas == publicados) y `errors > 0` en métricas (Review Focus 2).
  - `test_memory_under_400_mb`: suma de memoria de `podman stats --no-stream --format json` `< 400_000_000` bytes. Con el overlay de observabilidad activo, la suma se informa aparte y se compara con 587 MB.
  - `test_metrics_endpoints_expose_counters`: `GET http://127.0.0.1:8091/metrics` y `http://127.0.0.1:8090/metrics` devuelven `poc_producer_published_total` y `poc_consumer_inserted_total`; tras una prueba de 20 eventos, ambos contadores suben 20.
  - `test_prometheus_targets_up`: si `127.0.0.1:9090` responde, `GET /api/v1/targets` muestra los 4 objetivos en estado `up` (se salta si el overlay no está activo).
- [ ] **Step 2: Escribir `README.md`** (Fedora: `sudo dnf install -y podman podman-compose`; `podman-compose up -d --build`; abrir `http://127.0.0.1:8080`; `python3 tests/integration.py -v`; `podman stats --no-stream`; `podman-compose down -v`), la activación de la observabilidad (`podman-compose -f compose.yaml -f compose.observability.yaml up -d --build`; Grafana en `http://127.0.0.1:3000` con usuario `admin` y clave `poc`; Prometheus en `http://127.0.0.1:9090`) y un guion de demostración en vivo: (1) pausar el consumo y lanzar 500 eventos, la cola sube; (2) reanudar a 50 msg/s, la cola baja; (3) `podman stop` del consumidor; (4) inyectar `sin_ack` y `crash`; (5) duplicados con y sin `Nats-Msg-Id`.
- [ ] **Step 3: Actualizar `ARQUITECTURA_Y_CONFIGURACION.md`**: tabla de límites con 128/64/80/32/16 MiB (320 MiB = 335,5 MB), nota de que el clúster de 3 nodos queda fuera de la PoC por memoria, y endpoints reales.
- [ ] **Step 4: Verificación final aquí.** Run: `python3 -m unittest tests.test_compose_budget -v && (cd consumer && python3 -m unittest discover -s tests -v) && (cd producer && go test ./internal/... && gofmt -l .) && python3 -m py_compile tests/integration.py consumer/app/*.py && python3 tests/integration.py` (esta última debe terminar con todas las pruebas SKIPPED). Expected: todo PASS, `gofmt` sin salida.
- [ ] **Step 5: Verificación en Fedora (la hace el usuario).** `podman-compose up -d --build` termina sin errores; `podman inspect --format '{{.HostConfig.Memory}}'` muestra los límites; `python3 tests/integration.py -v` pasa; con el overlay activo, el dashboard "PoC NATS" de Grafana muestra datos tras lanzar una prueba y ningún contenedor muere por falta de memoria (Grafana con 128 MiB es el más justo; si se reinicia, subirlo a 192 MiB y dejarlo registrado). Si alguna parte falla, esos son los puntos donde puede haber diferencias de versión (`nats.go`, `nats-py`, `podman-compose`, banderas de `prometheus-nats-exporter` y `postgres-exporter`, imágenes de Prometheus y Grafana).

---

## Self-review

- **Cobertura de la especificación:** podman-compose y límites (T1); NATS en disco y PostgreSQL (T1); publicación con `Nats-Msg-Id` (T2, T3); pull durable y ack tras commit (T4, T5); idempotencia (T1 PK, T4, T5); APIs y página con cola en vivo (T3, T5, T6); demostraciones de duplicados, consumidor caído y falla entre commit y ack (T8); Prometheus y Grafana como overlay opcional con su propio presupuesto (T7, T8).
- **Consistencia de tipos:** `Publisher`, `PubResult`, `Params`, `Summary`, `ErrBusy` (T2) se usan igual en T3; `Db`, `Msg`, `Faults`, `Controls`, `Metrics`, `handle_message`, `process_batch`, `apply_consumo`, `apply_fallas` (T4) se usan igual en T5; claves JSON de `POST /api/prueba` coinciden entre T3, T6 y T8.
- **Riesgos sin verificar aquí:** adaptador `natsx` y `main.py` (dependen de `nats.go` y `nats-py`), `mem_limit` en `podman-compose`, DNS del proxy nginx con aardvark-dns, reinicio con `restart: on-failure` en rootless. Todos quedan cubiertos por T8 Step 5.
