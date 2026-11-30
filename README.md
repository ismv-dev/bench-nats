# PoC NATS JetStream: Go → NATS → Python → PostgreSQL

Un productor Go publica eventos en JetStream (stream `EVENTS`, con `Nats-Msg-Id`).
Un consumidor Python (pull durable `pg-writer`) los guarda en PostgreSQL y hace
**ack solo después del COMMIT**: un COMMIT por lote, o uno por mensaje si se
limita la velocidad. Una página web lanza pruebas y ejecuta los escenarios del
guion de demostración. También pausa o frena el consumo, inyecta fallas y
grafica la cola en vivo. Al terminar cada prueba, la página **verifica en
PostgreSQL que no se perdió ningún evento**. Los mensajes que nunca se guardarán
(inválidos o que agotaron los reintentos) quedan registrados en
`events_rechazados`.

Todo cabe en **320 MiB (335,5 MB)** de límites de memoria; en uso real ronda los 160 MB.

```
navegador ──► web (nginx :8080) ──► producer (Go :8091) ──► NATS JetStream (EVENTS, disco)
                                 └► consumer (Python :8090) ◄── pull pg-writer ──┘
                                        │   ◄── pull dlq-writer ── EVENTS_DLQ (avisos max_deliver)
                                        └──► PostgreSQL (events, events_rechazados)
```

Las mejoras sobre la primera versión están en [MEJORAS.md](MEJORAS.md); el
detalle técnico, en [ARQUITECTURA_Y_CONFIGURACION.md](ARQUITECTURA_Y_CONFIGURACION.md).

## Requisitos (Fedora)

```bash
sudo dnf install -y podman podman-compose
scripts/verificar-fedora.sh       # SELinux, rootless, cgroups v2, puertos (ver más abajo)
```

## Uso

```bash
podman-compose up -d --build        # construye y arranca los 5 servicios (en orden, por healthchecks)
xdg-open http://127.0.0.1:8080      # página de la PoC
python3 tests/integration.py -v     # pruebas de integración (~3 min)
python3 bench/run.py --rapido       # benchmark corto (~1 min); sin --rapido, ~4 min
podman stats --no-stream            # memoria real de cada contenedor
podman-compose down -v              # apaga y borra los volúmenes
```

Los puertos solo escuchan en `127.0.0.1`: web 8080, productor 8091 y consumidor 8090.

`web` espera a que el productor y el consumidor estén sanos, y el consumidor espera a
PostgreSQL (`depends_on` con `condition: service_healthy`). Los healthchecks de
podman usan temporizadores de systemd. Fedora los tiene; en WSL hace falta
`systemd=true` en `/etc/wsl.conf`.

### Observabilidad (opcional)

```bash
podman-compose -f compose.yaml -f compose.observability.yaml up -d --build
```

- Grafana: <http://127.0.0.1:3000> (acceso anónimo de solo lectura; usuario `admin`, clave `poc`).
  El dashboard **PoC NATS** es la página de inicio. Incluye paneles de rechazados y de COMMITs por lote.
  "Filas en events" es el total de la tabla, igual que "Filas en PostgreSQL" en la página. Los
  contadores `poc_consumer_*_total` vuelven a cero cada vez que el consumidor se reinicia.
- Prometheus: <http://127.0.0.1:9090> (raspa cada 5 s el productor, el consumidor y los dos exportadores).
- Presupuesto aparte: 240 MiB (prometheus 64, grafana 128, nats-exporter 24, postgres-exporter 24).
  Con todo encendido son 560 MiB (587 MB).
- Grafana es el más justo. Con 128 MiB solo cabe si se desactivan los plugins
  backend que no usa (`GF_PLUGINS_DISABLE_PLUGINS`, ya configurado). Si aun así se
  reinicia (`podman inspect --format '{{.State.OOMKilled}}' bench-nats_grafana_1`),
  sube su `mem_limit`/`memswap_limit` a `192m` y `GOMEMLIMIT` a `160MiB`.

Para apagarlo: `podman-compose -f compose.yaml -f compose.observability.yaml down`.

### Dos consumidores (opcional)

```bash
podman-compose -f compose.yaml -f compose.escala.yaml up -d --build
```

Añade `consumer-2` (puerto 8092) sobre el mismo durable `pg-writer`: JetStream reparte
los mensajes entre los dos (en las pruebas, 1514 y 1486 de 3000). Para que el total siga
bajo 400 MB, cada consumidor baja a 64 MiB: 368 MiB = 385,9 MB.

- **Conmutación:** `podman stop bench-nats_consumer_1` y `consumer-2` sigue solo. Lo
  que el caído tenía sin ack se reentrega al vencer `ack_wait` (10 s).
- **Controles:** la página controla solo `consumer`. `consumer-2` se pausa o se le
  inyectan fallas con su propia API, por ejemplo
  `curl -XPOST 127.0.0.1:8092/api/consumo -d '{"pausado":true}'`.
  Para el guion de demostración, usa el stack base o pausa `consumer-2`.

## Carga personalizada

En **Lanzar prueba → Carga personalizada** (o en la API) cada prueba puede definir:

- **Tamaño del evento** (`tamano_bytes`, de 0 a 16 384). El evento se completa
  con un campo `relleno` de caracteres aleatorios hasta medir exactamente ese
  tamaño. Con 0, el evento ocupa lo mínimo (~190 bytes).
- **Datos propios** (`datos`, un objeto JSON de hasta 8 KiB). Viajan tal cual en
  cada evento y se guardan como `jsonb` en `events.datos`. No se admiten el
  carácter NUL ni números que no quepan en un float64.

```bash
curl -XPOST 127.0.0.1:8080/api/prueba -H 'Content-Type: application/json' \
  -d '{"eventos": 1000, "tasa": 100, "tamano_bytes": 4096, "datos": {"origen": "erp", "pais": "CL"}}'
```

Cómo se ve en la página:

- El panel muestra el tamaño estimado, el volumen total y cuántos eventos de ese
  tamaño caben en el stream (256 MiB).
- El resumen muestra el tamaño medio y el volumen en MiB y MiB/s.
- La tabla de filas tiene una columna `bytes`. PostgreSQL guarda en cada fila el
  tamaño del mensaje original (`events.bytes`).
- Los escenarios usan la carga configurada.

**Tope de caudal.** El productor no publica más de **4 MiB/s**
(`CAUDAL_MAX_MIB` en `compose.yaml`). Con eventos grandes, frena la tasa por su
cuenta: por ejemplo, a 256 ev/s con 16 KiB. El resumen lo indica como «tope de
caudal». El motivo: con sus 64 MiB, NATS sostiene unos 4 MiB/s y desde 8 MiB/s
se reinicia por falta de memoria (ver [MEJORAS.md](MEJORAS.md#hallazgo-nats-y-el-caudal)).
Solo conviene subir el tope junto con el `mem_limit` de `nats`.

## Guion de demostración en vivo

El panel **Escenarios** ejecuta cada paso con un botón. Cada acción y cada cambio
de estado (consumidor caído, PostgreSQL sin respuesta, reinicio, falla agotada,
rechazos) queda en el **Registro** y como marca en los tres gráficos. Al pasar el
ratón por un gráfico se ven los valores y las acciones de ese instante.

1. **La cola crece.** Pausa el consumo y lanza 500 eventos a 100/s. El número
   grande y el gráfico "Cola" suben hasta 500; "Confirmados/s" queda en 0.
2. **La cola baja.** Consumo a 50 msg/s y reanuda. La cola baja a ese ritmo y la
   tabla de PostgreSQL se llena. Al vaciarse, "Última prueba" muestra
   **verificación completa: 500 en PostgreSQL · 0 perdidos**.
3. **Sin ack tras el COMMIT** (`sin_ack` × 5 y 50 eventos). Los 5 se guardan sin
   ack; al vencer `ack_wait` (10 s) JetStream los reentrega y PostgreSQL absorbe el
   duplicado (sube "Duplicados absorbidos"). La verificación da 50 de 50.
4. **Crash entre COMMIT y ack** (`crash` × 1 y 30 eventos). El consumidor muere
   justo después del COMMIT (exit 137); `restart: on-failure` lo levanta. El
   registro anota el reinicio y la verificación da 30 de 30.
5. **Duplicados.** 100 eventos con "Duplicar cada N" = 5:
   - **5a, con `Nats-Msg-Id`:** NATS descarta los 20 duplicados ("Descartados por NATS" = 20).
   - **5b, sin `Nats-Msg-Id`:** NATS los guarda y PostgreSQL los absorbe por la clave
     primaria (`ON CONFLICT DO NOTHING`).
6. **Agotar `max_deliver`** (`db_error` × 5·`max_deliver` y 5 eventos). Cada mensaje
   falla en todas sus entregas. JetStream publica un aviso por cada uno, el stream `EVENTS_DLQ` lo
   captura y el consumidor lo guarda en `events_rechazados` junto con el mensaje
   original. La pestaña **Rechazados** los muestra y la verificación queda
   "0 en PostgreSQL + 5 rechazados · 0 perdidos". Con `max_deliver` 10 tarda unos 25 s.
7. **Ráfagas** (consumo a 50 msg/s; 1000 eventos a 10/s con ráfagas de 200 cada 10 s).
   La cola sube con cada ráfaga y baja entre ellas: el gráfico "Cola" queda en dientes de sierra.
8. **Sin PubAck** (100 eventos, perder el PubAck cada 10). El productor publica sin
   esperar la confirmación, "muere" y al reiniciar reenvía el mismo evento: NATS
   descarta los 10 reenvíos por `Nats-Msg-Id` ("PubAck perdidos / reenvíos
   descartados" = 10 / 10) y la verificación da 100 de 100.
9. **Red a PG** (300 eventos a 20/s y, a los 3 s, `red_bd` 15 s). Las consultas en
   curso se cuelgan hasta el timeout de 5 s, el lote recibe `nak` y el consumidor deja
   de leer hasta que la red vuelve: se gastan muy pocas entregas. La verificación da 300 de 300.
10. **Reinicio de NATS** (400 eventos a 40/s y, a los 3 s, `kill` con 5 s de caída).
    JetStream recupera el stream y el durable desde el disco. Los PubAck que no llegan
    a tiempo cuentan como fallidos: esos eventos pueden llegar igual ("de más" en la verificación).
11. **Zombi** (`zombi` 30 s y 200 eventos a 20/s). El bucle de consumo se cuelga con lo
    que tomó: la API sigue respondiendo y la página muestra "bucle colgado". A los
    20 s sin latido, `/healthz` da 503. Al volver, todo se guarda: lo que se reentregó
    al vencer `ack_wait` se absorbe como duplicado.
12. **Consumidor caído** (a mano). `podman stop bench-nats_consumer_1` y lanza 200
   eventos. La página muestra "consumidor caído", pero la cola se sigue graficando
   porque la lee el productor desde JetStream. Con `podman start bench-nats_consumer_1`,
   la cola se vacía en pocos segundos y no se pierde ninguna fila.

Los escenarios 3, 4, 6, 9, 10 y 11 esperan a que la cola esté vacía antes de aplicar la
falla: si no, la falla afectaría a mensajes viejos. **↺ Restablecer** reanuda el
consumo sin límite y quita las fallas (no toca el durable).

### `ack_wait` y `max_deliver`

Están en **Consumo → Durable `pg-writer` en JetStream**. Se guardan en el durable
(`POST /api/cola/config`): valen para todos los consumidores que lo comparten y
sobreviven a sus reinicios. `ACK_WAIT_S` y `MAX_DELIVER` del compose solo se usan
al crear el durable. Cada `nak` gasta una entrega. Con `db_error` × 30 y
`max_deliver` 10, los mensajes terminan en Rechazados. Con 50 se guardan.
`-1` = sin límite.

### Fallas

| Falla | Dónde | Qué hace |
|---|---|---|
| `sin_ack` × N | consumidor | Guarda y no confirma: reentrega al vencer `ack_wait`. |
| `crash` × N | consumidor | Muere entre el COMMIT y el ack (exit 137). |
| `db_error` × N | consumidor | Falla la escritura y hace `nak`; gasta entregas de `max_deliver`. |
| `red_bd` N s | consumidor | Corta la red con PostgreSQL: un proxy TCP interno pierde los paquetes, sin RST. Escritor y lector pasan por el proxy; la verificación va directa. |
| `zombi` N s | consumidor | El bucle de consumo toma un lote y se cuelga; la API responde. `/healthz` da 503 tras `ESTANCADO_S` (20 s) sin latido. |
| Reinicio de NATS | `nats` (natsvisor) | `kill` (SIGKILL) o `term` (SIGTERM) de `nats-server`, con 0–60 s de caída. |
| Perder PubAck cada N | productor (prueba) | Publica sin esperar PubAck y reenvía el mismo evento. |
| Ráfagas | productor (prueba) | `rafaga_eventos` cada `rafaga_cada_s` s, sobre la tasa base. |

**natsvisor** es un supervisor mínimo en Go (`natsvisor/`). Es el PID 1 del
contenedor `nats` y arranca `nats-server` como hijo. Si `nats-server` muere
sin que se haya pedido, por ejemplo por OOM, natsvisor sale con el mismo código
y la política de reinicio actúa como antes. Su API (`:8223`) solo se ve en la
red interna; la página llega a ella a través del productor. Se limita a 8 MiB;
`GOMEMLIMIT` de `nats-server` baja de 48 a 44 MiB para dejarle sitio dentro de
los 64 MiB del contenedor. En reposo, el contenedor usa ~10 MB.

## Benchmark

```bash
python3 bench/run.py            # completo: 20 000 eventos por drenado, tasas 100–2000 ev/s
python3 bench/run.py --rapido   # 5 000 eventos, tasas 100 y 1000
python3 bench/run.py --rapido --tamano 8192 --datos '{"origen": "erp"}'   # con carga personalizada
```

Con `--tamano` el drenado usa como mucho los eventos que caben en el 80 % del
stream. Con el consumo pausado, si no cupieran, JetStream descartaría los más
viejos antes de que alguien los lea.

El benchmark mide tres cosas:

- **Drenado:** el ritmo máximo del consumidor con COMMIT por mensaje y por lote
  (lotes de 10, 50 y 100).
- **Latencia a tasa fija:** la latencia extremo a extremo (p50, p95 y p99),
  medida en PostgreSQL para cada prueba.
- **Memoria:** el pico de cada contenedor.

Cada prueba se verifica contra PostgreSQL. El informe se guarda en
`bench/resultados/AAAAMMDD-HHMMSS.md` (y `.json`). Esa carpeta está en
`.gitignore`; para versionar un resultado de referencia, usa `git add -f`.
Los resultados de referencia están en [MEJORAS.md](MEJORAS.md#resultados-del-benchmark).

## Pruebas

```bash
python3 -m unittest tests.test_compose_budget -v              # presupuesto y configuración (23)
(cd consumer && python3 -m unittest discover -s tests -v)      # lógica del consumidor (60)
(cd producer && go test ./internal/... && gofmt -l .)          # lógica y API del productor
(cd natsvisor && go test ./...)                                # supervisor de nats-server
python3 tests/integration.py -v                                # contra el stack levantado (25)
scripts/verificar-fedora.sh --stack                            # entorno Fedora + stack levantado
```

Sin Go instalado, las pruebas del productor también corren en un contenedor:

```bash
podman run --rm -v "$PWD/producer:/src:Z" -w /src docker.io/library/golang:1.24-alpine go test ./internal/...
```

`internal/natsx` tiene además una prueba contra un NATS real, que se salta si
no hay `NATS_TEST_URL` (ver el comentario en `natsx_test.go`).

Cómo se comporta `tests/integration.py` según el stack:

- Si `http://127.0.0.1:8080` no responde, salta todas las pruebas.
- La de Prometheus se salta si el overlay de observabilidad no está activo.
- La de dos consumidores se salta si `compose.escala.yaml` no está activo. Con
  ese overlay activo, las demás pruebas pausan `consumer-2` para contar sobre un
  solo consumidor.

`scripts/verificar-fedora.sh` comprueba:

- Fedora y SELinux en modo Enforcing.
- podman rootless, cgroups v2 con el controlador `memory` delegado y systemd como
  gestor de cgroups.
- Puertos solo en 127.0.0.1.
- Con el stack levantado: límites aplicados, healthchecks, etiquetas
  `container_file_t` de los montajes `:Z`, lectura del montaje desde `web` y
  denegaciones AVC (si hay `sudo -n`).

Sale con 1 si algo falla.

## API

| Método y ruta | Servicio | Descripción |
|---|---|---|
| `POST /api/prueba` | productor | `{"eventos", "tasa", "duplicar_cada", "duplicar_sin_msgid", "tamano_bytes", "datos", "rafaga_eventos", "rafaga_cada_s", "sin_puback_cada"}` (desde `tamano_bytes`, opcionales) → 201 `{"id"}`; 400 `{"error"}`; 409 si ya hay una prueba en curso |
| `GET /api/prueba/{id}` | productor | Resumen: publicados, duplicados, fallidos, `rafagas`, `sin_puback`, `reenvios_descartados`, tasa real, `tasa_maxima` (si el caudal la limitó), `bytes_publicados`, `tamano_medio`, latencia de PubAck p50/p95/p99/máx. |
| `POST /api/prueba/detener` | productor | 204 |
| `GET /api/cola` | productor | `num_pending`, `num_ack_pending`, `num_redelivered`, `last_seq`, `confirmados`, `consumer_existe`, `ack_wait_s`, `max_deliver` |
| `POST /api/cola/config` | productor | `{"ack_wait_s": 1..600, "max_deliver": -1 \| 1..10000}` (uno o ambos) → 200 con la configuración nueva del durable |
| `GET /api/nats` | productor → natsvisor | `pid`, `arranques`, `inicio_ns`, `reiniciando`, `caida_hasta_ns`, `ultimo` |
| `POST /api/nats/reiniciar` | productor → natsvisor | `{"modo": "kill" \| "term", "caida_s": 0..60}` → 202; 409 si ya hay un reinicio en curso |
| `GET /metrics` | productor | Prometheus (`poc_producer_*`, `poc_queue_*`, `poc_stream_*`) |
| `GET /healthz` | productor | 200 `ok`; 503 si no hay conexión con NATS |
| `GET /api/consumidor` | consumidor | Últimas 10 filas, `total_filas`, `pausado`, `velocidad`, `conectado_pg` |
| `POST /api/consumo` | consumidor | `{"pausado": bool, "velocidad": int, "lote": 1..100, "commit_lote": bool}` (todos opcionales; 0 = sin límite) |
| `GET /api/metricas` | consumidor | Contadores, latencia E2E p50/p95/p99 (últimas 1000) y de los últimos 5 s (`ventana_5s`), controles, falla activa, `bucle` (`ok`, `latido_hace_s`), `red_bd_cortada`, `inicio_ns`, `instancia` |
| `POST /api/fallas` | consumidor | `{"modo": "ninguno" \| "sin_ack" \| "crash" \| "db_error", "cantidad": int}` o `{"modo": "red_bd" \| "zombi", "segundos": 1..600}` |
| `GET /api/verificacion/{prueba_id}` | consumidor | `en_pg`, `rechazados` (`term`, `max_deliver`), primera y última inserción, latencia E2E p50/p95/p99/máx. calculada en PostgreSQL (`?latencia=0`: solo conteos) |
| `GET /api/rechazados` | consumidor | Totales por origen y los 10 últimos rechazos (motivo, entregas, `prueba_id`, payload) |
| `GET /metrics` | consumidor | Prometheus (`poc_consumer_*`) |
| `GET /healthz` | consumidor | `{"nats", "pg", "bucle"}`: 200 si hay conexión con NATS y el bucle de consumo da vueltas; 503 si no |

Límites:

- `eventos`: 1..1 000 000.
- `tasa`: 0..10 000 (0 = sin pausa).
- `duplicar_cada`: ≥ 0.
- `tamano_bytes`: 0..16 384.
- `datos`: objeto JSON de hasta 8 KiB.
- Caudal total: ≤ `CAUDAL_MAX_MIB` (4 MiB/s).

## Comportamiento ante fallas

- **Mensaje inválido** (JSON roto o anidado sin límite, campo faltante,
  `event_id` que no es UUID, valores que PostgreSQL nunca aceptaría, `datos` con
  NUL o números infinitos): se guarda en `events_rechazados` con el
  motivo y el payload, y **después** recibe `term` (no se reentrega). Si PostgreSQL
  no responde, recibe `nak` y se reintenta: nada se descarta sin dejar rastro.
- **PostgreSQL caído o colgado**: cada operación tiene un timeout de 5 s del lado
  del cliente. Al fallar, el mensaje (o el lote) recibe `nak` con 2 s de espera, y
  el consumidor deja de leer hasta que PostgreSQL responda. Así no se gastan las
  entregas de `max_deliver=10`.
- **Dato rechazado dentro de un lote**: la transacción no guarda nada. El lote se
  reintenta de a un mensaje, así que solo el culpable recibe `term`.
- **Reintentos agotados** (`max_deliver`): JetStream deja de entregar el mensaje y
  publica un aviso. El stream `EVENTS_DLQ` lo captura y el consumidor lo registra
  en `events_rechazados` (origen `max_deliver`) con el mensaje original, y hace
  ack del aviso después del COMMIT.
- **Pausa**: si llega antes de procesar el lote, todo el lote recibe `nak(0)`.
  Con COMMIT por mensaje, los restantes reciben `nak(0)` a mitad de lote; con
  COMMIT por lote, lo que ya tiene COMMIT recibe ack (nunca se ackea nada sin COMMIT).
- **Prueba grande** (1 000 000 eventos sin pausa): el productor genera y publica de
  uno en uno, y guarda como mucho 50 000 muestras de latencia. Se mantiene dentro de 32 MiB.

## Archivos

```
compose.yaml                     stack base (5 servicios, 320 MiB, healthchecks)
compose.observability.yaml       Prometheus + Grafana + exportadores (240 MiB)
compose.escala.yaml              segundo consumidor (total 368 MiB)
infra/nats.conf, infra/init.sql  JetStream en disco; tablas events y events_rechazados
producer/                        Go 1.24: runner (lógica), api (HTTP), natsx (nats.go), natsctl (cliente de natsvisor)
natsvisor/                       Go 1.24: supervisor de nats-server (imagen nats + reinicio en operación)
consumer/                        Python 3.12: core (lógica), db (psycopg), netfault (proxy red_bd), main (nats-py + aiohttp)
web/                             nginx.tpl + página sin librerías
observability/                   prometheus.yml, provisioning y dashboard de Grafana
bench/run.py                     benchmark reproducible (informes en bench/resultados/)
scripts/verificar-fedora.sh      verificación del entorno Fedora/SELinux
tests/                           presupuesto (estático) e integración (contra el stack)
```
