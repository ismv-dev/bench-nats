# Pruebas disponibles desde la interfaz web (UI)

Este documento resume todas las pruebas que se pueden ejecutar desde la página web de la PoC (`http://127.0.0.1:8080`), tanto los **escenarios predefinidos** como las **pruebas personalizadas** y las **combinaciones con controles de consumo y fallas**, junto con las condiciones requeridas para cada una.

---

## Condiciones generales de la UI

Antes de lanzar pruebas desde la página:

- **Servicios activos:** en la cabecera deben estar en verde `productor`, `NATS`, `consumidor` y `PostgreSQL` (salvo en pruebas donde intencionalmente se detiene alguno).
- **Una prueba a la vez:** mientras hay una prueba en curso, el botón **Lanzar** queda deshabilitado y el productor rechaza nuevas pruebas (`409`). Se puede interrumpir con **Detener**.
- **Un solo escenario a la vez:** mientras corre un escenario, los botones del panel **Escenarios** se bloquean hasta que termine de configurar todos sus pasos.
- **Si está activo `compose.escala.yaml` (dos consumidores):** la UI controla únicamente a `consumer` (`:8090`). Para que los escenarios y conteos sean predecibles, conviene pausar `consumer-2` (`:8092`).
- **Carga personalizada compartida:** todos los escenarios respetan el tamaño de evento y los datos JSON configurados en **Lanzar prueba -> Carga personalizada**. Si la carga configurada es inválida, el escenario se detiene con error.
- **Espera de cola vacía:** los escenarios con fallas (`3`, `4`, `6`, `9`, `10` y `11`) esperan automáticamente hasta **60 s** a que la cola quede vacía (dos lecturas seguidas en `0`) antes de aplicar la falla, para no afectar mensajes viejos. Si no se vacía en 60 s, el escenario se cancela.

---

## 1. Escenarios predefinidos (panel "Escenarios")

| # | Escenario | Qué ejecuta | Condiciones específicas | Qué se observa / verifica |
|---|---|---|---|---|
| **1** | **La cola crece** | Pausa el consumo y lanza 500 eventos a 100 ev/s. | Ninguna adicional. | La cola sube hasta 500; `Confirmados/s` queda en 0. |
| **2** | **La cola baja** | Fija velocidad en 50 msg/s y reanuda el consumo. | Ideal ejecutarlo tras el escenario 1 (con mensajes en cola). | La cola baja de forma constante a ~50 msg/s hasta vaciarse; verificación en PG: 0 perdidos. |
| **3** | **Sin ack** | Reanuda sin límite, espera cola vacía, inyecta `sin_ack` x 5 y lanza 50 eventos sin pausa. | Cola vacía en <= 60 s. | Los 5 mensajes se guardan sin ack; al vencer `ack_wait` (10 s por defecto), JetStream los reentrega y PostgreSQL absorbe los duplicados. Verificación: 50 de 50. |
| **4** | **Crash** | Reanuda sin límite, espera cola vacía, inyecta `crash` x 1 y lanza 30 eventos sin pausa. | Cola vacía en <= 60 s; política `restart: on-failure` activa en `consumer`. | El consumidor muere justo tras el COMMIT (exit 137), se reinicia solo (contadores a cero en el registro) y no se pierde ningún evento. Verificación: 30 de 30. |
| **5a** | **Dup. con Msg-Id** | Reanuda sin límite y lanza 100 eventos duplicando cada 5 (con `Nats-Msg-Id`). | Ninguna adicional. | Se envían 20 duplicados y NATS descarta los 20 ("Descartados por NATS" = 20). Verificación: 100 de 100. |
| **5b** | **Dup. sin Msg-Id** | Reanuda sin límite y lanza 100 eventos duplicando cada 5 sin `Nats-Msg-Id`. | Ninguna adicional. | NATS acepta los 20 duplicados y PostgreSQL los absorbe por clave primaria (`ON CONFLICT DO NOTHING`, sube "Duplicados absorbidos"). Verificación: 100 de 100. |
| **6** | **`max_deliver`** | Reanuda sin límite, espera cola vacía, inyecta `db_error` x (`5 * max_deliver`) y lanza 5 eventos. | Cola vacía en <= 60 s. **`max_deliver` debe ser >= 1** (no `-1`) y **`5 * max_deliver <= 1000`** (recomendado 10 a 50). | Cada evento falla todas sus entregas; JetStream publica el aviso en `EVENTS_DLQ` y el consumidor los registra en la pestaña **Rechazados**. Verificación: 0 en PG + 5 rechazados, 0 perdidos. Con `max_deliver = 10` tarda ~25 s. |
| **7** | **Ráfagas** | Fija consumo en 50 msg/s y lanza 1000 eventos a 10 ev/s base con ráfagas de 200 cada 10 s. | Ninguna adicional. | La cola sube con cada ráfaga y baja entre ellas formando dientes de sierra en el gráfico **Cola**. |
| **8** | **Sin PubAck** | Reanuda sin límite y lanza 100 eventos a 50 ev/s perdiendo el `PubAck` cada 10 (y reenviando con el mismo `Nats-Msg-Id`). | Ninguna adicional. | 10 `PubAck` perdidos y 10 reenvíos descartados por NATS. Verificación: 100 de 100. |
| **9** | **Red a PG** | Reanuda sin límite, espera cola vacía, lanza 300 eventos a 20 ev/s y a los 3 s aplica `red_bd` durante 15 s. | Cola vacía en <= 60 s. | Las consultas se cuelgan hasta el timeout (5 s), se hace `nak` y el consumidor deja de leer hasta que vuelva la red (la verificación sigue respondiendo por otra conexión). Al restablecerse, la cola se vacía. Verificación: 300 de 300. |
| **10** | **Reinicio NATS** | Reanuda sin límite, espera cola vacía, lanza 400 eventos a 40 ev/s y a los 3 s ejecuta `kill` sobre NATS con 5 s de caída. | Cola vacía en <= 60 s. Requiere `natsvisor` activo (`NATS_CONTROL_URL` configurado en el productor; si no, el botón queda deshabilitado). | `nats-server` muere y vuelve a los 5 s recuperando stream y durable desde disco. Ningún evento confirmado se pierde; los `PubAck` fallidos pueden aparecer "de más" si alcanzaron a guardarse. |
| **11** | **Zombi** | Reanuda sin límite, espera cola vacía, activa `zombi` 30 s y lanza 200 eventos a 20 ev/s. | Cola vacía en <= 60 s. | El bucle de consumo se cuelga mientras la API sigue respondiendo. La UI marca "bucle colgado" y tras 20 s sin latido `/healthz` da `503`. Al terminar los 30 s, procesa todo y absorbe reentregas como duplicados. Verificación: 200 de 200. |
| **Restablecer** | **Restablecer** | Reanuda el consumo sin límite y quita las fallas activas (`ninguno`). | Ninguna. No modifica `ack_wait` ni `max_deliver` del durable. | Deja el consumidor listo en estado normal. |

---

## 2. Pruebas personalizadas (panel "Lanzar prueba")

Permite diseñar pruebas a medida con los siguientes parámetros y condiciones:

### Parámetros básicos
- **Eventos:** entero entre `1` y `1 000 000`.
- **Tasa (ev/s):** entero entre `0` y `10 000`. Con `0`, publica sin pausa (salvo si hay ráfagas activas, donde `0` significa "solo ráfagas").
- **Duplicar cada N:** entero >= `0` (`0` = sin duplicados). Reenvía el evento cada N publicaciones.
- **Perder PubAck cada N:** entero >= `0` (`0` = desactivado). Publica sin esperar confirmación y reenvía el mismo evento.
- **Duplicados y reenvíos sin `Nats-Msg-Id`:** casilla opcional. Desmarcada, NATS deduplica por `Nats-Msg-Id`; marcada, los duplicados pasan al stream y los absorbe PostgreSQL.

### Ráfagas periódicas (sección desplegable)
- **Eventos por ráfaga:** entero entre `0` y `1 000 000`.
- **Cada (s):** entero entre `0` y `3 600`.
- **Condición:** ambos campos deben ser `> 0` para activar ráfagas, o ambos `0` para desactivarlas (si solo uno es `> 0`, el badge muestra `incompleta`). Todos los eventos de ráfaga cuentan dentro del total de **Eventos**.

### Carga personalizada (sección desplegable)
- **Tamaño del evento:** `0` (mínimo, ~190 B) hasta `16 384` bytes (`16 KiB`), seleccionable en `B`, `KiB` o `MiB`. El resto del tamaño se completa con relleno aleatorio.
- **Datos propios:** objeto JSON opcional de hasta `8 KiB` (no se admiten arreglos ni primitivos en la raíz, ni carácter `NUL`, ni números no representables en float64). Se guarda como `jsonb` en `events.datos`.
- **Condiciones de caudal y capacidad:**
  - El productor aplica un tope automático de **4 MiB/s** (`CAUDAL_MAX_MIB`) para evitar que NATS supere su límite de 64 MiB. Con eventos grandes, la tasa efectiva se frena automáticamente y el resumen lo indica como "tope de caudal".
  - Si `eventos * tamano_estimado` supera los **256 MiB** del stream `EVENTS`, la UI muestra una advertencia porque JetStream descartaría los mensajes más viejos si el consumo se atrasa.

---

## 3. Controles combinables durante cualquier prueba

### Panel "Consumo"
- **Velocidad (msg/s):** `0` (sin límite) hasta `100 000`.
- **Lote:** `1` a `100` mensajes por `fetch`.
- **Un COMMIT por lote:**
  - **Condición:** solo agrupa varios mensajes en un COMMIT cuando **Velocidad = 0** (sin límite). Si se fija una velocidad > 0 o se desmarca la casilla, el consumidor hace un COMMIT por mensaje.
- **Pausar / Reanudar consumo:** detiene o reanuda la lectura del durable; si hay un lote en curso al pausar, los mensajes no confirmados reciben `nak(0)`.
- **Durable `pg-writer` en JetStream:**
  - `ack_wait (s)`: entero entre `1` y `600`.
  - `max_deliver`: `-1` (sin límite) o entero entre `1` y `10 000`.
  - Los cambios se guardan directamente en JetStream, aplican a todos los consumidores del durable y sobreviven a reinicios del consumidor.

### Panel "Fallas"
- **Fallas por cantidad de mensajes** (entero >= `0`):
  - `sin_ack`: guarda en PostgreSQL y omite el `ack` (se reentrega al vencer `ack_wait`).
  - `crash`: mata el proceso del consumidor (exit 137) entre el COMMIT y el `ack`.
  - `db_error`: simula error de escritura y responde `nak` (consume entregas de `max_deliver`).
  - `ninguno`: desactiva cualquier falla activa.
- **Fallas por duración** (entero entre `1` y `600` segundos):
  - `red_bd`: corta el tráfico TCP entre el consumidor y PostgreSQL (sin RST); las consultas agotan el timeout de 5 s, se hace `nak` y el consumidor pausa la lectura hasta que vuelva la red.
  - `zombi`: congela el bucle de consumo manteniendo la API activa; tras 20 s sin latido, `/healthz` devuelve `503`.
- **Reiniciar NATS en operación:**
  - Modos: `kill` (muerte inmediata, SIGKILL) o `term` (apagado ordenado, SIGTERM).
  - **Caída (s):** entero entre `0` y `60`.
  - **Condiciones:** requiere `natsvisor` habilitado en el productor; no se puede iniciar un reinicio si ya hay otro en curso (`409`).

---

## 4. Verificación automática en la UI

Al lanzar cualquier prueba (manual o por escenario), el panel **Última prueba** consulta periódicamente `/api/verificacion/{id}` contra PostgreSQL:

- **En tránsito:** muestra cuántos eventos ya están contabilizados (`en_pg + rechazados`) respecto de los publicados mientras la prueba sigue corriendo o la cola no está vacía.
- **Completa (verde / amarillo):** cuando termina la publicación y no faltan eventos (`en_pg + rechazados >= publicados`). Si hubo rechazos (`term` o `max_deliver`), el badge pasa a advertencia; si hubo eventos con `PubAck` perdido que igualmente llegaron, indica cuántos aparecieron "de más".
- **Faltan eventos (rojo):** si la cola lleva 3 lecturas consecutivas vacía y siguen faltando filas respecto de lo publicado.
