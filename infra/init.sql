-- Esquema de la PoC. El consumidor aplica el mismo esquema (idempotente) al
-- conectar, así que un volumen pg-data creado con una versión anterior se
-- actualiza solo (ADD COLUMN IF NOT EXISTS).

-- Tabla de destino. La clave primaria sobre event_id hace la escritura
-- idempotente: INSERT ... ON CONFLICT (event_id) DO NOTHING.
CREATE TABLE IF NOT EXISTS events (
    event_id     uuid PRIMARY KEY,
    stream_seq   bigint,
    tipo         text NOT NULL,
    cliente      text NOT NULL,
    monto        numeric(12,2),
    enviado_ns   bigint,
    prueba_id    uuid,                -- prueba del productor que lo generó
    datos        jsonb,               -- carga personalizada: objeto JSON de la prueba
    relleno      text,                -- carga personalizada: relleno hasta tamano_bytes
    bytes        integer,             -- tamaño del mensaje original
    insertado_en timestamptz NOT NULL DEFAULT clock_timestamp()
);
ALTER TABLE events ADD COLUMN IF NOT EXISTS prueba_id uuid;
ALTER TABLE events ADD COLUMN IF NOT EXISTS datos jsonb;
ALTER TABLE events ADD COLUMN IF NOT EXISTS relleno text;
ALTER TABLE events ADD COLUMN IF NOT EXISTS bytes integer;
CREATE INDEX IF NOT EXISTS events_insertado_idx ON events (insertado_en DESC);
CREATE INDEX IF NOT EXISTS events_prueba_idx ON events (prueba_id);

-- Mensajes que nunca se guardarán: inválidos (term) o que agotaron
-- max_deliver (aviso capturado en el stream EVENTS_DLQ).
CREATE TABLE IF NOT EXISTS events_rechazados (
    id           bigserial PRIMARY KEY,
    stream_seq   bigint NOT NULL,
    origen       text NOT NULL CHECK (origen IN ('term', 'max_deliver')),
    motivo       text NOT NULL,
    entregas     integer,
    prueba_id    uuid,
    payload      bytea,               -- mensaje original (hasta 8 KiB)
    rechazado_en timestamptz NOT NULL DEFAULT now(),
    UNIQUE (stream_seq, origen)
);
CREATE INDEX IF NOT EXISTS events_rechazados_prueba_idx ON events_rechazados (prueba_id);
