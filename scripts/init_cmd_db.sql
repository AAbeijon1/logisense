-- =============================================================================
-- LogiSense - init_cmd_db.sql
-- Esquema inicial del lado COMANDO (base logisense_cmd, contenedor postgres-cmd).
-- Idempotente: se puede ejecutar N veces sin error.
--
-- Ejecutar (PowerShell, desde logisense/):
--   Get-Content scripts\init_cmd_db.sql -Raw |
--     docker compose exec -T postgres-cmd psql -v ON_ERROR_STOP=1 -U logisense -d logisense_cmd
-- =============================================================================

CREATE TABLE IF NOT EXISTS transactions (
    -- Clave técnica del lado COMANDO (orden de llegada al log de eventos).
    id             SERIAL       PRIMARY KEY,
    -- Clave de negocio: la genera el cliente (UUID v4, validada por Pydantic).
    transaction_id UUID         NOT NULL UNIQUE,
    store_id       VARCHAR(64)  NOT NULL,
    product_id     VARCHAR(64)  NOT NULL,
    quantity       INTEGER      NOT NULL CHECK (quantity > 0),
    unit_price     NUMERIC(12, 2) NOT NULL CHECK (unit_price > 0),
    -- "timestamp" es palabra reservada de tipo en PostgreSQL: siempre entre comillas.
    -- Instante de la transacción en el origen (ISO 8601, normalizado a UTC).
    "timestamp"    TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    -- Lo rellena el worker al aplicar el evento; el DEFAULT cubre inserciones directas.
    processed_at   TIMESTAMP    DEFAULT NOW(),
    -- Nivel 5, Paso 3: identificador del nodo edge origen (NULL = centro).
    source_node_id VARCHAR(64)
);

-- Consultas típicas del worker / auditoría / reconstrucción de proyecciones.
CREATE INDEX IF NOT EXISTS idx_transactions_store_product_ts
    ON transactions (store_id, product_id, "timestamp" DESC);

COMMENT ON TABLE  transactions IS 'Log de comandos del lado escritura (CQRS). Una fila por transacción aplicada.';
COMMENT ON COLUMN transactions.transaction_id IS 'UUID v4 enviado por el cliente; garantiza idempotencia.';
COMMENT ON COLUMN transactions.processed_at   IS 'Momento en que el worker confirmó el evento del stream.';
