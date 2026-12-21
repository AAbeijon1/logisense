-- =============================================================================
-- LogiSense - init_qry_db.sql
-- Esquema del lado CONSULTA (base logisense_qry, contenedor postgres-qry).
-- Idempotente: se puede ejecutar N veces sin error.
--
-- Ejecutar (PowerShell, desde logisense/):
--   Get-Content scripts\init_qry_db.sql -Raw -Encoding UTF8 |
--     docker compose exec -T postgres-qry psql -v ON_ERROR_STOP=1 -U logisense -d logisense_qry
-- =============================================================================

-- -----------------------------------------------------------------------------
-- Agregados diarios por tienda (tabla de lectura para dashboard / Metabase).
-- La PK real es compuesta (store_id, stats_date): es la que usa el UPSERT del
-- projection worker (ON CONFLICT (store_id, stats_date) DO UPDATE).
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS store_daily_stats (
    store_id           VARCHAR(64)    NOT NULL,
    stats_date         DATE           NOT NULL,
    total_transactions INTEGER        NOT NULL DEFAULT 0,
    total_revenue      NUMERIC(10, 2) NOT NULL DEFAULT 0.00,
    anomaly_count      INTEGER        NOT NULL DEFAULT 0,
    last_updated       TIMESTAMP      NOT NULL DEFAULT NOW(),
    CONSTRAINT store_daily_stats_pkey PRIMARY KEY (store_id, stats_date)
);

CREATE INDEX IF NOT EXISTS idx_store_daily_stats_date
    ON store_daily_stats (stats_date DESC);

-- -----------------------------------------------------------------------------
-- Watermark del projection worker: una única fila (id = 1) con el mayor
-- transactions.id de postgres-cmd ya proyectado.
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS sync_watermark (
    id                            INTEGER PRIMARY KEY DEFAULT 1,
    last_processed_transaction_id INTEGER NOT NULL DEFAULT 0,
    CONSTRAINT sync_watermark_single_row CHECK (id = 1)
);

INSERT INTO sync_watermark (id, last_processed_transaction_id)
VALUES (1, 0)
ON CONFLICT (id) DO NOTHING;

-- -----------------------------------------------------------------------------
-- Read model de transacciones para el dashboard (CQRS: el frontend solo lee
-- postgres-qry, nunca postgres-cmd). Espeja transactions de la Command DB;
-- id = transactions.id de postgres-cmd (watermark) y transaction_id es UNIQUE.
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS transactions (
    id              INTEGER        PRIMARY KEY,
    transaction_id  UUID           NOT NULL UNIQUE,
    store_id        VARCHAR(64)    NOT NULL,
    product_id      VARCHAR(64)    NOT NULL,
    quantity        INTEGER        NOT NULL,
    unit_price      NUMERIC(12, 2) NOT NULL,
    "timestamp"     TIMESTAMPTZ    NOT NULL,
    anomaly_insight TEXT,
    projected_at    TIMESTAMP      NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_qry_transactions_timestamp
    ON transactions ("timestamp" DESC);

CREATE INDEX IF NOT EXISTS idx_qry_transactions_store
    ON transactions (store_id);

CREATE INDEX IF NOT EXISTS idx_qry_transactions_anomaly
    ON transactions (id)
    WHERE anomaly_insight IS NOT NULL;

COMMENT ON TABLE  store_daily_stats IS 'Proyección CQRS: agregados diarios por tienda, solo lectura analítica.';
COMMENT ON COLUMN store_daily_stats.total_revenue IS 'Suma de quantity * unit_price (NUMERIC(10,2)).';
COMMENT ON COLUMN store_daily_stats.anomaly_count IS 'Transacciones con quantity >= 3 OR unit_price > 50 (misma regla que el worker de ingesta).';
COMMENT ON TABLE  sync_watermark IS 'Puntero del projection worker: último transactions.id aplicado a store_daily_stats.';
COMMENT ON TABLE  transactions IS 'Read model CQRS de transacciones (espejo de postgres-cmd); el dashboard solo lee esta DB.';
