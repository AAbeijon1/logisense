-- =============================================================================
-- LogiSense - alter_edge_db.sql
-- Migración Nivel 5, Paso 3: columna source_node_id para trazabilidad de nodos edge.
-- Ejecutar en postgres-cmd (base logisense_cmd):
--
--   Get-Content scripts\alter_edge_db.sql -Raw -Encoding UTF8 |
--     docker compose exec -T postgres-cmd psql -v ON_ERROR_STOP=1 -U logisense -d logisense_cmd
-- =============================================================================

ALTER TABLE transactions ADD COLUMN IF NOT EXISTS source_node_id VARCHAR(64);

COMMENT ON COLUMN transactions.source_node_id IS
  'Identificador del nodo edge que originó la transacción (ej. edge-plant-01). '
  'NULL si la transacción se originó en el centro (servicio fastapi-ingest).';

CREATE INDEX IF NOT EXISTS idx_transactions_source_node
    ON transactions (source_node_id)
    WHERE source_node_id IS NOT NULL;
