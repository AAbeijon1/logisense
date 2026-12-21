-- =============================================================================
-- LogiSense - alter_cmd_db.sql
-- Migración 2 del lado COMANDO: columna para el insight de anomalías.
-- Idempotente. Ejecutar en postgres-cmd (base logisense_cmd):
--
--   Get-Content scripts\alter_cmd_db.sql -Raw -Encoding UTF8 |
--     docker compose exec -T postgres-cmd psql -v ON_ERROR_STOP=1 -U logisense -d logisense_cmd
-- =============================================================================

ALTER TABLE transactions ADD COLUMN IF NOT EXISTS anomaly_insight TEXT;

COMMENT ON COLUMN transactions.anomaly_insight IS
  'Insight de OpenRouter cuando la transacción cumple la regla de anomalía '
  '(quantity >= 3 OR unit_price > 50). NULL si no aplica, si la IA falló o si '
  'OPENROUTER_API_KEY no está configurada.';
