-- =============================================================================
-- LogiSense - alter_eval_db.sql
-- Migración Nivel 5, Paso 1: tabla de auditoría LLM-as-a-Judge.
-- Escribe en el lado COMANDO (base logisense_cmd, contenedor postgres-cmd).
-- Idempotente: se puede ejecutar N veces sin error.
--
-- Aplicar en postgres-cmd en marcha (PowerShell, desde logisense/):
--   Get-Content scripts\alter_eval_db.sql -Raw -Encoding UTF8 |
--     docker compose exec -T postgres-cmd psql -v ON_ERROR_STOP=1 -U logisense -d logisense_cmd
-- =============================================================================

CREATE TABLE IF NOT EXISTS llm_evaluations (
    id                 UUID        NOT NULL PRIMARY KEY,
    transaction_id     UUID        NOT NULL,
    trace_id           VARCHAR(64) NOT NULL,
    score              INTEGER     NOT NULL CHECK (score >= 1 AND score <= 5),
    reasoning          TEXT,
    suggested_correction TEXT,
    evaluated_at       TIMESTAMP   NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_llm_evaluations_transaction_id
    ON llm_evaluations (transaction_id);

CREATE INDEX IF NOT EXISTS idx_llm_evaluations_trace_id
    ON llm_evaluations (trace_id);

COMMENT ON TABLE llm_evaluations IS
  'Auditoría de calidad LLM-as-a-Judge (Nivel 5, Paso 1): una fila por '
  'evaluación de la respuesta del agent-analyst. No afecta la latencia del '
  'flujo principal (transactions:main -> action).';

COMMENT ON COLUMN llm_evaluations.transaction_id IS
  'UUID v4 de la transacción evaluada (referencia a transactions.transaction_id).';

COMMENT ON COLUMN llm_evaluations.trace_id IS
  'trace_id OpenTelemetry (hex 32 chars) de la traza original, propagado desde '
  'transactions:main hasta la evaluación en PostgreSQL y Jaeger.';

COMMENT ON COLUMN llm_evaluations.score IS
  'Puntuación de calidad del Juez (llama3:8b local): 1 (mala) a 5 (excelente).';

COMMENT ON COLUMN llm_evaluations.reasoning IS
  'Justificación breve del Juez en español.';

COMMENT ON COLUMN llm_evaluations.suggested_correction IS
  'Corrección sugerida por el Juez cuando la respuesta es incorrecta o incompleta.';
