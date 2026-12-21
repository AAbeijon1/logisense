# ADR-005: Deterministic anomaly rule + OpenRouter as optional enrichment

## Title
Detect anomalies with a deterministic rule first; use OpenRouter LLM only for optional natural-language insights, never to gate the pipeline.

## Status
Accepted

## Context
The Consumer Worker must flag anomalous POS transactions (e.g., unusually large quantities or prices). An LLM could generate rich natural-language explanations, but LLM APIs introduce latency, cost, and availability risk. If the pipeline depended on OpenRouter to decide whether a transaction is anomalous, an API outage would stall the entire CQRS flow. The anomaly decision must be deterministic and independent of external services; the LLM is used only to enrich already-flagged transactions with a human-readable insight.

## Decision
Apply a deterministic rule in the Consumer Worker: flag a transaction as anomalous when `quantity >= 3` OR `unit_price > 50`. The result is stored as a boolean `is_anomaly` column. Separately, the worker calls OpenRouter to generate an `anomaly_insight` text for flagged transactions. If OpenRouter is unreachable, returns an error, or the API key is missing, `anomaly_insight` is saved as `NULL` and the message is still acknowledged with `XACK`. The pipeline never blocks on AI availability.

## Consequences

### Positive
- The data pipeline is fully functional without OpenRouter; AI is purely additive.
- Deterministic rule is auditable, explainable, and zero-latency.
- No risk of pipeline stalls due to third-party API outages or rate limits.

### Negative / Trade-offs
- The deterministic rule may miss subtle anomalies that an LLM could catch (planned for Nivel 2: multi-model routing).
- `anomaly_insight` is `NULL` for some flagged transactions, requiring dashboard code to handle missing insights gracefully.
- The rule thresholds (`quantity >= 3`, `unit_price > 50`) are business-logic constants that may need tuning over time.
