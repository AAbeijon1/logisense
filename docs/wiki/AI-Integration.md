# AI Integration

## Deterministic rule (source of truth)

The Consumer Worker applies a deterministic anomaly rule to every transaction:

```
ANOMALY if quantity >= 3 OR unit_price > 50
```

The result is stored as a boolean `is_anomaly` column in the Command DB. This rule never depends on external services and is the authoritative anomaly decision.

## OpenRouter as optional enrichment

For transactions flagged as anomalous, the worker calls OpenRouter to generate a natural-language `anomaly_insight` (e.g., "Unusually large quantity for this SKU; verify against planogram"). The LLM call is:

- **Asynchronous relative to the data pipeline**: the worker does not wait for OpenRouter to acknowledge the stream message.
- **Non-blocking**: if OpenRouter is unreachable, returns an error, or the API key is missing, `anomaly_insight` is saved as `NULL`.
- **Always acknowledged**: the stream message is `XACK`ed regardless of AI success or failure.

## Fallback behavior

| Scenario | `is_anomaly` | `anomaly_insight` | Pipeline impact |
|---|---|---|---|
| Rule matches, OpenRouter OK | `true` | AI-generated text | None |
| Rule matches, OpenRouter fails | `true` | `NULL` | None |
| Rule does not match | `false` | `NULL` | None |
| OpenRouter API key missing | Deterministic rule only | `NULL` | None |

## Configuration

| Environment variable | Default | Purpose |
|---|---|---|
| `OPENROUTER_API_KEY` | (empty) | API key for OpenRouter; empty = AI insights disabled. |
| `OPENROUTER_MODEL` | `qwen/qwen-2.5-72b-instruct` | Model used for insight generation. |
| `OPENROUTER_BASE_URL` | `https://openrouter.ai/api/v1` | OpenRouter API endpoint. |
| `OPENROUTER_TIMEOUT_S` | `20` | Timeout for LLM requests. |

## Relation to ADRs

See [ADR-005: Deterministic anomaly rule + AI as optional enrichment](../adr/ADR-005-deterministic-ai.md) for the full decision record.
