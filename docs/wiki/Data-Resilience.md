# Data Resilience

LogiSense is designed to survive component failures without losing events or corrupting data. This page covers the resilience mechanisms and what happens when each component goes down.

## Watermarking

The Projection Worker tracks the last processed `transaction_id` in the Query DB. On each poll cycle (default 5s), it queries the Command DB for rows newer than the watermark, upserts them in batches of 100, and advances the watermark transactionally with the upserts. If the worker crashes mid-cycle, on restart it resumes from the last committed watermark — no events are skipped or duplicated.

## Idempotency

All writes to the Command DB use `INSERT ... ON CONFLICT (transaction_id) DO NOTHING`. Because Redis Streams guarantees at-least-once delivery, the same message may be delivered multiple times. Idempotent writes ensure reprocessing never creates duplicates. The same pattern applies to Query DB upserts.

## Exactly-once vs At-least-once

| Guarantee | Meaning | LogiSense approach |
|---|---|---|
| **At-least-once** | Every event is delivered ≥1 time; duplicates possible. | Redis Streams + `XACK` semantics. |
| **Exactly-once** | Every event is processed exactly once. | Achieved at the application layer via idempotent writes (`ON CONFLICT`). |

The pipeline is **at-least-once at the stream layer** and **exactly-once at the persistence layer**.

## Failure matrix

| Component fails | Effect | Recovery |
|---|---|---|
| **FastAPI ingest API** | New POS transactions cannot be submitted. | Restart container; no data loss (events not yet published are held by the simulator). |
| **Redis** | Event bus unavailable; ingest API cannot publish. | Restart Redis; stream data persists via AOF (append-only file). |
| **Consumer Worker** | New events pile up in the stream; PEL grows for unacked messages. | Restart worker; it resumes from its consumer position and reclaims PEL entries. |
| **Command DB** | Worker cannot persist commands; XACK not sent. | Restart Postgres; worker replays PEL entries on recovery. |
| **Projection Worker** | Query DB lags behind; no new aggregates. | Restart worker; watermark ensures resumption from last position. |
| **Query DB** | Dashboards show stale data or errors. | Restart Postgres-qry; projection worker repopulates from watermark. |
| **Streamlit / Metabase** | Dashboard unavailable; API still works. | Restart container; reads resume from Query DB. |
| **OpenRouter** | `anomaly_insight` saved as `NULL`; pipeline continues unaffected. | No action needed; AI is optional enrichment (ADR-005). |

## Relation to ADRs

- [ADR-003: Watermarking](../adr/ADR-003-watermarking.md)
- [ADR-004: Idempotency](../adr/ADR-004-idempotency.md)
- [ADR-005: Deterministic AI + OpenRouter fallback](../adr/ADR-005-deterministic-ai.md)
