# ADR-004: Idempotency with INSERT ... ON CONFLICT

## Title
Use `INSERT ... ON CONFLICT DO NOTHING` (or equivalent upsert) for all command persistence to tolerate stream reprocessing.

## Status
Accepted

## Context
Redis Streams guarantees at-least-once delivery: if a consumer crashes after processing a message but before acknowledging it with `XACK`, the message remains in the PEL and will be redelivered. Without idempotency, reprocessing the same POS transaction would create duplicate rows in the Command DB, corrupting inventory counts and anomaly statistics. A unique constraint on the transaction identifier (e.g., `transaction_id`) combined with `ON CONFLICT` makes each write safely repeatable.

## Decision
Apply `INSERT ... ON CONFLICT (transaction_id) DO NOTHING` (or `DO UPDATE SET` where appropriate) for every insert into the Command DB tables. The projection worker uses the same pattern when upserting aggregates into the Query DB. This makes the pipeline resilient to duplicate deliveries without requiring deduplication logic in application code.

## Consequences

### Positive
- Tolerates at-least-once delivery from Redis Streams; no data corruption from reprocessing.
- Workers can be restarted or rebalanced without manual deduplication.
- Simple to implement: database-enforced uniqueness handles the complexity.

### Negative / Trade-offs
- Requires a well-chosen unique constraint on every table that receives streamed events.
- Slightly more complex SQL than a plain `INSERT`; ORMs may need raw queries or explicit upsert handling.
- Silent ignores mean a malformed transaction that conflicts with a prior one is dropped without an error (mitigated by validation in the ingest API).
