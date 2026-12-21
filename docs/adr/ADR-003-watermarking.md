# ADR-003: Watermarking for projection synchronization

## Title
Use watermark-based polling instead of database triggers or LISTEN/NOTIFY to synchronize Command DB to Query DB.

## Status
Accepted

## Context
The Projection Worker must copy committed transactions from the Command DB (`logisense_cmd`) to the Query DB (`logisense_qry`) as denormalized aggregates. PostgreSQL triggers or `LISTEN/NOTIFY` could push changes in real time, but they couple the Command DB schema to the projection logic and add overhead to every write transaction. They also do not survive a projection worker crash: if the worker is down when a NOTIFY fires, the change is never reapplied.

## Decision
Use **watermarking**: the Projection Worker tracks the last processed `transaction_id` (or timestamp) in the Query DB and polls the Command DB every `PROJECTION_POLL_INTERVAL_S` (default 5s) for rows newer than the watermark. Each poll fetches a batch of `PROJECTION_BATCH_SIZE` (default 100) rows, upserts them into the Query DB, and advances the watermark.

## Consequences

### Positive
- Decouples the Command DB from projection logic; no triggers or schema changes on the write side.
- Resilient to worker crashes: on restart, the worker reads the watermark and resumes from the last processed position.
- Simple, observable behavior: poll interval and batch size are tunable via environment variables.

### Negative / Trade-offs
- **Polling latency**: read models lag behind writes by up to `PROJECTION_POLL_INTERVAL_S` seconds.
- Polling consumes database connections and CPU even when no new data exists.
- The watermark itself must be stored transactionally with the upserts to avoid skipping or duplicating rows.
