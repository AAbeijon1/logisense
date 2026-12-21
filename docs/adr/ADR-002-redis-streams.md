# ADR-002: Redis Streams as event broker instead of PostgreSQL LISTEN/NOTIFY

## Title
Use Redis Streams with Consumer Groups as the durable event bus between the ingest API and the consumer/projection workers.

## Status
Accepted

## Context
After the FastAPI ingest API validates a POS transaction, the event must be delivered to the Consumer Worker (persist + anomaly detection) and eventually to the Projection Worker (sync to Query DB). PostgreSQL `LISTEN/NOTIFY` was considered, but it is fire-and-forget: if a consumer is disconnected when a notification is sent, the event is lost. Redis Streams provides an append-only log with consumer-group semantics: each consumer tracks its position via a consumer ID, messages are acknowledged with `XACK`, and unacknowledged messages remain in the Pending Entries List (PEL) for replay after a crash.

## Decision
Use **Redis Streams** (`transactions:raw` stream) as the event bus. The ingest API publishes with `XADD`; workers consume with `XREADGROUP` and acknowledge with `XACK`. Redis runs in its own container (`redis_data` volume) with append-only file persistence and LRU eviction capped at 256 MB.

## Consequences

### Positive
- Durable message log: events survive consumer restarts.
- Consumer Groups: multiple workers can scale horizontally, each tracking its own position.
- Replay capability: PEL entries can be reclaimed and reprocessed after worker failure.
- Low operational overhead for a single-node deployment (one Redis container).

### Negative / Trade-offs
- An additional infrastructure component to install, monitor, back up, and secure.
- Redis is a single point of failure for the event bus unless Redis Sentinel/Cluster is added (out of scope for Nivel 1).
- All events flow through one stream; a poison-pill message can block the group unless handled with dead-letter logic (planned for Nivel 2).
