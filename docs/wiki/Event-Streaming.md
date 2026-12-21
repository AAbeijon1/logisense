# Event Streaming

## Why Redis Streams

LogiSense uses **Redis Streams** as the durable event bus between the FastAPI ingest API and the workers. The stream `transactions:raw` is an append-only log where every validated POS transaction is appended with `XADD`.

## Alternatives considered

| Option | Why not chosen |
|---|---|
| **PostgreSQL LISTEN/NOTIFY** | Fire-and-forget: if a consumer is disconnected, the notification is lost. No replay. |
| **Kafka** | Over-engineered for a single-node deployment; operational overhead not justified at Nivel 1. |
| **RabbitMQ** | Good for task queues, but lacks the consumer-group replay model that Redis Streams provides natively. |

Redis Streams is the middle ground: durable, ordered, replayable, and simple to operate in a single container with 50 GB max memory.

## Consumer Groups

Workers consume using `XREADGROUP` with consumer group `logisense-workers`. Each consumer tracks its own position via a consumer ID (`worker-1`, `worker-2`, ...). This allows horizontal scaling: multiple consumers can read from the same stream, each processing a disjoint subset of messages.

## Key commands

| Command | Purpose |
|---|---|
| `XADD` | Append a new event to the stream (used by the ingest API). |
| `XREADGROUP` | Read new messages for a consumer group (used by workers). |
| `XACK` | Acknowledge a message as processed (removes it from the PEL). |
| `XPENDING` / `XAUTOCLAIM` | Inspect and reclaim unacknowledged messages in the PEL. |

## PEL (Pending Entries List)

When a worker reads a message but crashes before acknowledging it, the message stays in the PEL associated with that consumer. On restart, the worker (or another consumer in the group) can reclaim PEL entries with `XAUTOCLAIM` and reprocess them. Because persistence is idempotent (ADR-004), reprocessing is safe.

## Replay

Since Redis Streams is an append-only log, events can be replayed from any point by adjusting the consumer's read position. This is useful for rebuilding the Query DB or debugging anomalies.

## Relation to ADRs

See [ADR-002: Redis Streams as event broker](../adr/ADR-002-redis-streams.md) for the full decision record.
