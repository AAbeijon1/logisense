# CQRS Pattern

## What is CQRS?

Command Query Responsibility Segregation (CQRS) is an architectural pattern that separates reads and writes into different models. In LogiSense, this means two physically separate PostgreSQL databases:

- **Command DB** (`logisense_cmd`): normalized schema, accepts writes only.
- **Query DB** (`logisense_qry`): denormalized aggregates, read-only for applications.

## Why CQRS was chosen

Retail replenishment has asymmetric workloads:

1. **Write workload**: high-frequency POS transaction inserts, low latency required, strict consistency needed.
2. **Read workload**: analytical dashboard queries, aggregations, time-series scans, can tolerate seconds of staleness.

In a monolithic database, a heavy Metabase query scanning millions of rows can lock tables or consume I/O needed by the ingest API, causing POS write timeouts. CQRS eliminates this contention by giving each workload its own database instance with independent tuning.

## How it materializes in LogiSense

```
Command DB (postgres-cmd:5432 → host:5434)
├── Schema: normalized, domain-driven
├── Writer: Consumer Worker (INSERT ... ON CONFLICT)
└── Table: transactions (source of truth)

Query DB (postgres-qry:5432 → host:5433)
├── Schema: denormalized aggregates
├── Writer: Projection Worker (watermark sync)
└── Readers: Streamlit, Metabase
```

The two databases run in separate Docker containers with separate volumes (`pg_cmd_data`, `pg_qry_data`), preventing I/O contention between write and read workloads.

## What is sacrificed

| Sacrifice | Explanation | Mitigation |
|---|---|---|
| **Eventual consistency** | The Query DB lags the Command DB by the projection polling interval (default 5s). | Dashboards display a "last updated" timestamp; users understand data may be seconds old. |
| **Operational complexity** | Two PostgreSQL instances, two connection pools, two backup strategies. | Docker Compose manages both; environment variables configure ports and credentials. |
| **Application awareness** | Code must know that writes are not immediately visible in reads. | Documented in ADR-001; dashboard queries account for potential staleness. |

## Relation to ADRs

See [ADR-001: Adopt CQRS](../adr/ADR-001-cqrs.md) for the full decision record.
