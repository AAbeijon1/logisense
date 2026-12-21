# ADR-001: Adopt CQRS (Command Query Responsibility Segregation)

## Title
Separate Command and Query databases to isolate write and read workloads.

## Status
Accepted

## Context
LogiSense receives a continuous stream of POS transactions from retail stores. These transactions must be written durably (Command side) and simultaneously made available for operational dashboards and BI (Query side). In a monolithic database, heavy analytical queries from Metabase or Streamlit can lock rows or consume I/O needed by the ingest API, causing write latency spikes and potential POS timeouts. Additionally, the write workload (high-frequency inserts) and the read workload (aggregations, time-series scans) have fundamentally different optimization needs: the Command DB benefits from insert-optimized indexing and strict consistency, while the Query DB benefits from denormalized tables, covering indexes, and materialized views.

## Decision
Adopt CQRS with two physically separate PostgreSQL databases:
- **Command DB** (`logisense_cmd` on port 5434 host): normalized schema, source of truth, accepts writes from the Consumer Worker only.
- **Query DB** (`logisense_qry` on port 5433 host): denormalized aggregates, read-only for applications, populated by the Projection Worker from the Command DB.

The two databases run in separate containers with separate volumes (`pg_cmd_data`, `pg_qry_data`) to avoid I/O contention.

## Consequences

### Positive
- Write and read workloads are completely isolated; a heavy dashboard query cannot stall POS ingestion.
- Each database can be tuned independently (indexing, vacuuming, connection pooling).
- The Query DB schema can evolve for analytics without affecting the domain model in the Command DB.

### Negative / Trade-offs
- **Eventual consistency**: the Query DB lags the Command DB by the projection polling interval (default 5s). Dashboards may show slightly stale data.
- Operational complexity: two PostgreSQL instances, two connection pools, two backup strategies.
- Application code must be aware that writes are not immediately visible in the read model.
