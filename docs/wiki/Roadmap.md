# Roadmap

## Evolution plan

### Nivel 1 (current) — Foundation

- CQRS with Command and Query PostgreSQL databases.
- Redis Streams event bus with Consumer Groups.
- Watermark-based projection sync.
- Idempotent persistence (`ON CONFLICT`).
- Deterministic anomaly rule + OpenRouter optional enrichment.
- Streamlit dashboard and Metabase BI.
- Docker Compose orchestration (9 services).

### Nivel 2 — Reliability

- **Circuit Breaker**: stop calling OpenRouter after N consecutive failures; resume after cooldown.
- **DLQ (Dead Letter Queue)**: poison-pill messages that fail N times are moved to a separate stream for manual inspection.
- **Multi-Model LLM routing**: fallback between OpenRouter models on rate limit or error.
- **Stream compaction**: trim old stream entries to bound Redis memory usage.

### Nivel 3 — Distribution

- **Multi-agent orchestration**: multiple consumer workers with work stealing.
- **Distributed workers**: deploy consumers on separate hosts behind a load balancer.
- **Stream sharding**: partition `transactions:raw` by store_id or region for parallel processing.

### Nivel 4 — Observability

- **MLOps**: track anomaly rule performance, false positive/negative rates.
- **OpenTelemetry**: distributed tracing across API → Stream → Worker → DB.
- **Alerting**: PagerDuty/Slack alerts on stream lag, worker crashes, or DB replication delay.

### Nivel 5 — Frontera

- **Multi-tenant**: isolate data per retail chain with row-level security.
- **Edge deployment**: run ingest API and workers on edge devices near stores.
- **Auto-scaling**: Kubernetes HPA based on stream consumer lag.
