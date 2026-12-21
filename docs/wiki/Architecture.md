# Architecture

## Data flow

```mermaid
graph TD
    subgraph Sources
        POS[POS Transaction Simulator]
    end
    subgraph WriteSide["Write Side (Commands)"]
        API[FastAPI Ingest API :8000]
        RS[(Redis Streams: transactions:raw)]
        W1[Consumer Worker: persist + AI anomaly]
        CMD[(PostgreSQL Command DB :5434)]
    end
    subgraph ReadSide["Read Side (Queries)"]
        PW[Projection Worker: watermark sync]
        QRY[(PostgreSQL Query DB :5433)]
    end
    subgraph Consumption
        ST[Streamlit Dashboard :8501]
        MB[Metabase :3000]
    end
    POS -->|POST| API
    API -->|XADD| RS
    RS -->|XREADGROUP| W1
    W1 -->|INSERT idempotent| CMD
    W1 -.->|OpenRouter| LLM[AI Insight]
    CMD -->|poll by watermark| PW
    PW -->|UPSERT aggregates| QRY
    QRY --> ST
    QRY --> MB
```

## Step-by-step flow

1. **POS Transaction Simulator** sends a JSON payload via `POST /ingest` to the FastAPI ingest API (`:8000`).
2. The API validates the payload (Pydantic models) and publishes the event to Redis Streams using `XADD` on the `transactions:raw` stream.
3. The **Consumer Worker** consumes from the stream using `XREADGROUP` with consumer group `logisense-workers`. For each message it:
   - Persists the command idempotently to the Command DB (`INSERT ... ON CONFLICT`).
   - Evaluates the deterministic anomaly rule (`quantity >= 3 OR unit_price > 50`).
   - Calls OpenRouter for an `anomaly_insight` (optional, non-blocking; falls back to `NULL`).
   - Acknowledges the message with `XACK`.
4. The **Projection Worker** polls the Command DB every 5 seconds using a watermark (last processed `transaction_id`). It fetches new rows in batches of 100 and upserts them into the Query DB.
5. **Streamlit Dashboard** (`:8501`) and **Metabase** (`:3000`) read only from the Query DB for dashboards and BI exploration.

## Write Side vs Read Side

| Aspect | Write Side (Command DB) | Read Side (Query DB) |
|---|---|---|
| Purpose | Source of truth; accept writes | Read-optimized; dashboards and BI |
| Schema | Normalized, domain-driven | Denormalized, aggregate-oriented |
| Port | 5434 (host) | 5433 (host) |
| Database name | `logisense_cmd` | `logisense_qry` |
| Writer | Consumer Worker only | Projection Worker only |
| Readers | None (internal) | Streamlit, Metabase |

## Services

| Service | Port | Responsibility |
|---|---|---|
| `fastapi-ingest` | 8000 | Ingest API: validate + publish to Redis Streams |
| `workers` | — | Consumer Worker: persist + anomaly detection + AI insight |
| `projection-worker` | — | Projection Worker: watermark sync Command → Query |
| `streamlit-dashboard` | 8501 | Read-only operational dashboard |
| `metabase` | 3000 | BI exploration on Query DB |
| `redis` | 6379 | Event bus (Redis Streams) |
| `postgres-cmd` | 5434 | Command DB (source of truth) |
| `postgres-qry` | 5433 | Query DB (read model) |
| `validation` | — | E2E validation profile (`docker compose run --rm validation`) |
