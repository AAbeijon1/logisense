# Operations

## Runbook

### 1. Start all services

```bash
# Copy environment template
cp .env.example .env
# Windows: Copy-Item .env.example .env

# Start all services
docker compose up -d --build

# Verify health
docker compose ps
```

### 2. Run end-to-end validation

```bash
docker compose run --rm validation
```

The validation service:
1. Sends a batch of POS transactions through the FastAPI API.
2. Waits for the Consumer Worker to persist them.
3. Waits for the Projection Worker to sync to the Query DB.
4. Verifies that transactions appear in both databases with correct anomaly flags.

### 3. Access points

| Service | URL |
|---|---|
| FastAPI Ingest API | http://localhost:8000 |
| FastAPI Docs (Swagger) | http://localhost:8000/docs |
| Streamlit Dashboard | http://localhost:8501 |
| Metabase BI | http://localhost:3000 |
| Redis | localhost:6379 |
| Command DB | localhost:5434 |
| Query DB | localhost:5433 |

## Troubleshooting

### Port 5432 conflict with local PostgreSQL

If you have PostgreSQL 17 running locally on port 5432, the `postgres-cmd` container will fail to bind. Set `CMD_DB_HOST_PORT=5434` in `.env` (or stop the local PostgreSQL service):

```bash
# Windows PowerShell
Stop-Service postgresql-x64-17
# Or set in .env:
CMD_DB_HOST_PORT=5434
```

### PowerShell quote bug with `docker compose run`

When passing JSON data via `--data-binary` in PowerShell, quotes can be mangled. Write the JSON to a file first, then reference it:

```powershell
# Instead of inline JSON (may break):
# docker compose run --rm validation --data '{"key": "value"}'

# Write to file first:
'{"key": "value"}' | Out-File -Encoding utf8 payload.json
docker compose run --rm validation --data-binary @payload.json
```

### Worker not consuming

Check the consumer group and consumer name in `.env`:
- `CONSUMER_GROUP=logisense-workers`
- `CONSUMER_NAME=worker-1`

Verify the stream exists:
```bash
docker compose exec redis XINFO STREAM transactions:raw
```

### Projection lagging

If the Query DB is behind the Command DB, check the projection worker logs:
```bash
docker compose logs projection-worker
```

Increase the poll frequency by lowering `PROJECTION_POLL_INTERVAL_S` in `.env` (default 5s).
