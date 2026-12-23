"""LogiSense Edge API - Nodo edge offline con SQLite WAL (Store-and-Forward).

Opera 100% offline: no requiere Redis ni PostgreSQL. Solo SQLite + FastAPI.

Flujo:
  1. POST /ingest: encola la transacción en SQLite (status='pending') y
     responde 202 inmediatamente. Cero latencia añadida.
  2. Hilo de fondo (sync_task): cada 10 s hace health check al centro.
     Si responde 200, lee batch de pendientes y los envía por HTTP.
     Si el centro responde 200/201 -> status='synced'.
     Si 409 (duplicado) -> status='synced' (idempotencia).
     Si 5xx/timeout -> retry_count++, backoff exponencial, queda 'pending'.
     Si centro inaccesible -> loguea "Centro inaccesible, modo offline activo".

Trazabilidad: el trace_id generado en el edge viaja con el payload y los
headers OTel (traceparent) hacia el centro, vinculándose en Jaeger.

Costo cero en el edge: usa Ollama local solo si se configura (opcional).
"""

from __future__ import annotations

import asyncio
import json
import os
import uuid
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from typing import Any

import structlog
import httpx
from dotenv import load_dotenv
from fastapi import FastAPI, HTTPException, status
from pydantic import BaseModel, Field

from db import init_db, enqueue, count_by_status, count_all, get_all_statuses
from sync import SyncTask

load_dotenv()

configure_log = structlog.get_logger("edge-api")

# ---------------------------------------------------------------------------
# Configuración
# ---------------------------------------------------------------------------
SOURCE_NODE_ID = os.getenv("SOURCE_NODE_ID", "edge-plant-01")
CENTER_URL = os.getenv("CENTER_URL", "http://host.docker.internal:8000")
SYNC_INTERVAL_S = int(os.getenv("SYNC_INTERVAL_S", "10"))
SYNC_BATCH_SIZE = int(os.getenv("SYNC_BATCH_SIZE", "10"))
DB_PATH = os.getenv("EDGE_DB_PATH", "/app/edge_queue.sqlite")

# ---------------------------------------------------------------------------
# Modelos Pydantic
# ---------------------------------------------------------------------------
class EdgeIngestRequest(BaseModel):
    """Payload mínimo aceptado por el edge. Los campos de negocio son libres
    (JSON arbitrario) porque el edge solo reenvía al centro sin validar."""
    transaction_id: str | None = Field(
        None, description="UUID opcional; si falta, el edge genera uno nuevo."
    )
    store_id: str = Field(min_length=1, max_length=64, examples=["STORE-001"])
    product_id: str = Field(min_length=1, max_length=64, examples=["PROD-998"])
    quantity: int = Field(gt=0, examples=[3])
    unit_price: float = Field(gt=0.0, examples=[19.99])
    timestamp: str | None = Field(
        None, description="ISO 8601 UTC; si falta, el centro la asigna."
    )


class EdgeIngestResponse(BaseModel):
    transaction_id: str
    trace_id: str
    status: str = "queued_local"
    source_node_id: str


# ---------------------------------------------------------------------------
# Tarea de sincronización (instancia global para poder detenerla)
# ---------------------------------------------------------------------------
sync_task: SyncTask | None = None


@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncIterator[None]:
    global sync_task
    init_db(DB_PATH)
    configure_log.info(
        "edge_api_listo",
        db_path=DB_PATH,
        source_node_id=SOURCE_NODE_ID,
        center_url=CENTER_URL,
        sync_interval_s=SYNC_INTERVAL_S,
    )
    sync_task = SyncTask(
        center_url=CENTER_URL,
        source_node_id=SOURCE_NODE_ID,
        interval_s=SYNC_INTERVAL_S,
        batch_size=SYNC_BATCH_SIZE,
        db_path=DB_PATH,
    )
    asyncio.create_task(sync_task.run())
    try:
        yield
    finally:
        if sync_task:
            sync_task.stop()
        configure_log.info("edge_api_detenido")


app = FastAPI(title="LogiSense Edge API", version="1.0.0", lifespan=lifespan)


@app.get("/health")
async def health() -> dict[str, str]:
    return {"status": "ok", "node": SOURCE_NODE_ID, "mode": "edge"}


@app.get("/queue/status")
async def queue_status() -> dict[str, Any]:
    """Devuelve conteos por estado de la cola local (para depuración y tests)."""
    return {
        "node": SOURCE_NODE_ID,
        "total": count_all(DB_PATH),
        "pending": count_by_status("pending", DB_PATH),
        "synced": count_by_status("synced", DB_PATH),
        "failed": count_by_status("failed", DB_PATH),
        "rows": [
            {"transaction_id": t, "status": s}
            for t, s in get_all_statuses(DB_PATH)
        ],
    }


@app.post(
    "/ingest",
    status_code=status.HTTP_202_ACCEPTED,
    response_model=EdgeIngestResponse,
    tags=["ingest"],
    summary="Encola una transacción localmente (offline-first)",
)
async def ingest_edge(payload: EdgeIngestRequest) -> EdgeIngestResponse:
    """Recibe una transacción, la encola en SQLite y responde 202 inmediatamente.

    No procesa nada localmente ni llama al centro. La sincronización es
    responsabilidad del hilo de fondo (sync_task).

    Si se proporciona transaction_id, se reutiliza (útil para pruebas de
    idempotencia). Si no, el edge genera uno nuevo.
    """
    transaction_id = payload.transaction_id or uuid.uuid4().hex
    trace_id = uuid.uuid4().hex

    payload_dict: dict[str, Any] = {
        "store_id": payload.store_id,
        "product_id": payload.product_id,
        "quantity": payload.quantity,
        "unit_price": payload.unit_price,
    }
    if payload.timestamp:
        payload_dict["timestamp"] = payload.timestamp

    enqueue(
        transaction_id=transaction_id,
        trace_id=trace_id,
        source_node_id=SOURCE_NODE_ID,
        payload=payload_dict,
        db_path=DB_PATH,
    )

    configure_log.info(
        "transaccion_encolada_edge",
        transaction_id=transaction_id,
        trace_id=trace_id,
        source_node_id=SOURCE_NODE_ID,
        store_id=payload.store_id,
    )

    return EdgeIngestResponse(
        transaction_id=transaction_id,
        trace_id=trace_id,
        status="queued_local",
        source_node_id=SOURCE_NODE_ID,
    )
