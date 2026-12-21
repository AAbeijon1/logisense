"""LogiSense - API de ingesta (lado COMANDO del CQRS).

PRODUCTOR. Valida la transacción con Pydantic V2 estricto y la publica como
evento en el Redis Stream `transactions:raw` con XADD *.

No escribe en PostgreSQL ni consume el stream: eso es responsabilidad del
worker (consumer group), que se implementa en el próximo paso.
"""

from __future__ import annotations

import logging
import os
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from typing import Annotated, Literal

from dotenv import load_dotenv
from fastapi import FastAPI, HTTPException, Request, status
from pydantic import BaseModel, BeforeValidator, ConfigDict, Field, UUID4, field_validator
from redis.asyncio import Redis
from redis.exceptions import RedisError

load_dotenv()

REDIS_URL = os.getenv("REDIS_URL", "redis://redis:6379/0")
TRANSACTIONS_STREAM = os.getenv("TRANSACTIONS_STREAM", "transactions:raw")

logging.basicConfig(
    level=os.getenv("LOG_LEVEL", "INFO"),
    format="%(asctime)s %(levelname)s [ingest] %(message)s",
)
log = logging.getLogger(__name__)


# -----------------------------------------------------------------------------
# Contrato de datos (Pydantic V2)
# -----------------------------------------------------------------------------
def _reject_strings(value: object) -> object:
    """`unit_price` acepta int o float JSON, pero no strings numéricos."""
    if isinstance(value, (str, bytes)):
        raise ValueError("debe ser un número JSON, no un string")
    return value


class TransactionCreate(BaseModel):
    """Comando de ingesta de una transacción de venta/consumo."""

    model_config = ConfigDict(extra="forbid", str_strip_whitespace=True)

    transaction_id: Annotated[UUID4, Field(strict=False, description="UUID v4 de la transacción")]
    store_id: Annotated[str, Field(min_length=1, max_length=64, examples=["STORE-001"])]
    product_id: Annotated[str, Field(min_length=1, max_length=64, examples=["PROD-998"])]
    quantity: Annotated[int, Field(strict=True, gt=0, examples=[3])]
    unit_price: Annotated[
        float,
        BeforeValidator(_reject_strings),
        Field(gt=0.0, allow_inf_nan=False, examples=[19.99]),
    ]
    timestamp: Annotated[datetime, Field()] = Field(
        default_factory=lambda: datetime.now(timezone.utc),
        description="ISO 8601; si falta, se usa el instante actual en UTC",
    )

    @field_validator("timestamp")
    @classmethod
    def _normalize_timestamp(cls, value: datetime) -> datetime:
        """Normaliza a UTC para que el evento guarde siempre un instante absoluto."""
        if value.tzinfo is None:
            return value.replace(tzinfo=timezone.utc)
        return value.astimezone(timezone.utc)


class TransactionAccepted(BaseModel):
    status: Literal["accepted"] = "accepted"
    stream_id: str


# -----------------------------------------------------------------------------
# Aplicación
# -----------------------------------------------------------------------------
@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncIterator[None]:
    # from_url no abre conexión: si Redis está caído la API arranca igual y
    # responde 503 al publicar (sin bucles de reinicio).
    app.state.redis = Redis.from_url(
        REDIS_URL,
        decode_responses=True,
        socket_connect_timeout=2,
        socket_timeout=3,
    )
    log.info("Ingest API lista. stream=%s redis=%s", TRANSACTIONS_STREAM, REDIS_URL)
    try:
        yield
    finally:
        await app.state.redis.aclose()


app = FastAPI(title="LogiSense Ingest API", version="0.2.0", lifespan=lifespan)


@app.get("/health")
async def health() -> dict[str, str]:
    return {"status": "ok"}


@app.post(
    "/api/v1/transactions",
    status_code=status.HTTP_202_ACCEPTED,
    response_model=TransactionAccepted,
    tags=["transactions"],
    summary="Publica una transacción en el stream transactions:raw",
    responses={503: {"description": "Redis no disponible"}},
)
async def ingest_transaction(payload: TransactionCreate, request: Request) -> TransactionAccepted:
    """Valida el comando y lo publica en Redis Streams (no toca PostgreSQL)."""
    event = payload.model_dump(mode="json")
    redis: Redis = request.app.state.redis

    try:
        stream_id = await redis.xadd(TRANSACTIONS_STREAM, event, id="*")
    except (RedisError, OSError) as exc:
        log.error("Redis no disponible al publicar %s: %s", payload.transaction_id, exc)
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="Redis no disponible; reintentá en unos segundos",
        ) from exc

    log.info(
        "tx=%s store=%s product=%s qty=%s -> stream=%s id=%s",
        payload.transaction_id,
        payload.store_id,
        payload.product_id,
        payload.quantity,
        TRANSACTIONS_STREAM,
        stream_id,
    )
    return TransactionAccepted(stream_id=stream_id)
