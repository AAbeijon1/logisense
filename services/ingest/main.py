"""LogiSense - API de ingesta (lado COMANDO del CQRS). Nivel 4, Paso 1.

PRODUCTOR. Valida la transacción con Pydantic V2 estricto y la publica como
evento en el Redis Stream `transactions:raw` con XADD *.

Trazabilidad distribuida (OpenTelemetry):
  * Cada publicación crea un span `ingest.publish` (hijo del span HTTP de
    FastAPIInstrumentor) e inyecta el traceparent en el evento para que los
    agentes consumidores continúen la misma traza a través de Redis Streams.

Logging estructurado en JSON mediante structlog con trace_id / span_id
automáticos del contexto OTel activo.

No escribe en PostgreSQL ni consume el stream: eso es responsabilidad del
consumer group.
"""

from __future__ import annotations

import os
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from typing import Annotated, Literal

import structlog
from dotenv import load_dotenv
from fastapi import FastAPI, Header, HTTPException, Request, status
from pydantic import BaseModel, BeforeValidator, ConfigDict, Field, UUID4, field_validator
from redis.asyncio import Redis
from redis.exceptions import RedisError

from telemetry import (
    TraceContextTextMapPropagator,
    configure_structlog,
    inject_trace_context,
    init_observability,
)

load_dotenv()

configure_structlog("ingest", os.getenv("LOG_LEVEL", "INFO"))
log = structlog.get_logger("ingest")

REDIS_URL = os.getenv("REDIS_URL", "redis://redis:6379/0")
TRANSACTIONS_STREAM = os.getenv("TRANSACTIONS_STREAM", "transactions:raw")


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
    log.info(
        "ingest_api_listo",
        stream=TRANSACTIONS_STREAM,
        redis=REDIS_URL,
    )
    try:
        yield
    finally:
        await app.state.redis.aclose()


app = FastAPI(title="LogiSense Ingest API", version="0.3.0", lifespan=lifespan)

# Inicializa OpenTelemetry (traces + metrics) - Nivel 4, Paso 1 y Paso 2 e
# instrumenta FastAPI (span HTTP del servidor por cada request).
tracer, meter = init_observability("ingest", app=app)

# Contadores custom de LLM (atributos: model, agent_name).
llm_tokens_total = meter.create_counter(
    name="logisense.llm.tokens.total",
    unit="tokens",
    description="Total de tokens (input + output) consumidos por llamadas LLM",
)
llm_cost_usd = meter.create_counter(
    name="logisense.llm.cost.usd",
    unit="USD",
    description="Costo estimado en USD de llamadas LLM",
)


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
async def ingest_transaction(
    payload: TransactionCreate,
    request: Request,
    x_source_node_id: str | None = Header(None, alias="X-Source-Node-ID"),
) -> TransactionAccepted:
    """Valida el comando y lo publica en Redis Streams (no toca PostgreSQL).

    Acepta la cabecera opcional X-Source-Node-ID para rastrear el nodo edge
    origen de la transacción (Nivel 5, Paso 3).
    """
    event = payload.model_dump(mode="json")
    source_node_id = x_source_node_id or "central"
    event["source_node_id"] = source_node_id
    redis: Redis = request.app.state.redis

    with tracer.start_as_current_span("ingest.publish") as span:
        span.set_attribute("messaging.stream", TRANSACTIONS_STREAM)
        span.set_attribute("transaction.id", str(payload.transaction_id))
        span.set_attribute("messaging.operation", "publish")
        span.set_attribute("source.node.id", source_node_id)
        try:
            # Inyecta traceparent del span actual para continuar la traza en
            # el servicio consumidor (router / worker).
            stream_id = await redis.xadd(
                TRANSACTIONS_STREAM, inject_trace_context(event), id="*"
            )
        except (RedisError, OSError) as exc:
            span.record_exception(exc)
            log.error(
                "redis_no_disponible_al_publicar",
                transaction_id=str(payload.transaction_id),
                error=str(exc),
            )
            raise HTTPException(
                status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
                detail="Redis no disponible; reintentá en unos segundos",
            ) from exc

        log.info(
            "transaccion_ingestada",
            transaction_id=str(payload.transaction_id),
            store_id=payload.store_id,
            product_id=payload.product_id,
            quantity=payload.quantity,
            unit_price=payload.unit_price,
            stream=TRANSACTIONS_STREAM,
            stream_id=stream_id,
        )
    return TransactionAccepted(stream_id=stream_id)
