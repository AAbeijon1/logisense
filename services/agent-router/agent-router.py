"""LogiSense - Agent Router (Nivel 3, Paso 2 + Nivel 4, Paso 1).

Flujo de un mensaje:
  1. XREADGROUP GROUP router-group <consumer> COUNT 1 BLOCK N
     STREAMS transactions:raw >      (solo mensajes nuevos sin asignar)
  2. Extrae el contexto de traza OpenTelemetry del traceparent del mensaje.
  3. Valida el esquema JSON básico de la transacción.
  4. Lee el estado del Circuit Breaker desde Redis (cb:state:openrouter).
  5. Enrutamiento: cb OPEN -> local (Ollama); cualquier otro -> cloud (OpenRouter).
  6. Publica en transactions:enrichment con cabecera x-routing-target,
     correlation_id, retry_count=0 E inyecta traceparent (trazabilidad continua).
  7. XACK en transactions:raw.

Nunca deja un mensaje atascado: eventos malformados se descartan con XACK.

Logging estructurado JSON (structlog) con trace_id / span_id automáticos.
"""

from __future__ import annotations

import asyncio
import contextlib
import os
import signal
import uuid
from datetime import datetime, timezone
from typing import Any

import structlog
from dotenv import load_dotenv
from redis.asyncio import Redis
from redis.exceptions import RedisError, ResponseError

from telemetry import (
    TraceContextTextMapPropagator,
    configure_structlog,
    extract_trace_context,
    init_observability,
    inject_trace_context,
)

load_dotenv()

configure_structlog("agent-router", os.getenv("LOG_LEVEL", "INFO"))
log = structlog.get_logger("agent-router")

# ---------------------------------------------------------------------------
# Configuración (variables de entorno / docker-compose)
# ---------------------------------------------------------------------------
REDIS_URL = os.getenv("REDIS_URL", "redis://redis:6379/0")
STREAM_IN = os.getenv("TRANSACTIONS_STREAM", "transactions:raw")
STREAM_OUT = os.getenv("ENRICHMENT_STREAM", "transactions:enrichment")
GROUP = os.getenv("ROUTER_CONSUMER_GROUP", "router-group")
CONSUMER = os.getenv("ROUTER_CONSUMER_NAME", "agent-router-1")
BLOCK_MS = int(os.getenv("STREAM_BLOCK_MS", "5000"))

# Circuit Breaker dedicado al enrutador de IA (claves atómicas en Redis)
CB_STATE_KEY = os.getenv("CB_STATE_KEY", "cb:state:openrouter")

# Número máximo de reintentos antes de enviar a DLQ.
DLQ_MAX_RETRIES = int(os.getenv("DLQ_MAX_RETRIES", "3"))

# Claves de métricas y salud (heartbeat) para el dashboard.
METRIC_ROUTING_CLOUD = "metrics:routing:cloud"
METRIC_ROUTING_LOCAL = "metrics:routing:local"
HEARTBEAT_ROUTER = "agent:heartbeat:router"
HEARTBEAT_TTL_S = int(os.getenv("HEARTBEAT_TTL_S", "30"))

REQUIRED_FIELDS = (
    "transaction_id",
    "store_id",
    "product_id",
    "quantity",
    "unit_price",
    "timestamp",
)

# Inicializa OpenTelemetry (traces + metrics) - Nivel 4, Paso 1 y Paso 2.
tracer, meter = init_observability("agent-router")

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


def validate_and_normalize(fields: dict[str, str]) -> dict[str, Any]:
    """Valida el esquema básico y devuelve la transacción normalizada."""
    missing = [f for f in REQUIRED_FIELDS if f not in fields or fields[f] in (None, "")]
    if missing:
        raise ValueError(f"campos faltantes: {missing}")
    tx = {
        "transaction_id": str(fields["transaction_id"]).strip(),
        "store_id": str(fields["store_id"]).strip(),
        "product_id": str(fields["product_id"]).strip(),
        "quantity": str(fields["quantity"]).strip(),
        "unit_price": str(fields["unit_price"]).strip(),
        "timestamp": str(fields["timestamp"]).strip(),
    }
    uuid.UUID(tx["transaction_id"])  # valida UUID v4
    float(tx["unit_price"])
    int(tx["quantity"])
    datetime.fromisoformat(tx["timestamp"])
    return tx


class AgentRouter:
    def __init__(self) -> None:
        self.redis: Redis | None = None
        self.stop = asyncio.Event()

    # ------------------------------------------------------------------ #
    # Conexiones
    # ------------------------------------------------------------------ #
    async def connect_redis(self) -> Redis:
        while not self.stop.is_set():
            try:
                client = Redis.from_url(
                    REDIS_URL, decode_responses=True, socket_connect_timeout=5
                )
                await client.ping()
                log.info("redis_conectado", url=REDIS_URL)
                return client
            except (RedisError, OSError) as exc:
                log.warning("esperando_redis", url=REDIS_URL, error=str(exc))
                await asyncio.sleep(2)
        raise RuntimeError("detenido antes de conectar a Redis")

    async def ensure_group(self) -> None:
        """Crea los consumer groups (entrada y salida) si no existen."""
        assert self.redis is not None
        for stream in (STREAM_IN, STREAM_OUT):
            try:
                await self.redis.xgroup_create(stream, GROUP, id="0", mkstream=True)
                log.info(
                    "consumer_group_creado",
                    grupo=GROUP,
                    stream=stream,
                    id="0",
                )
            except ResponseError as exc:
                if "BUSYGROUP" in str(exc):
                    log.info(
                        "consumer_group_ya_existe",
                        grupo=GROUP,
                        stream=stream,
                    )
                else:
                    raise

    # ------------------------------------------------------------------ #
    # Circuit Breaker (lectura)
    # ------------------------------------------------------------------ #
    async def read_cb_state(self) -> str | None:
        assert self.redis is not None
        raw = await self.redis.get(CB_STATE_KEY)
        if raw is None:
            return None
        return raw.decode() if isinstance(raw, bytes) else raw

    # ------------------------------------------------------------------ #
    # Procesamiento de un mensaje
    # ------------------------------------------------------------------ #
    async def process_message(self, msg_id: str, fields: dict[str, str]) -> bool:
        """Valida, decide enrutamiento y publica en transactions:enrichment.

        Devuelve True si se puede hacer XACK (nunca lanza por malformado).
        """
        with tracer.start_as_current_span("router.process") as span:
            span.set_attribute("messaging.message_id", msg_id)
            span.set_attribute("messaging.stream_in", STREAM_IN)
            span.set_attribute("messaging.stream_out", STREAM_OUT)

            correlation_id = fields.get("correlation_id") or str(uuid.uuid4())
            span.set_attribute("correlation.id", correlation_id)

            # Si el mensaje ya fue remediado por el agent-remediator, confiamos en
            # que el payload está corregido y omitimos la validación estricta.
            is_remediated = fields.get("x-remediated", "").lower() == "true"

            if not is_remediated:
                try:
                    tx = validate_and_normalize(fields)
                except (ValueError, KeyError, TypeError, AttributeError) as exc:
                    # Reintentar no lo arregla: se descarta (XACK) para no bloquear el PEL.
                    span.set_attribute("mensaje.malformado", True)
                    span.set_attribute("error", str(exc))
                    log.error(
                        "evento_malformado_descartado",
                        message_id=msg_id,
                        error=str(exc),
                    )
                    return True
            else:
                tx = {
                    "transaction_id": str(fields.get("transaction_id", "")).strip(),
                    "store_id": str(fields.get("store_id", "")).strip(),
                    "product_id": str(fields.get("product_id", "")).strip(),
                    "quantity": str(fields.get("quantity", "")).strip(),
                    "unit_price": str(fields.get("unit_price", "")).strip(),
                    "timestamp": str(fields.get("timestamp", "")).strip(),
                }

            span.set_attribute("transaction.id", tx["transaction_id"])

            # Enrutamiento simplificado: OpenRouter es primario por defecto;
            # Ollama es SOLO fallback cuando el CB está OPEN.
            cb_state = await self.read_cb_state()
            cb_open = cb_state == "OPEN"

            if cb_open:
                target = "local"
                reason = "circuito abierto (CB OPEN) -> fallback Ollama"
                span.set_attribute("routing.target", "local")
                span.set_attribute("cb.state", "OPEN")
            else:
                target = "cloud"
                reason = "OpenRouter primario (DeepSeek)"
                span.set_attribute("routing.target", "cloud")
                span.set_attribute("cb.state", cb_state or "cerrado")

            out_fields = {
                "transaction_id": tx["transaction_id"],
                "store_id": tx["store_id"],
                "product_id": tx["product_id"],
                "quantity": tx["quantity"],
                "unit_price": tx["unit_price"],
                "timestamp": tx["timestamp"],
                "correlation_id": correlation_id,
                "x-routing-target": target,
                "routing_reason": reason,
                "retry_count": fields.get("retry_count", "0"),
                "x-remediated": fields.get("x-remediated", "false"),
                "remediation_count": fields.get("remediation_count", "0"),
                "source_stream": STREAM_IN,
                "source_id": msg_id,
                "source_node_id": fields.get("source_node_id", "central"),
            }

            assert self.redis is not None
            # Inyecta traceparent del span actual para continuar la traza en el
            # servicio consumidor (agent-analyst).
            out_fields = inject_trace_context(out_fields)
            await self.redis.xadd(STREAM_OUT, out_fields, id="*")

            # Métrica de enrutamiento dinámico para el dashboard.
            if target == "cloud":
                await self.redis.incr(METRIC_ROUTING_CLOUD)
            else:
                await self.redis.incr(METRIC_ROUTING_LOCAL)

            log.info(
                "mensaje_enrutado",
                transaction_id=tx["transaction_id"],
                correlation_id=correlation_id[:8],
                remediado=is_remediated,
                cb=cb_state or "cerrado",
                target=target,
                reason=reason,
                stream_out=STREAM_OUT,
            )
            return True

    # ------------------------------------------------------------------ #
    # Redis Streams
    # ------------------------------------------------------------------ #
    @staticmethod
    def _flatten(entries: Any) -> list[tuple[str, dict[str, str]]]:
        out: list[tuple[str, dict[str, str]]] = []
        for _stream, messages in entries or []:
            out.extend(messages)
        return out

    async def _replay_pending(self) -> None:
        assert self.redis is not None
        while True:
            entries = await self.redis.xreadgroup(
                GROUP, CONSUMER, {STREAM_IN: "0"}, count=10
            )
            messages = self._flatten(entries)
            if not messages:
                return
            for msg_id, fields in messages:
                ok = await self.process_message(msg_id, fields)
                if not ok:
                    return
                try:
                    await self.redis.xack(STREAM_IN, GROUP, msg_id)
                except (RedisError, OSError):
                    return

    # ------------------------------------------------------------------ #
    # Bucle principal
    # ------------------------------------------------------------------ #
    async def run(self) -> None:
        loop = asyncio.get_running_loop()
        for sig in (signal.SIGINT, signal.SIGTERM):
            with contextlib.suppress(NotImplementedError):
                loop.add_signal_handler(sig, self.stop.set)

        self.redis = await self.connect_redis()
        await self.ensure_group()

        log.info(
            "router_arrancado",
            entrada=STREAM_IN,
            grupo=GROUP,
            salida=STREAM_OUT,
            dlq_max_retries=DLQ_MAX_RETRIES,
        )
        while not self.stop.is_set():
            # Publicar heartbeat para que el dashboard sepa que el agente vive.
            try:
                await self.redis.set(HEARTBEAT_ROUTER, "1", ex=HEARTBEAT_TTL_S)
            except (RedisError, OSError):
                pass
            try:
                entries = await self.redis.xreadgroup(
                    GROUP, CONSUMER, {STREAM_IN: ">"}, count=1, block=BLOCK_MS
                )
            except ResponseError as exc:
                if "NOGROUP" in str(exc):
                    log.warning("consumer_group_no_existe_recreando")
                    await self.ensure_group()
                    continue
                log.error(
                    "redis_no_disponible_xreadgroup",
                    error=str(exc),
                    reintento_s=2,
                )
                await asyncio.sleep(2)
                continue
            except (RedisError, OSError) as exc:
                log.error(
                    "redis_no_disponible_xreadgroup",
                    error=str(exc),
                    reintento_s=2,
                )
                await asyncio.sleep(2)
                continue

            messages = self._flatten(entries)
            if not messages:
                try:
                    await self._replay_pending()
                except (RedisError, OSError) as exc:
                    log.error(
                        "redis_no_disponible_reintentando_pendientes",
                        error=str(exc),
                    )
                    await asyncio.sleep(2)
                continue

            for msg_id, fields in messages:
                # Activa el contexto de traza del mensaje antes de procesarlo.
                with extract_trace_context(fields):
                    try:
                        ok = await self.process_message(msg_id, fields)
                    except Exception as exc:
                        log.error(
                            "fallo_procesando_sin_xack",
                            message_id=msg_id,
                            error=str(exc),
                        )
                        ok = False
                    if ok:
                        try:
                            await self.redis.xack(STREAM_IN, GROUP, msg_id)
                        except (RedisError, OSError) as exc:
                            log.error(
                                "no_se_pudo_xack",
                                message_id=msg_id,
                                error=str(exc),
                            )
        await self.redis.aclose()
        log.info("router_detenido")


async def main() -> None:
    router = AgentRouter()
    await router.run()


if __name__ == "__main__":
    with contextlib.suppress(KeyboardInterrupt):
        asyncio.run(main())
