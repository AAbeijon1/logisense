"""LogiSense - Agent Action (Nivel 3, Paso 2 + Nivel 4, Paso 1).

Flujo de un mensaje:
  1. XREADGROUP GROUP action-group <consumer> COUNT 1 BLOCK N
     STREAMS transactions:action >
  2. Extrae el contexto de traza OpenTelemetry del traceparent del mensaje.
  3. Inserta la transacción en postgres-cmd con
     ON CONFLICT (transaction_id) DO NOTHING -> idempotencia garantizada.
  4. XACK en transactions:action.

Manejo de errores irrecuperables (DLQ):
  - El procesamiento se envuelve en try/except.
  - Si ocurre una excepción: reintento (< DLQ_MAX_RETRIES) o DLQ (>=).
  - Siempre se hace XACK tras éxito o DLQ: nunca deja un mensaje atascado.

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
import asyncpg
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

configure_structlog("agent-action", os.getenv("LOG_LEVEL", "INFO"))
log = structlog.get_logger("agent-action")

# ---------------------------------------------------------------------------
# Configuración
# ---------------------------------------------------------------------------
REDIS_URL = os.getenv("REDIS_URL", "redis://redis:6379/0")
CMD_DB_URL = os.getenv(
    "CMD_DB_URL", "postgresql://logisense:secret@postgres-cmd:5432/logisense_cmd"
)
STREAM = os.getenv("ACTION_STREAM", "transactions:action")
DLQ_STREAM = os.getenv("DLQ_STREAM", "transactions:dlq")
GROUP = os.getenv("ACTION_CONSUMER_GROUP", "action-group")
CONSUMER = os.getenv("ACTION_CONSUMER_NAME", "agent-action-1")
BLOCK_MS = int(os.getenv("STREAM_BLOCK_MS", "5000"))
PENDING_BATCH = 10

# Clave de salud (heartbeat) para el dashboard.
HEARTBEAT_ACTION = "agent:heartbeat:action"
HEARTBEAT_TTL_S = int(os.getenv("HEARTBEAT_TTL_S", "30"))

# Límite de reintentos antes de enviar a DLQ.
DLQ_MAX_RETRIES = int(os.getenv("DLQ_MAX_RETRIES", "3"))

# Inicializa OpenTelemetry (traces + metrics) - Nivel 4, Paso 1 y Paso 2.
tracer, meter = init_observability("agent-action")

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

INSERT_SQL = """
INSERT INTO transactions
    (transaction_id, store_id, product_id, quantity, unit_price, "timestamp",
     processed_at, anomaly_insight, source_node_id)
VALUES ($1, $2, $3, $4, $5, $6, NOW(), $7, $8)
ON CONFLICT (transaction_id) DO NOTHING
"""


class AgentAction:
    def __init__(self) -> None:
        self.redis: Redis | None = None
        self.pool: asyncpg.Pool | None = None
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

    async def connect_db(self) -> asyncpg.Pool:
        while not self.stop.is_set():
            try:
                pool = await asyncpg.create_pool(CMD_DB_URL, min_size=1, max_size=4)
                log.info("postgres_conectado", db="logisense_cmd")
                return pool
            except (asyncpg.PostgresError, OSError) as exc:
                log.warning("esperando_postgres", error=str(exc))
                await asyncio.sleep(2)
        raise RuntimeError("detenido antes de conectar a PostgreSQL")

    async def ensure_group(self) -> None:
        """Crea los consumer groups (entrada y DLQ) si no existen."""
        assert self.redis is not None
        for stream in (STREAM, DLQ_STREAM):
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
                    log.info("consumer_group_ya_existe", grupo=GROUP, stream=stream)
                else:
                    raise

    # ------------------------------------------------------------------ #
    # Procesamiento de un mensaje
    # ------------------------------------------------------------------ #
    async def process_message(self, msg_id: str, fields: dict[str, str]) -> bool:
        with tracer.start_as_current_span("action.process") as span:
            span.set_attribute("messaging.message_id", msg_id)
            span.set_attribute("messaging.stream_in", STREAM)
            span.set_attribute("db.table", "transactions")

            try:
                tx_id = uuid.UUID(fields["transaction_id"])
            except (KeyError, ValueError, AttributeError) as exc:
                span.set_attribute("mensaje.poison_pill", True)
                span.set_attribute("error", str(exc))
                log.error(
                    "mensaje_sin_transaction_id_valido_descartado",
                    message_id=msg_id,
                    error=str(exc),
                )
                raise exc  # poison pill: se manejará con retry/DLQ

            span.set_attribute("transaction.id", str(tx_id))

            try:
                quantity = int(fields["quantity"]) if fields.get("quantity") else 0
                unit_price = float(fields["unit_price"]) if fields.get("unit_price") else 0.0
            except (TypeError, ValueError) as exc:
                span.set_attribute("error", str(exc))
                log.error(
                    "quantity_unit_price_invalidos",
                    transaction_id=str(tx_id),
                    message_id=msg_id,
                    error=str(exc),
                )
                raise exc  # poison pill: se manejará con retry/DLQ

            ts_raw = fields.get("timestamp", "")
            try:
                occurred_at = datetime.fromisoformat(ts_raw)
                if occurred_at.tzinfo is None:
                    occurred_at = occurred_at.replace(tzinfo=timezone.utc)
            except (TypeError, ValueError):
                occurred_at = datetime.now(timezone.utc)

            assert self.pool is not None
            async with self.pool.acquire() as conn:
                await conn.execute(
                    INSERT_SQL,
                    tx_id,
                    fields.get("store_id", ""),
                    fields.get("product_id", ""),
                    quantity,
                    unit_price,
                    occurred_at,
                    fields.get("insight") or None,
                    fields.get("source_node_id") or None,
                )
            log.info(
                "transaccion_persistida",
                transaction_id=str(tx_id),
                store_id=fields.get("store_id", ""),
                product_id=fields.get("product_id", ""),
                quantity=quantity,
                unit_price=unit_price,
                db="postgres-cmd",
                idempotencia="ON CONFLICT DO NOTHING",
            )
            return True

    # ------------------------------------------------------------------ #
    # Reintento y DLQ
    # ------------------------------------------------------------------ #
    async def handle_retry_or_dlq(
        self,
        msg_id: str,
        fields: dict[str, str],
        exc: Exception,
    ) -> bool:
        """Gestiona reintento o envío a DLQ tras una excepción.

        Devuelve True si el mensaje original puede ser XACKeado.
        """
        try:
            retry_count = int(fields.get("retry_count", "0"))
        except (TypeError, ValueError):
            retry_count = 0

        correlation_id = fields.get("correlation_id", "")[:8]
        tx_id = fields.get("transaction_id", "")[:8]

        if retry_count < DLQ_MAX_RETRIES:
            new_retry_count = retry_count + 1
            # Vuelve a publicar en el mismo stream de origen con retry_count incrementado.
            retry_fields = dict(fields)
            retry_fields["retry_count"] = str(new_retry_count)
            retry_fields["last_error"] = f"{type(exc).__name__}: {exc}"
            retry_fields["retry_at"] = datetime.now(timezone.utc).isoformat()

            assert self.redis is not None
            # Inyecta traceparent para mantener la traza en el reintento.
            retry_fields = inject_trace_context(retry_fields)
            await self.redis.xadd(STREAM, retry_fields, id="*")
            log.warning(
                "fallo_republicado_reintento",
                transaction_id=tx_id,
                correlation_id=correlation_id,
                intento=new_retry_count,
                max_reintentos=DLQ_MAX_RETRIES,
                error=str(exc),
                stream=STREAM,
                retry_count=new_retry_count,
            )
            return True  # XACK del original

        # Se agotaron los reintentos: enviar a DLQ.
        dlq_fields = dict(fields)
        dlq_fields["retry_count"] = str(retry_count)
        dlq_fields["dlq_reason"] = "Max retries exceeded"
        dlq_fields["dlq_error"] = f"{type(exc).__name__}: {exc}"
        dlq_fields["dlq_at"] = datetime.now(timezone.utc).isoformat()
        dlq_fields["source_stream"] = STREAM
        dlq_fields["source_id"] = msg_id

        assert self.redis is not None
        # Inyecta traceparent para que el remediador continúe la traza.
        dlq_fields = inject_trace_context(dlq_fields)
        await self.redis.xadd(DLQ_STREAM, dlq_fields, id="*")
        log.warning(
            "mensaje_a_dlq",
            transaction_id=tx_id,
            correlation_id=correlation_id,
            reintentos_agotados=f"{retry_count}/{DLQ_MAX_RETRIES}",
            stream=DLQ_STREAM,
            dlq_reason="Max retries exceeded",
        )
        return True  # XACK del original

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
                GROUP, CONSUMER, {STREAM: "0"}, count=PENDING_BATCH
            )
            messages = self._flatten(entries)
            if not messages:
                return
            for msg_id, fields in messages:
                ok = await self.process_message(msg_id, fields)
                if not ok:
                    return
                try:
                    await self.redis.xack(STREAM, GROUP, msg_id)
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
        self.pool = await self.connect_db()
        await self.ensure_group()

        log.info(
            "action_arrancado",
            stream=STREAM,
            grupo=GROUP,
            dlq=DLQ_STREAM,
            db=CMD_DB_URL,
        )
        while not self.stop.is_set():
            # Publicar heartbeat para que el dashboard sepa que el agente vive.
            try:
                await self.redis.set(HEARTBEAT_ACTION, "1", ex=HEARTBEAT_TTL_S)
            except (RedisError, OSError):
                pass
            try:
                entries = await self.redis.xreadgroup(
                    GROUP, CONSUMER, {STREAM: ">"}, count=1, block=BLOCK_MS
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
                            "fallo_procesando_reintento_dlq",
                            message_id=msg_id,
                            error_type=type(exc).__name__,
                            error=str(exc),
                        )
                        ok = await self.handle_retry_or_dlq(msg_id, fields, exc)
                    # XACK siempre (éxito, reintento o DLQ): nunca deja mensaje atascado.
                    if ok:
                        try:
                            await self.redis.xack(STREAM, GROUP, msg_id)
                        except (RedisError, OSError) as exc:
                            log.error(
                                "no_se_pudo_xack",
                                message_id=msg_id,
                                error=str(exc),
                            )

        await self.redis.aclose()
        await self.pool.close()
        log.info("action_detenido")


async def main() -> None:
    action = AgentAction()
    await action.run()


if __name__ == "__main__":
    with contextlib.suppress(KeyboardInterrupt):
        asyncio.run(main())
