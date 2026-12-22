"""LogiSense - Agent Action (Nivel 3, Paso 2).

Flujo de un mensaje:
  1. XREADGROUP GROUP action-group <consumer> COUNT 1 BLOCK N
     STREAMS transactions:action >
  2. Inserta la transacción en postgres-cmd con
     ON CONFLICT (transaction_id) DO NOTHING -> idempotencia garantizada.
  3. XACK en transactions:action.

Manejo de errores irrecuperables (DLQ):
  - El procesamiento se envuelve en try/except.
  - Si ocurre una excepción (error de BD, parsing, etc.):
      1. Lee retry_count del mensaje.
      2. Si retry_count < DLQ_MAX_RETRIES: incrementa, vuelve a publicar en
         el mismo stream de origen (transactions:action) y hace XACK.
      3. Si retry_count >= DLQ_MAX_RETRIES: publica en transactions:dlq con
         dlq_reason="Max retries exceeded" y hace XACK para liberar el grupo.
  - Siempre se hace XACK tras éxito o DLQ: nunca deja un mensaje atascado en el PEL.
"""

from __future__ import annotations

import asyncio
import contextlib
import logging
import os
import signal
import uuid
from datetime import datetime, timezone
from typing import Any

import asyncpg
from dotenv import load_dotenv
from redis.asyncio import Redis
from redis.exceptions import RedisError, ResponseError

load_dotenv()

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

logging.basicConfig(
    level=os.getenv("LOG_LEVEL", "INFO"),
    format="%(asctime)s %(levelname)s [agent-action] %(message)s",
)
log = logging.getLogger(__name__)

INSERT_SQL = """
INSERT INTO transactions
    (transaction_id, store_id, product_id, quantity, unit_price, "timestamp",
     processed_at, anomaly_insight)
VALUES ($1, $2, $3, $4, $5, $6, NOW(), $7)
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
                log.info("Conectado a Redis: %s", REDIS_URL)
                return client
            except (RedisError, OSError) as exc:
                log.warning("Esperando Redis (%s): %s", REDIS_URL, exc)
                await asyncio.sleep(2)
        raise RuntimeError("detenido antes de conectar a Redis")

    async def connect_db(self) -> asyncpg.Pool:
        while not self.stop.is_set():
            try:
                pool = await asyncpg.create_pool(CMD_DB_URL, min_size=1, max_size=4)
                log.info("Conectado a PostgreSQL (command DB)")
                return pool
            except (asyncpg.PostgresError, OSError) as exc:
                log.warning("Esperando PostgreSQL: %s", exc)
                await asyncio.sleep(2)
        raise RuntimeError("detenido antes de conectar a PostgreSQL")

    async def ensure_group(self) -> None:
        """Crea los consumer groups (entrada y DLQ) si no existen."""
        assert self.redis is not None
        for stream in (STREAM, DLQ_STREAM):
            try:
                await self.redis.xgroup_create(stream, GROUP, id="0", mkstream=True)
                log.info("Consumer group '%s' creado en '%s' (id=0)", GROUP, stream)
            except ResponseError as exc:
                if "BUSYGROUP" in str(exc):
                    log.info("Consumer group '%s' ya existe en '%s'", GROUP, stream)
                else:
                    raise

    # ------------------------------------------------------------------ #
    # Procesamiento de un mensaje
    # ------------------------------------------------------------------ #
    async def process_message(self, msg_id: str, fields: dict[str, str]) -> bool:
        try:
            tx_id = uuid.UUID(fields["transaction_id"])
        except (KeyError, ValueError, AttributeError) as exc:
            log.error("Mensaje sin transaction_id válido, descartado: %s", msg_id)
            raise exc  # poison pill: se manejará con retry/DLQ

        try:
            quantity = int(fields["quantity"]) if fields.get("quantity") else 0
            unit_price = float(fields["unit_price"]) if fields.get("unit_price") else 0.0
        except (TypeError, ValueError) as exc:
            log.error("quantity/unit_price inválidos en %s, descartado: %s", tx_id, msg_id)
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
            )
        log.info(
            "tx=%s persistida en postgres-cmd (idempotente ON CONFLICT)", tx_id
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
            await self.redis.xadd(STREAM, retry_fields, id="*")
            log.warning(
                "tx=%s corr=%s fallo (intento %d/%d): %s -> re-publicado en %s con retry_count=%d",
                tx_id,
                correlation_id,
                new_retry_count,
                DLQ_MAX_RETRIES,
                exc,
                STREAM,
                new_retry_count,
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
        await self.redis.xadd(DLQ_STREAM, dlq_fields, id="*")
        log.warning(
            "tx=%s corr=%s DLQ: reintentos agotados (%d/%d) -> %s (dlq_reason=Max retries exceeded)",
            tx_id,
            correlation_id,
            retry_count,
            DLQ_MAX_RETRIES,
            DLQ_STREAM,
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
            "Action arrancado: stream=%s grupo=%s dlq=%s db=%s", STREAM, GROUP, DLQ_STREAM, CMD_DB_URL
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
                    log.warning("Consumer group no existe; recreando...")
                    await self.ensure_group()
                    continue
                log.error("Redis no disponible en XREADGROUP: %s; reintento en 2s", exc)
                await asyncio.sleep(2)
                continue
            except (RedisError, OSError) as exc:
                log.error("Redis no disponible en XREADGROUP: %s; reintento en 2s", exc)
                await asyncio.sleep(2)
                continue

            messages = self._flatten(entries)
            if not messages:
                try:
                    await self._replay_pending()
                except (RedisError, OSError) as exc:
                    log.error("Redis no disponible reintentando pendientes: %s", exc)
                    await asyncio.sleep(2)
                continue

            for msg_id, fields in messages:
                try:
                    ok = await self.process_message(msg_id, fields)
                except Exception as exc:
                    log.error(
                        "Fallo procesando %s (%s: %s) -> reintento/DLQ",
                        msg_id,
                        type(exc).__name__,
                        exc,
                    )
                    ok = await self.handle_retry_or_dlq(msg_id, fields, exc)
                # XACK siempre (éxito, reintento o DLQ): nunca deja mensaje atascado.
                if ok:
                    try:
                        await self.redis.xack(STREAM, GROUP, msg_id)
                    except (RedisError, OSError) as exc:
                        log.error("No se pudo XACK %s: %s", msg_id, exc)

        await self.redis.aclose()
        await self.pool.close()
        log.info("Action detenido.")


async def main() -> None:
    action = AgentAction()
    await action.run()


if __name__ == "__main__":
    with contextlib.suppress(KeyboardInterrupt):
        asyncio.run(main())
