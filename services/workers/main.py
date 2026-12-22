"""LogiSense - Worker (Consumer Group de Redis Streams -> postgres-cmd + OpenRouter).

Flujo por mensaje:
  1. XREADGROUP GROUP logisense-workers <consumer> COUNT 1 BLOCK 5000
     STREAMS transactions:raw >     (solo mensajes nuevos sin asignar)
  2. Parsea y valida el evento.
  3. INSERT ... ON CONFLICT (transaction_id) DO NOTHING -> idempotente.
  4. Regla de anomalía: quantity >= 3 OR unit_price > 50.
  5. Si es anomalía, pide un insight (máx. 15 palabras) a OpenRouter y hace
     UPDATE de anomaly_insight. Si la IA falla, la fila queda con NULL.
  6. XACK solo si toda la escritura en PostgreSQL salió bien. Si la BD falla,
     NO se hace XACK: el mensaje queda en el PEL de este consumidor y se
     reintenta (al arrancar y en los ciclos ociosos de XREADGROUP).
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import logging
import math
import os
import signal
import socket
import uuid
from datetime import datetime, timezone
from typing import Any

import asyncpg
from dotenv import load_dotenv
from openai import AsyncOpenAI
from redis.asyncio import Redis
from redis.exceptions import RedisError, ResponseError

from circuit_breaker import CircuitBreaker, CircuitBreakerError

load_dotenv()

# --- Configuración (variables de entorno del .env / docker-compose) ----------
REDIS_URL = os.getenv("REDIS_URL", "redis://redis:6379/0")
CMD_DB_URL = os.getenv(
    "CMD_DB_URL", "postgresql://logisense:secret@postgres-cmd:5432/logisense_cmd"
)
OPENROUTER_API_KEY = (os.getenv("OPENROUTER_API_KEY") or "").strip()
OPENROUTER_MODEL = os.getenv("OPENROUTER_MODEL", "qwen/qwen-2.5-72b-instruct")
OPENROUTER_BASE_URL = os.getenv("OPENROUTER_BASE_URL", "https://openrouter.ai/api/v1")
OPENROUTER_TIMEOUT_S = float(os.getenv("OPENROUTER_TIMEOUT_S", "20"))

# --- Circuit Breaker (dependencia OpenRouter) --------------------------------
CB_FAILURE_THRESHOLD = int(os.getenv("CB_FAILURE_THRESHOLD", "5"))
CB_RECOVERY_TIMEOUT = float(os.getenv("CB_RECOVERY_TIMEOUT", "15"))
CB_TIMEOUT_SECONDS = float(os.getenv("CB_TIMEOUT_SECONDS", "3"))

# Texto de degradacion elegante cuando el circuito esta OPEN o la llamada falla.
FALLBACK_INSIGHT = (
    "ALERTA: Cantidad >= 3 o Precio > 50. [IA No Disponible - Modo Degradado]"
)

# Identificador del worker (para publicar estado compartido en Redis).
WORKER_ID = os.getenv("WORKER_ID", socket.gethostname())

STREAM = os.getenv("TRANSACTIONS_STREAM", "transactions:raw")
GROUP = os.getenv("CONSUMER_GROUP", "logisense-workers")
CONSUMER = os.getenv("CONSUMER_NAME", "worker-1")
BLOCK_MS = int(os.getenv("STREAM_BLOCK_MS", "5000"))
PENDING_BATCH = 10

# Regla de anomalía
ANOMALY_QUANTITY_MIN = 3
ANOMALY_PRICE_MIN = 50.0
INSIGHT_MAX_WORDS = 15

logging.basicConfig(
    level=os.getenv("LOG_LEVEL", "INFO"),
    format="%(asctime)s %(levelname)s [worker] %(message)s",
)
log = logging.getLogger(__name__)

INSERT_SQL = """
INSERT INTO transactions
    (transaction_id, store_id, product_id, quantity, unit_price, "timestamp", processed_at)
VALUES ($1, $2, $3, $4, $5, $6, NOW())
ON CONFLICT (transaction_id) DO NOTHING
RETURNING id
"""
SELECT_EXISTING_SQL = """
SELECT id, anomaly_insight FROM transactions WHERE transaction_id = $1
"""
UPDATE_INSIGHT_SQL = """
UPDATE transactions SET anomaly_insight = $1 WHERE id = $2
"""


# -----------------------------------------------------------------------------
# Parseo y reglas
# -----------------------------------------------------------------------------
class MalformedEvent(ValueError):
    """Evento que nunca va a poder insertarse aunque se reintente."""


def parse_event(fields: dict[str, str]) -> dict[str, Any]:
    """Convierte los campos del stream (todo strings) al tipo esperado por asyncpg."""
    try:
        transaction_id = uuid.UUID(fields["transaction_id"])
        if transaction_id.version != 4:
            raise ValueError("transaction_id no es UUID v4")

        timestamp = datetime.fromisoformat(fields["timestamp"])
        if timestamp.tzinfo is None:
            timestamp = timestamp.replace(tzinfo=timezone.utc)

        quantity = int(fields["quantity"])
        unit_price = float(fields["unit_price"])
        if not math.isfinite(unit_price):
            raise ValueError("unit_price no es finito")
        if quantity <= 0 or unit_price <= 0:
            raise ValueError("quantity y unit_price deben ser > 0")

        store_id = fields["store_id"].strip()
        product_id = fields["product_id"].strip()
        if not store_id or not product_id:
            raise ValueError("store_id/product_id vacíos")

        return {
            "transaction_id": transaction_id,
            "store_id": store_id,
            "product_id": product_id,
            "quantity": quantity,
            "unit_price": unit_price,
            "timestamp": timestamp,
        }
    except (KeyError, TypeError, ValueError) as exc:
        raise MalformedEvent(str(exc)) from exc


def is_anomaly(tx: dict[str, Any]) -> bool:
    return tx["quantity"] >= ANOMALY_QUANTITY_MIN or tx["unit_price"] > ANOMALY_PRICE_MIN


def build_prompt(tx: dict[str, Any]) -> str:
    datos = {
        "transaction_id": str(tx["transaction_id"]),
        "store_id": tx["store_id"],
        "product_id": tx["product_id"],
        "quantity": tx["quantity"],
        "unit_price": tx["unit_price"],
        "timestamp": tx["timestamp"].isoformat(),
    }
    datos_json = json.dumps(datos, ensure_ascii=False)
    return (
        f"Analiza esta transacción atípica: {datos_json}. "
        "Genera un insight de máximo 15 palabras sobre la posible causa "
        "(ej: 'Posible acaparamiento o error de carga')."
    )


def sanitize_insight(raw: str | None) -> str | None:
    """Limpia la respuesta del LLM y la recorta a 15 palabras."""
    if not raw:
        return None
    text = " ".join(raw.replace('"', " ").replace("\n", " ").split())
    if not text:
        return None
    return " ".join(text.split()[:INSIGHT_MAX_WORDS])[:280]


# -----------------------------------------------------------------------------
# IA (OpenRouter vía API compatible con OpenAI)
# -----------------------------------------------------------------------------
async def generate_insight(
    ai: AsyncOpenAI | None, cb: CircuitBreaker | None, tx: dict[str, Any]
) -> str | None:
    """Devuelve el insight real o el texto de fallback degradado. NUNCA lanza.

    - Sin API key: insight NULL (no hay circuito, no se hacen llamadas).
    - Circuito OPEN: fast-fail sin tocar la red, devuelve FALLBACK_INSIGHT.
    - Circuito CLOSED / HALF_OPEN: llama a OpenRouter a traves del circuit breaker.
      Exito -> insight real. Fallo -> conta fallo (puede abrir el circuito) y
      devuelve FALLBACK_INSIGHT (degradacion elegante, nunca NULL por IA).
    """
    if ai is None or cb is None:
        log.warning(
            "OPENROUTER_API_KEY vacía: tx=%s se guarda sin insight", tx["transaction_id"]
        )
        return None

    async def _call_openrouter() -> str:
        completion = await ai.chat.completions.create(
            model=OPENROUTER_MODEL,
            messages=[
                {
                    "role": "system",
                    "content": (
                        "Eres un analista de operaciones de retail. Respondes en "
                        "español, en una sola frase de máximo 15 palabras, sin comillas."
                    ),
                },
                {"role": "user", "content": build_prompt(tx)},
            ],
            max_tokens=60,
            temperature=0.2,
            extra_headers={"X-Title": "LogiSense"},
        )
        raw = completion.choices[0].message.content if completion.choices else None
        insight = sanitize_insight(raw)
        if insight is None:
            log.warning("OpenRouter devolvió respuesta vacía para tx=%s", tx["transaction_id"])
        return insight

    try:
        insight = await cb.call(_call_openrouter)
        return insight
    except CircuitBreakerError:
        # Fast-fail: circuito estaba OPEN o se abrio justo antes de la llamada.
        log.warning(
            "Circuito OPEN (fast-fail): tx=%s usa fallback",
            tx["transaction_id"],
        )
        return FALLBACK_INSIGHT
    except Exception as exc:
        # Fallo de red/HTTP/timeout: el circuito ya registro el fallo internamente.
        log.warning(
            "OpenRouter falló para tx=%s (%s: %s) -> fallback",
            tx["transaction_id"],
            type(exc).__name__,
            exc,
        )
        return FALLBACK_INSIGHT


# -----------------------------------------------------------------------------
# Persistencia de un mensaje
# -----------------------------------------------------------------------------
async def process_message(
    pool: asyncpg.Pool,
    ai: AsyncOpenAI | None,
    cb: CircuitBreaker | None,
    fields: dict[str, str],
) -> bool:
    """Procesa un evento. Devuelve True si se puede hacer XACK.

    Las excepciones de PostgreSQL se propagan a propósito: el llamador NO hace
    XACK y el mensaje queda pendiente para reprocesar.
    """
    try:
        tx = parse_event(fields)
    except MalformedEvent as exc:
        # Reintentar no lo arregla: se descarta (XACK) para no bloquear el PEL.
        log.error("Evento malformado descartado (%s): %s", exc, fields)
        return True

    async with pool.acquire() as conn:
        row_id = await conn.fetchval(
            INSERT_SQL,
            tx["transaction_id"],
            tx["store_id"],
            tx["product_id"],
            tx["quantity"],
            tx["unit_price"],
            tx["timestamp"],
        )

        if row_id is None:
            # Conflicto: ya existe una fila con ese transaction_id.
            row = await conn.fetchrow(SELECT_EXISTING_SQL, tx["transaction_id"])
            if row is None:
                # Carrera improbable (borrada entre INSERT y SELECT): reintentar.
                raise RuntimeError("fila no encontrada tras conflicto de unicidad")
            already_done = row["anomaly_insight"] is not None or not is_anomaly(tx)
            if already_done:
                log.info(
                    "tx=%s duplicada (id=%s); ya procesada, se ignora",
                    tx["transaction_id"],
                    row["id"],
                )
                return True
            # Duplicada pero quedó sin insight (p. ej. falló el UPDATE antes): reintentar IA.
            row_id = row["id"]
            log.info("tx=%s duplicada sin insight; se reevalúa anomalía", tx["transaction_id"])
        else:
            log.info(
                "tx=%s persistida id=%s store=%s product=%s qty=%s price=%s",
                tx["transaction_id"],
                row_id,
                tx["store_id"],
                tx["product_id"],
                tx["quantity"],
                tx["unit_price"],
            )

        if not is_anomaly(tx):
            return True

        log.info(
            "tx=%s ANOMALÍA (qty=%s, price=%s): consultando %s",
            tx["transaction_id"],
            tx["quantity"],
            tx["unit_price"],
            OPENROUTER_MODEL,
        )
        insight = await generate_insight(ai, cb, tx)
        if insight is None:
            return True  # dato guardado con anomaly_insight NULL (sin API key)

        await conn.execute(UPDATE_INSIGHT_SQL, insight, row_id)
        log.info("tx=%s insight guardado: %r", tx["transaction_id"], insight)
        return True


# -----------------------------------------------------------------------------
# Redis Streams
# -----------------------------------------------------------------------------
def _flatten(entries: Any) -> list[tuple[str, dict[str, str]]]:
    if not entries:
        return []
    out: list[tuple[str, dict[str, str]]] = []
    for _stream, messages in entries:
        out.extend(messages)
    return out


async def ensure_group(redis: Redis) -> None:
    """Crea el consumer group en id=0; BUSYGROUP significa que ya existe."""
    try:
        await redis.xgroup_create(STREAM, GROUP, id="0", mkstream=True)
        log.info("Consumer group '%s' creado en '%s' (id=0)", GROUP, STREAM)
    except ResponseError as exc:
        if "BUSYGROUP" in str(exc):
            log.info("Consumer group '%s' ya existe en '%s'", GROUP, STREAM)
        else:
            raise


async def _handle(
    redis: Redis,
    pool: asyncpg.Pool,
    ai: AsyncOpenAI | None,
    cb: CircuitBreaker | None,
    msg_id: str,
    fields: dict[str, str],
) -> bool:
    """Procesa + XACK. Devuelve True si el mensaje quedó acknowledged."""
    try:
        should_ack = await process_message(pool, ai, cb, fields)
    except Exception as exc:
        log.error(
            "Fallo de BD procesando %s (%s: %s) -> SIN XACK, queda pendiente",
            msg_id,
            type(exc).__name__,
            exc,
        )
        return False

    if not should_ack:
        return False

    try:
        await redis.xack(STREAM, GROUP, msg_id)
        log.info("XACK %s", msg_id)
        return True
    except (RedisError, OSError) as exc:
        log.error("No se pudo hacer XACK de %s: %s (se reintentará)", msg_id, exc)
        return False


async def replay_pending(
    redis: Redis, pool: asyncpg.Pool, ai: AsyncOpenAI | None, cb: CircuitBreaker | None
) -> None:
    """Reintenta los mensajes pendientes (PEL) de ESTE consumidor.

    XREADGROUP con ID '0' devuelve las entradas ya entregadas y no acked.
    Se corta al primer fallo de BD para no entrar en bucle cerrado.
    """
    while True:
        entries = await redis.xreadgroup(GROUP, CONSUMER, {STREAM: "0"}, count=PENDING_BATCH)
        messages = _flatten(entries)
        if not messages:
            return
        for msg_id, fields in messages:
            ok = await _handle(redis, pool, ai, cb, msg_id, fields)
            if not ok:
                return


async def consume_forever(
    redis: Redis,
    pool: asyncpg.Pool,
    ai: AsyncOpenAI | None,
    cb: CircuitBreaker | None,
    stop: asyncio.Event,
) -> None:
    while not stop.is_set():
        try:
            entries = await redis.xreadgroup(
                GROUP, CONSUMER, {STREAM: ">"}, count=1, block=BLOCK_MS
            )
        except (RedisError, OSError) as exc:
            log.error("Redis no disponible en XREADGROUP: %s; reintento en 2 s", exc)
            await asyncio.sleep(2)
            continue

        messages = _flatten(entries)
        if not messages:
            # Sin eventos nuevos: aprovechar para reintentar pendientes propios.
            try:
                await replay_pending(redis, pool, ai, cb)
            except (RedisError, OSError) as exc:
                log.error("Redis no disponible reintentando pendientes: %s", exc)
                await asyncio.sleep(2)
            continue

        for msg_id, fields in messages:
            await _handle(redis, pool, ai, cb, msg_id, fields)


# -----------------------------------------------------------------------------
# Conexiones y arranque
# -----------------------------------------------------------------------------
async def connect_redis() -> Redis:
    while True:
        client = Redis.from_url(REDIS_URL, decode_responses=True, socket_connect_timeout=5)
        try:
            await client.ping()
            log.info("Conectado a Redis: %s", REDIS_URL)
            return client
        except (RedisError, OSError) as exc:
            log.warning("Esperando Redis (%s): %s", REDIS_URL, exc)
            await client.aclose()
            await asyncio.sleep(2)


async def connect_db() -> asyncpg.Pool:
    while True:
        try:
            pool = await asyncpg.create_pool(CMD_DB_URL, min_size=1, max_size=4)
            log.info("Conectado a PostgreSQL (command DB)")
            return pool
        except (asyncpg.PostgresError, OSError) as exc:
            log.warning("Esperando PostgreSQL: %s", exc)
            await asyncio.sleep(2)


def build_ai_client() -> AsyncOpenAI | None:
    if not OPENROUTER_API_KEY:
        log.warning("OPENROUTER_API_KEY vacía: se persistirán las transacciones sin insight")
        return None
    return AsyncOpenAI(
        base_url=OPENROUTER_BASE_URL,
        api_key=OPENROUTER_API_KEY,
        timeout=OPENROUTER_TIMEOUT_S,
        max_retries=1,
    )


async def main() -> None:
    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        with contextlib.suppress(NotImplementedError):
            loop.add_signal_handler(sig, stop.set)

    log.info(
        "Worker arrancando: stream=%s group=%s consumer=%s model=%s",
        STREAM,
        GROUP,
        CONSUMER,
        OPENROUTER_MODEL,
    )

    redis = await connect_redis()
    pool = await connect_db()
    ai = build_ai_client()
    cb = CircuitBreaker(
        failure_threshold=CB_FAILURE_THRESHOLD,
        recovery_timeout=CB_RECOVERY_TIMEOUT,
        timeout_seconds=CB_TIMEOUT_SECONDS,
        worker_id=WORKER_ID,
        redis=redis,
    )
    log.info(
        "Circuit Breaker: umbral=%d recuperacion=%.0fs timeout=%.1fs worker_id=%s",
        CB_FAILURE_THRESHOLD,
        CB_RECOVERY_TIMEOUT,
        CB_TIMEOUT_SECONDS,
        WORKER_ID,
    )
    try:
        await ensure_group(redis)
        try:
            await replay_pending(redis, pool, ai, cb)
        except (RedisError, OSError) as exc:
            log.error("No se pudieron reintentar pendientes al inicio: %s", exc)
        await consume_forever(redis, pool, ai, cb, stop)
    finally:
        await redis.aclose()
        await pool.close()
        if ai is not None:
            await ai.close()
        log.info("Worker detenido.")


if __name__ == "__main__":
    with contextlib.suppress(KeyboardInterrupt):
        asyncio.run(main())
