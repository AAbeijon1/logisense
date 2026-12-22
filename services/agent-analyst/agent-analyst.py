"""LogiSense - Agent Analyst (Nivel 3, Paso 2).

Flujo de un mensaje:
  1. XREADGROUP GROUP analyst-group <consumer> COUNT 1 BLOCK N
     STREAMS transactions:enrichment >
  2. Lee la cabecera x-routing-target del mensaje.
  3. Si local  -> llama a Ollama (http://ollama:11434/api/generate, modelo llama3:8b).
     Si cloud  -> llama a OpenRouter (API compatible con OpenAI, modelo DeepSeek).
  4. Manejo de fallos de OpenRouter: si falla (timeout o 5xx/error),
     incrementa cb:failures en Redis; al superar el umbral abre el CB
     de forma atómica (SET cb:state:openrouter OPEN EX recovery_timeout).
  5. Publica el resultado enriquecido en transactions:action y XACK.

Manejo de errores irrecuperables (DLQ):
  - El procesamiento se envuelve en try/except.
  - Si ocurre una excepción (JSON inválido, error de parsing, etc.):
      1. Lee retry_count del mensaje.
      2. Si retry_count < DLQ_MAX_RETRIES: incrementa, vuelve a publicar en
         el mismo stream de origen (transactions:enrichment) y hace XACK.
      3. Si retry_count >= DLQ_MAX_RETRIES: publica en transactions:dlq con
         dlq_reason="Max retries exceeded" y hace XACK para liberar el grupo.
  - Siempre se hace XACK: nunca deja un mensaje atascado en el PEL.
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import logging
import os
import signal
from datetime import datetime, timezone
from typing import Any

import httpx
from dotenv import load_dotenv
from openai import AsyncOpenAI
from redis.asyncio import Redis
from redis.exceptions import RedisError, ResponseError

load_dotenv()

# ---------------------------------------------------------------------------
# Configuración
# ---------------------------------------------------------------------------
REDIS_URL = os.getenv("REDIS_URL", "redis://redis:6379/0")
STREAM_IN = os.getenv("ENRICHMENT_STREAM", "transactions:enrichment")
STREAM_OUT = os.getenv("ACTION_STREAM", "transactions:action")
DLQ_STREAM = os.getenv("DLQ_STREAM", "transactions:dlq")
GROUP = os.getenv("ANALYST_CONSUMER_GROUP", "analyst-group")
CONSUMER = os.getenv("ANALYST_CONSUMER_NAME", "agent-analyst-1")
BLOCK_MS = int(os.getenv("STREAM_BLOCK_MS", "5000"))

# Clave de salud (heartbeat) para el dashboard.
HEARTBEAT_ANALYST = "agent:heartbeat:analyst"
HEARTBEAT_TTL_S = int(os.getenv("HEARTBEAT_TTL_S", "30"))

# Ollama (fallback solo cuando el CB está OPEN)
OLLAMA_URL = os.getenv("OLLAMA_URL", "http://ollama:11434")
OLLAMA_MODEL = os.getenv("OLLAMA_MODEL", "llama3:8b")

# OpenRouter (primario por defecto)
OPENROUTER_API_KEY = (
    (os.getenv("OPENROUTER_API_KEY") or os.getenv("OPENROUTER_KEY") or "")
    .strip()
)
OPENROUTER_MODEL = os.getenv("OPENROUTER_MODEL", "deepseek/deepseek-v4.1-flash-1214")
OPENROUTER_BASE_URL = os.getenv("OPENROUTER_BASE_URL", "https://openrouter.ai/api/v1")
OPENROUTER_TIMEOUT_S = float(os.getenv("OPENROUTER_TIMEOUT_S", "10"))

# Circuit Breaker dedicado a OpenRouter (claves compartidas con el router)
CB_STATE_KEY = os.getenv("CB_STATE_KEY", "cb:state:openrouter")
CB_FAILURES_KEY = os.getenv("CB_FAILURES_KEY", "cb:failures")
CB_FAILURE_THRESHOLD = int(os.getenv("CB_FAILURE_THRESHOLD", "5"))
CB_RECOVERY_TIMEOUT = int(os.getenv("CB_RECOVERY_TIMEOUT", "15"))

# Límite de reintentos antes de enviar a DLQ.
DLQ_MAX_RETRIES = int(os.getenv("DLQ_MAX_RETRIES", "3"))

FALLBACK_INSIGHT = "[IA No Disponible - Modo Degradado]"

# Campos requeridos para que el analista pueda construir el prompt.
REQUIRED_FIELDS = (
    "transaction_id",
    "store_id",
    "product_id",
    "quantity",
    "unit_price",
    "timestamp",
)

logging.basicConfig(
    level=os.getenv("LOG_LEVEL", "INFO"),
    format="%(asctime)s %(levelname)s [agent-analyst] %(message)s",
)
log = logging.getLogger(__name__)


class AgentAnalyst:
    def __init__(self) -> None:
        self.redis: Redis | None = None
        self.http: httpx.AsyncClient | None = None
        self.openai: AsyncOpenAI | None = None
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

    async def ensure_group(self) -> None:
        """Crea los consumer groups (entrada, salida y DLQ) si no existen."""
        assert self.redis is not None
        for stream in (STREAM_IN, STREAM_OUT, DLQ_STREAM):
            try:
                await self.redis.xgroup_create(stream, GROUP, id="0", mkstream=True)
                log.info("Consumer group '%s' creado en '%s' (id=0)", GROUP, stream)
            except ResponseError as exc:
                if "BUSYGROUP" in str(exc):
                    log.info(
                        "Consumer group '%s' ya existe en '%s'", GROUP, stream
                    )
                else:
                    raise

    # ------------------------------------------------------------------ #
    # Circuit Breaker (operaciones atómicas en Redis)
    # ------------------------------------------------------------------ #
    async def cb_state(self) -> str | None:
        assert self.redis is not None
        raw = await self.redis.get(CB_STATE_KEY)
        if raw is None:
            return None
        return raw.decode() if isinstance(raw, bytes) else raw

    async def cb_incr_failure(self) -> int:
        """Registra un fallo de OpenRouter y abre el CB si se supera el umbral."""
        assert self.redis is not None
        count = await self.redis.incr(CB_FAILURES_KEY)
        if count >= CB_FAILURE_THRESHOLD:
            # Apertura atómica: SET OPEN con TTL de recuperación.
            await self.redis.set(CB_STATE_KEY, "OPEN", ex=CB_RECOVERY_TIMEOUT)
            log.warning(
                "CB de OpenRouter ABIERTO (OPEN) tras %d fallos consecutivos", count
            )
        return count

    async def cb_reset(self) -> None:
        assert self.redis is not None
        await self.redis.set(CB_STATE_KEY, "CLOSED")
        await self.redis.set(CB_FAILURES_KEY, 0)
        log.info("CB de OpenRouter CERRADO (CLOSED): recuperación exitosa")

    # ------------------------------------------------------------------ #
    # Llamadas a modelos
    # ------------------------------------------------------------------ #
    async def build_prompt(self, fields: dict[str, str]) -> str:
        datos = {
            "transaction_id": fields.get("transaction_id"),
            "store_id": fields.get("store_id"),
            "product_id": fields.get("product_id"),
            "quantity": fields.get("quantity"),
            "unit_price": fields.get("unit_price"),
            "timestamp": fields.get("timestamp"),
        }
        return (
            "Analiza esta transacción: "
            + json.dumps(datos, ensure_ascii=False)
            + ". Genera un insight de máximo 15 palabras en español sobre la posible causa."
        )

    async def call_ollama(self, prompt: str) -> str | None:
        """Envía el prompt a Ollama y devuelve el insight (o None si falla)."""
        assert self.http is not None
        payload = {"model": OLLAMA_MODEL, "prompt": prompt, "stream": False}
        resp = await self.http.post(
            f"{OLLAMA_URL}/api/generate", json=payload, timeout=OPENROUTER_TIMEOUT_S
        )
        resp.raise_for_status()
        data = resp.json()
        text = data.get("response", "") or ""
        insight = " ".join(text.replace('"', " ").replace("\n", " ").split())[:280]
        return insight or None

    async def call_openrouter(self, prompt: str) -> str | None:
        """Envía el prompt a OpenRouter y devuelve el insight. Lanza si falla."""
        if self.openai is None:
            self.openai = AsyncOpenAI(
                base_url=OPENROUTER_BASE_URL,
                api_key=OPENROUTER_API_KEY,
                timeout=OPENROUTER_TIMEOUT_S,
                max_retries=1,
            )
        completion = await self.openai.chat.completions.create(
            model=OPENROUTER_MODEL,
            messages=[
                {
                    "role": "system",
                    "content": (
                        "Eres un analista de operaciones de retail. Respondes en "
                        "español, en una sola frase de máximo 15 palabras, sin comillas."
                    ),
                },
                {"role": "user", "content": prompt},
            ],
            max_tokens=60,
            temperature=0.2,
            extra_headers={"X-Title": "LogiSense"},
        )
        raw = completion.choices[0].message.content if completion.choices else None
        if not raw:
            return None
        insight = " ".join(raw.replace('"', " ").replace("\n", " ").split())[:280]
        return insight or None

    # ------------------------------------------------------------------ #
    # Validación de campos requeridos
    # ------------------------------------------------------------------ #
    def validate_required_fields(self, fields: dict[str, str]) -> None:
        """Lanza ValueError si faltan campos requeridos (poison pill)."""
        missing = [f for f in REQUIRED_FIELDS if f not in fields or fields[f] in (None, "")]
        if missing:
            raise ValueError(f"campos faltantes: {missing}")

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
            await self.redis.xadd(STREAM_IN, retry_fields, id="*")
            log.warning(
                "tx=%s corr=%s fallo (intento %d/%d): %s -> re-publicado en %s con retry_count=%d",
                tx_id,
                correlation_id,
                new_retry_count,
                DLQ_MAX_RETRIES,
                exc,
                STREAM_IN,
                new_retry_count,
            )
            return True  # XACK del original

        # Se agotaron los reintentos: enviar a DLQ.
        dlq_fields = dict(fields)
        dlq_fields["retry_count"] = str(retry_count)
        dlq_fields["dlq_reason"] = "Max retries exceeded"
        dlq_fields["dlq_error"] = f"{type(exc).__name__}: {exc}"
        dlq_fields["dlq_at"] = datetime.now(timezone.utc).isoformat()
        dlq_fields["source_stream"] = STREAM_IN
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
    # Procesamiento de un mensaje
    # ------------------------------------------------------------------ #
    async def process_message(self, msg_id: str, fields: dict[str, str]) -> bool:
        target = fields.get("x-routing-target", "local")
        correlation_id = fields.get("correlation_id") or ""
        tx_id = fields.get("transaction_id", "")

        # Donde se envía la petición (refleja la decisión de enrutamiento del router).
        source = "ollama" if target == "local" else "openrouter"

        try:
            # Validar campos requeridos: lanza ValueError para poison pills.
            self.validate_required_fields(fields)

            prompt = await self.build_prompt(fields)

            insight: str | None = None
            error: str | None = None

            if target == "local":
                insight = await self.call_ollama(prompt)
                log.info(
                    "tx=%s corr=%s -> Ollama (local) insight=%r",
                    tx_id,
                    correlation_id[:8],
                    insight,
                )
            else:
                # cloud: OpenRouter (primario por defecto)
                try:
                    insight = await self.call_openrouter(prompt)
                    # Si el circuito estaba en HALF_OPEN y la llamada tuvo éxito, cerrarlo.
                    current = await self.cb_state()
                    if current == "HALF_OPEN":
                        await self.cb_reset()
                    log.info(
                        "tx=%s corr=%s -> OpenRouter (cloud, %s) insight=%r",
                        tx_id,
                        correlation_id[:8],
                        OPENROUTER_MODEL,
                        insight,
                    )
                except Exception as exc:
                    # Fallo de OpenRouter (timeout o 5xx): contar fallo y abrir CB si corresponde.
                    await self.cb_incr_failure()
                    error = f"{type(exc).__name__}: {exc}"
                    log.warning(
                        "tx=%s corr=%s OpenRouter falló (%s) -> fallback degradado",
                        tx_id,
                        correlation_id[:8],
                        error,
                    )

            out_fields = {
                "transaction_id": fields.get("transaction_id", ""),
                "store_id": fields.get("store_id", ""),
                "product_id": fields.get("product_id", ""),
                "quantity": fields.get("quantity", ""),
                "unit_price": fields.get("unit_price", ""),
                "timestamp": fields.get("timestamp", ""),
                "correlation_id": correlation_id,
                "x-routing-target": target,
                "retry_count": fields.get("retry_count", "0"),
                "x-remediated": fields.get("x-remediated", "false"),
                "remediation_count": fields.get("remediation_count", "0"),
                "enrichment_source": source,
                "insight": insight or "",
                "error": error or "",
                "enriched_at": datetime.now(timezone.utc).isoformat(),
            }

            assert self.redis is not None
            await self.redis.xadd(STREAM_OUT, out_fields, id="*")
            return True

        except Exception as exc:
            # Excepción irrecuperable durante el procesamiento: reintento o DLQ.
            log.error(
                "tx=%s corr=%s excepción irrecuperable (%s: %s)",
                tx_id,
                correlation_id[:8],
                type(exc).__name__,
                exc,
            )
            return await self.handle_retry_or_dlq(msg_id, fields, exc)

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
                try:
                    ok = await self.process_message(msg_id, fields)
                except Exception:
                    ok = False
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
        self.http = httpx.AsyncClient(timeout=OPENROUTER_TIMEOUT_S)
        await self.ensure_group()

        log.info(
            "Analyst arrancado: entrada=%s grupo=%s salida=%s dlq=%s ollama=%s model=%s",
            STREAM_IN,
            GROUP,
            STREAM_OUT,
            DLQ_STREAM,
            OLLAMA_URL,
            OPENROUTER_MODEL,
        )
        while not self.stop.is_set():
            # Publicar heartbeat para que el dashboard sepa que el agente vive.
            try:
                await self.redis.set(HEARTBEAT_ANALYST, "1", ex=HEARTBEAT_TTL_S)
            except (RedisError, OSError):
                pass
            try:
                entries = await self.redis.xreadgroup(
                    GROUP, CONSUMER, {STREAM_IN: ">"}, count=1, block=BLOCK_MS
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
                    log.error("Fallo procesando %s: %s; sin XACK", msg_id, exc)
                    ok = False
                # XACK siempre (éxito, fallback, reintento o DLQ): nunca deja mensaje atascado.
                if ok:
                    try:
                        await self.redis.xack(STREAM_IN, GROUP, msg_id)
                    except (RedisError, OSError) as exc:
                        log.error("No se pudo XACK %s: %s", msg_id, exc)

        await self.http.aclose()
        await self.redis.aclose()
        log.info("Analyst detenido.")


async def main() -> None:
    analyst = AgentAnalyst()
    await analyst.run()


if __name__ == "__main__":
    with contextlib.suppress(KeyboardInterrupt):
        asyncio.run(main())
