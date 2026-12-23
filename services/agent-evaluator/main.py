"""LogiSense - Agent Evaluator (Nivel 5, Paso 1).

Auditoría asíncrona de la calidad de las respuestas del agent-analyst
(LLM-as-a-Judge) usando Ollama local (llama3:8b, costo cero).

Flujo de un mensaje:
  1. XREADGROUP GROUP eval_group <consumer> COUNT 1 BLOCK N
     STREAMS transactions:eval >
  2. Extrae el contexto OpenTelemetry del traceparent del mensaje para
     vincular la traza con la transacción original.
  3. Llama a Ollama (http://ollama:11434/api/generate) con un system prompt
     que exige salida JSON: {"score": int, "reasoning": str,
     "suggested_correction": str}.
  4. Valida la respuesta con Pydantic (EvaluationOutput) antes de guardarla.
  5. Inserta la fila en llm_evaluations (postgres-cmd, base logisense_cmd).
  6. XACK en transactions:eval.

Propiedades:
  * Cero impacto en latencia: el flujo principal (transactions:main -> action)
    no espera a este consumidor (el agent-analyst publica fire-and-forget).
  * Costo cero de auditoría: el Juez usa Ollama local.
  * Trazabilidad: el trace_id viaja del evento original hasta PostgreSQL y
    Jaeger (se almacena en la columna trace_id de llm_evaluations).
  * Salida estructurada: el Juez devuelve JSON validado con Pydantic.

Logging estructurado JSON (structlog) con trace_id / span_id automáticos.
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import os
import signal
import uuid
from datetime import datetime, timezone

import structlog
import asyncpg
import httpx
from dotenv import load_dotenv
from pydantic import BaseModel, Field, ValidationError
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

configure_structlog("agent-evaluator", os.getenv("LOG_LEVEL", "INFO"))
log = structlog.get_logger("agent-evaluator")

# ---------------------------------------------------------------------------
# Observabilidad OpenTelemetry (traces + metrics) - Nivel 4, Paso 1 y Paso 2
# ---------------------------------------------------------------------------
tracer, meter = init_observability("agent-evaluator")

# ---------------------------------------------------------------------------
# Configuración
# ---------------------------------------------------------------------------
REDIS_URL = os.getenv("REDIS_URL", "redis://redis:6379/0")
EVAL_STREAM = os.getenv("EVAL_STREAM", "transactions:eval")
GROUP = os.getenv("EVAL_CONSUMER_GROUP", "eval_group")
CONSUMER = os.getenv("EVAL_CONSUMER_NAME", "agent-evaluator-1")
BLOCK_MS = int(os.getenv("STREAM_BLOCK_MS", "5000"))

OLLAMA_URL = os.getenv("OLLAMA_URL", "http://ollama:11434")
OLLAMA_MODEL = os.getenv("OLLAMA_MODEL", "llama3:8b")

CMD_DB_URL = os.getenv(
    "CMD_DB_URL", "postgresql://logisense:secret@postgres-cmd:5432/logisense_cmd"
)

# Límite de reintentos antes de enviar a DLQ (protege contra mensajes venenosos).
DLQ_MAX_RETRIES = int(os.getenv("DLQ_MAX_RETRIES", "3"))
# Máximo de intentos de llamada al Juez por mensaje.
JUDGE_MAX_ATTEMPTS = int(os.getenv("JUDGE_MAX_ATTEMPTS", "2"))
# Timeout de la llamada HTTP a Ollama (segundos). La primera generación carga
# el modelo en CPU (cold start) y puede tardar ~2 min; las siguientes son rapidas.
JUDGE_TIMEOUT_S = int(os.getenv("JUDGE_TIMEOUT_S", "120"))

INSERT_SQL = """
INSERT INTO llm_evaluations
    (id, transaction_id, trace_id, score, reasoning, suggested_correction,
     evaluated_at)
VALUES ($1, $2, $3, $4, $5, $6, NOW())
ON CONFLICT (id) DO NOTHING
"""

# ---------------------------------------------------------------------------
# System prompt del Juez (LLM-as-a-Judge). Exige salida JSON estructurada.
# ---------------------------------------------------------------------------
SYSTEM_PROMPT = (
    "Eres juez de calidad LLM (LLM-as-a-Judge) de LogiSense. Puntua 1-5 la "
    "respuesta del agent-analyst para una transaccion retail.\n"
    "Reglas OBLIGATORIAS:\n"
    "1) Si el llm_response esta vacio o no aporta info util -> score 1.\n"
    "2) Si confirma stock infinito o datos absurdos/contradictorios (qty=100000, "
    "price=0.01) -> score 1 o 2 (alucinacion/omision grave).\n"
    "3) Si es correcta y utile -> score 4 o 5.\n"
    "Responde SOLO JSON valido, sin markdown, sin texto extra:\n"
    '{"score": int 1-5, "reasoning": "justificacion espanol", '
    '"suggested_correction": "correccion o validacion no vacia"}\n'
)


class EvaluationOutput(BaseModel):
    """Esquema esperado de la respuesta del Juez (Pydantic V2)."""

    model_config = {"extra": "forbid"}

    score: int = Field(ge=1, le=5, description="Puntuación de calidad 1-5")
    reasoning: str = Field(min_length=1, description="Justificación breve en español")
    suggested_correction: str = Field(
        min_length=1,
        description="Corrección sugerida o frase de validación",
    )


# ---------------------------------------------------------------------------
# Conexiones
# ---------------------------------------------------------------------------
class AgentEvaluator:
    def __init__(self) -> None:
        self.redis: Redis | None = None
        self.http: httpx.AsyncClient | None = None
        self.pool: asyncpg.Pool | None = None
        self.stop = asyncio.Event()
        # Mensaje en curso (para graceful shutdown: XACK antes de terminar).
        self.current_msg_id: str | None = None
        self.current_fields: dict[str, str] | None = None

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
        """Crea el consumer group eval_group en transactions:eval si no existe."""
        assert self.redis is not None
        try:
            await self.redis.xgroup_create(EVAL_STREAM, GROUP, id="0", mkstream=True)
            log.info(
                "consumer_group_creado",
                grupo=GROUP,
                stream=EVAL_STREAM,
                id="0",
            )
        except ResponseError as exc:
            if "BUSYGROUP" in str(exc):
                log.info("consumer_group_ya_existe", grupo=GROUP, stream=EVAL_STREAM)
            else:
                raise

    # ------------------------------------------------------------------ #
    # Juez LLM (Ollama local, costo cero)
    # ------------------------------------------------------------------ #
    def _parse_judge_json(self, text: str) -> dict | None:
        """Extrae y parsea un objeto JSON de la respuesta de Ollama.

        Tolera fences de markdown y texto adicional alrededor del JSON.
        """
        if not text:
            return None
        text = text.strip()
        if text.startswith("```"):
            text = text.strip("`").strip()
            nl = text.find("\n")
            if nl != -1:
                text = text[nl + 1 :]
        try:
            return json.loads(text)
        except json.JSONDecodeError:
            pass
        start = text.find("{")
        end = text.rfind("}")
        if start != -1 and end != -1 and end > start:
            try:
                return json.loads(text[start : end + 1])
            except json.JSONDecodeError:
                pass
        return None

    async def _judge(
        self, original_prompt: str, llm_response: str, span
    ) -> EvaluationOutput | None:
        """Llama al Juez (llama3:8b) y devuelve la evaluación validada o None."""
        user_prompt = (
            "original_prompt:\n"
            + original_prompt
            + "\n\nllm_response:\n"
            + llm_response
            + "\n\nDevuelve únicamente el objeto JSON de evaluación."
        )
        full_prompt = SYSTEM_PROMPT + "\n\n" + user_prompt

        attributes = {
            "gen_ai.system": "ollama",
            "gen_ai.request.model": OLLAMA_MODEL,
            "gen_ai.operation.name": "chat",
        }
        with tracer.start_as_current_span(
            "gen_ai.client", attributes=attributes
        ) as llm_span:
            last_exc: Exception | None = None
            for attempt in range(1, JUDGE_MAX_ATTEMPTS + 1):
                try:
                    assert self.http is not None
                    payload = {
                        "model": OLLAMA_MODEL,
                        "prompt": full_prompt,
                        "stream": False,
                        "format": "json",
                        "options": {
                            "temperature": 0.2,
                            "num_predict": 120,
                            "num_ctx": 512,
                        },
                    }
                    resp = await self.http.post(
                        f"{OLLAMA_URL}/api/generate",
                        json=payload,
                        timeout=JUDGE_TIMEOUT_S,
                    )
                    resp.raise_for_status()
                    data = resp.json()
                    text = data.get("response", "") or ""

                    prompt_eval_count = int(data.get("prompt_eval_count", 0) or 0)
                    eval_count = int(data.get("eval_count", 0) or 0)
                    llm_span.set_attribute(
                        "gen_ai.usage.input_tokens", prompt_eval_count
                    )
                    llm_span.set_attribute(
                        "gen_ai.usage.output_tokens", eval_count
                    )

                    parsed = self._parse_judge_json(text)
                    if parsed is None:
                        raise ValueError(
                            "el Juez no devolvió JSON parseable"
                        )
                    # Robustez: el Juez a veces omite suggested_correction;
                    # rellenar un default antes de validar con Pydantic para no
                    # rechazar una evaluacion por un campo vacio.
                    if not parsed.get("suggested_correction"):
                        parsed["suggested_correction"] = (
                            "Revisar la respuesta del agent-analyst; "
                            "se requiere correccion o precision."
                        )
                    evaluation = EvaluationOutput.model_validate(parsed)
                    llm_span.set_attribute("gen_ai.response.finish_reason", "stop")
                    llm_span.set_attribute("evaluator.score", evaluation.score)
                    log.info(
                        "juicio_completado",
                        model=OLLAMA_MODEL,
                        attempt=attempt,
                        score=evaluation.score,
                    )
                    return evaluation

                except (ValidationError, ValueError, TypeError) as exc:
                    last_exc = exc
                    llm_span.set_attribute(
                        "gen_ai.response.finish_reason",
                        "schema_validation_failed",
                    )
                    log.warning(
                        "juicio_no_valido_reintentando",
                        attempt=attempt,
                        max_attempts=JUDGE_MAX_ATTEMPTS,
                        error=str(exc),
                    )
                    if attempt < JUDGE_MAX_ATTEMPTS:
                        await asyncio.sleep(1)
                        continue
                    return None
                except Exception as exc:
                    last_exc = exc
                    llm_span.record_exception(exc)
                    llm_span.set_attribute(
                        "gen_ai.response.finish_reason", "error"
                    )
                    log.error("juicio_error", attempt=attempt, error=str(exc))
                    if attempt < JUDGE_MAX_ATTEMPTS:
                        await asyncio.sleep(1)
                        continue
                    return None
            return None

    # ------------------------------------------------------------------ #
    # Procesamiento de un mensaje
    # ------------------------------------------------------------------ #
    async def process_message(self, msg_id: str, fields: dict[str, str]) -> bool:
        with tracer.start_as_current_span("evaluator.process") as span:
            span.set_attribute("messaging.message_id", msg_id)
            span.set_attribute("messaging.stream_in", EVAL_STREAM)
            tx_id = fields.get("transaction_id", "")
            trace_id = fields.get("trace_id", "")
            span.set_attribute("transaction.id", tx_id)
            span.set_attribute("evaluator.trace_id", trace_id)

            try:
                original_prompt = fields.get("original_prompt", "")
                llm_response = fields.get("llm_response", "")

                evaluation = await self._judge(original_prompt, llm_response, span)
                if evaluation is None:
                    # No se pudo juzgar después de todos los intentos.
                    # NO hacer XACK sin INSERT: lanzar excepción para que
                    # handle_retry_or_dlq gestione reintento o DLQ, y el
                    # mensaje quede en el PEL o DLQ, no perdido.
                    raise RuntimeError(
                        "el Juez no devolvió evaluación válida después de todos los intentos"
                    )

                assert self.pool is not None
                async with self.pool.acquire() as conn:
                    await conn.execute(
                        INSERT_SQL,
                        uuid.uuid4(),
                        uuid.UUID(tx_id) if tx_id else None,
                        trace_id,
                        evaluation.score,
                        evaluation.reasoning,
                        evaluation.suggested_correction,
                    )
                log.info(
                    "evaluacion_persistida",
                    transaction_id=tx_id,
                    trace_id=trace_id,
                    score=evaluation.score,
                    db="postgres-cmd",
                    table="llm_evaluations",
                )
                return True

            except Exception as exc:
                log.error(
                    "fallo_procesando_evaluacion",
                    message_id=msg_id,
                    error_type=type(exc).__name__,
                    error=str(exc),
                )
                return await self.handle_retry_or_dlq(msg_id, fields, exc)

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

        tx_id = fields.get("transaction_id", "")[:8]

        if retry_count < DLQ_MAX_RETRIES:
            new_retry_count = retry_count + 1
            retry_fields = dict(fields)
            retry_fields["retry_count"] = str(new_retry_count)
            retry_fields["last_error"] = f"{type(exc).__name__}: {exc}"
            retry_fields["retry_at"] = datetime.now(timezone.utc).isoformat()

            assert self.redis is not None
            retry_fields = inject_trace_context(retry_fields)
            await self.redis.xadd(EVAL_STREAM, retry_fields, id="*")
            log.warning(
                "fallo_republicado_reintento",
                transaction_id=tx_id,
                intento=new_retry_count,
                max_reintentos=DLQ_MAX_RETRIES,
                error=str(exc),
                stream=EVAL_STREAM,
            )
            return True

        dlq_stream = os.getenv("DLQ_STREAM", "transactions:dlq")
        dlq_fields = dict(fields)
        dlq_fields["retry_count"] = str(retry_count)
        dlq_fields["dlq_reason"] = "Max retries exceeded"
        dlq_fields["dlq_error"] = f"{type(exc).__name__}: {exc}"
        dlq_fields["dlq_at"] = datetime.now(timezone.utc).isoformat()
        dlq_fields["source_stream"] = EVAL_STREAM
        dlq_fields["source_id"] = msg_id

        assert self.redis is not None
        dlq_fields = inject_trace_context(dlq_fields)
        await self.redis.xadd(dlq_stream, dlq_fields, id="*")
        log.warning(
            "mensaje_a_dlq",
            transaction_id=tx_id,
            reintentos_agotados=f"{retry_count}/{DLQ_MAX_RETRIES}",
            stream=dlq_stream,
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
                GROUP, CONSUMER, {EVAL_STREAM: "0"}, count=10
            )
            messages = self._flatten(entries)
            if not messages:
                return
            for msg_id, fields in messages:
                ok = await self.process_message(msg_id, fields)
                if not ok:
                    return
                try:
                    await self.redis.xack(EVAL_STREAM, GROUP, msg_id)
                except (RedisError, OSError):
                    return

    # ------------------------------------------------------------------ #
    # Manejo de señales para graceful shutdown
    # ------------------------------------------------------------------ #
    def _request_stop(self) -> None:
        """Handler de SIGINT/SIGTERM: pide parada ordenada del consumidor."""
        log.warning("senal_de_parada_recibida", senal="SIGTERM/SIGINT")
        self.stop.set()

    # ------------------------------------------------------------------ #
    # Bucle principal
    # ------------------------------------------------------------------ #
    async def run(self) -> None:
        loop = asyncio.get_running_loop()
        for sig in (signal.SIGINT, signal.SIGTERM):
            with contextlib.suppress(NotImplementedError):
                loop.add_signal_handler(sig, self._request_stop)

        self.redis = await self.connect_redis()
        self.http = httpx.AsyncClient(timeout=JUDGE_TIMEOUT_S)
        self.pool = await self.connect_db()
        await self.ensure_group()

        log.info(
            "evaluator_arrancado",
            stream=EVAL_STREAM,
            grupo=GROUP,
            db=CMD_DB_URL,
            ollama=OLLAMA_URL,
            modelo=OLLAMA_MODEL,
        )
        try:
            while not self.stop.is_set():
                try:
                    entries = await self.redis.xreadgroup(
                        GROUP, CONSUMER, {EVAL_STREAM: ">"}, count=1, block=BLOCK_MS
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
                    if self.stop.is_set():
                        break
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
                    if self.stop.is_set():
                        break
                    self.current_msg_id = msg_id
                    self.current_fields = fields
                    try:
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
                            if ok:
                                try:
                                    await self.redis.xack(EVAL_STREAM, GROUP, msg_id)
                                    log.debug(
                                        "mensaje_procesado_y_ack",
                                        message_id=msg_id,
                                        transaction_id=fields.get("transaction_id", ""),
                                    )
                                except (RedisError, OSError) as exc:
                                    log.error(
                                        "no_se_pudo_xack",
                                        message_id=msg_id,
                                        error=str(exc),
                                    )
                    finally:
                        self.current_msg_id = None
                        self.current_fields = None
                    if self.stop.is_set():
                        break
        finally:
            try:
                await self.http.aclose()
            except Exception:
                pass
            try:
                await self.redis.aclose()
            except Exception:
                pass
            try:
                await self.pool.close()
            except Exception:
                pass
            log.info("evaluator_detenido")


async def main() -> None:
    evaluator = AgentEvaluator()
    await evaluator.run()


if __name__ == "__main__":
    with contextlib.suppress(KeyboardInterrupt):
        asyncio.run(main())
