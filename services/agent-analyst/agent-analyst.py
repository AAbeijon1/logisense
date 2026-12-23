"""LogiSense - Agent Analyst (Nivel 3, Paso 2 + Nivel 4, Paso 1 y Paso 2).

Flujo de un mensaje:
  1. XREADGROUP GROUP analyst-group <consumer> COUNT 1 BLOCK N
     STREAMS transactions:enrichment >
  2. Extrae el contexto de traza OpenTelemetry del traceparent del mensaje.
  3. Lee la cabecera x-routing-target del mensaje.
  4. Si local  -> llama a Ollama (http://ollama:11434/api/generate, modelo llama3:8b).
     Si cloud  -> llama a OpenRouter (API compatible con OpenAI, modelo DeepSeek).
  5. Cada llamada LLM se envuelve en un span gen_ai.client con atributos
     semánticos (gen_ai.system, gen_ai.request.model, gen_ai.usage.*,
     gen_ai.operation.name) y se miden tokens/costo con contadores OTel.
  6. La respuesta del LLM se valida con el esquema Pydantic AnalystOutput.
     Si falla: gen_ai.response.finish_reason="schema_validation_failed",
     log JSON y envío a DLQ para el agent-remediator.
  7. Publica el resultado enriquecido en transactions:action inyectando
     traceparent (trazabilidad continua) y hace XACK.

Manejo de errores irrecuperables (DLQ):
  - El procesamiento se envuelve en try/except.
  - Si ocurre una excepción: reintento (< DLQ_MAX_RETRIES) o DLQ (>=).
  - Siempre se hace XACK: nunca deja un mensaje atascado en el PEL.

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
from typing import Any

import structlog
import httpx
from dotenv import load_dotenv
from opentelemetry.trace import get_current_span
from openai import AsyncOpenAI
from pydantic import BaseModel, Field, ValidationError
from redis.asyncio import Redis
from redis.exceptions import RedisError, ResponseError

from telemetry import (
    TraceContextTextMapPropagator,
    configure_structlog,
    extract_llm_usage,
    extract_trace_context,
    init_observability,
    inject_trace_context,
)

load_dotenv()

configure_structlog("agent-analyst", os.getenv("LOG_LEVEL", "INFO"))
log = structlog.get_logger("agent-analyst")

# ---------------------------------------------------------------------------
# Observabilidad OpenTelemetry (traces + metrics) - Nivel 4, Paso 1 y Paso 2
# ---------------------------------------------------------------------------
tracer, meter = init_observability("agent-analyst")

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

# ---------------------------------------------------------------------------
# Configuración
# ---------------------------------------------------------------------------
REDIS_URL = os.getenv("REDIS_URL", "redis://redis:6379/0")
STREAM_IN = os.getenv("ENRICHMENT_STREAM", "transactions:enrichment")
STREAM_OUT = os.getenv("ACTION_STREAM", "transactions:action")
EVAL_STREAM = os.getenv("EVAL_STREAM", "transactions:eval")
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

# ---------------------------------------------------------------------------
# Esquema Pydantic de salida esperada del Agent Analyst (Nivel 4, Paso 2)
# ---------------------------------------------------------------------------
class AnalystOutput(BaseModel):
    """Esquema esperado del insight generado por el LLM.

    El LLM debe responder un JSON con estos campos. Si no cumple,
    se considera fallo de calidad y el mensaje va a DLQ.
    """

    model_config = {"extra": "forbid"}

    action: str = Field(..., min_length=1, max_length=200)
    reason: str = Field(..., min_length=1, max_length=500)
    confidence: float = Field(..., ge=0.0, le=1.0)


# ---------------------------------------------------------------------------
# Conexiones
# ---------------------------------------------------------------------------
class AgentAnalyst:
    def __init__(self) -> None:
        self.redis: Redis | None = None
        self.http: httpx.AsyncClient | None = None
        self.openai: AsyncOpenAI | None = None
        self.stop = asyncio.Event()
        # Mensaje en curso (para graceful shutdown: XACK antes de terminar).
        self.current_msg_id: str | None = None
        self.current_fields: dict[str, str] | None = None
        # Tareas de event forking a transactions:eval (fire-and-forget,
        # cero impacto en la latencia del flujo principal).
        self._eval_tasks: set[asyncio.Task[None]] = set()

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
        """Crea los consumer groups (entrada, salida y DLQ) si no existen."""
        assert self.redis is not None
        for stream in (STREAM_IN, STREAM_OUT, DLQ_STREAM):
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
            await self.redis.set(CB_STATE_KEY, "OPEN", ex=CB_RECOVERY_TIMEOUT)
            log.warning(
                "cb_openrouter_abierto",
                fallos_consecutivos=count,
                umbral=CB_FAILURE_THRESHOLD,
            )
        return count

    async def cb_reset(self) -> None:
        assert self.redis is not None
        await self.redis.set(CB_STATE_KEY, "CLOSED")
        await self.redis.set(CB_FAILURES_KEY, 0)
        log.info(
            "cb_openrouter_cerrado",
            motivo="recuperacion_exitosa",
        )

    # ------------------------------------------------------------------ #
    # Construcción de prompt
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
            + ". Responde ÚNICAMENTE con un objeto JSON con los campos: "
            + "action (máx 200 chars), reason (máx 500 chars), confidence (0.0 a 1.0). "
            + "Genera un insight de máximo 15 palabras en español sobre la posible causa."
        )

    # ------------------------------------------------------------------ #
    # Llamadas a modelos con telemetría GenAI
    # ------------------------------------------------------------------ #
    async def call_ollama(self, prompt: str) -> dict[str, Any]:
        """Envía el prompt a Ollama y devuelve insight + raw response para telemetría.

        Devuelve: {"insight": str|None, "usage_raw": dict}
        """
        assert self.http is not None
        payload = {"model": OLLAMA_MODEL, "prompt": prompt, "stream": False}
        resp = await self.http.post(
            f"{OLLAMA_URL}/api/generate", json=payload, timeout=60.0
        )
        resp.raise_for_status()
        data = resp.json()
        text = data.get("response", "") or ""
        insight = " ".join(text.replace('"', " ").replace("\n", " ").split())[:280]
        return {
            "insight": insight or None,
            "raw_text": text,
            "usage_raw": data,
        }

    async def call_openrouter(self, prompt: str) -> dict[str, Any]:
        """Envía el prompt a OpenRouter y devuelve insight + raw response.

        Devuelve: {"insight": str|None, "usage_raw": dict}
        Lanza si falla la llamada HTTP.
        """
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
                        "español, ÚNICAMENTE con un objeto JSON con los campos: "
                        + "action (máx 200 chars), reason (máx 500 chars), "
                        + "confidence (0.0 a 1.0), sin comillas, sin markdown."
                    ),
                },
                {"role": "user", "content": prompt},
            ],
            max_tokens=60,
            temperature=0.2,
            extra_headers={"X-Title": "LogiSense"},
        )
        raw = completion.choices[0].message.content if completion.choices else None
        insight = " ".join(raw.replace('"', " ").replace("\n", " ").split())[:280] if raw else None
        # usage_raw en formato OpenAI para extract_llm_usage(provider="openrouter")
        usage_raw: dict[str, Any] = {}
        if getattr(completion, "usage", None):
            usage_raw = {
                "prompt_tokens": completion.usage.prompt_tokens,
                "completion_tokens": completion.usage.completion_tokens,
                "total_tokens": completion.usage.total_tokens,
            }
        return {
            "insight": insight,
            "raw_text": raw,
            "usage_raw": usage_raw,
        }

    async def llm_call_with_telemetry(
        self, prompt: str, provider: str, model: str
    ) -> dict[str, Any]:
        """Ejecuta una llamada LLM dentro de un span gen_ai.client.

        Registra atributos semánticos GenAI, extrae tokens, actualiza
        contadores OTel y devuelve insight + usage.
        """
        attributes = {
            "gen_ai.system": provider,
            "gen_ai.request.model": model,
            "gen_ai.operation.name": "chat",
        }

        with tracer.start_as_current_span("gen_ai.client", attributes=attributes) as span:
            try:
                if provider == "ollama":
                    result = await self.call_ollama(prompt)
                else:
                    result = await self.call_openrouter(prompt)

                usage_raw = result.get("usage_raw", {}) or {}
                usage = extract_llm_usage(usage_raw, provider)

                # Atributos semánticos de uso.
                span.set_attribute("gen_ai.usage.input_tokens", usage["input_tokens"])
                span.set_attribute("gen_ai.usage.output_tokens", usage["output_tokens"])

                total_tokens = usage["input_tokens"] + usage["output_tokens"]
                cost = usage["estimated_cost_usd"]

                # Métricas custom OTel.
                llm_tokens_total.add(
                    total_tokens,
                    {"model": model, "agent_name": "agent-analyst"},
                )
                llm_cost_usd.add(
                    cost,
                    {"model": model, "agent_name": "agent-analyst"},
                )

                # Log estructurado con tokens y costo.
                log.info(
                    "llm_llamada_completada",
                    provider=provider,
                    model=model,
                    input_tokens=usage["input_tokens"],
                    output_tokens=usage["output_tokens"],
                    total_tokens=total_tokens,
                    estimated_cost_usd=cost,
                    insight=result.get("insight"),
                )

                span.set_attribute("gen_ai.response.finish_reason", "stop")
                return result

            except ValidationError as exc:
                # Fallo de validación del esquema de salida.
                span.set_attribute(
                    "gen_ai.response.finish_reason", "schema_validation_failed"
                )
                span.record_exception(exc)
                log.error(
                    "llm_esquema_validacion_fallida",
                    provider=provider,
                    model=model,
                    error=str(exc),
                )
                raise

            except Exception as exc:
                span.record_exception(exc)
                span.set_attribute(
                    "gen_ai.response.finish_reason", "error"
                )
                raise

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
            retry_fields = dict(fields)
            retry_fields["retry_count"] = str(new_retry_count)
            retry_fields["last_error"] = f"{type(exc).__name__}: {exc}"
            retry_fields["retry_at"] = datetime.now(timezone.utc).isoformat()

            assert self.redis is not None
            retry_fields = inject_trace_context(retry_fields)
            await self.redis.xadd(STREAM_IN, retry_fields, id="*")
            log.warning(
                "fallo_republicado_reintento",
                transaction_id=tx_id,
                correlation_id=correlation_id,
                intento=new_retry_count,
                max_reintentos=DLQ_MAX_RETRIES,
                error=str(exc),
                stream=STREAM_IN,
                retry_count=new_retry_count,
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
    # Procesamiento de un mensaje
    # ------------------------------------------------------------------ #
    async def process_message(self, msg_id: str, fields: dict[str, str]) -> bool:
        target = fields.get("x-routing-target", "local")
        correlation_id = fields.get("correlation_id") or ""
        tx_id = fields.get("transaction_id", "")

        # Donde se envía la petición (refleja la decisión de enrutamiento del router).
        source = "ollama" if target == "local" else "openrouter"
        model = OLLAMA_MODEL if target == "local" else OPENROUTER_MODEL

        with tracer.start_as_current_span("analyst.process") as span:
            span.set_attribute("messaging.message_id", msg_id)
            span.set_attribute("messaging.stream_in", STREAM_IN)
            span.set_attribute("messaging.stream_out", STREAM_OUT)
            span.set_attribute("transaction.id", tx_id)
            span.set_attribute("correlation.id", correlation_id)
            span.set_attribute("routing.target", target)
            span.set_attribute("enrichment.source", source)

            try:
                # Validar campos requeridos: lanza ValueError para poison pills.
                self.validate_required_fields(fields)

                prompt = await self.build_prompt(fields)

                insight: str | None = None
                error: str | None = None
                finish_reason: str | None = None
                llm_response_raw: str | None = None

                if target == "local":
                    result = await self.llm_call_with_telemetry(
                        prompt, "ollama", model
                    )
                    insight = result.get("insight")
                    llm_response_raw = result.get("raw_text")
                    finish_reason = "stop"
                    log.info(
                        "insight_ollama",
                        transaction_id=tx_id,
                        correlation_id=correlation_id[:8],
                        insight=insight,
                    )
                else:
                    # cloud: OpenRouter (primario por defecto)
                    try:
                        result = await self.llm_call_with_telemetry(
                            prompt, "openrouter", model
                        )
                        insight = result.get("insight")
                        llm_response_raw = result.get("raw_text")
                        finish_reason = "stop"
                        # Si el circuito estaba en HALF_OPEN y la llamada tuvo éxito, cerrarlo.
                        current = await self.cb_state()
                        if current == "HALF_OPEN":
                            await self.cb_reset()
                        log.info(
                            "insight_openrouter",
                            transaction_id=tx_id,
                            correlation_id=correlation_id[:8],
                            modelo=OPENROUTER_MODEL,
                            insight=insight,
                        )
                    except Exception as exc:
                        # Fallo de OpenRouter (timeout o 5xx): contar fallo y abrir CB si corresponde.
                        await self.cb_incr_failure()
                        error = f"{type(exc).__name__}: {exc}"
                        span.record_exception(exc)
                        finish_reason = "error"
                        log.warning(
                            "openrouter_fallo_fallback_degradado",
                            transaction_id=tx_id,
                            correlation_id=correlation_id[:8],
                            error=error,
                        )

                # ------------------------------------------------------------------
                # Validación Pydantic de la salida del LLM (calidad).
                # Si el insight no cumple el esquema AnalystOutput -> DLQ.
                # ------------------------------------------------------------------
                if insight is not None and finish_reason != "error":
                    try:
                        # El LLM debería devolver JSON; intentamos parsear y validar.
                        parsed = json.loads(insight) if isinstance(insight, str) else insight
                        AnalystOutput.model_validate(parsed)
                    except (json.JSONDecodeError, ValidationError, ValueError, TypeError) as exc:
                        span.set_attribute(
                            "gen_ai.response.finish_reason",
                            "schema_validation_failed",
                        )
                        log.error(
                            "llm_respuesta_no_cumple_esquema",
                            transaction_id=tx_id,
                            correlation_id=correlation_id[:8],
                            insight=insight,
                            error=str(exc),
                        )
                        # Enviar a DLQ para remediación.
                        return await self.handle_retry_or_dlq(msg_id, fields, exc)

                # --- Event Forking (Nivel 5, Paso 1): publicar en transactions:eval
                # sin bloquear el flujo principal (fire-and-forget). El trace_id y el
                # traceparent viajan con el evento para que el agent-evaluator continúe
                # la misma traza OpenTelemetry hasta PostgreSQL y Jaeger.
                sc = get_current_span().get_span_context()
                trace_id = format(sc.trace_id, "032x") if sc.is_valid else ""
                task = asyncio.create_task(
                    self._publish_eval(
                        fields,
                        fields.get("traceparent", ""),
                        trace_id,
                        prompt,
                        llm_response_raw,
                    )
                )
                self._eval_tasks.add(task)
                task.add_done_callback(self._eval_tasks.discard)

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
                    "source_node_id": fields.get("source_node_id", "central"),
                    "insight": insight or "",
                    "error": error or "",
                    "enriched_at": datetime.now(timezone.utc).isoformat(),
                }

                assert self.redis is not None
                out_fields = inject_trace_context(out_fields)
                await self.redis.xadd(STREAM_OUT, out_fields, id="*")
                return True

            except Exception as exc:
                # Excepción irrecuperable durante el procesamiento: reintento o DLQ.
                log.error(
                    "excepcion_irrecuperable_procesamiento",
                    transaction_id=tx_id,
                    correlation_id=correlation_id[:8],
                    error_type=type(exc).__name__,
                    error=str(exc),
                )
                return await self.handle_retry_or_dlq(msg_id, fields, exc)

    # ------------------------------------------------------------------ #
    # Event Forking: transactions:eval (Nivel 5, Paso 1)
    # ------------------------------------------------------------------ #
    async def _publish_eval(
        self,
        fields: dict[str, str],
        traceparent: str,
        trace_id: str,
        prompt: str,
        llm_response_raw: str | None,
    ) -> None:
        """Publica un evento de auditoría en transactions:eval (fire-and-forget).

        Nunca lanza: un fallo aquí no debe afectar el flujo principal ni el XACK
        de transactions:action. Propaga el contexto OpenTelemetry (traceparent)
        para que el agent-evaluator continúe la misma traza hasta PostgreSQL y
        Jaeger.
        """
        try:
            eval_fields = {
                "transaction_id": fields.get("transaction_id", ""),
                "trace_id": trace_id,
                "original_prompt": prompt or "",
                "llm_response": llm_response_raw or "",
            }
            if traceparent:
                eval_fields["traceparent"] = traceparent

            assert self.redis is not None
            # Activa el contexto OTel del evento original y re-inyecta el
            # traceparent como cabecera del mensaje de salida.
            with extract_trace_context(eval_fields):
                eval_fields = inject_trace_context(eval_fields)
                await self.redis.xadd(EVAL_STREAM, eval_fields, id="*")
            log.info(
                "eval_event_publicado",
                transaction_id=fields.get("transaction_id", ""),
                trace_id=trace_id,
                stream=EVAL_STREAM,
            )
        except Exception as exc:
            # No bloqueamos el flujo principal: solo logueamos el fallo del fork.
            log.error(
                "eval_fork_fallo",
                transaction_id=fields.get("transaction_id", ""),
                error=str(exc),
            )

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
        self.http = httpx.AsyncClient(timeout=OPENROUTER_TIMEOUT_S)
        await self.ensure_group()

        log.info(
            "analyst_arrancado",
            entrada=STREAM_IN,
            grupo=GROUP,
            salida=STREAM_OUT,
            dlq=DLQ_STREAM,
            ollama=OLLAMA_URL,
            modelo=OPENROUTER_MODEL,
        )
        try:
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
                    # No hay mensajes nuevos: si se pidió parada, no reintentar
                    # pendientes y salir para permitir el XACK final.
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
                        # Parada pedida: no iniciar un mensaje nuevo. El mensaje
                        # actual (si queda) se procesará y hará XACK abajo; si no
                        # hay ninguno, salimos del bucle externo.
                        break
                    self.current_msg_id = msg_id
                    self.current_fields = fields
                    # Activa el contexto de traza del mensaje antes de procesarlo.
                    try:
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
                            # XACK siempre (éxito, fallback, reintento o DLQ): nunca
                            # deja mensaje atascado. Se hace antes de salir por parada.
                            if ok:
                                try:
                                    await self.redis.xack(STREAM_IN, GROUP, msg_id)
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
                    # Tras procesar un mensaje, revisar si se pidió parada.
                    if self.stop.is_set():
                        break
        finally:
            # Cierre ordenado: liberar recursos. El mensaje en curso (si lo hubo)
            # ya fue XACKeado arriba; si quedó alguno sin xack por error de Redis,
            # no se reintentará aquí para no bloquear el apagado más allá del
            # terminationGracePeriodSeconds.
            try:
                await self.http.aclose()
            except Exception:
                pass
            try:
                await self.redis.aclose()
            except Exception:
                pass
            log.info("analyst_detenido")


async def main() -> None:
    analyst = AgentAnalyst()
    await analyst.run()


if __name__ == "__main__":
    with contextlib.suppress(KeyboardInterrupt):
        asyncio.run(main())
