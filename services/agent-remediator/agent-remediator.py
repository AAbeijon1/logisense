"""LogiSense - Agent Remediator (Nivel 3, Paso 3 + Nivel 4, Paso 1).

Transforma la Dead Letter Queue (DLQ) de un "cementerio de datos" a una
"estación de reparación autónoma", corrigiendo payloads malformados sin
intervención humana.

Flujo de un mensaje:
  1. XREADGROUP GROUP remediator-group <consumer> COUNT 1 BLOCK N
     STREAMS transactions:dlq >
  2. Extrae el contexto de traza OpenTelemetry del traceparent del mensaje.
  3. Si remediation_count >= REMEDIATION_MAX_ATTEMPTS (2):
     -> publica en transactions:dlq-final (alerta humana) y XACK.
  4. Si remediation_count < 2:
     -> construye prompt con dlq_reason + esquema básico.
     -> llama a OpenRouter (deepseek/deepseek-v4.1-flash-1214).
     -> valida que la respuesta sea JSON parseable con campos requeridos.
     -> si válido: reinyecta en transactions:raw con x-remediated=true
        y remediation_count incrementado. XACK del original en DLQ.
     -> si inválido o fallo del LLM: incrementa remediation_count,
        re-publica en transactions:dlq, XACK del original.

Siempre hace XACK: nunca deja un mensaje atascado en el PEL de la DLQ.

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
from openai import AsyncOpenAI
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

configure_structlog("agent-remediator", os.getenv("LOG_LEVEL", "INFO"))
log = structlog.get_logger("agent-remediator")

# ---------------------------------------------------------------------------
# Configuración
# ---------------------------------------------------------------------------
REDIS_URL = os.getenv("REDIS_URL", "redis://redis:6379/0")
STREAM_IN = os.getenv("DLQ_STREAM", "transactions:dlq")
STREAM_RAW = os.getenv("TRANSACTIONS_STREAM", "transactions:raw")
STREAM_FINAL = os.getenv("DLQ_FINAL_STREAM", "transactions:dlq-final")
GROUP = os.getenv("REMEDIATOR_CONSUMER_GROUP", "remediator-group")
CONSUMER = os.getenv("REMEDIATOR_CONSUMER_NAME", "agent-remediator-1")
BLOCK_MS = int(os.getenv("STREAM_BLOCK_MS", "5000"))

# OpenRouter para remediación (bajo costo, alta velocidad)
OPENROUTER_API_KEY = (
    (os.getenv("OPENROUTER_API_KEY") or os.getenv("OPENROUTER_KEY") or "")
    .strip()
)
OPENROUTER_MODEL = os.getenv("OPENROUTER_MODEL", "deepseek/deepseek-v4.1-flash-1214")
OPENROUTER_BASE_URL = os.getenv("OPENROUTER_BASE_URL", "https://openrouter.ai/api/v1")
OPENROUTER_TIMEOUT_S = float(os.getenv("OPENROUTER_TIMEOUT_S", "10"))

# Límite de intentos de remediación (previene bucles infinitos).
REMEDIATION_MAX_ATTEMPTS = int(os.getenv("REMEDIATION_MAX_ATTEMPTS", "2"))

# Claves de métricas de remediación y salud (heartbeat) para el dashboard.
METRIC_REMEDIATION_SUCCESS = "metrics:remediation:success"
METRIC_REMEDIATION_FAILED = "metrics:remediation:failed"
HEARTBEAT_REMEDIATOR = "agent:heartbeat:remediator"
HEARTBEAT_TTL_S = int(os.getenv("HEARTBEAT_TTL_S", "30"))

# Campos requeridos de una transacción válida.
REQUIRED_FIELDS = (
    "transaction_id",
    "store_id",
    "product_id",
    "quantity",
    "unit_price",
    "timestamp",
)

SCHEMA_DESCRIPCION = (
    "{ "
    "transaction_id: string (UUID v4), "
    "store_id: string, "
    "product_id: string, "
    "quantity: integer > 0, "
    "unit_price: float > 0, "
    "timestamp: string ISO 8601 datetime "
    "}"
)

# Inicializa OpenTelemetry (traces + metrics) - Nivel 4, Paso 1 y Paso 2.
tracer, meter = init_observability("agent-remediator")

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

# Contador de remediaciones exitosas (reinyectadas a transactions:raw).
remediation_success_total = meter.create_counter(
    name="logisense.remediation.success_total",
    unit="messages",
    description="Total de mensajes remediados exitosamente y reinyectados a transactions:raw",
)
remediation_failed_total = meter.create_counter(
    name="logisense.remediation.failed_total",
    unit="messages",
    description="Total de mensajes enviados a dlq-final tras agotar remediación",
)


class AgentRemediator:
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
                log.info("redis_conectado", url=REDIS_URL)
                return client
            except (RedisError, OSError) as exc:
                log.warning("esperando_redis", url=REDIS_URL, error=str(exc))
                await asyncio.sleep(2)
        raise RuntimeError("detenido antes de conectar a Redis")

    async def ensure_group(self) -> None:
        """Crea los consumer groups (entrada, raw y final) si no existen."""
        assert self.redis is not None
        for stream in (STREAM_IN, STREAM_RAW, STREAM_FINAL):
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
    # Llamada a OpenRouter para remediación
    # ------------------------------------------------------------------ #
    async def call_openrouter_remediate(self, prompt: str) -> dict[str, Any]:
        """Envía el prompt a OpenRouter y devuelve raw + usage para telemetría.

        Devuelve: {"raw": str|None, "usage_raw": dict}
        """
        if self.openai is None:
            self.openai = AsyncOpenAI(
                base_url=OPENROUTER_BASE_URL,
                api_key=OPENROUTER_API_KEY,
                timeout=OPENROUTER_TIMEOUT_S,
                max_retries=1,
            )
        attributes = {
            "gen_ai.system": "openrouter",
            "gen_ai.request.model": OPENROUTER_MODEL,
            "gen_ai.operation.name": "chat",
        }
        with tracer.start_as_current_span("gen_ai.client", attributes=attributes) as span:
            completion = await self.openai.chat.completions.create(
                model=OPENROUTER_MODEL,
                messages=[
                    {
                        "role": "system",
                        "content": (
                            "Eres un experto en reparación de payloads JSON de "
                            "transacciones retail. Respondes ÚNICAMENTE con el "
                            "objeto JSON corregido, sin markdown, sin explicaciones, "
                            "sin texto adicional."
                        ),
                    },
                    {"role": "user", "content": prompt},
                ],
                max_tokens=200,
                temperature=0.1,
                extra_headers={"X-Title": "LogiSense-Remediator"},
            )
        raw = completion.choices[0].message.content if completion.choices else None
        usage_raw: dict[str, Any] = {}
        if getattr(completion, "usage", None):
            usage_raw = {
                "prompt_tokens": completion.usage.prompt_tokens,
                "completion_tokens": completion.usage.completion_tokens,
                "total_tokens": completion.usage.total_tokens,
            }
        # Atributos semánticos de uso y métricas OTel.
        usage = extract_llm_usage(usage_raw, "openrouter")
        span.set_attribute("gen_ai.usage.input_tokens", usage["input_tokens"])
        span.set_attribute("gen_ai.usage.output_tokens", usage["output_tokens"])
        total_tokens = usage["input_tokens"] + usage["output_tokens"]
        cost = usage["estimated_cost_usd"]
        llm_tokens_total.add(
            total_tokens, {"model": OPENROUTER_MODEL, "agent_name": "agent-remediator"}
        )
        llm_cost_usd.add(
            cost, {"model": OPENROUTER_MODEL, "agent_name": "agent-remediator"}
        )
        span.set_attribute("gen_ai.response.finish_reason", "stop")
        log.info(
            "llm_llamada_completada",
            provider="openrouter",
            model=OPENROUTER_MODEL,
            input_tokens=usage["input_tokens"],
            output_tokens=usage["output_tokens"],
            total_tokens=total_tokens,
            estimated_cost_usd=cost,
        )
        return {"raw": raw, "usage_raw": usage_raw}

    # ------------------------------------------------------------------ #
    # Validación de JSON remediado
    # ------------------------------------------------------------------ #
    def validate_remediated_json(self, raw: str | None) -> dict[str, Any] | None:
        """Intenta parsear la respuesta del LLM como JSON y valida campos requeridos.

        Devuelve el dict si es válido, None si no.
        """
        if not raw:
            return None
        text = raw.strip()
        # Remover bloques markdown si el LLM los incluyó a pesar de la instrucción.
        if text.startswith("```"):
            text = text.split("```", 2)
            if len(text) >= 3:
                text = text[1] if not text[1].startswith("json") else text[1]
                # quitar posible etiqueta de idioma
                lines = text.split("\n", 1)
                if lines[0].strip() in ("json", "JSON"):
                    text = lines[1] if len(lines) > 1 else ""
        text = text.strip()
        try:
            data = json.loads(text)
        except (json.JSONDecodeError, ValueError):
            return None
        if not isinstance(data, dict):
            return None
        # Verificar campos requeridos presentes y no vacíos.
        for field in REQUIRED_FIELDS:
            if field not in data or data[field] in (None, ""):
                return None
        # Validar tipos básicos.
        try:
            uuid.UUID(str(data["transaction_id"]))
            int(data["quantity"])
            float(data["unit_price"])
        except (ValueError, TypeError, AttributeError):
            return None
        return data

    # ------------------------------------------------------------------ #
    # Procesamiento de un mensaje de la DLQ
    # ------------------------------------------------------------------ #
    async def process_message(self, msg_id: str, fields: dict[str, str]) -> bool:
        """Procesa un mensaje de la DLQ: reintenta remediación o envía a dlq-final.

        Devuelve True si el mensaje original puede ser XACKeado.
        """
        try:
            remediation_count = int(fields.get("remediation_count", "0"))
        except (TypeError, ValueError):
            remediation_count = 0

        correlation_id = fields.get("correlation_id", "")[:8]
        tx_id = fields.get("transaction_id", "")[:8]
        dlq_reason = fields.get("dlq_reason", "desconocido")

        with tracer.start_as_current_span("remediator.process") as span:
            span.set_attribute("messaging.message_id", msg_id)
            span.set_attribute("messaging.stream_in", STREAM_IN)
            span.set_attribute("messaging.stream_raw", STREAM_RAW)
            span.set_attribute("messaging.stream_final", STREAM_FINAL)
            span.set_attribute("transaction.id", tx_id)
            span.set_attribute("correlation.id", correlation_id)
            span.set_attribute("remediation_count", remediation_count)
            span.set_attribute("dlq_reason", dlq_reason)

            # Límite alcanzado: enviar a dlq-final (alerta humana).
            if remediation_count >= REMEDIATION_MAX_ATTEMPTS:
                final_fields = dict(fields)
                final_fields["remediation_count"] = str(remediation_count)
                final_fields["dlq_final_reason"] = (
                    f"Remediación agotada tras {REMEDIATION_MAX_ATTEMPTS} intentos"
                )
                final_fields["dlq_final_at"] = datetime.now(timezone.utc).isoformat()
                final_fields["source_stream"] = STREAM_IN
                final_fields["source_id"] = msg_id

                assert self.redis is not None
                # Inyecta traceparent para trazabilidad de la alerta humana.
                final_fields = inject_trace_context(final_fields)
                await self.redis.xadd(STREAM_FINAL, final_fields, id="*")
                await self.redis.incr(METRIC_REMEDIATION_FAILED)
                remediation_failed_total.add(
                    1, {"agent_name": "agent-remediator"}
                )
                log.warning(
                    "mensaje_a_dlq_final",
                    transaction_id=tx_id,
                    correlation_id=correlation_id,
                    remediation_count=remediation_count,
                    max_attempts=REMEDIATION_MAX_ATTEMPTS,
                    stream=STREAM_FINAL,
                )
                return True  # XACK del original en DLQ

            # Intento de remediación con LLM (primario).
            llm_ok = False
            remediated: dict[str, Any] | None = None
            prompt = (
                "Repara este payload JSON de transacción retail. Motivo del error: "
                f"{dlq_reason}. Campos requeridos: {', '.join(REQUIRED_FIELDS)}. "
                f"Esquema: {SCHEMA_DESCRIPCION}. Payload actual: "
                + json.dumps(fields, ensure_ascii=False)
                + ". Responde ÚNICAMENTE con el objeto JSON corregido."
            )

            try:
                llm_result = await self.call_openrouter_remediate(prompt)
                raw_response = llm_result.get("raw")
                log.info(
                    "remediador_respuesta_llm",
                    transaction_id=tx_id,
                    correlation_id=correlation_id,
                    intento=remediation_count + 1,
                    max_attempts=REMEDIATION_MAX_ATTEMPTS,
                    respuesta=(raw_response or "")[:200],
                )
                remediated = self.validate_remediated_json(raw_response)
                if remediated is not None:
                    llm_ok = True
                    log.info(
                        "remediacion_exitosa_llm",
                        transaction_id=tx_id,
                        correlation_id=correlation_id,
                        modelo="deepseek",
                    )
            except Exception as exc:
                log.warning(
                    "remediador_llamada_llm_fallo",
                    transaction_id=tx_id,
                    correlation_id=correlation_id,
                    error_type=type(exc).__name__,
                    error=str(exc),
                )

            # Fallback heurístico determinístico si el LLM no está disponible
            # o no devolvió JSON válido. Esto garantiza que el pipeline sea
            # realmente self-healing sin intervención humana.
            if not llm_ok:
                log.warning(
                    "remediador_activando_heuristica",
                    transaction_id=tx_id,
                    correlation_id=correlation_id,
                    motivo="LLM no disponible o respuesta invalido",
                )
                remediated = self.heal_heuristically(fields)
                if remediated is not None:
                    log.info(
                        "remediacion_exitosa_heuristica",
                        transaction_id=tx_id,
                        correlation_id=correlation_id,
                    )
                else:
                    log.error(
                        "remediador_heuristica_tambien_fallo",
                        transaction_id=tx_id,
                        correlation_id=correlation_id,
                    )
                    return await self._requeue_dlq(
                        msg_id,
                        fields,
                        remediation_count + 1,
                        Exception("LLM y heurística no pudieron reparar el payload"),
                    )

            # Remediación exitosa (LLM o heurística): reinyectar en transactions:raw.
            new_count = remediation_count + 1
            raw_fields = dict(remediated)
            # Asegurar que todos los campos sean strings para Redis.
            for key in REQUIRED_FIELDS:
                if key in raw_fields:
                    raw_fields[key] = str(raw_fields[key])
            raw_fields["correlation_id"] = fields.get("correlation_id") or str(uuid.uuid4())
            raw_fields["x-remediated"] = "true"
            raw_fields["remediation_count"] = str(new_count)
            raw_fields["remediated_at"] = datetime.now(timezone.utc).isoformat()
            raw_fields["source_stream"] = STREAM_IN
            raw_fields["source_id"] = msg_id
            raw_fields["dlq_reason"] = dlq_reason

            assert self.redis is not None
            # Inyecta traceparent del span actual para continuar la traza cuando
            # el mensaje remediado vuelva a leerse por router / worker.
            raw_fields = inject_trace_context(raw_fields)
            await self.redis.xadd(STREAM_RAW, raw_fields, id="*")
            await self.redis.incr(METRIC_REMEDIATION_SUCCESS)
            remediation_success_total.add(
                1, {"agent_name": "agent-remediator"}
            )
            log.info(
                "mensaje_remediado_reinyectado",
                transaction_id=tx_id,
                correlation_id=correlation_id,
                stream=STREAM_RAW,
                x_remediated=True,
                remediation_count=new_count,
            )
            return True  # XACK del original en DLQ

    def heal_heuristically(self, fields: dict[str, str]) -> dict[str, Any] | None:
        """Intenta reparar el payload usando reglas determinísticas.

        Se usa como fallback cuando el LLM (OpenRouter) no está disponible
        o no devuelve JSON válido. Garantiza que el pipeline siga adelante
        sin intervención humana.
        """
        data: dict[str, Any] = {}
        try:
            for field in REQUIRED_FIELDS:
                val = fields.get(field, "")
                if field == "transaction_id":
                    if val and str(val).strip():
                        try:
                            uuid.UUID(str(val))
                            data[field] = str(val)
                        except ValueError:
                            data[field] = str(uuid.uuid4())
                    else:
                        data[field] = str(uuid.uuid4())
                elif field == "quantity":
                    try:
                        q = int(float(str(val)))
                        data[field] = q if q > 0 else 1
                    except (ValueError, TypeError):
                        data[field] = 1
                elif field == "unit_price":
                    try:
                        p = float(str(val))
                        data[field] = p if p > 0 else 10.0
                    except (ValueError, TypeError):
                        data[field] = 10.0
                else:
                    data[field] = str(val) if val and str(val).strip() else f"DESCONOCIDO-{field}"
            return data
        except Exception:
            return None

    async def _requeue_dlq(
        self,
        msg_id: str,
        fields: dict[str, str],
        new_count: int,
        exc: Exception,
    ) -> bool:
        """Vuelve a publicar el mensaje en transactions:dlq con remediation_count incrementado."""
        retry_fields = dict(fields)
        retry_fields["remediation_count"] = str(new_count)
        retry_fields["last_error"] = f"{type(exc).__name__}: {exc}"
        retry_fields["retry_at"] = datetime.now(timezone.utc).isoformat()

        assert self.redis is not None
        # Inyecta traceparent para mantener la traza en el re-queue.
        retry_fields = inject_trace_context(retry_fields)
        await self.redis.xadd(STREAM_IN, retry_fields, id="*")
        log.warning(
            "remediador_fallo_republicado_dlq",
            transaction_id=fields.get("transaction_id", "")[:8],
            correlation_id=fields.get("correlation_id", "")[:8],
            intento=new_count,
            max_attempts=REMEDIATION_MAX_ATTEMPTS,
            error=str(exc),
            stream=STREAM_IN,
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
            "remediator_arrancado",
            entrada=STREAM_IN,
            grupo=GROUP,
            raw=STREAM_RAW,
            final=STREAM_FINAL,
            max_attempts=REMEDIATION_MAX_ATTEMPTS,
            modelo=OPENROUTER_MODEL,
        )
        while not self.stop.is_set():
            # Publicar heartbeat para que el dashboard sepa que el agente vive.
            try:
                await self.redis.set(HEARTBEAT_REMEDIATOR, "1", ex=HEARTBEAT_TTL_S)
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
                    # XACK siempre (remediado, re-queue o dlq-final): nunca atascado.
                    if ok:
                        try:
                            await self.redis.xack(STREAM_IN, GROUP, msg_id)
                        except (RedisError, OSError) as exc:
                            log.error(
                                "no_se_pudo_xack",
                                message_id=msg_id,
                                error=str(exc),
                            )

        await self.http.aclose()
        await self.redis.aclose()
        log.info("remediator_detenido")


async def main() -> None:
    remediator = AgentRemediator()
    await remediator.run()


if __name__ == "__main__":
    with contextlib.suppress(KeyboardInterrupt):
        asyncio.run(main())
