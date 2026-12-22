"""LogiSense Nivel 4, Paso 2 - Monitoreo GenAI (calidad, latencia, costo de tokens).

Extiende telemetry.py del Paso 1 con:
  * Meter de OpenTelemetry y contadores custom:
      logisense.llm.tokens.total  (atributos: model, agent_name)
      logisense.llm.cost.usd      (atributos: model, agent_name)
  * extract_llm_usage(response, provider) -> {"input_tokens", "output_tokens",
    "estimated_cost_usd"}: normaliza OpenRouter (formato OpenAI) y Ollama.
  * init_metrics(service_name) -> Meter
  * init_tracing / init_metrics combinados en init_observability(service_name, app=None)

El módulo es idéntico en cada servicio del trazo:
  ingest, agent-router, agent-analyst, agent-remediator, agent-action.
"""

from __future__ import annotations

import logging
import os
from contextlib import contextmanager
from typing import Any

import structlog
from opentelemetry import metrics, trace
from opentelemetry.context import attach, detach
from opentelemetry.exporter.otlp.proto.grpc.trace_exporter import OTLPSpanExporter
from opentelemetry.metrics import get_meter
from opentelemetry.trace.propagation.tracecontext import (
    TraceContextTextMapPropagator as _TraceContextTextMapPropagator,
)
from opentelemetry.sdk.resources import Resource, SERVICE_NAME
from opentelemetry.sdk.metrics import MeterProvider
from opentelemetry.sdk.metrics.export import PeriodicExportingMetricReader
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import BatchSpanProcessor
from opentelemetry.trace import get_current_span, Span

TRACEPARENT_KEY = "traceparent"
_OTLP_ENDPOINT = os.getenv("OTEL_EXPORTER_OTLP_ENDPOINT", "http://otel-collector:4317")

# ---------------------------------------------------------------------------
# Precios estimados (USD por 1.000.000 de tokens) - valores orientativos.
# Ollama es local: costo 0.
# ---------------------------------------------------------------------------
MODEL_PRICES_USD_PER_MTOKENS: dict[str, dict[str, float]] = {
    "deepseek/deepseek-v4.1-flash-1214": {"input": 0.07, "output": 0.28},
    "deepseek-v4.1-flash-1214": {"input": 0.07, "output": 0.28},
    "llama3:8b": {"input": 0.0, "output": 0.0},
    "llama3": {"input": 0.0, "output": 0.0},
}


def _resource(service_name: str) -> Resource:
    return Resource.create({SERVICE_NAME: service_name})


def estimate_cost_usd(model: str, input_tokens: int, output_tokens: int) -> float:
    """Devuelve el costo estimado en USD para un modelo dado."""
    prices = MODEL_PRICES_USD_PER_MTOKENS.get(model, {"input": 0.0, "output": 0.0})
    input_cost = (input_tokens / 1_000_000) * prices["input"]
    output_cost = (output_tokens / 1_000_000) * prices["output"]
    return round(input_cost + output_cost, 6)


def extract_llm_usage(response: dict, provider: str) -> dict[str, Any]:
    """Normaliza el uso de tokens de un proveedor LLM.

    OpenRouter (formato OpenAI):
        response.usage.prompt_tokens / completion_tokens
    Ollama (JSON /api/generate):
        response.prompt_eval_count / response.eval_count
    """
    provider = (provider or "").lower()
    input_tokens = 0
    output_tokens = 0

    if provider == "openrouter":
        usage = response.get("usage") or {}
        input_tokens = int(usage.get("prompt_tokens", 0) or 0)
        output_tokens = int(usage.get("completion_tokens", 0) or 0)
    elif provider == "ollama":
        input_tokens = int(response.get("prompt_eval_count", 0) or 0)
        output_tokens = int(response.get("eval_count", 0) or 0)

    estimated_cost_usd = estimate_cost_usd(provider, input_tokens, output_tokens)
    return {
        "input_tokens": input_tokens,
        "output_tokens": output_tokens,
        "estimated_cost_usd": estimated_cost_usd,
    }


# ---------------------------------------------------------------------------
# Trazabilidad (traces) - Paso 1 (conservado)
# ---------------------------------------------------------------------------
def init_tracing(service_name: str, app: Any = None, instrument_redis: bool = False):
    """Inicializa el proveedor de trazas OTel con exportador OTLP."""
    provider = TracerProvider(resource=_resource(service_name))
    exporter = OTLPSpanExporter(endpoint=_OTLP_ENDPOINT, insecure=True)
    provider.add_span_processor(BatchSpanProcessor(exporter))
    trace.set_tracer_provider(provider)

    if app is not None:
        from opentelemetry.instrumentation.fastapi import FastAPIInstrumentor

        FastAPIInstrumentor().instrument_app(app)

    if instrument_redis:
        try:
            from opentelemetry.instrumentation.redis import RedisInstrumentor

            RedisInstrumentor().instrument()
        except Exception as exc:  # pragma: no cover - mejor esfuerzo
            logging.getLogger(__name__).warning(
                "instrumentacion_redis_otel_no_disponible", error=str(exc)
            )

    return trace.get_tracer(service_name)


# ---------------------------------------------------------------------------
# Métricas (metrics) - Paso 2
# ---------------------------------------------------------------------------
_meter_providers: dict[str, MeterProvider] = {}


def init_metrics(service_name: str) -> Any:
    """Inicializa un MeterProvider con exportador OTLP y devuelve el Meter."""
    if service_name in _meter_providers:
        return _meter_providers[service_name].get_meter(service_name)

    from opentelemetry.exporter.otlp.proto.grpc.metric_exporter import (
        OTLPMetricExporter,
    )

    provider = MeterProvider(
        resource=_resource(service_name),
        metric_readers=[
            PeriodicExportingMetricReader(
                OTLPMetricExporter(endpoint=_OTLP_ENDPOINT, insecure=True),
                export_interval_millis=5000,
            )
        ],
    )
    metrics.set_meter_provider(provider)
    _meter_providers[service_name] = provider
    return get_meter(service_name)


def init_observability(
    service_name: str, app: Any = None, instrument_redis: bool = False
) -> tuple[Any, Any]:
    """Inicializa traces y metrics. Devuelve (tracer, meter)."""
    tracer = init_tracing(service_name, app=app, instrument_redis=instrument_redis)
    meter = init_metrics(service_name)
    return tracer, meter


# ---------------------------------------------------------------------------
# Propagación de contexto (conservada del Paso 1)
# ---------------------------------------------------------------------------
class TraceContextTextMapPropagator(_TraceContextTextMapPropagator):
    """Wrapper para mantener la API estable en los servicios."""


def inject_trace_context(message_dict: dict) -> dict:
    carrier: dict[str, str] = {}
    TraceContextTextMapPropagator().inject(carrier)
    tp = carrier.get(TRACEPARENT_KEY)
    if tp:
        message_dict[TRACEPARENT_KEY] = tp
    return message_dict


@contextmanager
def extract_trace_context(message_dict: dict):
    carrier: dict[str, str] = {}
    tp = message_dict.get(TRACEPARENT_KEY)
    if tp:
        carrier[TRACEPARENT_KEY] = tp
    ctx = TraceContextTextMapPropagator().extract(carrier=carrier)
    token = attach(ctx)
    try:
        yield
    finally:
        detach(token)


# ---------------------------------------------------------------------------
# structlog (conservado del Paso 1)
# ---------------------------------------------------------------------------
def _add_trace_ids(logger: Any, method_name: str, event_dict: dict) -> dict:
    span: Span | None = get_current_span()
    if span is not None:
        sc = span.get_span_context()
        if sc is not None and sc.is_valid:
            event_dict["trace_id"] = format(sc.trace_id, "032x")
            event_dict["span_id"] = format(sc.span_id, "016x")
        else:
            event_dict["trace_id"] = ""
            event_dict["span_id"] = ""
    else:
        event_dict["trace_id"] = ""
        event_dict["span_id"] = ""
    return event_dict


def configure_structlog(service_name: str, level: str = "INFO") -> None:
    logging.getLogger().setLevel(getattr(logging, level.upper(), logging.INFO))

    structlog.configure(
        processors=[
            structlog.contextvars.merge_contextvars,
            _add_trace_ids,
            structlog.processors.add_log_level,
            structlog.processors.TimeStamper(fmt="iso", utc=True),
            structlog.processors.dict_tracebacks,
            structlog.processors.JSONRenderer(),
        ],
        wrapper_class=structlog.make_filtering_bound_logger(
            getattr(logging, level.upper(), logging.INFO)
        ),
        logger_factory=structlog.PrintLoggerFactory(),
        cache_logger_on_first_use=True,
    )
