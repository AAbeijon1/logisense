"""LogiSense Nivel 4, Paso 1 - OpenTelemetry trazabilidad distribuida.

Módulo idéntico al usado en ingest, agent-router, agent-analyst, agent-remediator
y agent-action. Inicializa traces y metrics con exportador OTLP y provee
propagación de contexto (traceparent) para continuar la traza a través de
Redis Streams hasta el agent-evaluator.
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


def _resource(service_name: str) -> Resource:
    return Resource.create({SERVICE_NAME: service_name})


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
