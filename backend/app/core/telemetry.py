"""
Observability setup for ShardDrive.

Call order in main.py (already wired):
  setup_logging()   — must be first so all getLogger() calls are captured
  setup_metrics()   — instruments FastAPI with HTTP metrics
  setup_tracing()   — connects to Jaeger via OTLP
"""
import logging
import sys

import structlog
from opentelemetry import trace
from opentelemetry.sdk.resources import Resource
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import BatchSpanProcessor
try:
    from opentelemetry.exporter.otlp.proto.grpc.trace_exporter import OTLPSpanExporter
except ImportError:
    from opentelemetry.exporter.otlp.proto.http.trace_exporter import OTLPSpanExporter  # type: ignore[no-redef]
from opentelemetry.instrumentation.fastapi import FastAPIInstrumentor
from prometheus_fastapi_instrumentator import Instrumentator

from app.core.config import settings

_instrumentator: Instrumentator | None = None


def _add_trace_id(logger, method, event_dict: dict) -> dict:
    """Inject current OpenTelemetry trace/span IDs into every log record."""
    span = trace.get_current_span()
    ctx = span.get_span_context()
    if ctx and ctx.is_valid:
        event_dict["trace_id"] = format(ctx.trace_id, "032x")
        event_dict["span_id"] = format(ctx.span_id, "016x")
    return event_dict


def _add_service_context(logger, method, event_dict: dict) -> dict:
    event_dict.setdefault("service", settings.APP_NAME)
    event_dict.setdefault("environment", settings.ENVIRONMENT)
    return event_dict


def setup_logging():
    """
    Configure structlog with stdlib integration so that existing
    logging.getLogger(__name__).info(...) calls flow through structlog
    and produce structured JSON output.

    Log fields on every record:
      timestamp, level, logger, service, environment, trace_id, span_id
    """
    shared_processors = [
        structlog.stdlib.add_log_level,
        structlog.stdlib.add_logger_name,
        structlog.processors.TimeStamper(fmt="iso"),
        _add_service_context,
        _add_trace_id,
        structlog.stdlib.ExtraAdder(),
        structlog.processors.StackInfoRenderer(),
        structlog.processors.format_exc_info,
    ]

    structlog.configure(
        processors=shared_processors + [
            structlog.stdlib.ProcessorFormatter.wrap_for_formatter,
        ],
        logger_factory=structlog.stdlib.LoggerFactory(),
        wrapper_class=structlog.stdlib.BoundLogger,
        cache_logger_on_first_use=True,
    )

    formatter = structlog.stdlib.ProcessorFormatter(
        processor=structlog.processors.JSONRenderer(),
        foreign_pre_chain=shared_processors,
    )

    handler = logging.StreamHandler(sys.stdout)
    handler.setFormatter(formatter)

    root = logging.getLogger()
    root.handlers.clear()
    root.addHandler(handler)
    root.setLevel(logging.INFO)


def setup_tracing(app_name: str, otlp_endpoint: str = "http://jaeger:4317"):
    resource = Resource.create({
        "service.name": app_name,
        "deployment.environment": settings.ENVIRONMENT,
    })
    provider = TracerProvider(resource=resource)
    # insecure=True is gRPC-specific; HTTP exporter uses the endpoint scheme
    try:
        exporter = OTLPSpanExporter(endpoint=otlp_endpoint, insecure=True)
    except TypeError:
        exporter = OTLPSpanExporter(endpoint=otlp_endpoint)
    provider.add_span_processor(BatchSpanProcessor(exporter))
    trace.set_tracer_provider(provider)


def setup_metrics(app):
    global _instrumentator
    _instrumentator = Instrumentator(
        should_group_status_codes=False,
        should_ignore_untemplated=True,
        excluded_handlers=["/health", "/health/live", "/health/ready", "/metrics"],
    )
    _instrumentator.instrument(app)
    return _instrumentator
