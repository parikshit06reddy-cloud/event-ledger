"""Observability stack: OpenTelemetry + structlog + structured access logs.

Responsibilities:
  * Configure OpenTelemetry SDK (no-op exporter by default; OTLP/HTTP exporter
    is enabled when `OTEL_EXPORTER_OTLP_ENDPOINT` is set).
  * Install FastAPI auto-instrumentation so every inbound request produces a
    span — W3C `traceparent` propagation is explicit in `account_client.py`
    via `opentelemetry.propagate.inject()` so it survives Starlette's
    BaseHTTPMiddleware sub-task hand-off.
  * Configure structlog JSON renderer that pulls the active span's trace_id
    into every log line (no manual plumbing in handlers).
  * Provide a `TracingMiddleware` that ALSO honours the legacy `X-Trace-ID`
    header — accepts it as input and echoes/propagates it as a span attribute.
  * Provide a `AccessLogMiddleware` that emits one structured JSON line per
    request, replacing uvicorn's plaintext access log.
"""
from __future__ import annotations

import logging
import sys
import time
import uuid
from collections.abc import Callable
from typing import Any, Optional

import structlog
from opentelemetry import trace
from opentelemetry.sdk.resources import SERVICE_NAME, Resource
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import BatchSpanProcessor
from opentelemetry.trace import format_trace_id
from starlette.middleware.base import BaseHTTPMiddleware
from starlette.requests import Request
from starlette.responses import Response

TRACE_HEADER = "X-Trace-ID"


# Track which service names have already configured tracing in this process.
# Idempotent re-init is a no-op for the same name; a different name silently
# shares the existing TracerProvider (a process can only have one).
_initialized_services: set[str] = set()


def configure_logging(service_name: str) -> None:
    """Configure structlog + stdlib logging with a JSON renderer."""
    logging.basicConfig(level=logging.INFO, format="%(message)s", stream=sys.stdout)
    # Silence uvicorn's plaintext access log — `AccessLogMiddleware` emits
    # structured equivalents.
    logging.getLogger("uvicorn.access").disabled = True
    structlog.configure(
        processors=[
            structlog.contextvars.merge_contextvars,
            structlog.processors.add_log_level,
            structlog.processors.TimeStamper(fmt="iso", utc=True),
            _service_processor(service_name),
            _otel_trace_id_processor,
            structlog.processors.JSONRenderer(),
        ],
        wrapper_class=structlog.make_filtering_bound_logger(logging.INFO),
        logger_factory=structlog.PrintLoggerFactory(file=sys.stdout),
        cache_logger_on_first_use=True,
    )


def configure_tracing(service_name: str, otlp_endpoint: Optional[str] = None) -> None:
    """Wire up the OpenTelemetry SDK once per process.

    OTLP export is opt-in: if `otlp_endpoint` is None or empty, spans are
    still created locally (so log lines carry trace_id) but never shipped.
    """
    if service_name in _initialized_services:
        return
    _initialized_services.add(service_name)

    # Only set a new TracerProvider if one hasn't already been configured by
    # an earlier `configure_tracing` call (e.g. by another service in the same
    # test process). Subsequent calls share the existing provider.
    current = trace.get_tracer_provider()
    if current.__class__.__name__ == "ProxyTracerProvider":
        resource = Resource.create({SERVICE_NAME: service_name})
        provider = TracerProvider(resource=resource)
        if otlp_endpoint:
            from opentelemetry.exporter.otlp.proto.http.trace_exporter import (
                OTLPSpanExporter,
            )

            exporter = OTLPSpanExporter(endpoint=f"{otlp_endpoint.rstrip('/')}/v1/traces")
            provider.add_span_processor(BatchSpanProcessor(exporter))
        trace.set_tracer_provider(provider)


def instrument_app(app: Any) -> None:
    """Attach FastAPI + httpx auto-instrumentation. Idempotent.

    Each FastAPI app instance is instrumented at most once; the global httpx
    instrumentor is also guarded so repeat tests don't emit warnings.
    """
    from opentelemetry.instrumentation.fastapi import FastAPIInstrumentor
    from opentelemetry.instrumentation.httpx import HTTPXClientInstrumentor

    if not getattr(app, "_is_instrumented_by_opentelemetry", False):
        FastAPIInstrumentor.instrument_app(
            app,
            # Don't trace observability endpoints — scrape traffic creates
            # infinite-loop noise when scrape interval < trace export interval.
            excluded_urls="/health,/metrics,/prometheus",
        )

    httpx_instrumentor = HTTPXClientInstrumentor()
    if not httpx_instrumentor.is_instrumented_by_opentelemetry:
        httpx_instrumentor.instrument()


# ── structlog processors ────────────────────────────────────────────────────
def _service_processor(service_name: str) -> Callable[..., dict[str, Any]]:
    def _add_service(_logger: Any, _method: str, event_dict: dict[str, Any]) -> dict[str, Any]:
        event_dict.setdefault("service", service_name)
        return event_dict

    return _add_service


def _otel_trace_id_processor(
    _logger: Any, _method: str, event_dict: dict[str, Any],
) -> dict[str, Any]:
    span = trace.get_current_span()
    ctx = span.get_span_context() if span is not None else None
    if ctx is not None and ctx.is_valid:
        event_dict.setdefault("otel_trace_id", format_trace_id(ctx.trace_id))
    return event_dict


# ── Middleware ──────────────────────────────────────────────────────────────
class TracingMiddleware(BaseHTTPMiddleware):
    """Per-request glue: X-Trace-ID + structlog contextvar binding.

    1. Reads X-Trace-ID from the inbound request, mints uuid4 if absent.
    2. Stashes it on `request.state.trace_id` so route handlers can forward
       it on outbound HTTP calls.
    3. Binds it into structlog contextvars so every log line in this request
       carries it without manual plumbing.
    4. Tags the active OTel span with `x_trace_id` so the legacy ID is
       searchable in Jaeger alongside the W3C trace_id.
    5. Echoes the trace_id back in the response header.
    """

    async def dispatch(self, request: Request, call_next: Callable) -> Response:
        incoming = request.headers.get(TRACE_HEADER)
        trace_id = incoming if incoming else str(uuid.uuid4())
        request.state.trace_id = trace_id

        span = trace.get_current_span()
        if span is not None and span.get_span_context().is_valid:
            span.set_attribute("x_trace_id", trace_id)

        structlog.contextvars.clear_contextvars()
        structlog.contextvars.bind_contextvars(trace_id=trace_id)
        try:
            response = await call_next(request)
        finally:
            structlog.contextvars.clear_contextvars()
        response.headers[TRACE_HEADER] = trace_id
        return response


class AccessLogMiddleware(BaseHTTPMiddleware):
    """Emits one structured JSON line per HTTP request.

    Replaces uvicorn's plaintext access log. Captures method, path, status
    code, duration_ms, trace_id, client_ip. Skips probe paths so a scrape
    storm cannot drown the log stream.
    """

    _SKIP = frozenset({"/health", "/metrics", "/prometheus"})

    def __init__(self, app: Any, logger_name: str = "http_access") -> None:
        super().__init__(app)
        self._log = structlog.get_logger(logger_name)

    async def dispatch(self, request: Request, call_next: Callable) -> Response:
        if request.url.path in self._SKIP:
            return await call_next(request)
        start = time.monotonic()
        status_code = 500
        try:
            response = await call_next(request)
            status_code = response.status_code
            return response
        finally:
            duration_ms = round((time.monotonic() - start) * 1000, 2)
            self._log.info(
                "http_request",
                method=request.method,
                path=request.url.path,
                status_code=status_code,
                duration_ms=duration_ms,
                client_ip=getattr(request.client, "host", None),
            )
