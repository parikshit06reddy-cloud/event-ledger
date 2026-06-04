"""Observability stack: OpenTelemetry + structlog + structured access logs.

Per-request `trace_id` and `service_name` are bound into structlog's
contextvars on entry and reset to the *previous* values on exit. The token-
based reset means that when a service is called via an in-process ASGI
transport (which happens in tests for gateway -> account-service), the
inner service's middleware does not clobber the outer service's context
when it finishes.

The processor chain emits `log_level` and `service_name` (spec field names),
plus `timestamp`, `trace_id`, `otel_trace_id`, and the event keyword.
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


# Track services that have already configured tracing in this process so the
# second call (e.g. when both services boot in the same test process) is a
# no-op rather than silently sharing a TracerProvider tagged with the wrong
# service name.
_initialized_services: set[str] = set()


def configure_logging(service_name: str) -> None:
    """Configure structlog + stdlib logging with a JSON renderer.

    service_name is intentionally NOT closed-over here; it is bound per-request
    in TracingMiddleware via contextvars, so the same global structlog config
    correctly tags every service's logs in a multi-service test process.
    """
    logging.basicConfig(level=logging.INFO, format="%(message)s", stream=sys.stdout)
    # uvicorn's plaintext access log is silenced; AccessLogMiddleware emits a
    # structured equivalent.
    logging.getLogger("uvicorn.access").disabled = True
    structlog.configure(
        processors=[
            structlog.contextvars.merge_contextvars,
            _log_level_processor,
            structlog.processors.TimeStamper(fmt="iso", utc=True),
            _otel_trace_id_processor,
            structlog.processors.JSONRenderer(),
        ],
        wrapper_class=structlog.make_filtering_bound_logger(logging.INFO),
        logger_factory=structlog.PrintLoggerFactory(file=sys.stdout),
        # cache_logger_on_first_use=False: each `log.info(...)` call resolves
        # the current processor chain. The microsecond-per-call overhead is
        # negligible for an HTTP service, and it makes log capture / processor
        # swaps work correctly in tests.
        cache_logger_on_first_use=False,
    )


def configure_tracing(service_name: str, otlp_endpoint: Optional[str] = None) -> None:
    """Wire up OpenTelemetry once per process. Idempotent per service name."""
    if service_name in _initialized_services:
        return
    _initialized_services.add(service_name)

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
    """Attach FastAPI + httpx auto-instrumentation. Idempotent per app + global httpx."""
    from opentelemetry.instrumentation.fastapi import FastAPIInstrumentor
    from opentelemetry.instrumentation.httpx import HTTPXClientInstrumentor

    if not getattr(app, "_is_instrumented_by_opentelemetry", False):
        # Don't trace observability endpoints; scrape traffic creates noisy spans.
        FastAPIInstrumentor.instrument_app(app, excluded_urls="/health,/metrics,/prometheus")

    httpx_instrumentor = HTTPXClientInstrumentor()
    if not httpx_instrumentor.is_instrumented_by_opentelemetry:
        httpx_instrumentor.instrument()


# ── structlog processors ────────────────────────────────────────────────────
def _log_level_processor(
    _logger: Any, method_name: str, event_dict: dict[str, Any],
) -> dict[str, Any]:
    """Emit `log_level` (spec field name) instead of structlog's default `level`."""
    event_dict["log_level"] = method_name
    return event_dict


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
    """Bind `trace_id` and `service_name` for the duration of the request.

    Token-based bind/reset (vs clear_contextvars) ensures that nested ASGI calls
    restore the outer service's context on exit instead of wiping it.
    """

    def __init__(self, app: Any, service_name: str) -> None:
        super().__init__(app)
        self.service_name = service_name

    async def dispatch(self, request: Request, call_next: Callable) -> Response:
        trace_id = request.headers.get(TRACE_HEADER) or str(uuid.uuid4())
        request.state.trace_id = trace_id

        # Attach the legacy ID as a span attribute so it is searchable in Jaeger
        # alongside the W3C trace_id.
        span = trace.get_current_span()
        if span is not None and span.get_span_context().is_valid:
            span.set_attribute("x_trace_id", trace_id)

        tokens = structlog.contextvars.bind_contextvars(
            trace_id=trace_id, service_name=self.service_name,
        )
        try:
            response = await call_next(request)
        finally:
            structlog.contextvars.reset_contextvars(**tokens)
        response.headers[TRACE_HEADER] = trace_id
        return response


class AccessLogMiddleware(BaseHTTPMiddleware):
    """One structured JSON line per HTTP request. Probe paths are skipped."""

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
