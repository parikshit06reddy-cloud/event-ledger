"""Observability stack for the Event Gateway: OpenTelemetry + structlog + access logs.

Responsibilities:
  1. Configure OpenTelemetry SDK with an OTLP/HTTP exporter (off by default;
     enabled by setting `OTEL_EXPORTER_OTLP_ENDPOINT`).
  2. Install FastAPI + httpx auto-instrumentation so every inbound request and
     every outbound HTTP call gets a span automatically — W3C `traceparent`
     header propagates between services.
  3. Configure structlog JSON renderer that pulls the current span's trace_id
     into every log line (no manual plumbing in handlers).
  4. Provide a TracingMiddleware that *also* honors the legacy `X-Trace-ID`
     header — accepts it as input and echoes/propagates it as a span attribute.
     This dual-track design keeps the original spec contract while also producing
     real distributed traces visible in Jaeger / Tempo / honeycomb.io.
  5. Provide a structured JSON access-log middleware — replaces uvicorn's plaintext
     access lines so the entire log stream is parseable.
"""
from __future__ import annotations

import logging
import sys
import time
import uuid
from typing import Any, Callable, Optional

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


def _otel_trace_id_processor(logger: Any, method: str, event_dict: dict[str, Any]) -> dict[str, Any]:
    """Pull the active OTel span's trace_id (W3C 128-bit hex) into every log line.

    Falls back to the X-Trace-ID we bound via contextvars if no span is active.
    """
    span = trace.get_current_span()
    ctx = span.get_span_context() if span is not None else None
    if ctx is not None and ctx.is_valid:
        event_dict.setdefault("otel_trace_id", format_trace_id(ctx.trace_id))
    return event_dict


def _service_processor(service_name: str) -> Callable[..., dict[str, Any]]:
    def _add_service(_logger: Any, _method: str, event_dict: dict[str, Any]) -> dict[str, Any]:
        event_dict.setdefault("service", service_name)
        return event_dict

    return _add_service


def configure_logging(service_name: str) -> None:
    """Configure structlog + stdlib logging with a JSON renderer."""
    logging.basicConfig(
        level=logging.INFO,
        format="%(message)s",
        stream=sys.stdout,
    )
    # Silence uvicorn's plaintext access log — our middleware emits structured ones.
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


_otel_initialized = False


def configure_tracing(
    service_name: str,
    otlp_endpoint: Optional[str] = None,
) -> None:
    """Wire up the OTel SDK once per process.

    OTLP export is **opt-in**: if `otlp_endpoint` is None (default), spans are
    still created (so logs carry trace_id) but never shipped anywhere. Set
    OTEL_EXPORTER_OTLP_ENDPOINT=http://jaeger:4318 in docker-compose to enable.
    """
    global _otel_initialized
    if _otel_initialized:
        return
    resource = Resource.create({SERVICE_NAME: service_name})
    provider = TracerProvider(resource=resource)
    if otlp_endpoint:
        # Import here so the SDK pulls in the exporter only when actually used.
        from opentelemetry.exporter.otlp.proto.http.trace_exporter import (
            OTLPSpanExporter,
        )

        exporter = OTLPSpanExporter(endpoint=f"{otlp_endpoint.rstrip('/')}/v1/traces")
        provider.add_span_processor(BatchSpanProcessor(exporter))
    trace.set_tracer_provider(provider)
    _otel_initialized = True


def instrument_app(app: Any) -> None:
    """Attach FastAPI + httpx auto-instrumentation to this app."""
    # Imported lazily so test envs that skip OTel don't pay the import cost.
    from opentelemetry.instrumentation.fastapi import FastAPIInstrumentor
    from opentelemetry.instrumentation.httpx import HTTPXClientInstrumentor

    FastAPIInstrumentor.instrument_app(
        app,
        # Don't trace observability endpoints — they create infinite-loop noise
        # when scrape interval < trace-export interval.
        excluded_urls="/health,/metrics,/prometheus",
    )
    HTTPXClientInstrumentor().instrument()


class TracingMiddleware(BaseHTTPMiddleware):
    """Per-request glue: X-Trace-ID + structlog binding.

    1. Reads X-Trace-ID from inbound request, mints uuid4 if absent.
    2. Stashes it on request.state.trace_id (used by httpx forwarding logic).
    3. Binds it into structlog contextvars so every log line carries it.
    4. Attaches it as an attribute on the active OTel span so the legacy ID is
       searchable in Jaeger alongside the W3C trace_id.
    5. Echoes it back to the client in the response header.
    """

    async def dispatch(self, request: Request, call_next: Callable) -> Response:
        incoming = request.headers.get(TRACE_HEADER)
        # uuid4 is collision-safe at any realistic request volume.
        trace_id = incoming if incoming else str(uuid.uuid4())
        request.state.trace_id = trace_id

        # Add as a searchable attribute on the active OTel span (set by the
        # FastAPIInstrumentor before this middleware runs).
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
    """Emits one structured JSON line per HTTP request (replaces uvicorn plaintext).

    Captures method, path, status, duration_ms, trace_id, client_ip. Skips
    `/health` and `/metrics` to avoid drowning the log stream with prober traffic.
    """

    _SKIP = {"/health", "/metrics", "/prometheus"}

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
