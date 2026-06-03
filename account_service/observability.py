"""Observability stack for the Account Service: OpenTelemetry + structlog + access logs.

Deliberately a near-duplicate of `gateway.observability` so the two services
have ZERO cross-imports (REQUIREMENT 4: service separation). In a production
monorepo this would be promoted to a shared library; for a take-home, the
duplication is the more honest answer.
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
    logging.basicConfig(
        level=logging.INFO,
        format="%(message)s",
        stream=sys.stdout,
    )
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
    global _otel_initialized
    if _otel_initialized:
        return
    resource = Resource.create({SERVICE_NAME: service_name})
    provider = TracerProvider(resource=resource)
    if otlp_endpoint:
        from opentelemetry.exporter.otlp.proto.http.trace_exporter import (
            OTLPSpanExporter,
        )

        exporter = OTLPSpanExporter(endpoint=f"{otlp_endpoint.rstrip('/')}/v1/traces")
        provider.add_span_processor(BatchSpanProcessor(exporter))
    trace.set_tracer_provider(provider)
    _otel_initialized = True


def instrument_app(app: Any) -> None:
    from opentelemetry.instrumentation.fastapi import FastAPIInstrumentor

    FastAPIInstrumentor.instrument_app(
        app,
        excluded_urls="/health,/metrics,/prometheus",
    )


class TracingMiddleware(BaseHTTPMiddleware):
    async def dispatch(self, request: Request, call_next: Callable) -> Response:
        incoming = request.headers.get(TRACE_HEADER)
        # Generate if missing so direct curl tests still produce a trace id, but the
        # gateway is expected to always propagate one (verified in test_tracing.py).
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
