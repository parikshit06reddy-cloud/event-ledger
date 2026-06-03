"""Event Gateway FastAPI app.

`create_app(settings)` is a factory so tests can build isolated instances with
their own temp SQLite paths; the module-level `app` is what uvicorn imports.

This file is intentionally the *only* place that knows about every collaborator
(database, account client, breaker, outbox worker, rate limiter, metrics,
tracing). Each collaborator owns its own concern and is replaced by tests via
`app.state`.
"""
from __future__ import annotations

import os
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from typing import Any, AsyncIterator, Optional

import httpx
import structlog
from fastapi import FastAPI, HTTPException, Query, Request, status
from fastapi.responses import JSONResponse, Response
from pydantic_settings import BaseSettings, SettingsConfigDict

from gateway.account_client import (
    CIRCUIT_STATE_VALUES,
    AccountClient,
    AccountServiceError,
    CircuitBreaker,
    CircuitOpenError,
    CircuitState,
)
from gateway.database import Database
from gateway.metrics import Metrics, MetricsMiddleware
from gateway.models import EventCreate
from gateway.observability import (
    AccessLogMiddleware,
    TRACE_HEADER,
    TracingMiddleware,
    configure_logging,
    configure_tracing,
    instrument_app,
)
from gateway.outbox import OutboxWorker
from gateway.rate_limit import RateLimiter, RateLimitMiddleware


class Settings(BaseSettings):
    # Env-prefix is empty so docker-compose env keys map 1:1 to fields.
    model_config = SettingsConfigDict(env_file=".env", extra="ignore")

    service_name: str = "event-gateway"
    database_path: str = "/data/gateway.db"
    account_service_url: str = "http://account-service:8001"
    http_timeout_seconds: float = 3.0

    # Resiliency
    circuit_breaker_failure_threshold: int = 3
    circuit_breaker_recovery_seconds: float = 30.0

    # Rate limiting (token bucket). 0 disables.
    rate_limit_per_minute: int = 120

    # Outbox / async fallback. When ON, downstream failure returns 202 Accepted
    # and a background worker replays once the breaker closes.
    outbox_fallback_enabled: bool = False
    outbox_poll_interval_seconds: float = 2.0

    # OpenTelemetry: empty string means "no exporter, span context still produced
    # locally so logs carry trace_id".
    otel_exporter_otlp_endpoint: str = ""


def create_app(settings: Optional[Settings] = None) -> FastAPI:
    settings = settings or Settings()

    # ── Observability boot order matters: logging → tracing → app → instrument ──
    configure_logging(settings.service_name)
    configure_tracing(
        settings.service_name,
        otlp_endpoint=settings.otel_exporter_otlp_endpoint or None,
    )
    log = structlog.get_logger()

    # ── Collaborators ───────────────────────────────────────────────────────
    db = Database(settings.database_path)
    metrics = Metrics()

    # Breaker reports state transitions into /metrics (Prometheus gauge).
    def _on_breaker_state(new_state: CircuitState) -> None:
        metrics.record_breaker_state("account_service", CIRCUIT_STATE_VALUES[new_state])

    breaker = CircuitBreaker(
        name="account_service",
        failure_threshold=settings.circuit_breaker_failure_threshold,
        recovery_seconds=settings.circuit_breaker_recovery_seconds,
        on_state_change=_on_breaker_state,
    )
    # Seed the gauge so /prometheus shows the initial state even before any traffic.
    metrics.record_breaker_state("account_service", CIRCUIT_STATE_VALUES[CircuitState.CLOSED])

    account_client = AccountClient(
        base_url=settings.account_service_url,
        timeout=settings.http_timeout_seconds,
        breaker=breaker,
        on_retry=metrics.record_retry,
    )

    outbox_worker = OutboxWorker(
        db=db,
        account_client=account_client,
        poll_interval_seconds=settings.outbox_poll_interval_seconds,
        on_pending_count=metrics.record_outbox_pending,
    )

    rate_limiter = (
        RateLimiter(settings.rate_limit_per_minute)
        if settings.rate_limit_per_minute > 0
        else None
    )

    # ── Lifespan ────────────────────────────────────────────────────────────
    @asynccontextmanager
    async def lifespan(_: FastAPI) -> AsyncIterator[None]:
        await db.init()
        await account_client.startup()
        if settings.outbox_fallback_enabled:
            outbox_worker.start()
        log.info(
            "gateway_started",
            account_service_url=settings.account_service_url,
            outbox_enabled=settings.outbox_fallback_enabled,
            rate_limit_rpm=settings.rate_limit_per_minute,
            otel_exporter=settings.otel_exporter_otlp_endpoint or "disabled",
        )
        try:
            yield
        finally:
            if settings.outbox_fallback_enabled:
                await outbox_worker.stop()
            await account_client.shutdown()
            log.info("gateway_stopped")

    app = FastAPI(title="Event Gateway", lifespan=lifespan)

    # ── Middleware stack (Starlette runs them outer→inner in REVERSE add order) ──
    # Add order below produces this wrapping for an incoming request:
    #   1) TracingMiddleware    — bind trace_id first so everything below logs it
    #   2) AccessLogMiddleware  — emit one structured line per request
    #   3) MetricsMiddleware    — record duration histogram + counters
    #   4) RateLimitMiddleware  — innermost so 429s still get logged & counted
    if rate_limiter is not None:
        app.add_middleware(RateLimitMiddleware, limiter=rate_limiter)
    app.add_middleware(MetricsMiddleware, metrics=metrics)
    app.add_middleware(AccessLogMiddleware)
    app.add_middleware(TracingMiddleware)

    # OpenTelemetry instrumentation must come AFTER middleware registration so the
    # span is already active by the time TracingMiddleware sets x_trace_id on it.
    instrument_app(app)

    # ── Stash dependencies on app.state for test introspection / injection ───
    app.state.db = db
    app.state.account_client = account_client
    app.state.breaker = breaker
    app.state.metrics = metrics
    app.state.settings = settings
    app.state.outbox_worker = outbox_worker
    app.state.rate_limiter = rate_limiter

    def _service_unavailable() -> JSONResponse:
        return JSONResponse(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            content={
                "error": "Account Service unavailable",
                "code": "ACCOUNT_SERVICE_UNAVAILABLE",
            },
        )

    def _queued_for_replay() -> JSONResponse:
        return JSONResponse(
            status_code=status.HTTP_202_ACCEPTED,
            content={
                "status": "queued_for_replay",
                "code": "ACCOUNT_SERVICE_QUEUED",
                "message": "Event persisted locally and will be replayed when Account Service recovers.",
            },
        )

    # ── Routes ──────────────────────────────────────────────────────────────
    @app.post("/events", status_code=status.HTTP_201_CREATED)
    async def post_event(event: EventCreate, request: Request) -> Any:
        trace_id: str = request.state.trace_id
        bound = log.bind(event_id=event.eventId, account_id=event.accountId)

        # Idempotency precheck: fast path for known duplicates.
        existing = await db.get_event(event.eventId)
        if existing:
            metrics.record_idempotency_hit()
            bound.info("duplicate_event_received")
            return JSONResponse(status_code=status.HTTP_200_OK, content=existing)

        # `mode="json"` serializes Decimal → string so the downstream sees the
        # exact wire format we documented in models.py.
        payload = event.model_dump(mode="json")

        # Call Account Service BEFORE persisting locally so a 503 from the downstream
        # leaves the gateway DB clean — the client can safely retry the same eventId.
        try:
            await account_client.apply_transaction(event.accountId, payload, trace_id)
        except (CircuitOpenError, httpx.TimeoutException, httpx.ConnectError, AccountServiceError) as exc:
            failure_kind = type(exc).__name__
            bound.warning(
                "account_service_unavailable", error=str(exc), error_type=failure_kind
            )
            if settings.outbox_fallback_enabled:
                # Persist locally first so GET /events still works, then enqueue.
                await db.insert_event(payload)
                await db.enqueue_outbox(event.eventId, payload)
                return _queued_for_replay()
            return _service_unavailable()

        inserted = await db.insert_event(payload)
        if not inserted:
            # Race window: another worker won the INSERT. Fetch & return canonical row.
            existing = await db.get_event(event.eventId)
            metrics.record_idempotency_hit()
            bound.info("duplicate_event_race")
            return JSONResponse(status_code=status.HTTP_200_OK, content=existing)

        bound.info("event_recorded")
        # Read back from DB so the response has the exact stored form (Decimal-as-string).
        stored = await db.get_event(event.eventId)
        return stored

    @app.get("/events/{event_id}")
    async def get_event(event_id: str) -> dict[str, Any]:
        # Reads are gateway-local only — they MUST work even when Account Service is down.
        event = await db.get_event(event_id)
        if not event:
            raise HTTPException(status_code=404, detail="event not found")
        return event

    @app.get("/events")
    async def list_events(account: str = Query(..., min_length=1)) -> list[dict[str, Any]]:
        return await db.list_events_by_account(account)

    @app.get("/accounts/{account_id}/balance")
    async def get_balance(account_id: str, request: Request) -> Any:
        """Public balance proxy.

        Per spec section 6 / REQUIREMENT 9: balance queries return a clear error
        indicating the Account Service is unreachable (rather than hanging or 500).
        Resilience stack (timeout → retry → breaker) is the same one POST uses.
        """
        trace_id: str = request.state.trace_id
        try:
            result = await account_client.get_balance(account_id, trace_id)
        except (CircuitOpenError, httpx.TimeoutException, httpx.ConnectError, AccountServiceError) as exc:
            log.warning(
                "balance_query_unavailable",
                account_id=account_id,
                error=str(exc),
                error_type=type(exc).__name__,
            )
            return _service_unavailable()
        return result

    @app.get("/health")
    async def health() -> Response:
        db_status = await db.health_check()
        healthy = db_status == "ok"
        body = {
            "status": "healthy" if healthy else "degraded",
            "service": settings.service_name,
            "timestamp": datetime.now(timezone.utc).isoformat(),
            "checks": {"database": db_status},
        }
        # 503 on degradation so Docker/k8s probes actually detect the failure.
        # Healthy probes still return 200 as expected by the spec.
        return JSONResponse(
            status_code=status.HTTP_200_OK if healthy else status.HTTP_503_SERVICE_UNAVAILABLE,
            content=body,
        )

    @app.get("/metrics")
    async def get_metrics_json() -> dict[str, Any]:
        # Refresh outbox pending count so JSON consumers see fresh data too.
        metrics.record_outbox_pending(await db.count_pending_outbox())
        return metrics.snapshot()

    @app.get("/prometheus")
    async def get_metrics_prometheus() -> Response:
        # Refresh dynamic gauges before scrape.
        metrics.record_outbox_pending(await db.count_pending_outbox())
        payload, content_type = metrics.prometheus_payload()
        return Response(content=payload, media_type=content_type)

    return app


# Module-level app for `uvicorn gateway.main:app`.
app = create_app()
