"""Account Service FastAPI app.

Idempotent on every write: a duplicate eventId returns the original transaction
record with 200 so that gateway retries (tenacity) cannot double-apply a debit.

Money is `decimal.Decimal` end-to-end (see models.py & database.py).
Observability mirrors the gateway: structured JSON logs, OpenTelemetry spans
with W3C traceparent propagation, /health that flips to 503 on DB failure,
and a Prometheus exposition endpoint at /prometheus.
"""
from __future__ import annotations

import time
from collections import defaultdict
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from decimal import Decimal
from typing import Any, AsyncIterator, Callable, Optional

import structlog
from fastapi import FastAPI, HTTPException, Request, status
from fastapi.responses import JSONResponse, Response
from prometheus_client import (
    CONTENT_TYPE_LATEST,
    CollectorRegistry,
    Counter,
    Histogram,
    generate_latest,
)
from pydantic_settings import BaseSettings, SettingsConfigDict
from starlette.middleware.base import BaseHTTPMiddleware

from account_service.database import Database
from account_service.models import TransactionCreate
from account_service.observability import (
    AccessLogMiddleware,
    TracingMiddleware,
    configure_logging,
    configure_tracing,
    instrument_app,
)


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", extra="ignore")

    service_name: str = "account-service"
    database_path: str = "/data/account.db"
    otel_exporter_otlp_endpoint: str = ""


# Inline metrics: kept here (rather than a separate metrics.py module) so the
# account_service tree exactly matches the requested file list while still
# satisfying REQUIREMENT 6 (a /metrics endpoint per service).
class _Metrics:
    def __init__(self) -> None:
        self.request_count: dict[str, int] = defaultdict(int)
        self.error_count: dict[str, int] = defaultdict(int)
        self.registry = CollectorRegistry()
        self._prom_requests = Counter(
            "account_requests_total",
            "Total HTTP requests, labeled by method+route+status_class.",
            ["method", "route", "status_class"],
            registry=self.registry,
        )
        self._prom_latency = Histogram(
            "account_request_duration_seconds",
            "Per-route latency.",
            ["method", "route"],
            buckets=(0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0),
            registry=self.registry,
        )
        self._prom_idempotency = Counter(
            "account_idempotency_hits_total",
            "Duplicate eventId transactions short-circuited downstream.",
            registry=self.registry,
        )

    def record_request(self, method: str, route: str, status_code: int, duration_s: float) -> None:
        key = f"{method} {route}"
        self.request_count[key] += 1
        if status_code >= 400:
            self.error_count[key] += 1
        self._prom_requests.labels(
            method=method, route=route, status_class=f"{status_code // 100}xx"
        ).inc()
        self._prom_latency.labels(method=method, route=route).observe(duration_s)

    def record_idempotency_hit(self) -> None:
        self._prom_idempotency.inc()

    def snapshot(self) -> dict[str, Any]:
        return {
            "request_count": dict(self.request_count),
            "error_count": dict(self.error_count),
        }

    def prometheus_payload(self) -> tuple[bytes, str]:
        return generate_latest(self.registry), CONTENT_TYPE_LATEST


class _MetricsMiddleware(BaseHTTPMiddleware):
    def __init__(self, app: Any, metrics: _Metrics) -> None:
        super().__init__(app)
        self.metrics = metrics

    async def dispatch(self, request: Request, call_next: Callable) -> Any:
        start = time.monotonic()
        status_code = 500
        try:
            response = await call_next(request)
            status_code = response.status_code
            return response
        except Exception:
            status_code = 500
            raise
        finally:
            duration_s = time.monotonic() - start
            route_obj = request.scope.get("route")
            route_path = getattr(route_obj, "path", None) or request.url.path
            self.metrics.record_request(
                method=request.method,
                route=route_path,
                status_code=status_code,
                duration_s=duration_s,
            )


def create_app(settings: Optional[Settings] = None) -> FastAPI:
    settings = settings or Settings()
    configure_logging(settings.service_name)
    configure_tracing(
        settings.service_name,
        otlp_endpoint=settings.otel_exporter_otlp_endpoint or None,
    )
    log = structlog.get_logger()

    db = Database(settings.database_path)
    metrics = _Metrics()

    @asynccontextmanager
    async def lifespan(_: FastAPI) -> AsyncIterator[None]:
        await db.init()
        log.info("account_service_started")
        try:
            yield
        finally:
            log.info("account_service_stopped")

    app = FastAPI(title="Account Service", lifespan=lifespan)
    # Add order: rate-limit (none here) → metrics → access log → tracing → OTel
    app.add_middleware(_MetricsMiddleware, metrics=metrics)
    app.add_middleware(AccessLogMiddleware)
    app.add_middleware(TracingMiddleware)
    instrument_app(app)

    app.state.db = db
    app.state.metrics = metrics
    app.state.settings = settings

    @app.post("/accounts/{account_id}/transactions", status_code=status.HTTP_201_CREATED)
    async def apply_transaction(
        account_id: str, tx: TransactionCreate, request: Request
    ) -> Any:
        bound = log.bind(event_id=tx.eventId, account_id=account_id)
        if tx.accountId != account_id:
            # URL is the source of truth — refuse a mismatched body to prevent the
            # caller from routing a transaction to the wrong account by accident.
            raise HTTPException(
                status_code=422, detail="accountId in body does not match URL"
            )

        existing = await db.get_transaction(tx.eventId)
        if existing:
            metrics.record_idempotency_hit()
            bound.info("duplicate_transaction_received")
            return JSONResponse(status_code=status.HTTP_200_OK, content=existing)

        payload = tx.model_dump(mode="json")
        inserted = await db.insert_transaction(payload)
        if not inserted:
            existing = await db.get_transaction(tx.eventId)
            metrics.record_idempotency_hit()
            bound.info("duplicate_transaction_race")
            return JSONResponse(status_code=status.HTTP_200_OK, content=existing)

        bound.info("transaction_applied")
        # Read back so the response shape exactly mirrors what a GET would return.
        stored = await db.get_transaction(tx.eventId)
        return stored

    @app.get("/accounts/{account_id}/balance")
    async def get_balance(account_id: str) -> dict[str, Any]:
        # Recomputed every call so the answer is always consistent with the ledger.
        balance = await db.compute_balance(account_id)
        return {"accountId": account_id, "balance": format(balance, "f")}

    @app.get("/accounts/{account_id}")
    async def get_account(account_id: str) -> dict[str, Any]:
        balance = await db.compute_balance(account_id)
        recent = await db.list_transactions(account_id, limit=20)
        return {
            "accountId": account_id,
            "balance": format(balance, "f"),
            "recentTransactions": recent,
        }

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
        return JSONResponse(
            status_code=status.HTTP_200_OK if healthy else status.HTTP_503_SERVICE_UNAVAILABLE,
            content=body,
        )

    @app.get("/metrics")
    async def get_metrics_json() -> dict[str, Any]:
        return metrics.snapshot()

    @app.get("/prometheus")
    async def get_metrics_prom() -> Response:
        payload, content_type = metrics.prometheus_payload()
        return Response(content=payload, media_type=content_type)

    return app


app = create_app()
