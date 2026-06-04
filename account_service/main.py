"""Account Service FastAPI application.

Idempotent on every write: a duplicate `eventId` returns the original
transaction record with HTTP 200, so gateway retries (tenacity) cannot
double-apply a debit.

Money is `decimal.Decimal` end-to-end. Balance is MATERIALIZED in an
`accounts` row and updated atomically inside the same SQLite transaction
as the matching `INSERT INTO transactions` — `compute_balance` reads are
O(1). See `database.py` for the locking design.

Observability mirrors the gateway: structured JSON logs, OpenTelemetry
with W3C traceparent propagation, /health that flips to 503 on DB failure,
and dual `/metrics` (JSON) + `/prometheus` (text) exposers.
"""
from __future__ import annotations

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from datetime import UTC, datetime
from typing import Any, Optional

import structlog
from fastapi import FastAPI, Request, status
from fastapi.responses import JSONResponse, Response
from pydantic_settings import BaseSettings, SettingsConfigDict

from account_service.database import Database
from account_service.errors import ErrorCode, build_error, install_exception_handlers
from account_service.metrics import Metrics, MetricsMiddleware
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


def create_app(settings: Optional[Settings] = None) -> FastAPI:
    settings = settings or Settings()
    configure_logging(settings.service_name)
    configure_tracing(
        settings.service_name,
        otlp_endpoint=settings.otel_exporter_otlp_endpoint or None,
    )
    log = structlog.get_logger()

    db = Database(settings.database_path)
    metrics = Metrics()

    @asynccontextmanager
    async def lifespan(_: FastAPI) -> AsyncIterator[None]:
        await db.init()
        log.info("account_service_started")
        try:
            yield
        finally:
            log.info("account_service_stopped")

    app = FastAPI(title="Account Service", lifespan=lifespan)

    # Middleware (Starlette runs them outer→inner in REVERSE add order):
    #   1. TracingMiddleware     — bind trace_id first
    #   2. AccessLogMiddleware   — emit structured access log
    #   3. MetricsMiddleware     — record duration histogram + counters
    app.add_middleware(MetricsMiddleware, metrics=metrics)
    app.add_middleware(AccessLogMiddleware)
    app.add_middleware(TracingMiddleware)
    instrument_app(app)
    install_exception_handlers(app)

    app.state.db = db
    app.state.metrics = metrics
    app.state.settings = settings

    @app.post("/accounts/{account_id}/transactions", status_code=status.HTTP_201_CREATED)
    async def apply_transaction(
        account_id: str, tx: TransactionCreate, request: Request,
    ) -> Any:
        bound = log.bind(event_id=tx.eventId, account_id=account_id)

        if tx.accountId != account_id:
            # URL is the source of truth. Refuse a mismatched body to prevent
            # the caller from accidentally routing a transaction to the wrong
            # account.
            return build_error(
                status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
                code=ErrorCode.ACCOUNT_ID_MISMATCH,
                message="accountId in body does not match the URL path parameter.",
                trace_id=request.state.trace_id,
            )

        existing = await db.get_transaction(tx.eventId)
        if existing:
            metrics.record_idempotency_hit()
            bound.info("duplicate_transaction_received")
            return JSONResponse(status_code=status.HTTP_200_OK, content=existing)

        payload = tx.model_dump(mode="json")
        inserted = await db.insert_transaction(payload)
        if not inserted:
            # Race: another writer won. Return the canonical row.
            existing = await db.get_transaction(tx.eventId)
            metrics.record_idempotency_hit()
            bound.info("duplicate_transaction_race")
            return JSONResponse(status_code=status.HTTP_200_OK, content=existing)

        bound.info("transaction_applied")
        # Read back so the response shape exactly matches what a GET would return.
        return await db.get_transaction(tx.eventId)

    @app.get("/accounts/{account_id}/balance")
    async def get_balance(account_id: str) -> dict[str, Any]:
        # O(1) — reads the materialized balance row directly.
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
            "timestamp": datetime.now(UTC).isoformat(),
            "checks": {"database": db_status},
        }
        return JSONResponse(
            status_code=(
                status.HTTP_200_OK if healthy else status.HTTP_503_SERVICE_UNAVAILABLE
            ),
            content=body,
        )

    @app.get("/metrics")
    async def get_metrics_json() -> dict[str, Any]:
        return metrics.snapshot()

    @app.get("/prometheus")
    async def get_metrics_prometheus() -> Response:
        payload, content_type = metrics.prometheus_payload()
        return Response(content=payload, media_type=content_type)

    return app


# Module-level app for `uvicorn account_service.main:app`.
app = create_app()
