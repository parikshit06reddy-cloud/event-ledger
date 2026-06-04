"""Outbox dead-letter behaviour.

A row that fails replay `max_attempts` times transitions to `status='failed'`
and is no longer retried. Operators observe the failed count via the
`gateway_outbox_failed` Prometheus gauge.
"""
from __future__ import annotations

import asyncio

import httpx
import pytest
import pytest_asyncio
from asgi_lifespan import LifespanManager

from gateway.main import Settings as GatewaySettings
from gateway.main import create_app as create_gateway_app
from tests.conftest import ACCOUNT_BASE, GATEWAY_BASE, FailingTransport


@pytest_asyncio.fixture
async def gateway_with_dlq(tmp_path):
    """Outbox enabled, downstream broken, max_attempts deliberately small so
    the DLQ transition is observable inside a single test."""
    settings = GatewaySettings(
        database_path=str(tmp_path / "gateway.db"),
        account_service_url=ACCOUNT_BASE,
        circuit_breaker_failure_threshold=100,  # don't open during the test
        circuit_breaker_recovery_seconds=1.0,
        http_timeout_seconds=1.0,
        rate_limit_per_minute=1000,
        outbox_fallback_enabled=True,
        outbox_poll_interval_seconds=0.1,
        outbox_max_attempts=2,
    )
    app = create_gateway_app(settings)
    async with LifespanManager(app):
        ac = app.state.account_client
        await ac.shutdown()
        failing = FailingTransport()
        ac.set_client(httpx.AsyncClient(transport=failing, base_url=ACCOUNT_BASE))
        ac.breaker.reset()

        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url=GATEWAY_BASE,
        ) as client:
            yield client, app


@pytest.mark.asyncio
async def test_outbox_row_moves_to_dead_letter_after_max_attempts(gateway_with_dlq):
    client, app = gateway_with_dlq

    # Enqueue 1 event while downstream is broken.
    resp = await client.post(
        "/events",
        json={
            "eventId": "evt-dlq-1",
            "accountId": "acct-dlq",
            "type": "CREDIT",
            "amount": "1.00",
            "currency": "USD",
            "eventTimestamp": "2026-05-15T14:02:11Z",
        },
    )
    assert resp.status_code == 202

    # Each replay attempt goes through tenacity (3 retries with jitter waits),
    # so we need a generous polling window. With max_attempts=2, two drain
    # cycles fire; total typically 6-10s.
    for _ in range(200):
        failed = await app.state.db.count_failed_outbox()
        if failed >= 1:
            break
        await asyncio.sleep(0.1)

    assert await app.state.db.count_failed_outbox() == 1
    assert await app.state.db.count_pending_outbox() == 0


@pytest.mark.asyncio
async def test_prometheus_exposes_dead_letter_gauge(gateway_with_dlq):
    client, app = gateway_with_dlq
    # Drive at least one DLQ event.
    await client.post(
        "/events",
        json={
            "eventId": "evt-dlq-prom",
            "accountId": "acct-dlq-prom",
            "type": "DEBIT",
            "amount": "1.00",
            "currency": "USD",
            "eventTimestamp": "2026-05-15T14:02:11Z",
        },
    )
    for _ in range(200):
        if await app.state.db.count_failed_outbox() >= 1:
            break
        await asyncio.sleep(0.1)

    resp = await client.get("/prometheus")
    body = resp.text
    assert "gateway_outbox_failed" in body
    # 1 dead-letter row, so the gauge reads at least 1.
    assert "gateway_outbox_failed 1.0" in body
