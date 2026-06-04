"""Outbox / async-fallback pattern.

With `outbox_fallback_enabled=True`:
  - POST /events when downstream is broken → 202 Accepted (not 503), event is
    persisted to gateway DB + outbox.
  - A background worker drains the outbox once the downstream recovers.
"""
from __future__ import annotations

import asyncio

import httpx
import pytest

from tests.conftest import ACCOUNT_BASE, FailingTransport


EVENT = {
    "eventId": "evt-outbox-1",
    "accountId": "acct-outbox",
    "type": "CREDIT",
    "amount": 25.0,
    "currency": "USD",
    "eventTimestamp": "2026-05-15T14:02:11Z",
}


@pytest.mark.asyncio
async def test_outbox_queues_when_downstream_fails(gateway_with_outbox):
    """Flip the gateway's downstream to FailingTransport mid-test, POST, observe 202."""
    client, account_app, app = gateway_with_outbox

    # Switch to a failing downstream client.
    ac = app.state.account_client
    old_client = ac._client  # noqa: SLF001
    await old_client.aclose()
    failing = FailingTransport()
    ac.set_client(httpx.AsyncClient(transport=failing, base_url=ACCOUNT_BASE))

    resp = await client.post("/events", json=EVENT)
    assert resp.status_code == 202
    body = resp.json()
    assert body["code"] == "ACCOUNT_SERVICE_QUEUED"

    # The event is locally persisted (GET works) AND in the outbox.
    listed = await client.get("/events", params={"account": "acct-outbox"})
    assert listed.status_code == 200
    assert [e["eventId"] for e in listed.json()] == ["evt-outbox-1"]

    pending = await app.state.db.count_pending_outbox()
    assert pending == 1


@pytest.mark.asyncio
async def test_outbox_replays_when_downstream_recovers(gateway_with_outbox):
    client, account_app, app = gateway_with_outbox

    # Phase 1: break the downstream and POST → 202.
    ac = app.state.account_client
    old_client = ac._client  # noqa: SLF001
    await old_client.aclose()
    failing = FailingTransport()
    ac.set_client(httpx.AsyncClient(transport=failing, base_url=ACCOUNT_BASE))
    resp = await client.post("/events", json=EVENT)
    assert resp.status_code == 202

    # Phase 2: restore the downstream by swapping back to the working ASGITransport.
    await ac._client.aclose()  # noqa: SLF001
    ac.set_client(
        httpx.AsyncClient(
            transport=httpx.ASGITransport(app=account_app), base_url=ACCOUNT_BASE
        )
    )
    # Reset the breaker so the worker isn't blocked by the OPEN state.
    from gateway.account_client import CircuitState

    ac.breaker.state = CircuitState.CLOSED
    ac.breaker.failure_count = 0
    ac.breaker._opened_at = None  # noqa: SLF001

    # Phase 3: wait for the worker (poll_interval=0.2s) to drain.
    for _ in range(30):
        pending = await app.state.db.count_pending_outbox()
        if pending == 0:
            break
        await asyncio.sleep(0.2)

    assert await app.state.db.count_pending_outbox() == 0

    # Downstream balance now reflects the replayed CREDIT.
    bal = await httpx.AsyncClient(
        transport=httpx.ASGITransport(app=account_app), base_url=ACCOUNT_BASE
    ).get("/accounts/acct-outbox/balance")
    assert bal.status_code == 200
    assert bal.json()["balance"] == "25.0"
