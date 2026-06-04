"""Resiliency: 503 on outage, GETs still work, circuit opens after threshold."""
from __future__ import annotations

import pytest

from gateway.account_client import CircuitState

EVENT = {
    "eventId": "evt-res-1",
    "accountId": "acct-res",
    "type": "CREDIT",
    "amount": 10.0,
    "currency": "USD",
    "eventTimestamp": "2026-05-15T14:02:11Z",
}


@pytest.mark.asyncio
async def test_post_returns_503_when_account_service_down(
    gateway_with_failing_downstream,
):
    client, failing, _app = gateway_with_failing_downstream
    resp = await client.post("/events", json=EVENT)
    assert resp.status_code == 503
    body = resp.json()
    assert body["error"]["code"] == "ACCOUNT_SERVICE_UNAVAILABLE"
    assert "Account Service unavailable" in body["error"]["message"]
    assert body["traceId"]
    # Tenacity retried 3x before giving up.
    assert failing.calls == 3


@pytest.mark.asyncio
async def test_get_endpoints_still_work_when_downstream_down(
    gateway_with_failing_downstream,
):
    client, _failing, app = gateway_with_failing_downstream
    # Seed the gateway DB directly so we have an event to read back.
    seed = {
        "eventId": "evt-local-only",
        "accountId": "acct-local",
        "type": "CREDIT",
        "amount": 7.0,
        "currency": "USD",
        "eventTimestamp": "2026-05-15T09:00:00Z",
        "metadata": None,
    }
    await app.state.db.insert_event(seed)

    # GET /events/{id} reads only the gateway's local DB.
    resp = await client.get(f"/events/{seed['eventId']}")
    assert resp.status_code == 200
    assert resp.json()["eventId"] == "evt-local-only"

    # GET /events?account=... is also gateway-local.
    resp = await client.get("/events", params={"account": "acct-local"})
    assert resp.status_code == 200
    assert [e["eventId"] for e in resp.json()] == ["evt-local-only"]


@pytest.mark.asyncio
async def test_circuit_opens_after_three_consecutive_failures(
    gateway_with_failing_downstream,
):
    client, failing, app = gateway_with_failing_downstream

    # Three failed POSTs trip the breaker (3 calls * 3 retries = 9 transport attempts).
    for i in range(3):
        resp = await client.post(
            "/events", json={**EVENT, "eventId": f"evt-fail-{i}"}
        )
        assert resp.status_code == 503

    breaker = app.state.account_client.breaker
    assert breaker.state == CircuitState.OPEN

    # 4th call must short-circuit *without* hitting the transport at all.
    calls_before = failing.calls
    resp = await client.post("/events", json={**EVENT, "eventId": "evt-fail-3"})
    assert resp.status_code == 503
    assert resp.json()["error"]["code"] == "ACCOUNT_SERVICE_UNAVAILABLE"
    assert failing.calls == calls_before  # no new downstream attempts


@pytest.mark.asyncio
async def test_circuit_recovers_to_half_open_then_closed(
    gateway_with_failing_downstream, monkeypatch,
):
    import asyncio

    client, _failing, app = gateway_with_failing_downstream

    # Trip the breaker.
    for i in range(3):
        await client.post("/events", json={**EVENT, "eventId": f"evt-trip-{i}"})
    breaker = app.state.account_client.breaker
    assert breaker.state == CircuitState.OPEN

    # Wait out the (tightly-configured) cool-down.
    await asyncio.sleep(1.1)

    # Swap the failing transport for a working one so the HALF_OPEN probe succeeds.
    import httpx
    from asgi_lifespan import LifespanManager

    from account_service.main import Settings as AccountSettings
    from account_service.main import create_app as create_account

    settings = AccountSettings(
        database_path=str(app.state.settings.database_path) + ".acct",
        service_name="account-service",
    )
    account_app = create_account(settings)
    async with LifespanManager(account_app):
        await app.state.account_client.shutdown()
        app.state.account_client.set_client(
            httpx.AsyncClient(
                transport=httpx.ASGITransport(app=account_app),
                base_url="http://account.test",
            ),
        )

        resp = await client.post(
            "/events", json={**EVENT, "eventId": "evt-recovery-1"},
        )
        assert resp.status_code in (200, 201)
        # HALF_OPEN probe succeeded, so the breaker closes.
        assert breaker.state == CircuitState.CLOSED
