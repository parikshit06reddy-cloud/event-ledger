"""Gateway-side GET /accounts/{accountId}/balance, proxied through the resilience stack."""
from __future__ import annotations

import pytest


@pytest.mark.asyncio
async def test_balance_proxy_happy_path(gateway_client, account_client):
    """End-to-end: gateway balance proxy returns the account-service's value."""
    await gateway_client.post(
        "/events",
        json={
            "eventId": "evt-bp-1",
            "accountId": "acct-bp",
            "type": "CREDIT",
            "amount": 42.5,
            "currency": "USD",
            "eventTimestamp": "2026-05-15T14:02:11Z",
        },
    )
    resp = await gateway_client.get("/accounts/acct-bp/balance")
    assert resp.status_code == 200
    assert resp.json() == {"accountId": "acct-bp", "balance": "42.5"}


@pytest.mark.asyncio
async def test_balance_proxy_503_when_downstream_down(gateway_with_failing_downstream):
    """Balance queries return a clear 503 (standard error envelope) when the
    downstream is unreachable, rather than hanging or surfacing a 500."""
    client, _failing, _app = gateway_with_failing_downstream
    resp = await client.get("/accounts/acct-anything/balance")
    assert resp.status_code == 503
    body = resp.json()
    assert body["error"]["code"] == "ACCOUNT_SERVICE_UNAVAILABLE"
    assert body["traceId"]
