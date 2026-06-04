"""Timeout-path resiliency: the third failure mode alongside connect errors.

The other resiliency tests cover the ConnectError path. This test exercises
the *timeout* path: a downstream that accepts the connection but never
responds. The gateway must give up after the per-attempt budget, tenacity
must retry, and the final result must be a clean 503.
"""
from __future__ import annotations

import pytest

EVENT = {
    "eventId": "evt-timeout-1",
    "accountId": "acct-timeout",
    "type": "CREDIT",
    "amount": 10.0,
    "currency": "USD",
    "eventTimestamp": "2026-05-15T14:02:11Z",
}


@pytest.mark.asyncio
async def test_post_503_when_downstream_hangs(gateway_with_slow_downstream):
    client, slow, _app = gateway_with_slow_downstream
    resp = await client.post("/events", json=EVENT)
    assert resp.status_code == 503
    assert resp.json()["error"]["code"] == "ACCOUNT_SERVICE_UNAVAILABLE"
    # The per-attempt timeout fires and tenacity retries: exactly 3 transport attempts.
    assert slow.calls == 3


@pytest.mark.asyncio
async def test_balance_proxy_503_when_downstream_hangs(gateway_with_slow_downstream):
    client, slow, _app = gateway_with_slow_downstream
    resp = await client.get("/accounts/acct-x/balance")
    assert resp.status_code == 503
    assert resp.json()["error"]["code"] == "ACCOUNT_SERVICE_UNAVAILABLE"
    # Same retry budget applies to GETs through the resilience stack.
    assert slow.calls == 3
