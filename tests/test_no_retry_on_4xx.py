"""4xx responses MUST NOT be retried — they bubble as 503 once, immediately.

Retrying 4xx is a classic amplification anti-pattern (broken client floods the
downstream with the same bad payload). Tenacity is configured with a strict
`retry_if_exception_type((TimeoutException, ConnectError))` predicate; this
test pins that guarantee.
"""
from __future__ import annotations

import pytest


EVENT = {
    "eventId": "evt-4xx-1",
    "accountId": "acct-4xx",
    "type": "CREDIT",
    "amount": 10.0,
    "currency": "USD",
    "eventTimestamp": "2026-05-15T14:02:11Z",
}


@pytest.mark.asyncio
async def test_4xx_downstream_does_not_consume_retry_budget(
    gateway_with_4xx_downstream,
):
    client, fixed, _app = gateway_with_4xx_downstream
    resp = await client.post("/events", json=EVENT)
    # Gateway maps any downstream HTTP-level failure to 503 + ACCOUNT_SERVICE_UNAVAILABLE
    # (the breaker doesn't differentiate; from its POV the call failed).
    assert resp.status_code == 503
    # Critical assertion: exactly ONE transport attempt — no retries on 4xx.
    assert fixed.calls == 1
