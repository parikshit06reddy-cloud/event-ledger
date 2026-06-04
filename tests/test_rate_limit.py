"""Token-bucket rate limiting on POST /events — 429 with Retry-After."""
from __future__ import annotations

import pytest

EVENT = {
    "eventId": "evt-rl-{}",
    "accountId": "acct-rl",
    "type": "CREDIT",
    "amount": 1.0,
    "currency": "USD",
    "eventTimestamp": "2026-05-15T14:02:11Z",
}


@pytest.mark.asyncio
async def test_post_rate_limited_with_429(rate_limited_gateway):
    """`rate_limited_gateway` is configured with rate_limit_per_minute=2.

    Bucket starts full (capacity=2). The 3rd request within the same second
    finds the bucket empty and must receive 429.
    """
    client, _app = rate_limited_gateway
    # First 2 fill the budget.
    for i in range(2):
        resp = await client.post(
            "/events", json={**EVENT, "eventId": f"evt-rl-{i}"}
        )
        assert resp.status_code in (201, 200), f"unexpected {resp.status_code} on call {i}"

    # 3rd request → 429 with Retry-After header and structured body.
    resp = await client.post("/events", json={**EVENT, "eventId": "evt-rl-3"})
    assert resp.status_code == 429
    body = resp.json()
    assert body["error"]["code"] == "RATE_LIMIT_EXCEEDED"
    assert int(resp.headers["Retry-After"]) >= 1
    assert body["error"]["details"]["retryAfterSeconds"] >= 1
    assert body["traceId"]


@pytest.mark.asyncio
async def test_get_endpoints_not_rate_limited(rate_limited_gateway):
    """Reads, /health, /metrics MUST stay available even under POST limits."""
    client, _app = rate_limited_gateway
    # Exhaust the POST bucket.
    for i in range(3):
        await client.post("/events", json={**EVENT, "eventId": f"evt-burn-{i}"})
    # GETs still respond normally.
    for path in ("/health", "/metrics", "/prometheus", "/events?account=acct-none"):
        resp = await client.get(path)
        assert resp.status_code in (200, 503), (
            f"unexpected {resp.status_code} on read {path}"
        )
        assert resp.status_code != 429, f"read {path} got rate-limited"
