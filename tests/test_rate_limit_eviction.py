"""RateLimiter bounded-memory guarantees.

Validates that the in-memory token-bucket map does NOT grow unboundedly under
high client cardinality — required for any service behind a public load
balancer.
"""
from __future__ import annotations

import asyncio

import pytest

from gateway.rate_limit import RateLimiter


@pytest.mark.asyncio
async def test_hard_cap_lru_evicts_oldest_bucket():
    limiter = RateLimiter(
        requests_per_minute=60,
        max_buckets=10,
        idle_ttl_seconds=3600,  # disable TTL so we exercise the LRU cap
    )
    # 10 unique IPs fill the cap.
    for i in range(10):
        await limiter.check(f"10.0.0.{i}")
    assert limiter.bucket_count == 10

    # 11th unique IP forces LRU eviction; map stays at the cap.
    await limiter.check("10.0.0.99")
    assert limiter.bucket_count == 10


@pytest.mark.asyncio
async def test_idle_ttl_evicts_old_buckets():
    """Buckets idle longer than idle_ttl_seconds are evicted lazily on next check."""
    limiter = RateLimiter(
        requests_per_minute=60,
        max_buckets=1000,
        idle_ttl_seconds=0.05,  # 50ms — fast enough for a test
    )
    # Seed buckets for 5 distinct IPs.
    for i in range(5):
        await limiter.check(f"10.1.0.{i}")
    assert limiter.bucket_count == 5

    # Wait past the TTL, then trigger a check on a new IP. Lazy eviction at the
    # head of the LRU list reaps the 5 idle buckets; the new IP gets added.
    await asyncio.sleep(0.1)
    await limiter.check("10.1.0.99")
    assert limiter.bucket_count == 1
