"""In-memory per-client token-bucket rate limiter.

Bounded memory: idle buckets are evicted lazily after `idle_ttl_seconds`,
and a hard `max_buckets` cap evicts the least-recently-used bucket when
exceeded. This prevents the per-IP bucket map from growing unboundedly in a
long-running process behind a public load balancer.

For multi-replica deployments, swap the in-memory store for Redis (e.g.
`INCR rate:{ip}:{minute}` + `PEXPIRE`). The middleware contract is unchanged.

429 responses include a `Retry-After` header per RFC 6585 §4 and the standard
gateway error envelope.
"""
from __future__ import annotations

import asyncio
import time
from collections import OrderedDict
from collections.abc import Callable
from typing import Any

import structlog
from starlette.middleware.base import BaseHTTPMiddleware
from starlette.requests import Request
from starlette.responses import Response

from gateway.errors import ErrorCode, build_error

logger = structlog.get_logger()


# Defaults: reasonable for a take-home; production would tune these via env.
DEFAULT_MAX_BUCKETS = 10_000
DEFAULT_IDLE_TTL_SECONDS = 600.0


class TokenBucket:
    """Classic token bucket. `last_used` tracks idle time for eviction."""
    __slots__ = ("_last_refill", "capacity", "last_used", "refill_per_sec", "tokens")

    def __init__(self, capacity: int, refill_per_sec: float) -> None:
        self.capacity = capacity
        self.tokens = float(capacity)
        self.refill_per_sec = refill_per_sec
        now = time.monotonic()
        self._last_refill = now
        self.last_used = now

    def take(self) -> tuple[bool, float]:
        """Try to consume one token. Returns (allowed, retry_after_seconds)."""
        now = time.monotonic()
        elapsed = now - self._last_refill
        self.tokens = min(self.capacity, self.tokens + elapsed * self.refill_per_sec)
        self._last_refill = now
        self.last_used = now
        if self.tokens >= 1.0:
            self.tokens -= 1.0
            return True, 0.0
        return False, max(0.0, (1.0 - self.tokens) / self.refill_per_sec)


class RateLimiter:
    def __init__(
        self,
        requests_per_minute: int,
        *,
        max_buckets: int = DEFAULT_MAX_BUCKETS,
        idle_ttl_seconds: float = DEFAULT_IDLE_TTL_SECONDS,
    ) -> None:
        if requests_per_minute <= 0:
            raise ValueError("requests_per_minute must be > 0")
        self.requests_per_minute = requests_per_minute
        self.max_buckets = max_buckets
        self.idle_ttl_seconds = idle_ttl_seconds
        # OrderedDict gives O(1) LRU eviction via popitem(last=False).
        self._buckets: OrderedDict[str, TokenBucket] = OrderedDict()
        self._lock = asyncio.Lock()
        self._capacity = requests_per_minute
        self._refill_per_sec = requests_per_minute / 60.0

    @property
    def bucket_count(self) -> int:
        """Current number of resident buckets (observable for tests/metrics)."""
        return len(self._buckets)

    async def check(self, key: str) -> tuple[bool, float]:
        async with self._lock:
            now = time.monotonic()

            # Lazy idle-TTL eviction. OrderedDict insertion order doubles as
            # last-touched order (move_to_end on each access), so we only need
            # to inspect the front until we hit a non-idle bucket. This stays
            # O(k) where k is the number of newly-idle buckets, amortized O(1).
            while self._buckets:
                oldest_key = next(iter(self._buckets))
                oldest_bucket = self._buckets[oldest_key]
                if now - oldest_bucket.last_used > self.idle_ttl_seconds:
                    self._buckets.popitem(last=False)
                else:
                    break

            bucket = self._buckets.get(key)
            if bucket is None:
                if len(self._buckets) >= self.max_buckets:
                    # Hard cap reached: evict the least-recently-used bucket.
                    self._buckets.popitem(last=False)
                bucket = TokenBucket(self._capacity, self._refill_per_sec)
                self._buckets[key] = bucket
            else:
                # Promote: move to the end so it's the most-recently-used.
                self._buckets.move_to_end(key)

            return bucket.take()


class RateLimitMiddleware(BaseHTTPMiddleware):
    """Enforce the quota on writes only. Reads, health, and metrics endpoints
    are exempt by design — they must stay available even under POST throttling."""

    _PROTECT_METHODS = frozenset({"POST", "PUT", "PATCH", "DELETE"})
    _EXEMPT_PATHS = frozenset({"/health", "/metrics", "/prometheus"})

    def __init__(self, app: Any, limiter: RateLimiter) -> None:
        super().__init__(app)
        self._limiter = limiter

    async def dispatch(self, request: Request, call_next: Callable) -> Response:
        if (
            request.method not in self._PROTECT_METHODS
            or request.url.path in self._EXEMPT_PATHS
        ):
            return await call_next(request)

        # Prefer the first XFF entry when behind a trusted proxy; otherwise fall
        # back to the direct socket peer.
        client_ip = (
            request.headers.get("x-forwarded-for", "").split(",")[0].strip()
            or (request.client.host if request.client else "unknown")
        )
        allowed, retry_after = await self._limiter.check(client_ip)
        if allowed:
            return await call_next(request)

        retry_after_seconds = max(1, round(retry_after))
        logger.warning(
            "rate_limit_exceeded",
            client_ip=client_ip,
            method=request.method,
            path=request.url.path,
            retry_after_seconds=retry_after_seconds,
        )
        trace_id = getattr(request.state, "trace_id", "") or ""
        return build_error(
            status_code=429,
            code=ErrorCode.RATE_LIMIT_EXCEEDED,
            message=f"Rate limit exceeded; retry after {retry_after_seconds}s.",
            trace_id=trace_id,
            details={"retryAfterSeconds": retry_after_seconds},
            headers={"Retry-After": str(retry_after_seconds)},
        )
