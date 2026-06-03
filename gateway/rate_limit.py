"""In-memory per-client token-bucket rate limiter.

Production note: this is *single-process* — in a multi-replica deployment you'd
back this with Redis (e.g., `redis-py` + Lua script for atomicity). The
algorithm is identical; only the state store changes.

Default policy: 60 requests/minute per client IP on POST /events (the only
write endpoint). Reads (`GET /events/*`) and probes (`/health`, `/metrics`)
are NOT rate-limited — they're cheap and must stay available even under load.

429 responses include a `Retry-After` header per RFC 6585 §4.
"""
from __future__ import annotations

import asyncio
import time
from typing import Any, Callable, Optional

import structlog
from starlette.middleware.base import BaseHTTPMiddleware
from starlette.requests import Request
from starlette.responses import JSONResponse, Response

logger = structlog.get_logger()


class TokenBucket:
    __slots__ = ("capacity", "tokens", "refill_per_sec", "last_refill")

    def __init__(self, capacity: int, refill_per_sec: float) -> None:
        self.capacity = capacity
        self.tokens = float(capacity)
        self.refill_per_sec = refill_per_sec
        self.last_refill = time.monotonic()

    def take(self) -> tuple[bool, float]:
        """Returns (allowed, retry_after_seconds)."""
        now = time.monotonic()
        elapsed = now - self.last_refill
        self.tokens = min(self.capacity, self.tokens + elapsed * self.refill_per_sec)
        self.last_refill = now
        if self.tokens >= 1.0:
            self.tokens -= 1.0
            return True, 0.0
        # Time until 1 token refills.
        return False, max(0.0, (1.0 - self.tokens) / self.refill_per_sec)


class RateLimiter:
    def __init__(self, requests_per_minute: int) -> None:
        self.requests_per_minute = requests_per_minute
        self._buckets: dict[str, TokenBucket] = {}
        self._lock = asyncio.Lock()
        # Capacity = full minute's burst; refill smoothly per second.
        self._capacity = max(1, requests_per_minute)
        self._refill_per_sec = requests_per_minute / 60.0

    async def check(self, key: str) -> tuple[bool, float]:
        async with self._lock:
            bucket = self._buckets.get(key)
            if bucket is None:
                bucket = TokenBucket(self._capacity, self._refill_per_sec)
                self._buckets[key] = bucket
            return bucket.take()


class RateLimitMiddleware(BaseHTTPMiddleware):
    """Only enforces a quota on writes (POST). Reads/probes are exempt by design.

    The exempt path set is conservative so a flood of GET /events on a hot account
    can't lock out the prober that actually keeps the container marked healthy.
    """

    _PROTECT_METHODS = {"POST", "PUT", "PATCH", "DELETE"}
    _EXEMPT_PATHS = {"/health", "/metrics", "/prometheus"}

    def __init__(self, app: Any, limiter: RateLimiter) -> None:
        super().__init__(app)
        self._limiter = limiter

    async def dispatch(self, request: Request, call_next: Callable) -> Response:
        if (
            request.method not in self._PROTECT_METHODS
            or request.url.path in self._EXEMPT_PATHS
        ):
            return await call_next(request)

        # Prefer the first XFF entry behind a trusted proxy; fall back to socket peer.
        client_ip = (
            request.headers.get("x-forwarded-for", "").split(",")[0].strip()
            or (request.client.host if request.client else "unknown")
        )
        allowed, retry_after = await self._limiter.check(client_ip)
        if allowed:
            return await call_next(request)

        retry_after_seconds = max(1, int(round(retry_after)))
        logger.warning(
            "rate_limit_exceeded",
            client_ip=client_ip,
            method=request.method,
            path=request.url.path,
            retry_after_seconds=retry_after_seconds,
        )
        return JSONResponse(
            status_code=429,
            content={
                "error": "rate limit exceeded",
                "code": "RATE_LIMIT_EXCEEDED",
                "retryAfterSeconds": retry_after_seconds,
            },
            headers={"Retry-After": str(retry_after_seconds)},
        )
