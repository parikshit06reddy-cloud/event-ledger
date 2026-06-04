"""Metrics for the Account Service.

Exposed in two formats — the same in-memory `Metrics` instance backs both:

  * `GET /metrics`     — JSON snapshot (`request_count`, `error_count`).
  * `GET /prometheus`  — text exposition format with:
      account_requests_total{method, route, status_class}
      account_request_duration_seconds{method, route}    (histogram)
      account_idempotency_hits_total

Intentionally duplicated structure (not imported from the gateway) so the
two services remain independently deployable.
"""
from __future__ import annotations

import time
from collections import defaultdict
from collections.abc import Callable
from typing import Any

from prometheus_client import (
    CONTENT_TYPE_LATEST,
    CollectorRegistry,
    Counter,
    Histogram,
    generate_latest,
)
from starlette.middleware.base import BaseHTTPMiddleware
from starlette.requests import Request
from starlette.responses import Response

_LATENCY_BUCKETS = (0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0)


class Metrics:
    def __init__(self) -> None:
        self.registry = CollectorRegistry()
        self.request_count: dict[str, int] = defaultdict(int)
        self.error_count: dict[str, int] = defaultdict(int)

        self._prom_requests = Counter(
            "account_requests_total",
            "Total HTTP requests, labeled by method, route template, and status class.",
            ["method", "route", "status_class"],
            registry=self.registry,
        )
        self._prom_latency = Histogram(
            "account_request_duration_seconds",
            "Per-route latency in seconds.",
            ["method", "route"],
            buckets=_LATENCY_BUCKETS,
            registry=self.registry,
        )
        self._prom_idempotency = Counter(
            "account_idempotency_hits_total",
            "Duplicate eventId transactions short-circuited at the account service.",
            registry=self.registry,
        )

    def record_request(
        self, *, method: str, route: str, status_code: int, duration_s: float,
    ) -> None:
        key = f"{method} {route}"
        self.request_count[key] += 1
        if status_code >= 400:
            self.error_count[key] += 1
        self._prom_requests.labels(
            method=method, route=route, status_class=f"{status_code // 100}xx",
        ).inc()
        self._prom_latency.labels(method=method, route=route).observe(duration_s)

    def record_idempotency_hit(self) -> None:
        self._prom_idempotency.inc()

    def snapshot(self) -> dict[str, Any]:
        return {
            "request_count": dict(self.request_count),
            "error_count": dict(self.error_count),
        }

    def prometheus_payload(self) -> tuple[bytes, str]:
        return generate_latest(self.registry), CONTENT_TYPE_LATEST


class MetricsMiddleware(BaseHTTPMiddleware):
    """Record request_count / error_count / latency for every HTTP request."""

    def __init__(self, app: Any, metrics: Metrics) -> None:
        super().__init__(app)
        self.metrics = metrics

    async def dispatch(self, request: Request, call_next: Callable) -> Response:
        start = time.monotonic()
        status_code = 500
        try:
            response = await call_next(request)
            status_code = response.status_code
            return response
        except Exception:
            status_code = 500
            raise
        finally:
            duration_s = time.monotonic() - start
            route_obj = request.scope.get("route")
            route_path = getattr(route_obj, "path", None) or request.url.path
            self.metrics.record_request(
                method=request.method,
                route=route_path,
                status_code=status_code,
                duration_s=duration_s,
            )
