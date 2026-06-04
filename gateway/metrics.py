"""Metrics for the Event Gateway, one `Metrics` instance behind two exposers.

  * `GET /metrics`    : JSON snapshot (simple, easy to assert in tests).
  * `GET /prometheus` : scrape-ready exposition format.

Beyond request/error counts and a latency histogram, it exports operational
signals: circuit-breaker state, retry attempts, idempotency hits, and outbox
pending/failed gauges.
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
    Gauge,
    Histogram,
    generate_latest,
)
from starlette.middleware.base import BaseHTTPMiddleware
from starlette.requests import Request
from starlette.responses import Response

_LATENCY_BUCKETS = (0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0)


class Metrics:
    """In-memory metrics container backing both JSON and Prometheus exposers.

    Each app instance gets a fresh `CollectorRegistry` so tests cannot
    accumulate state across fixture reruns.
    """

    def __init__(self) -> None:
        self.registry = CollectorRegistry()
        # Dict representation for the JSON endpoint.
        self.request_count: dict[str, int] = defaultdict(int)
        self.error_count: dict[str, int] = defaultdict(int)

        self._prom_requests = Counter(
            "gateway_requests_total",
            "Total HTTP requests, labeled by method, route template, and status class.",
            ["method", "route", "status_class"],
            registry=self.registry,
        )
        self._prom_errors = Counter(
            "gateway_errors_total",
            "Total HTTP responses with status >= 400.",
            ["method", "route"],
            registry=self.registry,
        )
        self._prom_latency = Histogram(
            "gateway_request_duration_seconds",
            "Per-route request latency in seconds.",
            ["method", "route"],
            buckets=_LATENCY_BUCKETS,
            registry=self.registry,
        )
        self._prom_breaker_state = Gauge(
            "gateway_circuit_breaker_state",
            "Circuit breaker state: 0=CLOSED, 1=HALF_OPEN, 2=OPEN.",
            ["name"],
            registry=self.registry,
        )
        self._prom_retry_attempts = Counter(
            "gateway_retry_attempts_total",
            "Tenacity retry attempts triggered by transport failures.",
            ["operation"],
            registry=self.registry,
        )
        self._prom_idempotency_hits = Counter(
            "gateway_idempotency_hits_total",
            "Duplicate eventId requests short-circuited by the gateway.",
            registry=self.registry,
        )
        self._prom_outbox_pending = Gauge(
            "gateway_outbox_pending",
            "Outbox rows waiting for replay.",
            registry=self.registry,
        )
        self._prom_outbox_failed = Gauge(
            "gateway_outbox_failed",
            "Outbox rows that exceeded max_attempts (dead-letter).",
            registry=self.registry,
        )

    # Recording helpers
    def record_request(
        self, *, method: str, route: str, status_code: int, duration_s: float,
    ) -> None:
        key = f"{method} {route}"
        self.request_count[key] += 1
        status_class = f"{status_code // 100}xx"
        self._prom_requests.labels(
            method=method, route=route, status_class=status_class,
        ).inc()
        self._prom_latency.labels(method=method, route=route).observe(duration_s)
        if status_code >= 400:
            self.error_count[key] += 1
            self._prom_errors.labels(method=method, route=route).inc()

    def record_breaker_state(self, name: str, numeric_state: int) -> None:
        self._prom_breaker_state.labels(name=name).set(numeric_state)

    def record_retry(self, operation: str) -> None:
        self._prom_retry_attempts.labels(operation=operation).inc()

    def record_idempotency_hit(self) -> None:
        self._prom_idempotency_hits.inc()

    def record_outbox_pending(self, n: int) -> None:
        self._prom_outbox_pending.set(n)

    def record_outbox_failed(self, n: int) -> None:
        self._prom_outbox_failed.set(n)

    # Exposers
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
            # Label by route template, not raw path, to bound metric cardinality
            # (per-account URLs would explode it). Raw path is the 404 fallback.
            route_obj = request.scope.get("route")
            route_path = getattr(route_obj, "path", None) or request.url.path
            self.metrics.record_request(
                method=request.method,
                route=route_path,
                status_code=status_code,
                duration_s=duration_s,
            )
