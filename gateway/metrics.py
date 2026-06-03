"""Metrics for the Event Gateway — exposed in TWO formats.

  * `GET /metrics`     → JSON snapshot (backwards-compatible with the original
                        spec, easy to assert against in tests).
  * `GET /prometheus`  → Prometheus exposition format, ready to scrape from
                        prometheus.yml. The same in-memory counters back both.

Beyond plain request/error counts, the gateway exports operationally-useful
gauges and counters:

  * gateway_circuit_breaker_state{name}  — 0=CLOSED, 1=HALF_OPEN, 2=OPEN
  * gateway_retry_attempts_total{op}     — increments inside tenacity before_sleep
  * gateway_idempotency_hits_total       — duplicate eventId precheck hits
  * gateway_outbox_pending               — count of pending outbox rows
  * gateway_request_duration_seconds     — per-route latency histogram
"""
from __future__ import annotations

import time
from collections import defaultdict
from typing import Any, Callable, Optional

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


class Metrics:
    """Single in-memory metrics container; backs both JSON and Prometheus exposers."""

    def __init__(self) -> None:
        # Each app instance gets a fresh registry so tests don't accumulate state
        # across fixture reruns.
        self.registry = CollectorRegistry()

        # Per-endpoint counters — keep dual representation (dict for JSON, prom
        # Counter for /prometheus). They stay in lock-step via record_*.
        self.request_count: dict[str, int] = defaultdict(int)
        self.error_count: dict[str, int] = defaultdict(int)

        self._prom_requests = Counter(
            "gateway_requests_total",
            "Total HTTP requests received, labeled by method+route+status_class.",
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
            "Per-route request latency.",
            ["method", "route"],
            buckets=(0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0),
            registry=self.registry,
        )

        # Breaker / retry / outbox / idempotency — operationally interesting.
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

    # ── recording helpers ───────────────────────────────────────────────────
    def record_request(self, method: str, route: str, status_code: int, duration_s: float) -> None:
        key = f"{method} {route}"
        self.request_count[key] += 1
        status_class = f"{status_code // 100}xx"
        self._prom_requests.labels(method=method, route=route, status_class=status_class).inc()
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

    # ── exposers ────────────────────────────────────────────────────────────
    def snapshot(self) -> dict[str, Any]:
        return {
            "request_count": dict(self.request_count),
            "error_count": dict(self.error_count),
        }

    def prometheus_payload(self) -> tuple[bytes, str]:
        return generate_latest(self.registry), CONTENT_TYPE_LATEST


class MetricsMiddleware(BaseHTTPMiddleware):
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
            # Treat unhandled exceptions as 5xx for counting.
            status_code = 500
            raise
        finally:
            duration_s = time.monotonic() - start
            # Prefer the matched route template so per-event-id URLs don't blow up
            # metric cardinality. Fall back to the raw path before routing for 404s.
            route_obj = request.scope.get("route")
            route_path = getattr(route_obj, "path", None) or request.url.path
            self.metrics.record_request(
                method=request.method,
                route=route_path,
                status_code=status_code,
                duration_s=duration_s,
            )
