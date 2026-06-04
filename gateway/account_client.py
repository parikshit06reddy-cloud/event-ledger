"""HTTP client for the Account Service with Timeout + Retry + Circuit Breaker.

Layering (outermost → innermost):

    CircuitBreaker.call
        └── tenacity AsyncRetrying (3 attempts, exponential jitter,
                                    retry only on TimeoutException / ConnectError)
                └── httpx.AsyncClient.request (per-attempt timeout)

Rationale for the order:
  * The breaker must short-circuit BEFORE tenacity runs, otherwise a downed
    dependency still consumes retry budget on every request.
  * The timeout must be INSIDE the retry loop, so each attempt gets its own
    budget (not the whole pipeline).
  * `retry_if_exception_type` is strictly `(TimeoutException, ConnectError)`
    — 4xx responses bubble up immediately as `AccountServiceError`, never
    consuming retry budget. This is the canonical anti-amplification rule.
"""
from __future__ import annotations

import asyncio
import time
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from enum import StrEnum
from typing import Any, Optional

import httpx
import structlog
from opentelemetry.propagate import inject
from tenacity import (
    AsyncRetrying,
    RetryCallState,
    retry_if_exception_type,
    stop_after_attempt,
    wait_exponential_jitter,
)

logger = structlog.get_logger()


class CircuitState(StrEnum):
    CLOSED = "CLOSED"
    OPEN = "OPEN"
    HALF_OPEN = "HALF_OPEN"


# Numeric mapping for the Prometheus gauge.
CIRCUIT_STATE_VALUES: dict[CircuitState, int] = {
    CircuitState.CLOSED: 0,
    CircuitState.HALF_OPEN: 1,
    CircuitState.OPEN: 2,
}


class CircuitOpenError(Exception):
    """Raised when the breaker rejects a call without invoking the dependency."""


class AccountServiceError(Exception):
    """Non-retryable error from the Account Service (4xx / 5xx HTTP response)."""

    def __init__(self, status_code: int, message: str) -> None:
        super().__init__(message)
        self.status_code = status_code


# tenacity-retryable exceptions: ONLY true transport failures, never HTTP errors.
_RETRYABLE_EXCEPTIONS = (httpx.TimeoutException, httpx.ConnectError)


StateListener = Callable[[CircuitState], None]
RetryListener = Callable[[str], None]


class CircuitBreaker:
    """In-memory circuit breaker. asyncio.Lock guards every state transition."""

    def __init__(
        self,
        *,
        name: str = "account_service",
        failure_threshold: int = 3,
        recovery_seconds: float = 30.0,
        on_state_change: Optional[StateListener] = None,
    ) -> None:
        self.name = name
        self.failure_threshold = failure_threshold
        self.recovery_seconds = recovery_seconds
        self.state: CircuitState = CircuitState.CLOSED
        self.failure_count: int = 0
        self._opened_at: Optional[float] = None
        self._lock = asyncio.Lock()
        self._on_state_change = on_state_change

    @property
    def opened_at(self) -> Optional[float]:
        return self._opened_at

    def reset(self) -> None:
        """Reset state to CLOSED. Used by tests and operational tooling."""
        self.state = CircuitState.CLOSED
        self.failure_count = 0
        self._opened_at = None

    async def call(self, fn: Callable[..., Awaitable[Any]], *args: Any, **kwargs: Any) -> Any:
        async with self._lock:
            if self.state == CircuitState.OPEN:
                # `assert` evaporates under -O; raise explicitly so the invariant
                # is enforced in every runtime configuration.
                if self._opened_at is None:
                    raise RuntimeError(
                        "CircuitBreaker invariant violated: state=OPEN but opened_at is None",
                    )
                if (time.monotonic() - self._opened_at) >= self.recovery_seconds:
                    self.state = CircuitState.HALF_OPEN
                    self._notify(CircuitState.HALF_OPEN)
                    logger.info("circuit_half_open", breaker=self.name)
                else:
                    raise CircuitOpenError(f"circuit breaker '{self.name}' is OPEN")

        try:
            result = await fn(*args, **kwargs)
        except Exception:
            async with self._lock:
                self._record_failure()
            raise
        else:
            async with self._lock:
                self._record_success()
            return result

    def _notify(self, new_state: CircuitState) -> None:
        if self._on_state_change is None:
            return
        try:
            self._on_state_change(new_state)
        except Exception:
            # Listener errors must never break the breaker itself.
            logger.warning("circuit_breaker_listener_failed", exc_info=True)

    def _record_failure(self) -> None:
        if self.state == CircuitState.HALF_OPEN:
            self.state = CircuitState.OPEN
            self._opened_at = time.monotonic()
            self._notify(CircuitState.OPEN)
            logger.warning("circuit_reopened", breaker=self.name)
            return
        self.failure_count += 1
        if self.failure_count >= self.failure_threshold:
            self.state = CircuitState.OPEN
            self._opened_at = time.monotonic()
            self._notify(CircuitState.OPEN)
            logger.warning(
                "circuit_opened", breaker=self.name, failures=self.failure_count,
            )

    def _record_success(self) -> None:
        if self.state == CircuitState.HALF_OPEN:
            self.state = CircuitState.CLOSED
            self.failure_count = 0
            self._opened_at = None
            self._notify(CircuitState.CLOSED)
            logger.info("circuit_closed", breaker=self.name)
        elif self.failure_count != 0:
            self.failure_count = 0


@dataclass(frozen=True)
class _Operation:
    """A named async operation passed through the resilience stack.

    Bundling the operation name with the callable lets the retry/observability
    layers tag metrics and structured logs correctly without threading the name
    through every level as a positional argument.
    """
    name: str
    run: Callable[[], Awaitable[Any]]


class AccountClient:
    """Async client for the Account Service.

    Owns a single `httpx.AsyncClient` for connection reuse. Tests can swap the
    underlying client (e.g. ASGITransport or a failing transport) via
    `set_client()`.
    """

    def __init__(
        self,
        *,
        base_url: str,
        timeout: float,
        breaker: CircuitBreaker,
        on_retry: Optional[RetryListener] = None,
    ) -> None:
        self.base_url = base_url.rstrip("/")
        self.timeout = timeout
        self.breaker = breaker
        self._client: Optional[httpx.AsyncClient] = None
        self._on_retry = on_retry

    async def startup(self) -> None:
        if self._client is None:
            self._client = httpx.AsyncClient(base_url=self.base_url, timeout=self.timeout)

    async def shutdown(self) -> None:
        if self._client is not None:
            await self._client.aclose()
            self._client = None

    def set_client(self, client: httpx.AsyncClient) -> None:
        """Inject a pre-built httpx client (used by tests to wire ASGITransport)."""
        self._client = client

    # ── Public operations ────────────────────────────────────────────────────
    async def apply_transaction(
        self, account_id: str, payload: dict[str, Any], trace_id: str,
    ) -> dict[str, Any]:
        op = _Operation(
            name="apply_transaction",
            run=lambda: self._do_apply(account_id, payload, trace_id),
        )
        return await self.breaker.call(self._run_with_retries, op)

    async def get_balance(self, account_id: str, trace_id: str) -> dict[str, Any]:
        op = _Operation(
            name="get_balance",
            run=lambda: self._do_balance(account_id, trace_id),
        )
        return await self.breaker.call(self._run_with_retries, op)

    # ── Internals ────────────────────────────────────────────────────────────
    async def _run_with_retries(self, op: _Operation) -> Any:
        async for attempt in AsyncRetrying(
            stop=stop_after_attempt(3),
            wait=wait_exponential_jitter(initial=0.5, max=10),
            retry=retry_if_exception_type(_RETRYABLE_EXCEPTIONS),
            before_sleep=lambda s: self._on_retry_attempt(op.name, s),
            reraise=True,
        ):
            with attempt:
                return await op.run()
        # Unreachable: AsyncRetrying with reraise=True either returns or raises.
        raise RuntimeError("AsyncRetrying exited without returning a value")

    def _on_retry_attempt(self, operation: str, state: RetryCallState) -> None:
        """tenacity `before_sleep` hook: emit a structured retry log line and
        bump the Prometheus retry counter for this operation."""
        if self._on_retry is not None:
            self._on_retry(operation)
        exc = state.outcome.exception() if state.outcome else None
        next_sleep = round(state.next_action.sleep, 3) if state.next_action else None
        logger.warning(
            "retry_attempt",
            operation=operation,
            attempt=state.attempt_number,
            next_sleep_seconds=next_sleep,
            error=str(exc) if exc else None,
            error_type=type(exc).__name__ if exc else None,
        )

    def _outbound_headers(self, trace_id: str) -> dict[str, str]:
        """Build headers for an outbound call.

        Always carries `X-Trace-ID` (legacy correlation contract). When an
        OpenTelemetry span is active, `opentelemetry.propagate.inject` adds W3C
        `traceparent` (and `tracestate` if configured) — explicit injection
        bypasses Starlette's BaseHTTPMiddleware which can drop context across
        sub-tasks.
        """
        headers: dict[str, str] = {"X-Trace-ID": trace_id}
        inject(headers)
        return headers

    async def _do_apply(
        self, account_id: str, payload: dict[str, Any], trace_id: str,
    ) -> dict[str, Any]:
        client = self._require_client()
        resp = await client.post(
            f"/accounts/{account_id}/transactions",
            json=payload,
            headers=self._outbound_headers(trace_id),
            timeout=self.timeout,
        )
        if resp.status_code >= 400:
            raise AccountServiceError(resp.status_code, resp.text)
        return resp.json()

    async def _do_balance(self, account_id: str, trace_id: str) -> dict[str, Any]:
        client = self._require_client()
        resp = await client.get(
            f"/accounts/{account_id}/balance",
            headers=self._outbound_headers(trace_id),
            timeout=self.timeout,
        )
        if resp.status_code >= 400:
            raise AccountServiceError(resp.status_code, resp.text)
        return resp.json()

    def _require_client(self) -> httpx.AsyncClient:
        if self._client is None:
            raise RuntimeError("AccountClient.startup() was not called")
        return self._client
