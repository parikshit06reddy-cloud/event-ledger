"""HTTP client for the Account Service with Timeout + Retry + Circuit Breaker.

Layering (outermost → innermost):
    CircuitBreaker.call(...)
        └── tenacity AsyncRetrying(stop=3, wait_exponential_jitter, retry_on=Connect/Timeout)
                └── httpx.AsyncClient.post(..., timeout=3s)

Rationale for the order: the breaker must short-circuit *before* tenacity runs,
otherwise a downed dependency would still consume retry budget on every request
and slow the gateway to a crawl. Inversely, the timeout must be *inside* the
retry loop — each attempt gets its own budget, not the whole pipeline.
"""
from __future__ import annotations

import asyncio
import time
from enum import Enum
from typing import Any, Awaitable, Callable, Optional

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


class CircuitState(str, Enum):
    CLOSED = "CLOSED"
    OPEN = "OPEN"
    HALF_OPEN = "HALF_OPEN"


# Numeric mapping for the Prometheus gauge — kept as an enum-adjacent constant so the
# `/metrics` consumer can decode states without depending on Python repr.
CIRCUIT_STATE_VALUES: dict[CircuitState, int] = {
    CircuitState.CLOSED: 0,
    CircuitState.HALF_OPEN: 1,
    CircuitState.OPEN: 2,
}


class CircuitOpenError(Exception):
    """Raised when the breaker rejects a call without invoking the dependency."""


class AccountServiceError(Exception):
    """Non-retryable error from the Account Service (e.g., 4xx/5xx response)."""

    def __init__(self, status_code: int, message: str) -> None:
        super().__init__(message)
        self.status_code = status_code


# These exceptions are *retryable* — only true transport failures, never HTTP-level errors.
_RETRYABLE = (httpx.TimeoutException, httpx.ConnectError)


# Optional hook for the breaker to publish state transitions to /metrics.
StateListener = Callable[[CircuitState], None]


class CircuitBreaker:
    """Minimal in-memory breaker. asyncio.Lock guards every state transition."""

    def __init__(
        self,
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

    def _notify(self, new_state: CircuitState) -> None:
        if self._on_state_change is not None:
            try:
                self._on_state_change(new_state)
            except Exception:  # noqa: BLE001 — listener must not break the breaker
                logger.warning("circuit_breaker_listener_failed", exc_info=True)

    async def call(self, fn: Callable[..., Awaitable[Any]], *args: Any, **kwargs: Any) -> Any:
        # Pre-flight gate: in OPEN, only let one probe through after the cool-down.
        async with self._lock:
            if self.state == CircuitState.OPEN:
                # Explicit raise instead of `assert`: `assert` evaporates under -O.
                if self._opened_at is None:
                    raise RuntimeError("CircuitBreaker invariant: OPEN but opened_at=None")
                if (time.monotonic() - self._opened_at) >= self.recovery_seconds:
                    self.state = CircuitState.HALF_OPEN
                    self._notify(CircuitState.HALF_OPEN)
                    logger.info("circuit_half_open", breaker=self.name)
                else:
                    raise CircuitOpenError("circuit breaker is OPEN")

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

    def _record_failure(self) -> None:
        if self.state == CircuitState.HALF_OPEN:
            # Probe failed → straight back to OPEN with a fresh cool-down window.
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
                "circuit_opened", breaker=self.name, failures=self.failure_count
            )

    def _record_success(self) -> None:
        if self.state == CircuitState.HALF_OPEN:
            self.state = CircuitState.CLOSED
            self.failure_count = 0
            self._opened_at = None
            self._notify(CircuitState.CLOSED)
            logger.info("circuit_closed", breaker=self.name)
        else:
            self.failure_count = 0


# Hook for /metrics retry-counter — set by main.py at app startup.
RetryListener = Callable[[str], None]


class AccountClient:
    """Async client for the Account Service.

    Holds a single httpx.AsyncClient for connection reuse; tests can replace it
    via `set_client()` with an ASGITransport-backed client or a failing transport.
    """

    def __init__(
        self,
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
        """Inject a pre-built client (used by tests to wire ASGITransport)."""
        self._client = client

    async def apply_transaction(
        self, account_id: str, payload: dict[str, Any], trace_id: str
    ) -> dict[str, Any]:
        return await self.breaker.call(
            self._with_retries, "apply_transaction", self._do_apply, account_id, payload, trace_id
        )

    async def get_balance(self, account_id: str, trace_id: str) -> dict[str, Any]:
        return await self.breaker.call(
            self._with_retries, "get_balance", self._do_balance, account_id, trace_id
        )

    async def _with_retries(
        self, operation: str, fn: Callable[..., Awaitable[Any]], *args: Any
    ) -> Any:
        # tenacity is the *inner* layer: it retries only transport failures and
        # leaves HTTP-level errors (AccountServiceError) to bubble up immediately.
        def _before_sleep(state: RetryCallState) -> None:
            # before_sleep fires between attempts, *not* after the last failure —
            # so this is exactly the retry-attempt counter we want.
            if self._on_retry is not None:
                self._on_retry(operation)
            exc = state.outcome.exception() if state.outcome else None
            logger.warning(
                "retry_attempt",
                operation=operation,
                attempt=state.attempt_number,
                next_sleep_seconds=round(state.next_action.sleep, 3)
                if state.next_action
                else None,
                error=str(exc) if exc else None,
                error_type=type(exc).__name__ if exc else None,
            )

        async for attempt in AsyncRetrying(
            stop=stop_after_attempt(3),
            wait=wait_exponential_jitter(initial=0.5, max=10),
            retry=retry_if_exception_type(_RETRYABLE),
            before_sleep=_before_sleep,
            reraise=True,
        ):
            with attempt:
                return await fn(*args)

    def _outbound_headers(self, trace_id: str) -> dict[str, str]:
        """Build the headers for an outbound call.

        Always carries `X-Trace-ID` (legacy spec contract). When an OpenTelemetry
        span is active, `opentelemetry.propagate.inject` adds W3C `traceparent`
        and (if configured) `tracestate` headers — this is what lets distributed
        tracing work end-to-end through Starlette's BaseHTTPMiddleware, which
        otherwise loses contextvars to a sub-task.
        """
        headers: dict[str, str] = {"X-Trace-ID": trace_id}
        inject(headers)
        return headers

    async def _do_apply(
        self, account_id: str, payload: dict[str, Any], trace_id: str
    ) -> dict[str, Any]:
        client = self._require_client()
        resp = await client.post(
            f"/accounts/{account_id}/transactions",
            json=payload,
            headers=self._outbound_headers(trace_id),
            timeout=self.timeout,
        )
        if resp.status_code >= 400:
            # 4xx/5xx is a real HTTP response, not a transport failure — don't retry.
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
