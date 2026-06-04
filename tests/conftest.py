"""Pytest fixtures wiring the two services together in-process.

We boot both apps under `LifespanManager` against fresh temp-file SQLite DBs,
and link them by giving the gateway's AccountClient an httpx.AsyncClient whose
transport is an ASGITransport mounted on the account_service app. This means:
  - real HTTP semantics (headers, status codes) are exercised end-to-end,
  - no port binding, no docker required for `pytest tests/`,
  - tests can swap that transport for a failing one to simulate outages.
"""
from __future__ import annotations

import sys
from collections.abc import AsyncIterator
from pathlib import Path

import httpx
import pytest_asyncio
from asgi_lifespan import LifespanManager

# Make the project importable regardless of pytest's rootdir resolution.
ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from account_service.main import Settings as AccountSettings  # noqa: E402
from account_service.main import create_app as create_account_app  # noqa: E402
from gateway.account_client import AccountClient, CircuitBreaker  # noqa: E402
from gateway.main import Settings as GatewaySettings  # noqa: E402
from gateway.main import create_app as create_gateway_app  # noqa: E402

GATEWAY_BASE = "http://gateway.test"
ACCOUNT_BASE = "http://account.test"


# Reasonable defaults shared by most fixtures — overridden where tests need
# tighter thresholds (e.g. rate-limit test sets rate_limit_per_minute very low).
def _gateway_settings(tmp_path, **overrides) -> GatewaySettings:
    base = dict(
        database_path=str(tmp_path / "gateway.db"),
        account_service_url=ACCOUNT_BASE,
        # Tight breaker thresholds keep resiliency tests fast (no 30s sleeps).
        circuit_breaker_failure_threshold=3,
        circuit_breaker_recovery_seconds=1.0,
        http_timeout_seconds=2.0,
        # High enough that normal tests don't trip; a dedicated test overrides this.
        rate_limit_per_minute=1000,
        # Outbox OFF by default → POST returns 503 on downstream failure (matches spec).
        outbox_fallback_enabled=False,
    )
    base.update(overrides)
    return GatewaySettings(**base)


def _reset_breaker(breaker: CircuitBreaker) -> None:
    """Fixture isolation — uses the public `reset()` method."""
    breaker.reset()


class RecordingTransport(httpx.AsyncBaseTransport):
    """Wraps an inner ASGITransport and records every outbound request.

    Used by test_tracing.py to assert that X-Trace-ID propagates downstream.
    """

    def __init__(self, inner: httpx.AsyncBaseTransport) -> None:
        self._inner = inner
        self.requests: list[httpx.Request] = []

    async def handle_async_request(self, request: httpx.Request) -> httpx.Response:
        self.requests.append(request)
        return await self._inner.handle_async_request(request)

    async def aclose(self) -> None:
        await self._inner.aclose()


class FailingTransport(httpx.AsyncBaseTransport):
    """Always raises httpx.ConnectError — simulates Account Service being down."""

    def __init__(self) -> None:
        self.calls = 0

    async def handle_async_request(self, request: httpx.Request) -> httpx.Response:
        self.calls += 1
        raise httpx.ConnectError("simulated connection failure")


class SlowTransport(httpx.AsyncBaseTransport):
    """Simulates a downstream that opens the connection but never responds.

    Custom transports don't get free timeout enforcement from httpx, so we
    explicitly raise `ReadTimeout` after a delay — the exact behavior httpx
    would surface against a real hung server.
    """

    def __init__(self, delay_seconds: float = 0.6) -> None:
        self.delay_seconds = delay_seconds
        self.calls = 0

    async def handle_async_request(self, request: httpx.Request) -> httpx.Response:
        import asyncio

        self.calls += 1
        await asyncio.sleep(self.delay_seconds)
        raise httpx.ReadTimeout("simulated read timeout", request=request)


class FixedStatusTransport(httpx.AsyncBaseTransport):
    """Returns the same HTTP response every call. Used to test 4xx-no-retry."""

    def __init__(self, status_code: int, body: bytes = b'{"detail":"forbidden"}') -> None:
        self.status_code = status_code
        self.body = body
        self.calls = 0

    async def handle_async_request(self, request: httpx.Request) -> httpx.Response:
        self.calls += 1
        return httpx.Response(self.status_code, content=self.body, request=request)


# ── Account-service-only fixtures ───────────────────────────────────────────
@pytest_asyncio.fixture
async def account_app(tmp_path):
    settings = AccountSettings(
        database_path=str(tmp_path / "account.db"),
        service_name="account-service",
    )
    app = create_account_app(settings)
    async with LifespanManager(app):
        yield app


@pytest_asyncio.fixture
async def account_client(account_app) -> AsyncIterator[httpx.AsyncClient]:
    transport = httpx.ASGITransport(app=account_app)
    async with httpx.AsyncClient(transport=transport, base_url=ACCOUNT_BASE) as client:
        yield client


# ── Gateway fixtures (link to account_app via ASGITransport) ────────────────
@pytest_asyncio.fixture
async def gateway_app(tmp_path, account_app):
    app = create_gateway_app(_gateway_settings(tmp_path))
    async with LifespanManager(app):
        ac: AccountClient = app.state.account_client
        await ac.shutdown()
        transport = httpx.ASGITransport(app=account_app)
        ac.set_client(httpx.AsyncClient(transport=transport, base_url=ACCOUNT_BASE))
        _reset_breaker(ac.breaker)
        yield app


@pytest_asyncio.fixture
async def gateway_client(gateway_app) -> AsyncIterator[httpx.AsyncClient]:
    transport = httpx.ASGITransport(app=gateway_app)
    async with httpx.AsyncClient(transport=transport, base_url=GATEWAY_BASE) as client:
        yield client


@pytest_asyncio.fixture
async def gateway_with_recording(tmp_path, account_app):
    """Gateway whose downstream transport records every outbound request."""
    app = create_gateway_app(_gateway_settings(tmp_path))
    async with LifespanManager(app):
        ac: AccountClient = app.state.account_client
        await ac.shutdown()
        recording = RecordingTransport(httpx.ASGITransport(app=account_app))
        ac.set_client(httpx.AsyncClient(transport=recording, base_url=ACCOUNT_BASE))
        _reset_breaker(ac.breaker)

        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url=GATEWAY_BASE) as client:
            yield client, recording


@pytest_asyncio.fixture
async def gateway_with_failing_downstream(tmp_path):
    """Gateway whose downstream raises ConnectError on every call."""
    app = create_gateway_app(
        _gateway_settings(tmp_path, http_timeout_seconds=1.0)
    )
    async with LifespanManager(app):
        ac: AccountClient = app.state.account_client
        await ac.shutdown()
        failing = FailingTransport()
        ac.set_client(httpx.AsyncClient(transport=failing, base_url=ACCOUNT_BASE))
        _reset_breaker(ac.breaker)

        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url=GATEWAY_BASE) as client:
            yield client, failing, app


@pytest_asyncio.fixture
async def gateway_with_slow_downstream(tmp_path):
    """Gateway whose downstream hangs — exercises the per-attempt httpx timeout."""
    app = create_gateway_app(
        _gateway_settings(tmp_path, http_timeout_seconds=0.5)
    )
    async with LifespanManager(app):
        ac: AccountClient = app.state.account_client
        await ac.shutdown()
        slow = SlowTransport()
        # Note: we still set client.timeout — but the per-call timeout in
        # account_client.py is what actually fires.
        ac.set_client(httpx.AsyncClient(transport=slow, base_url=ACCOUNT_BASE, timeout=0.5))
        _reset_breaker(ac.breaker)

        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url=GATEWAY_BASE) as client:
            yield client, slow, app


@pytest_asyncio.fixture
async def gateway_with_4xx_downstream(tmp_path):
    """Gateway whose downstream always returns 422 — tests the no-retry guarantee."""
    app = create_gateway_app(_gateway_settings(tmp_path))
    async with LifespanManager(app):
        ac: AccountClient = app.state.account_client
        await ac.shutdown()
        fixed = FixedStatusTransport(status_code=422)
        ac.set_client(httpx.AsyncClient(transport=fixed, base_url=ACCOUNT_BASE))
        _reset_breaker(ac.breaker)

        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url=GATEWAY_BASE) as client:
            yield client, fixed, app


@pytest_asyncio.fixture
async def gateway_with_outbox(tmp_path, account_app):
    """Outbox-enabled gateway linked to a working account_app.

    Tests can flip the downstream client to FailingTransport mid-test to verify
    queue-and-replay behavior end-to-end.
    """
    app = create_gateway_app(
        _gateway_settings(
            tmp_path,
            outbox_fallback_enabled=True,
            outbox_poll_interval_seconds=0.2,
        )
    )
    async with LifespanManager(app):
        ac: AccountClient = app.state.account_client
        await ac.shutdown()
        # Start with a working transport so we can validate happy path too.
        working = httpx.AsyncClient(
            transport=httpx.ASGITransport(app=account_app), base_url=ACCOUNT_BASE
        )
        ac.set_client(working)
        _reset_breaker(ac.breaker)

        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url=GATEWAY_BASE) as client:
            yield client, account_app, app


@pytest_asyncio.fixture
async def rate_limited_gateway(tmp_path, account_app):
    """Gateway with a *very* tight rate limit — used by test_rate_limit.py."""
    app = create_gateway_app(
        _gateway_settings(tmp_path, rate_limit_per_minute=2)
    )
    async with LifespanManager(app):
        ac: AccountClient = app.state.account_client
        await ac.shutdown()
        ac.set_client(
            httpx.AsyncClient(transport=httpx.ASGITransport(app=account_app), base_url=ACCOUNT_BASE)
        )
        _reset_breaker(ac.breaker)

        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url=GATEWAY_BASE) as client:
            yield client, app


class _LogListSink:
    """structlog processor that appends every event dict into a list.

    Inserted just before `JSONRenderer` in the processor chain so captured
    entries include everything the chain has added so far (trace_id from
    contextvars, service_name, log_level, timestamp, otel_trace_id, etc.).
    """

    def __init__(self) -> None:
        self.entries: list[dict] = []

    def __call__(self, _logger, _method_name, event_dict):
        # Copy the dict so downstream mutations don't change what we captured.
        self.entries.append(dict(event_dict))
        return event_dict


@pytest_asyncio.fixture
async def captured_log_entries(gateway_app):
    """Capture structlog entries WITH the full processor chain applied.

    Depends on `gateway_app` so it runs AFTER `configure_logging` (gateway_app
    is the last fixture to call it). Restores the original processor list on
    teardown so subsequent tests are unaffected.
    """
    import structlog

    sink = _LogListSink()
    cfg = structlog.get_config()
    original_processors = list(cfg["processors"])
    new_processors = [*original_processors[:-1], sink, original_processors[-1]]
    structlog.configure(processors=new_processors)
    try:
        yield sink.entries
    finally:
        structlog.configure(processors=original_processors)


def pytest_configure(config) -> None:
    # Registering markers here avoids needing a pytest.ini for a clean run.
    config.addinivalue_line(
        "markers",
        "integration: end-to-end gateway+account_service flow tests",
    )
    config.addinivalue_line(
        "markers", "contract: schema/contract tests between gateway and account service",
    )
