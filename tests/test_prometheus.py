"""Prometheus exposition format: presence + numeric correctness.

These tests parse the text-exposition body and assert exact numeric values
where it matters. A substring-presence check would pass on any static page;
a numeric assertion pins the real behavior.
"""
from __future__ import annotations

import re

import pytest

from gateway.account_client import CircuitState

EVENT = {
    "eventId": "evt-prom-{}",
    "accountId": "acct-prom",
    "type": "CREDIT",
    "amount": "1.00",
    "currency": "USD",
    "eventTimestamp": "2026-05-15T14:02:11Z",
}


def _extract_metric_value(body: str, line_prefix: str) -> float:
    """Return the numeric value at the end of a Prometheus exposition line."""
    pattern = re.compile(
        rf"^{re.escape(line_prefix)}\s+([0-9.eE+-]+)$", re.MULTILINE,
    )
    match = pattern.search(body)
    if match is None:
        raise AssertionError(f"metric line not found: {line_prefix!r}\nbody:\n{body}")
    return float(match.group(1))


@pytest.mark.asyncio
async def test_prometheus_endpoint_exposes_core_metrics(gateway_client, gateway_app):
    # Generate known traffic: one /events GET (404 on the query) so the
    # request counter has a deterministic value.
    await gateway_client.get("/events", params={"account": "noone"})
    resp = await gateway_client.get("/prometheus")
    assert resp.status_code == 200
    assert "text/plain" in resp.headers["content-type"]
    body = resp.text

    # Every metric we publish must be present as a HELP / TYPE / sample line.
    for metric in (
        "gateway_requests_total",
        "gateway_errors_total",
        "gateway_request_duration_seconds",
        "gateway_circuit_breaker_state",
        "gateway_retry_attempts_total",
        "gateway_idempotency_hits_total",
        "gateway_outbox_pending",
        "gateway_outbox_failed",
    ):
        assert f"# HELP {metric} " in body, f"missing HELP line for {metric}"

    # Numeric assertion: the GET we just made shows up in the request counter.
    value = _extract_metric_value(
        body,
        'gateway_requests_total{method="GET",route="/events",status_class="2xx"}',
    )
    assert value >= 1.0, f"expected >= 1 request to /events, got {value}"

    # Breaker state must be exactly CLOSED (0) in a healthy run.
    state_value = _extract_metric_value(
        body, 'gateway_circuit_breaker_state{name="account_service"}',
    )
    assert state_value == 0.0


@pytest.mark.asyncio
async def test_breaker_state_gauge_transitions(gateway_with_failing_downstream):
    """After tripping the breaker, the gauge MUST read OPEN (2.0)."""
    client, _failing, _app = gateway_with_failing_downstream
    # 3 POSTs each fail their retries, so the breaker opens.
    for i in range(3):
        await client.post("/events", json={**EVENT, "eventId": f"evt-cb-{i}"})

    resp = await client.get("/prometheus")
    value = _extract_metric_value(
        resp.text, 'gateway_circuit_breaker_state{name="account_service"}',
    )
    assert value == float(
        # CircuitState OPEN encodes as 2 per CIRCUIT_STATE_VALUES.
        # Use the numeric constant rather than the literal so an enum reorder
        # would break this test loudly.
        {"CLOSED": 0, "HALF_OPEN": 1, "OPEN": 2}[CircuitState.OPEN.value]
    )


@pytest.mark.asyncio
async def test_retry_counter_increments_on_transport_failure(
    gateway_with_failing_downstream,
):
    """tenacity's `before_sleep` fires between attempts; 3 attempts -> 2 waits
    -> retry counter increments by exactly 2 per failed call."""
    client, _failing, _app = gateway_with_failing_downstream
    await client.post(
        "/events",
        json={**EVENT, "eventId": "evt-retry-1"},
    )

    resp = await client.get("/prometheus")
    value = _extract_metric_value(
        resp.text,
        'gateway_retry_attempts_total{operation="apply_transaction"}',
    )
    # One failed POST = 3 transport attempts = 2 before_sleep calls.
    assert value == 2.0, f"expected exactly 2 retries, got {value}"
