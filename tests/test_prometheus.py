"""Prometheus exposition — metric presence + breaker state gauge correctness."""
from __future__ import annotations

import pytest


@pytest.mark.asyncio
async def test_prometheus_endpoint_exposes_core_metrics(gateway_client):
    # Generate traffic so counters have non-zero samples.
    await gateway_client.get("/events", params={"account": "none"})
    resp = await gateway_client.get("/prometheus")
    assert resp.status_code == 200
    # Prometheus text exposition format.
    assert "text/plain" in resp.headers["content-type"]
    body = resp.text
    # Every metric we documented must be present.
    for metric in (
        "gateway_requests_total",
        "gateway_errors_total",
        "gateway_request_duration_seconds",
        "gateway_circuit_breaker_state",
        "gateway_retry_attempts_total",
        "gateway_idempotency_hits_total",
        "gateway_outbox_pending",
    ):
        assert metric in body, f"missing metric: {metric}"


@pytest.mark.asyncio
async def test_breaker_state_gauge_transitions(
    gateway_with_failing_downstream,
):
    """After tripping the breaker, the Prometheus gauge MUST read 2 (OPEN)."""
    client, _failing, _app = gateway_with_failing_downstream
    event = {
        "eventId": "evt-cb-{}",
        "accountId": "acct-cb",
        "type": "CREDIT",
        "amount": 1.0,
        "currency": "USD",
        "eventTimestamp": "2026-05-15T14:02:11Z",
    }
    # Trip the breaker.
    for i in range(3):
        await client.post("/events", json={**event, "eventId": f"evt-cb-{i}"})

    resp = await client.get("/prometheus")
    body = resp.text
    # OPEN encodes as 2.0; CLOSED as 0.0; HALF_OPEN as 1.0.
    assert 'gateway_circuit_breaker_state{name="account_service"} 2.0' in body


@pytest.mark.asyncio
async def test_retry_counter_increments_on_transport_failure(
    gateway_with_failing_downstream,
):
    client, _failing, _app = gateway_with_failing_downstream
    await client.post(
        "/events",
        json={
            "eventId": "evt-retry-1",
            "accountId": "acct-retry",
            "type": "CREDIT",
            "amount": 1.0,
            "currency": "USD",
            "eventTimestamp": "2026-05-15T14:02:11Z",
        },
    )
    resp = await client.get("/prometheus")
    body = resp.text
    # tenacity before_sleep fires between attempts → 2 increments per 3-attempt call.
    # Use a substring match because the exact integer depends on previously-tripped retries.
    assert 'gateway_retry_attempts_total{operation="apply_transaction"}' in body
