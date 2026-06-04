"""Trace propagation: legacy X-Trace-ID + W3C traceparent (OpenTelemetry).

The gateway honors BOTH propagation strategies simultaneously:
  * X-Trace-ID — original spec contract, simple opaque correlation ID.
  * W3C `traceparent` — standardized 128-bit trace_id + 64-bit span_id, what
    every OTel-instrumented service speaks. Auto-injected by the httpx
    OTel instrumentation on every outbound call.
"""
from __future__ import annotations

import re

import pytest

UUID4_RE = re.compile(
    r"^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$"
)
TRACEPARENT_RE = re.compile(r"^00-[0-9a-f]{32}-[0-9a-f]{16}-[0-9a-f]{2}$")


EVENT = {
    "eventId": "evt-trace-1",
    "accountId": "acct-trace",
    "type": "CREDIT",
    "amount": 1.0,
    "currency": "USD",
    "eventTimestamp": "2026-05-15T14:02:11Z",
}


@pytest.mark.asyncio
async def test_client_supplied_x_trace_id_propagates(gateway_with_recording):
    gateway_client, recording = gateway_with_recording
    headers = {"X-Trace-ID": "trace-from-client-abc"}
    resp = await gateway_client.post("/events", json=EVENT, headers=headers)
    assert resp.status_code == 201
    # Gateway echoes the same trace_id back to the client.
    assert resp.headers["X-Trace-ID"] == "trace-from-client-abc"
    # And the exact same id is forwarded on the downstream call.
    assert len(recording.requests) == 1
    downstream = recording.requests[0]
    assert downstream.headers["X-Trace-ID"] == "trace-from-client-abc"


@pytest.mark.asyncio
async def test_trace_id_generated_if_missing(gateway_with_recording):
    gateway_client, recording = gateway_with_recording
    event = {**EVENT, "eventId": "evt-trace-2"}
    resp = await gateway_client.post("/events", json=event)
    assert resp.status_code == 201
    generated = resp.headers["X-Trace-ID"]
    assert UUID4_RE.match(generated), f"not a uuid4: {generated}"
    assert recording.requests[0].headers["X-Trace-ID"] == generated


@pytest.mark.asyncio
async def test_w3c_traceparent_header_propagates(gateway_with_recording):
    """OpenTelemetry's httpx instrumentation auto-injects `traceparent`
    on every outbound call. If this assertion ever fails, the trace context
    has become 'lost' between the gateway and account-service."""
    gateway_client, recording = gateway_with_recording
    event = {**EVENT, "eventId": "evt-trace-w3c"}
    resp = await gateway_client.post("/events", json=event)
    assert resp.status_code == 201
    downstream = recording.requests[0]
    # Header may be lowercased by httpx — case-insensitive lookup.
    tp = downstream.headers.get("traceparent") or downstream.headers.get("Traceparent")
    assert tp is not None, "OpenTelemetry did not inject traceparent header"
    assert TRACEPARENT_RE.match(tp), f"malformed traceparent: {tp}"


@pytest.mark.asyncio
async def test_account_service_log_carries_propagated_trace_id(
    gateway_client, captured_log_entries,
):
    """End-to-end trace continuity. The Account Service's structured log
    output MUST carry the same trace_id the client originally passed to the
    gateway — proves header propagation reaches structured logging, not just
    that an outbound HTTP header was set.
    """
    trace_id = "trace-end-to-end-verify-abc"
    resp = await gateway_client.post(
        "/events",
        json={**EVENT, "eventId": "evt-trace-log-continuity"},
        headers={"X-Trace-ID": trace_id},
    )
    assert resp.status_code == 201

    # The Account Service emits a unique log event for each applied transaction.
    tx_logs = [
        e for e in captured_log_entries
        if e.get("event") == "transaction_applied"
    ]
    assert tx_logs, "no transaction_applied log emitted by account-service"
    log = tx_logs[0]
    assert log.get("trace_id") == trace_id, (
        f"account-service log did not carry the gateway trace_id; got {log!r}"
    )
    assert log.get("service_name") == "account-service", (
        f"account-service log not tagged with correct service_name; got {log!r}"
    )

    # And the gateway's own confirmation log (emitted AFTER the nested account
    # service call) must still carry the original trace_id and the gateway's
    # service_name — proves token-based contextvar reset works on nested ASGI.
    gw_logs = [
        e for e in captured_log_entries
        if e.get("event") == "event_recorded"
    ]
    assert gw_logs, "no event_recorded log emitted by gateway"
    gw = gw_logs[0]
    assert gw.get("trace_id") == trace_id, (
        f"gateway post-call log lost trace_id (nested middleware bug); got {gw!r}"
    )
    assert gw.get("service_name") == "event-gateway", (
        f"gateway post-call log mis-tagged; got {gw!r}"
    )
