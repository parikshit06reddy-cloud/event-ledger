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
