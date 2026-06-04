"""Duplicate eventId → 200 + original body, no DB row added, no balance change."""
from __future__ import annotations

import asyncio

import pytest

EVENT = {
    "eventId": "evt-dup-1",
    "accountId": "acct-dup",
    "type": "CREDIT",
    "amount": 50.0,
    "currency": "USD",
    "eventTimestamp": "2026-05-15T14:02:11Z",
    "metadata": {"source": "test"},
}


@pytest.mark.asyncio
async def test_duplicate_event_returns_200(gateway_client, gateway_app, account_client):
    first = await gateway_client.post("/events", json=EVENT)
    assert first.status_code == 201

    second = await gateway_client.post("/events", json=EVENT)
    # Spec is explicit: not 201, not 409 — exactly 200 with the original body.
    assert second.status_code == 200
    assert second.json()["eventId"] == "evt-dup-1"

    # Gateway DB must hold exactly one row for this eventId.
    count = await gateway_app.state.db.count_events()
    assert count == 1

    # And the balance on the downstream account service must be unchanged by the dup.
    bal = await account_client.get(f"/accounts/{EVENT['accountId']}/balance")
    assert bal.status_code == 200
    # Decimal-as-string on the wire.
    assert bal.json()["balance"] == "50.0"


@pytest.mark.asyncio
async def test_duplicate_returns_original_body(gateway_client):
    first = await gateway_client.post("/events", json=EVENT)
    assert first.status_code == 201
    original = first.json()

    second = await gateway_client.post("/events", json=EVENT)
    assert second.status_code == 200
    # Full-body equality: every field of the duplicate response must match
    # the originally-stored event verbatim. Any drift (e.g. metadata
    # serialization differences, additional fields) fails this test.
    assert second.json() == original


@pytest.mark.asyncio
async def test_duplicate_increments_idempotency_metric(gateway_client, gateway_app):
    # First call should NOT be counted as a duplicate.
    await gateway_client.post("/events", json={**EVENT, "eventId": "evt-metric-1"})
    # Second call IS a duplicate.
    await gateway_client.post("/events", json={**EVENT, "eventId": "evt-metric-1"})
    # Inspect the Prometheus exposition output — the counter should be at 1.
    resp = await gateway_client.get("/prometheus")
    assert resp.status_code == 200
    assert b"gateway_idempotency_hits_total" in resp.content
    # The counter increments by 1 per dup; we made 1 dup.
    assert b"gateway_idempotency_hits_total 1.0" in resp.content


@pytest.mark.asyncio
async def test_concurrent_duplicate_submissions_safe(gateway_client, gateway_app):
    """Two concurrent identical POSTs MUST result in exactly one DB row and
    consistent responses across both calls. This exercises the IntegrityError
    fallback path at the storage layer (not just the precheck)."""
    event = {**EVENT, "eventId": "evt-concurrent-1", "accountId": "acct-concurrent"}
    r1, r2 = await asyncio.gather(
        gateway_client.post("/events", json=event),
        gateway_client.post("/events", json=event),
    )
    # Either (201 + 200) or (200 + 201) in arbitrary order — both must succeed.
    statuses = sorted([r1.status_code, r2.status_code])
    assert statuses == [200, 201], f"got {statuses}"
    # Both responses carry the same canonical eventId.
    assert r1.json()["eventId"] == r2.json()["eventId"] == "evt-concurrent-1"
    # And the DB has exactly one row.
    count = await gateway_app.state.db.count_events()
    # count_events counts ALL events in the DB across this test's connection;
    # the only one inserted here is evt-concurrent-1.
    assert count == 1
