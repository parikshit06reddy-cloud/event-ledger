"""Out-of-order tolerance: arrival order ≠ chronological order."""
from __future__ import annotations

import pytest


EARLIER = {
    "eventId": "evt-T1",
    "accountId": "acct-ooo",
    "type": "CREDIT",
    "amount": 100.0,
    "currency": "USD",
    "eventTimestamp": "2026-05-15T10:00:00Z",
}

LATER = {
    "eventId": "evt-T2",
    "accountId": "acct-ooo",
    "type": "DEBIT",
    "amount": 30.0,
    "currency": "USD",
    "eventTimestamp": "2026-05-15T14:00:00Z",
}


@pytest.mark.asyncio
async def test_list_is_ordered_by_event_timestamp(gateway_client):
    # Submit the LATER one first to simulate out-of-order arrival from upstream.
    r2 = await gateway_client.post("/events", json=LATER)
    r1 = await gateway_client.post("/events", json=EARLIER)
    assert r1.status_code == 201
    assert r2.status_code == 201

    resp = await gateway_client.get("/events", params={"account": "acct-ooo"})
    assert resp.status_code == 200
    ids = [e["eventId"] for e in resp.json()]
    # Despite reverse arrival order, the list must be chronological.
    assert ids == ["evt-T1", "evt-T2"]


@pytest.mark.asyncio
async def test_balance_correct_under_out_of_order(gateway_client, account_client):
    # Apply LATER (DEBIT 30) before EARLIER (CREDIT 100) — net should still be 70.
    await gateway_client.post("/events", json=LATER)
    await gateway_client.post("/events", json=EARLIER)

    bal = await account_client.get("/accounts/acct-ooo/balance")
    assert bal.status_code == 200
    assert bal.json()["balance"] == "70.0"
