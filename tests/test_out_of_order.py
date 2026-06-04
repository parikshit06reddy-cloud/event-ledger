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
    # Apply LATER (DEBIT 30) before EARLIER (CREDIT 100); net should still be 70.
    await gateway_client.post("/events", json=LATER)
    await gateway_client.post("/events", json=EARLIER)

    bal = await account_client.get("/accounts/acct-ooo/balance")
    assert bal.status_code == 200
    assert bal.json()["balance"] == "70.0"


@pytest.mark.asyncio
async def test_ordering_is_chronological_across_mixed_timezone_offsets(
    gateway_client, account_client,
):
    """Upstreams that aren't synchronized may send mixed UTC offsets for the
    same instant scale. Ordering must reflect the real instant, not the raw
    string; lexical ordering of the raw value would put these out of order.
    """
    acct = "acct-tz"
    # Real chronological order is A (05:00Z), B (09:00Z), C (11:00Z), but the
    # raw strings sort lexically as B, A, C. Submit them shuffled, too.
    a = {"eventId": "evt-tz-A", "accountId": acct, "type": "CREDIT",
         "amount": "100.00", "currency": "USD",
         "eventTimestamp": "2026-05-15T10:00:00+05:00"}  # 05:00Z
    b = {"eventId": "evt-tz-B", "accountId": acct, "type": "CREDIT",
         "amount": "10.00", "currency": "USD",
         "eventTimestamp": "2026-05-15T09:00:00Z"}        # 09:00Z
    c = {"eventId": "evt-tz-C", "accountId": acct, "type": "DEBIT",
         "amount": "30.00", "currency": "USD",
         "eventTimestamp": "2026-05-15T11:00:00+00:00"}   # 11:00Z

    for event in (c, a, b):
        resp = await gateway_client.post("/events", json=event)
        assert resp.status_code == 201
        # Raw client timestamp is echoed back verbatim, not normalized.
        assert resp.json()["eventTimestamp"] == event["eventTimestamp"]

    listed = await gateway_client.get("/events", params={"account": acct})
    assert listed.status_code == 200
    assert [e["eventId"] for e in listed.json()] == ["evt-tz-A", "evt-tz-B", "evt-tz-C"]

    # Account-service transaction listing must agree on chronological order.
    acct_detail = await account_client.get(f"/accounts/{acct}")
    assert acct_detail.status_code == 200
    body = acct_detail.json()
    assert [t["eventId"] for t in body["recentTransactions"]] == [
        "evt-tz-A", "evt-tz-B", "evt-tz-C",
    ]
    # Balance is order-independent: 100 + 10 - 30 = 80.
    assert body["balance"] == "80.00"
