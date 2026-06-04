"""End-to-end: Gateway → Account Service over real HTTP semantics (ASGI).

Covers the canonical happy-path AND verifies that the gateway's proxied
balance endpoint returns the same number the account-service computes.
"""
from __future__ import annotations

from decimal import Decimal

import pytest


CREDIT = {
    "eventId": "evt-int-credit",
    "accountId": "acct-int",
    "type": "CREDIT",
    "amount": 100.0,
    "currency": "USD",
    "eventTimestamp": "2026-05-15T09:00:00Z",
}

DEBIT = {
    "eventId": "evt-int-debit",
    "accountId": "acct-int",
    "type": "DEBIT",
    "amount": 30.0,
    "currency": "USD",
    "eventTimestamp": "2026-05-15T14:00:00Z",
}


@pytest.mark.integration
@pytest.mark.asyncio
async def test_credit_then_debit_full_flow(gateway_client, account_client):
    # Step 1: submit CREDIT 100 to the gateway → propagates to account-service.
    r1 = await gateway_client.post("/events", json=CREDIT)
    assert r1.status_code == 201
    assert r1.json()["amount"] == "100.0"

    # Step 2: submit DEBIT 30 to the gateway.
    r2 = await gateway_client.post("/events", json=DEBIT)
    assert r2.status_code == 201
    assert r2.json()["amount"] == "30.0"

    # Step 3a: balance via account-service directly — Decimal subtraction is exact.
    bal_direct = await account_client.get("/accounts/acct-int/balance")
    assert bal_direct.status_code == 200
    assert bal_direct.json() == {"accountId": "acct-int", "balance": "70.0"}

    # Step 3b: balance via gateway proxy — same answer, with the resilience stack
    # in the path (timeout + retry + breaker).
    bal_proxy = await gateway_client.get("/accounts/acct-int/balance")
    assert bal_proxy.status_code == 200
    assert bal_proxy.json() == {"accountId": "acct-int", "balance": "70.0"}

    # Step 4: events list on the gateway is in chronological order.
    events = await gateway_client.get("/events", params={"account": "acct-int"})
    assert events.status_code == 200
    ids = [e["eventId"] for e in events.json()]
    assert ids == ["evt-int-credit", "evt-int-debit"]

    # Step 5: account details endpoint returns balance + recent transactions.
    acct = await account_client.get("/accounts/acct-int")
    assert acct.status_code == 200
    body = acct.json()
    assert body["balance"] == "70.0"
    assert len(body["recentTransactions"]) == 2


@pytest.mark.integration
@pytest.mark.asyncio
async def test_decimal_precision_survives_full_round_trip(gateway_client, account_client):
    """The canonical 'floats break money' counter-example: 0.10 × 3 = 0.30.

    With float arithmetic in any link of the chain, the balance would come back
    as 0.30000000000000004. With Decimal end-to-end, it stays exact.
    """
    base = {
        "accountId": "acct-precision",
        "type": "CREDIT",
        "amount": "0.10",  # string input to bypass JSON-float lossiness on the client
        "currency": "USD",
        "eventTimestamp": "2026-05-15T09:00:00Z",
    }
    for i in range(3):
        resp = await gateway_client.post(
            "/events",
            json={
                **base,
                "eventId": f"evt-precise-{i}",
                "eventTimestamp": f"2026-05-15T0{i+1}:00:00Z",
            },
        )
        assert resp.status_code == 201

    bal = await account_client.get("/accounts/acct-precision/balance")
    body = bal.json()
    # Exact equality on the wire as a string.
    assert body["balance"] == "0.30"
    # And as a Decimal — no float artifacts.
    assert Decimal(body["balance"]) == Decimal("0.30")
