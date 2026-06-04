"""Materialized balance vs full transaction-log reconciliation.

The Account Service maintains a materialized `accounts.balance` for O(1)
reads. `Database.recompute_balance(account_id)` rebuilds that value from the
underlying `transactions` log — the safety net against incremental-update
drift. This test asserts the two values agree after a non-trivial number of
out-of-order inserts.
"""
from __future__ import annotations

import random
from decimal import Decimal

import pytest


def _event(event_id: str, type_: str, amount: str, ts: str) -> dict:
    return {
        "eventId": event_id,
        "accountId": "acct-recon",
        "type": type_,
        "amount": amount,
        "currency": "USD",
        "eventTimestamp": ts,
    }


@pytest.mark.asyncio
async def test_materialized_balance_matches_recomputed_after_out_of_order_inserts(
    account_app, account_client,
):
    events = [
        _event("recon-1", "CREDIT", "100.00", "2026-05-15T09:00:00Z"),
        _event("recon-2", "DEBIT", "30.50", "2026-05-15T10:00:00Z"),
        _event("recon-3", "CREDIT", "50.25", "2026-05-15T11:00:00Z"),
        _event("recon-4", "DEBIT", "20.75", "2026-05-15T12:00:00Z"),
        _event("recon-5", "CREDIT", "10.00", "2026-05-15T13:00:00Z"),
        _event("recon-6", "DEBIT", "5.00", "2026-05-15T14:00:00Z"),
    ]
    # Submit in deterministic-but-shuffled order so we exercise the
    # out-of-order code path. seed=1 keeps the test reproducible.
    shuffled = events.copy()
    random.Random(1).shuffle(shuffled)
    for ev in shuffled:
        resp = await account_client.post(
            f"/accounts/{ev['accountId']}/transactions", json=ev,
        )
        assert resp.status_code == 201, resp.text

    db = account_app.state.db
    materialized = await db.compute_balance("acct-recon")
    recomputed = await db.recompute_balance("acct-recon")

    expected = Decimal("100.00") - Decimal("30.50") + Decimal("50.25") - Decimal("20.75") + Decimal("10.00") - Decimal("5.00")
    assert materialized == recomputed, (
        f"materialized {materialized} drifted from recomputed {recomputed}"
    )
    assert materialized == expected, (
        f"materialized {materialized} != expected {expected}"
    )


@pytest.mark.asyncio
async def test_recompute_repairs_a_drifted_materialized_row(account_app, account_client):
    """If the materialized balance ever drifts (whether from a bug or external
    write), `recompute_balance()` MUST repair it to the true sum-of-log value.
    Exercises the documented reconciliation path end-to-end.
    """
    for amount, ts in [
        ("40.00", "2026-05-15T09:00:00Z"),
        ("15.00", "2026-05-15T10:00:00Z"),
    ]:
        ev = _event(f"drift-{amount}", "CREDIT", amount, ts)
        ev["accountId"] = "acct-drift"
        await account_client.post(
            f"/accounts/{ev['accountId']}/transactions", json=ev,
        )

    db = account_app.state.db
    # Forcibly corrupt the materialized balance to simulate drift.
    import aiosqlite

    async with aiosqlite.connect(db.path) as conn:
        await conn.execute(
            "UPDATE accounts SET balance = '999.99' WHERE account_id = ?",
            ("acct-drift",),
        )
        await conn.commit()

    assert await db.compute_balance("acct-drift") == Decimal("999.99")

    repaired = await db.recompute_balance("acct-drift")
    assert repaired == Decimal("55.00")
    # And subsequent reads see the repaired value.
    assert await db.compute_balance("acct-drift") == Decimal("55.00")
