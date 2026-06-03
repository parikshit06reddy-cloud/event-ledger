"""Async SQLite layer for the Account Service.

Three non-obvious properties:
  * `event_id` is the PRIMARY KEY so retries from the gateway can never
    double-apply a transaction (downstream idempotency).
  * `amount` is stored as TEXT and converted to `decimal.Decimal` on read —
    no float ever touches the ledger.
  * Balance is computed via Python-side `Decimal` summation, not SQL `SUM`,
    because SQLite's SUM coerces TEXT through real numbers and loses
    precision. This costs us O(n) memory per call but is exact.
"""
from __future__ import annotations

import json
from decimal import Decimal
from typing import Any, Optional

import aiosqlite


_SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS transactions (
    event_id        TEXT PRIMARY KEY,
    account_id      TEXT NOT NULL,
    type            TEXT NOT NULL,
    amount          TEXT NOT NULL,
    currency        TEXT NOT NULL,
    event_timestamp TEXT NOT NULL,
    metadata        TEXT,
    applied_at      TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ','now'))
);
CREATE INDEX IF NOT EXISTS idx_tx_account_ts
    ON transactions(account_id, event_timestamp);
"""


def _row_to_tx(row: aiosqlite.Row) -> dict[str, Any]:
    return {
        "eventId": row["event_id"],
        "accountId": row["account_id"],
        "type": row["type"],
        # JSON string preserves precision; clients reparse with their own arbitrary-precision lib.
        "amount": format(Decimal(row["amount"]), "f"),
        "currency": row["currency"],
        "eventTimestamp": row["event_timestamp"],
        "metadata": json.loads(row["metadata"]) if row["metadata"] else None,
    }


class Database:
    def __init__(self, path: str) -> None:
        self.path = path

    async def init(self) -> None:
        async with aiosqlite.connect(self.path) as db:
            await db.execute("PRAGMA journal_mode=WAL;")
            await db.execute("PRAGMA synchronous=NORMAL;")
            await db.executescript(_SCHEMA_SQL)
            await db.commit()

    async def get_transaction(self, event_id: str) -> Optional[dict[str, Any]]:
        async with aiosqlite.connect(self.path) as db:
            db.row_factory = aiosqlite.Row
            cur = await db.execute(
                "SELECT * FROM transactions WHERE event_id = ?", (event_id,)
            )
            row = await cur.fetchone()
            return _row_to_tx(row) if row else None

    async def insert_transaction(self, tx: dict[str, Any]) -> bool:
        amount = tx["amount"]
        if isinstance(amount, Decimal):
            amount_text = format(amount, "f")
        else:
            amount_text = str(amount)
        async with aiosqlite.connect(self.path) as db:
            try:
                await db.execute(
                    """
                    INSERT INTO transactions
                        (event_id, account_id, type, amount, currency,
                         event_timestamp, metadata)
                    VALUES (?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        tx["eventId"],
                        tx["accountId"],
                        tx["type"],
                        amount_text,
                        tx["currency"],
                        tx["eventTimestamp"],
                        json.dumps(tx["metadata"])
                        if tx.get("metadata") is not None
                        else None,
                    ),
                )
                await db.commit()
                return True
            except aiosqlite.IntegrityError:
                return False

    async def list_transactions(
        self, account_id: str, limit: Optional[int] = None
    ) -> list[dict[str, Any]]:
        async with aiosqlite.connect(self.path) as db:
            db.row_factory = aiosqlite.Row
            sql = (
                "SELECT * FROM transactions "
                "WHERE account_id = ? ORDER BY event_timestamp ASC"
            )
            params: tuple[Any, ...] = (account_id,)
            if limit is not None:
                sql += " LIMIT ?"
                params = (account_id, limit)
            cur = await db.execute(sql, params)
            rows = await cur.fetchall()
            return [_row_to_tx(r) for r in rows]

    async def compute_balance(self, account_id: str) -> Decimal:
        """Sum CREDIT - DEBIT using Python Decimal arithmetic — exact, no float drift."""
        async with aiosqlite.connect(self.path) as db:
            cur = await db.execute(
                "SELECT type, amount FROM transactions WHERE account_id = ?",
                (account_id,),
            )
            rows = await cur.fetchall()
        balance = Decimal("0")
        for row in rows:
            row_type, amount_text = row[0], row[1]
            amount = Decimal(amount_text)
            if row_type == "CREDIT":
                balance += amount
            elif row_type == "DEBIT":
                balance -= amount
        return balance

    async def health_check(self) -> str:
        try:
            async with aiosqlite.connect(self.path) as db:
                await db.execute("SELECT 1")
            return "ok"
        except aiosqlite.Error as exc:
            return f"error: {exc}"
