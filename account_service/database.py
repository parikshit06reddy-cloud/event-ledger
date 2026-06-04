"""Async SQLite layer for the Account Service.

Design choices:
  * `event_id` PRIMARY KEY gives downstream idempotency, so gateway retries
    can't double-apply a transaction.
  * `amount` is TEXT round-tripped through `decimal.Decimal`, so no binary
    float ever touches money.
  * Balance is materialized in an `accounts` row, updated atomically with each
    insert; `BEGIN IMMEDIATE` takes the write lock up-front so concurrent
    inserts can't interleave the read-modify-write. Reads are O(1);
    `recompute_balance` is the O(n) reconciliation path.
  * WAL lets readers progress while a single writer commits.
"""
from __future__ import annotations

import json
from datetime import UTC, datetime
from decimal import Decimal
from typing import Any, Optional

import aiosqlite
import structlog

_log = structlog.get_logger()

_SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS transactions (
    event_id        TEXT PRIMARY KEY,
    account_id      TEXT NOT NULL,
    type            TEXT NOT NULL,
    amount          TEXT NOT NULL,
    currency        TEXT NOT NULL,
    event_timestamp TEXT NOT NULL,
    event_ts_utc    TEXT NOT NULL DEFAULT '',
    metadata        TEXT,
    applied_at      TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ','now'))
);
-- Ordering uses the normalized UTC key, never the raw client string.
CREATE INDEX IF NOT EXISTS idx_tx_account_ts
    ON transactions(account_id, event_ts_utc);

CREATE TABLE IF NOT EXISTS accounts (
    account_id        TEXT PRIMARY KEY,
    balance           TEXT NOT NULL DEFAULT '0',
    currency          TEXT,
    transaction_count INTEGER NOT NULL DEFAULT 0,
    last_updated_at   TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ','now'))
);
"""


def _row_to_tx(row: aiosqlite.Row) -> dict[str, Any]:
    return {
        "eventId": row["event_id"],
        "accountId": row["account_id"],
        "type": row["type"],
        # JSON string preserves precision on the wire.
        "amount": format(Decimal(row["amount"]), "f"),
        "currency": row["currency"],
        "eventTimestamp": row["event_timestamp"],
        "metadata": json.loads(row["metadata"]) if row["metadata"] else None,
    }


def _amount_to_text(amount: Any) -> str:
    if isinstance(amount, Decimal):
        return format(amount, "f")
    return str(amount)


def _signed_delta(tx_type: str, amount: Decimal) -> Decimal:
    """Convert (type, amount) into a signed delta against the running balance."""
    if tx_type == "CREDIT":
        return amount
    if tx_type == "DEBIT":
        return -amount
    raise ValueError(f"unknown transaction type: {tx_type!r}")


def _ts_sort_key(event_timestamp: str) -> str:
    """Normalize an ISO-8601 timestamp to a UTC instant for chronological sort.

    Producers may send mixed UTC offsets, so lexical ordering of the raw string
    is unsafe. Only the sort key is normalized; the raw value is echoed verbatim.
    Falls back to the raw string if parsing fails.
    """
    try:
        dt = datetime.fromisoformat(event_timestamp.replace("Z", "+00:00"))
    except (ValueError, TypeError):
        return event_timestamp
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=UTC)
    return dt.astimezone(UTC).isoformat()


class Database:
    def __init__(self, path: str) -> None:
        self.path = path

    async def init(self) -> None:
        async with aiosqlite.connect(self.path) as db:
            await db.execute("PRAGMA journal_mode=WAL")
            await db.execute("PRAGMA synchronous=NORMAL")
            await db.executescript(_SCHEMA_SQL)
            await db.commit()

    # Transactions
    async def get_transaction(self, event_id: str) -> Optional[dict[str, Any]]:
        async with aiosqlite.connect(self.path) as db:
            db.row_factory = aiosqlite.Row
            cur = await db.execute(
                "SELECT * FROM transactions WHERE event_id = ?", (event_id,),
            )
            row = await cur.fetchone()
            return _row_to_tx(row) if row else None

    async def insert_transaction(self, tx: dict[str, Any]) -> bool:
        """Insert a transaction AND update the materialized balance atomically.

        Returns False if the eventId is a duplicate (PRIMARY KEY violation),
        leaving the materialized balance untouched in that case.
        """
        amount_text = _amount_to_text(tx["amount"])
        amount = Decimal(amount_text)
        delta = _signed_delta(tx["type"], amount)

        async with aiosqlite.connect(self.path) as db:
            # BEGIN IMMEDIATE takes the write lock up-front so the SELECT-then-
            # UPDATE on `accounts` can't race a concurrent inserter.
            await db.execute("BEGIN IMMEDIATE")
            try:
                await db.execute(
                    """
                    INSERT INTO transactions
                        (event_id, account_id, type, amount, currency,
                         event_timestamp, event_ts_utc, metadata)
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        tx["eventId"],
                        tx["accountId"],
                        tx["type"],
                        amount_text,
                        tx["currency"],
                        tx["eventTimestamp"],
                        _ts_sort_key(tx["eventTimestamp"]),
                        json.dumps(tx["metadata"])
                        if tx.get("metadata") is not None
                        else None,
                    ),
                )
            except aiosqlite.IntegrityError:
                await db.rollback()
                return False

            # Decimal arithmetic in Python: SQLite's SUM would coerce TEXT
            # through float and lose precision.
            db.row_factory = aiosqlite.Row
            cur = await db.execute(
                "SELECT balance FROM accounts WHERE account_id = ?",
                (tx["accountId"],),
            )
            row = await cur.fetchone()
            if row is None:
                await db.execute(
                    "INSERT INTO accounts "
                    "(account_id, balance, currency, transaction_count) "
                    "VALUES (?, ?, ?, 1)",
                    (tx["accountId"], format(delta, "f"), tx["currency"]),
                )
            else:
                new_balance = Decimal(row["balance"]) + delta
                await db.execute(
                    "UPDATE accounts SET "
                    "balance = ?, "
                    "transaction_count = transaction_count + 1, "
                    "last_updated_at = strftime('%Y-%m-%dT%H:%M:%fZ','now') "
                    "WHERE account_id = ?",
                    (format(new_balance, "f"), tx["accountId"]),
                )

            await db.commit()
            return True

    async def list_transactions(
        self, account_id: str, *, limit: Optional[int] = None,
    ) -> list[dict[str, Any]]:
        async with aiosqlite.connect(self.path) as db:
            db.row_factory = aiosqlite.Row
            # Chronological order (by normalized UTC key) guarantees correctness
            # even when arrival order is shuffled or offsets are mixed.
            sql = (
                "SELECT * FROM transactions "
                "WHERE account_id = ? ORDER BY event_ts_utc ASC"
            )
            params: tuple[Any, ...] = (account_id,)
            if limit is not None:
                sql += " LIMIT ?"
                params = (account_id, limit)
            cur = await db.execute(sql, params)
            rows = await cur.fetchall()
            return [_row_to_tx(r) for r in rows]

    # Balance
    async def compute_balance(self, account_id: str) -> Decimal:
        """O(1) read of the materialized balance row."""
        async with aiosqlite.connect(self.path) as db:
            db.row_factory = aiosqlite.Row
            cur = await db.execute(
                "SELECT balance FROM accounts WHERE account_id = ?",
                (account_id,),
            )
            row = await cur.fetchone()
            return Decimal(row["balance"]) if row else Decimal("0")

    async def recompute_balance(self, account_id: str) -> Decimal:
        """O(n) reconciliation: rebuild the materialized balance from the
        transaction log. Used by ops tooling, not by hot-path requests."""
        async with aiosqlite.connect(self.path) as db:
            db.row_factory = aiosqlite.Row
            cur = await db.execute(
                "SELECT type, amount FROM transactions WHERE account_id = ?",
                (account_id,),
            )
            rows = await cur.fetchall()

            balance = Decimal("0")
            count = 0
            for row in rows:
                balance += _signed_delta(row["type"], Decimal(row["amount"]))
                count += 1

            await db.execute(
                "INSERT INTO accounts "
                "(account_id, balance, transaction_count) VALUES (?, ?, ?) "
                "ON CONFLICT(account_id) DO UPDATE SET "
                "balance = excluded.balance, "
                "transaction_count = excluded.transaction_count, "
                "last_updated_at = strftime('%Y-%m-%dT%H:%M:%fZ','now')",
                (account_id, format(balance, "f"), count),
            )
            await db.commit()
            return balance

    # Health
    async def health_check(self) -> str:
        try:
            async with aiosqlite.connect(self.path) as db:
                await db.execute("SELECT 1")
            return "ok"
        except aiosqlite.Error as exc:
            _log.error("database_health_check_failed", error=str(exc))
            return "error"
