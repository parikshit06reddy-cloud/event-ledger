"""Async SQLite access layer for the Event Gateway.

Two structural design choices:
  * `event_id` is the PRIMARY KEY — idempotency is enforced by the storage
    layer, not the application precheck. Race conditions resolve to a single
    canonical row.
  * `amount` is stored as TEXT and round-tripped through `decimal.Decimal`
    so monetary values are never coerced through binary float. (Real
    fintech systems do this; toy systems use REAL and develop drift.)

There is also an `outbox` table used by the optional async-fallback path:
when the Account Service is down and `OUTBOX_FALLBACK_ENABLED=true`, the
gateway accepts the event (202 Accepted), persists it locally, and a
background worker replays pending outbox rows once the breaker recovers.
"""
from __future__ import annotations

import json
from decimal import Decimal
from typing import Any, Optional

import aiosqlite


_SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS events (
    event_id        TEXT PRIMARY KEY,
    account_id      TEXT NOT NULL,
    type            TEXT NOT NULL,
    amount          TEXT NOT NULL,
    currency        TEXT NOT NULL,
    event_timestamp TEXT NOT NULL,
    metadata        TEXT,
    received_at     TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ','now'))
);
CREATE INDEX IF NOT EXISTS idx_events_account_ts
    ON events(account_id, event_timestamp);

CREATE TABLE IF NOT EXISTS outbox (
    event_id        TEXT PRIMARY KEY,
    payload         TEXT NOT NULL,
    status          TEXT NOT NULL DEFAULT 'pending', -- pending | done | failed
    attempts        INTEGER NOT NULL DEFAULT 0,
    last_error      TEXT,
    enqueued_at     TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ','now')),
    last_attempt_at TEXT
);
CREATE INDEX IF NOT EXISTS idx_outbox_status ON outbox(status, enqueued_at);
"""


def _row_to_event(row: aiosqlite.Row) -> dict[str, Any]:
    return {
        "eventId": row["event_id"],
        "accountId": row["account_id"],
        "type": row["type"],
        # String preserves precision when serialized to JSON; clients reparse with
        # their own arbitrary-precision library.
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
            # WAL improves concurrent reads while the gateway writes; SQLite default
            # journal_mode is fine for a take-home but WAL is the production default.
            await db.execute("PRAGMA journal_mode=WAL;")
            await db.execute("PRAGMA synchronous=NORMAL;")
            await db.executescript(_SCHEMA_SQL)
            await db.commit()

    # ── events ──────────────────────────────────────────────────────────────
    async def get_event(self, event_id: str) -> Optional[dict[str, Any]]:
        async with aiosqlite.connect(self.path) as db:
            db.row_factory = aiosqlite.Row
            cur = await db.execute(
                "SELECT * FROM events WHERE event_id = ?", (event_id,)
            )
            row = await cur.fetchone()
            return _row_to_event(row) if row else None

    async def insert_event(self, event: dict[str, Any]) -> bool:
        """Insert an event. Returns False if a duplicate eventId is detected.

        Both an existing row (`event["amount"]` coming back as a Decimal-string) and a
        fresh request (Pydantic-parsed Decimal) are accepted — we coerce to TEXT.
        """
        amount = event["amount"]
        if isinstance(amount, Decimal):
            amount_text = format(amount, "f")
        else:
            # Defensive: pass-through if already a string (replay path).
            amount_text = str(amount)
        async with aiosqlite.connect(self.path) as db:
            try:
                await db.execute(
                    """
                    INSERT INTO events
                        (event_id, account_id, type, amount, currency,
                         event_timestamp, metadata)
                    VALUES (?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        event["eventId"],
                        event["accountId"],
                        event["type"],
                        amount_text,
                        event["currency"],
                        event["eventTimestamp"],
                        json.dumps(event["metadata"])
                        if event.get("metadata") is not None
                        else None,
                    ),
                )
                await db.commit()
                return True
            except aiosqlite.IntegrityError:
                # UNIQUE(event_id) violated → duplicate race; caller fetches the
                # canonical row and returns it with 200.
                return False

    async def list_events_by_account(self, account_id: str) -> list[dict[str, Any]]:
        async with aiosqlite.connect(self.path) as db:
            db.row_factory = aiosqlite.Row
            cur = await db.execute(
                # Order by event_timestamp (not received_at) so out-of-order arrivals
                # surface in true chronological order.
                "SELECT * FROM events WHERE account_id = ? ORDER BY event_timestamp ASC",
                (account_id,),
            )
            rows = await cur.fetchall()
            return [_row_to_event(r) for r in rows]

    async def count_events(self) -> int:
        async with aiosqlite.connect(self.path) as db:
            cur = await db.execute("SELECT COUNT(*) FROM events")
            row = await cur.fetchone()
            return int(row[0]) if row else 0

    # ── outbox (async fallback) ─────────────────────────────────────────────
    async def enqueue_outbox(self, event_id: str, payload: dict[str, Any]) -> bool:
        """Idempotent: if event_id already in outbox, do nothing and return False."""
        async with aiosqlite.connect(self.path) as db:
            try:
                await db.execute(
                    "INSERT INTO outbox (event_id, payload) VALUES (?, ?)",
                    (event_id, json.dumps(payload, default=str)),
                )
                await db.commit()
                return True
            except aiosqlite.IntegrityError:
                return False

    async def list_pending_outbox(self, limit: int = 100) -> list[dict[str, Any]]:
        async with aiosqlite.connect(self.path) as db:
            db.row_factory = aiosqlite.Row
            cur = await db.execute(
                "SELECT * FROM outbox WHERE status = 'pending' "
                "ORDER BY enqueued_at ASC LIMIT ?",
                (limit,),
            )
            rows = await cur.fetchall()
            return [
                {
                    "event_id": r["event_id"],
                    "payload": json.loads(r["payload"]),
                    "attempts": r["attempts"],
                }
                for r in rows
            ]

    async def mark_outbox_done(self, event_id: str) -> None:
        async with aiosqlite.connect(self.path) as db:
            await db.execute(
                "UPDATE outbox SET status='done', "
                "last_attempt_at=strftime('%Y-%m-%dT%H:%M:%fZ','now') "
                "WHERE event_id = ?",
                (event_id,),
            )
            await db.commit()

    async def mark_outbox_attempt(self, event_id: str, error: str) -> None:
        async with aiosqlite.connect(self.path) as db:
            await db.execute(
                "UPDATE outbox SET attempts = attempts + 1, last_error = ?, "
                "last_attempt_at=strftime('%Y-%m-%dT%H:%M:%fZ','now') "
                "WHERE event_id = ?",
                (error, event_id),
            )
            await db.commit()

    async def count_pending_outbox(self) -> int:
        async with aiosqlite.connect(self.path) as db:
            cur = await db.execute(
                "SELECT COUNT(*) FROM outbox WHERE status = 'pending'"
            )
            row = await cur.fetchone()
            return int(row[0]) if row else 0

    # ── health ──────────────────────────────────────────────────────────────
    async def health_check(self) -> str:
        try:
            async with aiosqlite.connect(self.path) as db:
                await db.execute("SELECT 1")
            return "ok"
        except aiosqlite.Error as exc:
            return f"error: {exc}"
