"""Async SQLite access layer for the Event Gateway.

Design choices:
  * `event_id` is the PRIMARY KEY of the `events` table — idempotency is
    enforced by the storage layer; the application-level precheck is an
    optimization, not the source of truth. Concurrent duplicate inserts are
    safely caught via `IntegrityError`.
  * `amount` is stored as TEXT and round-tripped through `decimal.Decimal` —
    binary floats never touch monetary values.
  * WAL journal mode allows readers to progress while a single writer commits.

The optional `outbox` table backs the async-fallback path: when the Account
Service is down and `OUTBOX_FALLBACK_ENABLED=true`, the gateway returns 202
Accepted and a background worker replays pending rows once the breaker
recovers. Rows that exceed `max_attempts` transition to status='failed'.
"""
from __future__ import annotations

import json
from decimal import Decimal
from typing import Any, Optional

import aiosqlite
import structlog

_log = structlog.get_logger()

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
        # JSON string preserves precision on the wire.
        "amount": format(Decimal(row["amount"]), "f"),
        "currency": row["currency"],
        "eventTimestamp": row["event_timestamp"],
        "metadata": json.loads(row["metadata"]) if row["metadata"] else None,
    }


def _amount_to_text(amount: Any) -> str:
    """Coerce a Decimal/str/number `amount` into its canonical TEXT form."""
    if isinstance(amount, Decimal):
        return format(amount, "f")
    return str(amount)


class Database:
    def __init__(self, path: str) -> None:
        self.path = path

    async def init(self) -> None:
        async with aiosqlite.connect(self.path) as db:
            # WAL improves concurrent reads while the gateway writes; NORMAL
            # synchronous mode is the safe default for non-OLTP workloads.
            await db.execute("PRAGMA journal_mode=WAL")
            await db.execute("PRAGMA synchronous=NORMAL")
            await db.executescript(_SCHEMA_SQL)
            await db.commit()

    # ── events ──────────────────────────────────────────────────────────────
    async def get_event(self, event_id: str) -> Optional[dict[str, Any]]:
        async with aiosqlite.connect(self.path) as db:
            db.row_factory = aiosqlite.Row
            cur = await db.execute(
                "SELECT * FROM events WHERE event_id = ?", (event_id,),
            )
            row = await cur.fetchone()
            return _row_to_event(row) if row else None

    async def insert_event(self, event: dict[str, Any]) -> bool:
        """Insert an event. Returns False on duplicate eventId."""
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
                        _amount_to_text(event["amount"]),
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
                return False

    async def list_events_by_account(self, account_id: str) -> list[dict[str, Any]]:
        async with aiosqlite.connect(self.path) as db:
            db.row_factory = aiosqlite.Row
            cur = await db.execute(
                # Order by event_timestamp so out-of-order arrivals surface in
                # true chronological order — never by insertion time.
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
        """Idempotent enqueue. Returns False if already present (any status)."""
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

    async def list_pending_outbox(
        self, *, limit: int = 50, max_attempts: int,
    ) -> list[dict[str, Any]]:
        """Return pending rows that have not yet hit `max_attempts`."""
        async with aiosqlite.connect(self.path) as db:
            db.row_factory = aiosqlite.Row
            cur = await db.execute(
                "SELECT event_id, payload, attempts FROM outbox "
                "WHERE status = 'pending' AND attempts < ? "
                "ORDER BY enqueued_at ASC LIMIT ?",
                (max_attempts, limit),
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
                "UPDATE outbox SET status = 'done', "
                "last_attempt_at = strftime('%Y-%m-%dT%H:%M:%fZ','now') "
                "WHERE event_id = ?",
                (event_id,),
            )
            await db.commit()

    async def mark_outbox_attempt(self, event_id: str, error: str) -> None:
        async with aiosqlite.connect(self.path) as db:
            await db.execute(
                "UPDATE outbox SET attempts = attempts + 1, last_error = ?, "
                "last_attempt_at = strftime('%Y-%m-%dT%H:%M:%fZ','now') "
                "WHERE event_id = ?",
                (error, event_id),
            )
            await db.commit()

    async def mark_outbox_dead_letter(self, event_id: str, error: str) -> None:
        async with aiosqlite.connect(self.path) as db:
            await db.execute(
                "UPDATE outbox SET status = 'failed', last_error = ?, "
                "last_attempt_at = strftime('%Y-%m-%dT%H:%M:%fZ','now') "
                "WHERE event_id = ?",
                (error, event_id),
            )
            await db.commit()

    async def count_pending_outbox(self) -> int:
        async with aiosqlite.connect(self.path) as db:
            cur = await db.execute(
                "SELECT COUNT(*) FROM outbox WHERE status = 'pending'",
            )
            row = await cur.fetchone()
            return int(row[0]) if row else 0

    async def count_failed_outbox(self) -> int:
        async with aiosqlite.connect(self.path) as db:
            cur = await db.execute(
                "SELECT COUNT(*) FROM outbox WHERE status = 'failed'",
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
            # Log the full error internally for ops; return a generic string
            # to callers so /health doesn't leak driver internals to clients.
            _log.error("database_health_check_failed", error=str(exc))
            return "error"
