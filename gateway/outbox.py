"""Outbox replay worker — async fallback when Account Service is unreachable.

Flow when `OUTBOX_FALLBACK_ENABLED=true`:

  1. POST /events: if the downstream call fails (CircuitOpen, ConnectError,
     TimeoutException), the gateway PERSISTS the event locally (so GETs work)
     AND enqueues a copy in the `outbox` table. The client gets HTTP 202
     Accepted with `code=ACCOUNT_SERVICE_QUEUED`.
  2. A background asyncio task wakes every `poll_interval_seconds`, scans
     `outbox` for `status='pending'` rows, and replays each one through the
     same `account_client.apply_transaction(...)` — so the circuit breaker is
     honoured and retries / timeouts apply.
  3. Rows that succeed are marked `done`; rows that fail update `attempts`
     and `last_error` and remain pending for the next poll.

This is the textbook "asynchronous outbox" pattern. The eventual-consistency
window is bounded by `poll_interval_seconds` plus account-service availability.
"""
from __future__ import annotations

import asyncio
from typing import TYPE_CHECKING, Any, Callable, Optional

import httpx
import structlog

if TYPE_CHECKING:
    from gateway.account_client import AccountClient
    from gateway.database import Database

logger = structlog.get_logger()


class OutboxWorker:
    def __init__(
        self,
        db: "Database",
        account_client: "AccountClient",
        poll_interval_seconds: float = 2.0,
        max_batch: int = 50,
        on_pending_count: Optional[Callable[[int], None]] = None,
    ) -> None:
        self.db = db
        self.account_client = account_client
        self.poll_interval_seconds = poll_interval_seconds
        self.max_batch = max_batch
        self._on_pending_count = on_pending_count
        self._task: Optional[asyncio.Task] = None
        self._stop = asyncio.Event()

    def start(self) -> None:
        if self._task is None:
            self._stop.clear()
            self._task = asyncio.create_task(self._run(), name="outbox-worker")
            logger.info("outbox_worker_started", interval_s=self.poll_interval_seconds)

    async def stop(self) -> None:
        if self._task is None:
            return
        self._stop.set()
        try:
            await asyncio.wait_for(self._task, timeout=5.0)
        except asyncio.TimeoutError:
            self._task.cancel()
        self._task = None
        logger.info("outbox_worker_stopped")

    async def _run(self) -> None:
        while not self._stop.is_set():
            try:
                await self._drain_once()
            except Exception:  # noqa: BLE001 — worker must NEVER die
                logger.exception("outbox_worker_iteration_failed")
            try:
                # Interruptible sleep: stop() flips the event and we wake immediately.
                await asyncio.wait_for(self._stop.wait(), timeout=self.poll_interval_seconds)
            except asyncio.TimeoutError:
                pass

    async def _drain_once(self) -> None:
        pending_count = await self.db.count_pending_outbox()
        if self._on_pending_count is not None:
            self._on_pending_count(pending_count)
        if pending_count == 0:
            return

        rows = await self.db.list_pending_outbox(limit=self.max_batch)
        if not rows:
            return
        logger.info("outbox_replay_batch", batch_size=len(rows))

        for row in rows:
            event_id = row["event_id"]
            payload = row["payload"]
            # trace_id is intentionally regenerated — the original client trace
            # context is long gone. We tag the new trace as a replay.
            trace_id = f"outbox-replay:{event_id}"
            try:
                await self.account_client.apply_transaction(
                    payload["accountId"], payload, trace_id
                )
                await self.db.mark_outbox_done(event_id)
                logger.info("outbox_row_replayed", event_id=event_id)
            except (httpx.TimeoutException, httpx.ConnectError) as exc:
                # Transport still broken; back off and try again next tick.
                await self.db.mark_outbox_attempt(event_id, str(exc))
                logger.warning(
                    "outbox_row_replay_failed_transport",
                    event_id=event_id,
                    error=str(exc),
                )
                # Stop draining this tick — let the breaker recover.
                return
            except Exception as exc:  # noqa: BLE001
                # AccountServiceError or CircuitOpenError — record and continue.
                await self.db.mark_outbox_attempt(event_id, str(exc))
                logger.warning(
                    "outbox_row_replay_failed",
                    event_id=event_id,
                    error=str(exc),
                    error_type=type(exc).__name__,
                )
