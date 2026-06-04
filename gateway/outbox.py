"""Outbox replay worker — async fallback when the Account Service is unreachable.

Flow when `OUTBOX_FALLBACK_ENABLED=true`:

  1. `POST /events`: when the downstream call fails (CircuitOpen / ConnectError
     / TimeoutException / AccountServiceError), the gateway persists the event
     locally so reads continue to work AND enqueues a copy in the `outbox`
     table. The client receives HTTP 202 Accepted + `code=ACCOUNT_SERVICE_QUEUED`.
  2. A background asyncio task wakes every `poll_interval_seconds`, scans the
     outbox for rows with `status='pending'` and `attempts < max_attempts`,
     and replays each through `account_client.apply_transaction(...)` — the
     same circuit breaker + tenacity + per-attempt timeout still apply.
  3. Rows that succeed are marked `done`. Rows that fail update `attempts`
     and `last_error`. Once `attempts == max_attempts`, the row transitions
     to `status='failed'` (dead-letter) — no more replay attempts. Operators
     see the count via `gateway_outbox_failed` Prometheus gauge.
"""
from __future__ import annotations

import asyncio
import contextlib
import uuid
from collections.abc import Callable
from typing import TYPE_CHECKING, Optional

import httpx
import structlog

if TYPE_CHECKING:
    from gateway.account_client import AccountClient
    from gateway.database import Database

logger = structlog.get_logger()


class OutboxWorker:
    def __init__(
        self,
        *,
        db: Database,
        account_client: AccountClient,
        poll_interval_seconds: float = 2.0,
        max_batch: int = 50,
        max_attempts: int = 10,
        on_pending_count: Optional[Callable[[int], None]] = None,
        on_failed_count: Optional[Callable[[int], None]] = None,
    ) -> None:
        self.db = db
        self.account_client = account_client
        self.poll_interval_seconds = poll_interval_seconds
        self.max_batch = max_batch
        self.max_attempts = max_attempts
        self._on_pending_count = on_pending_count
        self._on_failed_count = on_failed_count
        self._task: Optional[asyncio.Task] = None
        self._stop = asyncio.Event()

    def start(self) -> None:
        if self._task is None:
            self._stop.clear()
            self._task = asyncio.create_task(self._run(), name="outbox-worker")
            logger.info(
                "outbox_worker_started",
                interval_s=self.poll_interval_seconds,
                max_attempts=self.max_attempts,
            )

    async def stop(self) -> None:
        if self._task is None:
            return
        self._stop.set()
        try:
            await asyncio.wait_for(self._task, timeout=5.0)
        except TimeoutError:
            self._task.cancel()
        self._task = None
        logger.info("outbox_worker_stopped")

    async def _run(self) -> None:
        while not self._stop.is_set():
            try:
                await self._drain_once()
            except Exception:
                # The worker must NEVER die; log and try again next tick.
                logger.exception("outbox_worker_iteration_failed")
            # Interruptible sleep: stop() flips the event and we wake immediately.
            with contextlib.suppress(TimeoutError):
                await asyncio.wait_for(
                    self._stop.wait(), timeout=self.poll_interval_seconds,
                )

    async def _drain_once(self) -> None:
        pending_count = await self.db.count_pending_outbox()
        if self._on_pending_count is not None:
            self._on_pending_count(pending_count)
        if self._on_failed_count is not None:
            self._on_failed_count(await self.db.count_failed_outbox())

        if pending_count == 0:
            return

        rows = await self.db.list_pending_outbox(
            limit=self.max_batch, max_attempts=self.max_attempts,
        )
        if not rows:
            return
        logger.info("outbox_replay_batch", batch_size=len(rows))

        for row in rows:
            event_id: str = row["event_id"]
            payload: dict = row["payload"]
            current_attempts: int = row["attempts"]
            # Fresh UUID per replay so any downstream OTel context starts a new
            # root span; the original event_id is still searchable as a span
            # attribute on the account-service side.
            replay_trace_id = str(uuid.uuid4())

            try:
                await self.account_client.apply_transaction(
                    payload["accountId"], payload, replay_trace_id,
                )
            except (httpx.TimeoutException, httpx.ConnectError) as exc:
                # Transport still broken — stop draining this tick to avoid
                # hammering a downed dependency.
                await self._record_attempt(event_id, str(exc), current_attempts)
                logger.warning(
                    "outbox_row_replay_failed_transport",
                    event_id=event_id, error=str(exc),
                )
                return
            except Exception as exc:
                # AccountServiceError, CircuitOpenError, or anything else
                # non-transport: record and continue.
                await self._record_attempt(event_id, str(exc), current_attempts)
                logger.warning(
                    "outbox_row_replay_failed",
                    event_id=event_id,
                    error=str(exc),
                    error_type=type(exc).__name__,
                )
                continue
            else:
                await self.db.mark_outbox_done(event_id)
                logger.info(
                    "outbox_row_replayed",
                    event_id=event_id,
                    replay_trace_id=replay_trace_id,
                )

    async def _record_attempt(
        self, event_id: str, error: str, current_attempts: int,
    ) -> None:
        """Record a failed attempt and, if it was the last one allowed,
        transition the row to the dead-letter status."""
        await self.db.mark_outbox_attempt(event_id, error)
        if current_attempts + 1 >= self.max_attempts:
            await self.db.mark_outbox_dead_letter(event_id, error)
            logger.error(
                "outbox_row_dead_letter",
                event_id=event_id,
                attempts=current_attempts + 1,
                error=error,
            )
