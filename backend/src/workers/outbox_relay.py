
from __future__ import annotations

import asyncio
import random
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Any, Dict, List, Optional
from uuid import UUID, uuid4

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from src.core.blackboard import (
    BlackboardError,
    BlackboardManager,
    BoardType,
    ProjectionOutcome,
)
from src.core.logger import get_logger

logger = get_logger("outbox_relay")


@dataclass(frozen=True, slots=True)
class ClaimedOutboxEvent:
    event_id: UUID
    order_id: str
    aggregate_sequence: int
    order_revision: int
    slot_revision: Optional[int]
    event_type: str
    payload: Dict[str, Any]
    attempt_count: int
    lease_token: UUID


class OutboxRelayWorker:
    """
    عامل مزامنة صندوق الصادر (Outbox Relay Worker):
    - يستحوذ على الدفعات ذرياً عبر FOR UPDATE SKIP LOCKED مع توليد lease_token فريد.
    - المعالجة متوازية (ليست FIFO صارماً)، ويعتمد الاتساق على Revisions و Snapshot Reconciliation.
    - يتعامل بدقة مع ProjectionOutcome، ويعيد التحقق فعلياً بعد NEEDS_RECONCILIATION.
    - يطبق Fencing عند إنهاء المعالجة (event_id + status + locked_by + lease_token).
    """

    DEFAULT_BATCH_SIZE = 50
    DEFAULT_LEASE_SECONDS = 30
    DEFAULT_MAX_ATTEMPTS = 5
    DEFAULT_POLL_INTERVAL_SECONDS = 1.0
    DEFAULT_BASE_BACKOFF_SECONDS = 2.0
    DEFAULT_MAX_BACKOFF_SECONDS = 60.0

    _CLAIM_BATCH_SQL = text("""
        WITH claimed AS (
            SELECT event_id
            FROM outbox_events
            WHERE (status = 'PENDING' AND available_at <= NOW())
               OR (status = 'PROCESSING' AND locked_until <= NOW())
            ORDER BY order_id, aggregate_sequence ASC
            LIMIT :batch_size
            FOR UPDATE SKIP LOCKED
        )
        UPDATE outbox_events AS o
        SET status = 'PROCESSING',
            locked_by = :worker_id,
            lease_token = gen_random_uuid(),
            locked_until = NOW() + make_interval(secs => :lease_seconds),
            attempt_count = o.attempt_count + 1
        FROM claimed
        WHERE o.event_id = claimed.event_id
        RETURNING
            o.event_id,
            o.order_id,
            o.aggregate_sequence,
            o.order_revision,
            o.slot_revision,
            o.event_type,
            o.payload,
            o.attempt_count,
            o.lease_token;
    """)

    _MARK_PROCESSED_SQL = text("""
        UPDATE outbox_events
        SET status = 'PROCESSED',
            processed_at = NOW(),
            locked_by = NULL,
            locked_until = NULL,
            lease_token = NULL,
            last_error = :note
        WHERE event_id = :event_id
          AND status = 'PROCESSING'
          AND locked_by = :worker_id
          AND lease_token = :lease_token;
    """)

    _RESCHEDULE_OR_DEAD_SQL = text("""
        UPDATE outbox_events
        SET status = :next_status,
            available_at = :next_available_at,
            locked_by = NULL,
            locked_until = NULL,
            lease_token = NULL,
            last_error = :last_error
        WHERE event_id = :event_id
          AND status = 'PROCESSING'
          AND locked_by = :worker_id
          AND lease_token = :lease_token;
    """)

    def __init__(
        self,
        session_factory: async_sessionmaker[AsyncSession],
        blackboard: BlackboardManager,
        *,
        worker_id: Optional[str] = None,
        batch_size: int = DEFAULT_BATCH_SIZE,
        lease_seconds: int = DEFAULT_LEASE_SECONDS,
        max_attempts: int = DEFAULT_MAX_ATTEMPTS,
        poll_interval_seconds: float = DEFAULT_POLL_INTERVAL_SECONDS,
    ) -> None:
        self._session_factory = session_factory
        self._blackboard = blackboard
        self._worker_id = worker_id or f"relay-{uuid4().hex[:12]}"
        self._batch_size = batch_size
        self._lease_seconds = lease_seconds
        self._max_attempts = max_attempts
        self._poll_interval = poll_interval_seconds
        self._running = False

    async def claim_batch(self) -> List[ClaimedOutboxEvent]:
        async with self._session_factory() as session:
            async with session.begin():
                result = await session.execute(
                    self._CLAIM_BATCH_SQL,
                    {
                        "batch_size": self._batch_size,
                        "worker_id": self._worker_id,
                        "lease_seconds": self._lease_seconds,
                    },
                )
                rows = result.mappings().all()

        return [
            ClaimedOutboxEvent(
                event_id=row["event_id"],
                order_id=row["order_id"],
                aggregate_sequence=row["aggregate_sequence"],
                order_revision=row["order_revision"],
                slot_revision=row["slot_revision"],
                event_type=row["event_type"],
                payload=dict(row["payload"]),
                attempt_count=row["attempt_count"],
                lease_token=row["lease_token"],
            )
            for row in rows
        ]

    async def _project_single_event(
        self,
        event: ClaimedOutboxEvent,
    ) -> ProjectionOutcome:
        if event.event_type == "ORDER_UPDATED":
            meta_updates = event.payload.get("orchestrator_meta_updates", {})
            if not isinstance(meta_updates, dict):
                raise BlackboardError(
                    "Invalid orchestrator_meta_updates in outbox payload."
                )

            return await self._blackboard.apply_order_update_projection(
                order_id=event.order_id,
                incoming_order_revision=event.order_revision,
                orchestrator_meta_updates=meta_updates,
            )

        if event.event_type == "AGENT_SLOT_COMMITTED":
            board_type = BoardType(event.payload["board_type"])
            slot_name = str(event.payload["slot_name"])
            slot_payload = event.payload["slot_payload"]

            if event.slot_revision is None:
                raise BlackboardError(
                    "Missing slot_revision for AGENT_SLOT_COMMITTED."
                )

            return await self._blackboard.apply_agent_slot_projection(
                order_id=event.order_id,
                board_type=board_type,
                incoming_order_revision=event.order_revision,
                slot_name=slot_name,
                incoming_slot_revision=event.slot_revision,
                slot_payload=slot_payload,
            )

        raise BlackboardError(
            f"Unknown outbox event_type: {event.event_type}"
        )

    async def _mark_processed(
        self,
        event: ClaimedOutboxEvent,
        note: Optional[str] = None,
    ) -> None:
        async with self._session_factory() as session:
            async with session.begin():
                res = await session.execute(
                    self._MARK_PROCESSED_SQL,
                    {
                        "event_id": event.event_id,
                        "worker_id": self._worker_id,
                        "lease_token": event.lease_token,
                        "note": note,
                    },
                )

                if res.rowcount == 0:
                    logger.warning(
                        "outbox_lease_lost_on_complete",
                        event_id=str(event.event_id),
                        worker_id=self._worker_id,
                    )

    async def _handle_failure(
        self,
        event: ClaimedOutboxEvent,
        error_message: str,
    ) -> None:
        is_dead = event.attempt_count >= self._max_attempts
        next_status = "DEAD" if is_dead else "PENDING"

        exp_delay = min(
            self.DEFAULT_MAX_BACKOFF_SECONDS,
            self.DEFAULT_BASE_BACKOFF_SECONDS
            * (2 ** max(0, event.attempt_count - 1)),
        )
        jitter = random.uniform(0.0, exp_delay * 0.3)

        next_available_at = datetime.now(timezone.utc) + timedelta(
            seconds=exp_delay + jitter
        )

        async with self._session_factory() as session:
            async with session.begin():
                res = await session.execute(
                    self._RESCHEDULE_OR_DEAD_SQL,
                    {
                        "event_id": event.event_id,
                        "worker_id": self._worker_id,
                        "lease_token": event.lease_token,
                        "next_status": next_status,
                        "next_available_at": next_available_at,
                        "last_error": error_message[:2000],
                    },
                )

        if res.rowcount == 0:
            logger.warning(
                "outbox_lease_lost_on_failure",
                event_id=str(event.event_id),
                worker_id=self._worker_id,
            )
            return

        if is_dead:
            logger.critical(
                "outbox_event_moved_to_dead",
                event_id=str(event.event_id),
                order_id=event.order_id,
                attempts=event.attempt_count,
                error=error_message,
            )
        else:
            logger.warning(
                "outbox_event_rescheduled",
                event_id=str(event.event_id),
                order_id=event.order_id,
                attempt=event.attempt_count,
                error=error_message,
            )

    async def process_event(self, event: ClaimedOutboxEvent) -> None:
        try:
            outcome = await self._project_single_event(event)

            if outcome == ProjectionOutcome.NEEDS_RECONCILIATION:
                await self._blackboard.rebuild_projection_from_snapshot(
                    event.order_id
                )

                # إعادة التحقق الفعلي بعد إعادة البناء للتأكد أن الحدث
                # أصبح ممثلاً في Redis.
                outcome = await self._project_single_event(event)

            if outcome in (
                ProjectionOutcome.APPLIED,
                ProjectionOutcome.ALREADY_APPLIED,
                ProjectionOutcome.STALE,
            ):
                note = (
                    "SKIPPED_STALE"
                    if outcome == ProjectionOutcome.STALE
                    else None
                )
                await self._mark_processed(event, note=note)
                return

            await self._handle_failure(
                event,
                "Projection still requires reconciliation after rebuild "
                f"(outcome={outcome.value})",
            )

        except Exception as exc:
            await self._handle_failure(
                event,
                f"{type(exc).__name__}: {exc}",
            )

    async def run_once(self) -> int:
        batch = await self.claim_batch()

        if not batch:
            return 0

        await asyncio.gather(
            *(self.process_event(event) for event in batch)
        )

        return len(batch)

    async def run_forever(self) -> None:
        self._running = True
        logger.info(
            "outbox_relay_started",
            worker_id=self._worker_id,
        )

        try:
            while self._running:
                try:
                    processed_count = await self.run_once()

                    if processed_count == 0:
                        await asyncio.sleep(self._poll_interval)

                except asyncio.CancelledError:
                    raise

                except Exception as loop_exc:
                    logger.error(
                        "outbox_relay_poll_error",
                        error=str(loop_exc),
                    )
                    await asyncio.sleep(self._poll_interval)

        finally:
            logger.info(
                "outbox_relay_stopped",
                worker_id=self._worker_id,
            )

    def stop(self) -> None:
        self._running = False
