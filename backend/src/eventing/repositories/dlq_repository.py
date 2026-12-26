
"""Durable PostgreSQL dead-letter queue repository.

Responsibilities:
1. Persist failed event envelopes before the caller acknowledges Redis.
2. Enforce idempotency using the original Redis message identity.
3. Manage redrive attempts with fenced leases.
4. Transition exhausted records to EXHAUSTED.
5. Keep transaction ownership with the caller.
"""

from __future__ import annotations

import json
import re
from datetime import timedelta
from typing import Any
from uuid import UUID, uuid4

from sqlalchemy import and_, case, func, or_, select, update
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession

from src.eventing.persistence.models import EventDeadLetterModel


class DeadLetterRepository:
    """Persist and manage dead-letter records with lease-based redrive."""

    MAX_ERROR_LENGTH = 4000
    MAX_STREAM_LENGTH = 256
    MAX_MESSAGE_ID_LENGTH = 64
    MAX_GROUP_LENGTH = 128
    MAX_WORKER_ID_LENGTH = 128
    MAX_POSTGRES_INTEGER = 2_147_483_647

    _HASH_PATTERN = re.compile(r"^[a-f0-9]{64}$")

    @classmethod
    def _validate_identity(
        cls,
        source_stream: str,
        source_message_id: str,
        consumer_group: str,
    ) -> None:
        values = (
            ("source_stream", source_stream, cls.MAX_STREAM_LENGTH),
            ("source_message_id", source_message_id, cls.MAX_MESSAGE_ID_LENGTH),
            ("consumer_group", consumer_group, cls.MAX_GROUP_LENGTH),
        )

        for name, value, max_length in values:
            if not isinstance(value, str) or not value.strip():
                raise ValueError(f"{name} must not be empty.")

            if len(value) > max_length:
                raise ValueError(f"{name} exceeds {max_length} characters.")

    @classmethod
    def _validate_worker(cls, worker_id: str) -> None:
        if not isinstance(worker_id, str) or not worker_id.strip():
            raise ValueError("worker_id must not be empty.")

        if len(worker_id) > cls.MAX_WORKER_ID_LENGTH:
            raise ValueError("worker_id exceeds 128 characters.")

    @staticmethod
    def _validate_lease(lease_seconds: int) -> timedelta:
        if (
            isinstance(lease_seconds, bool)
            or not isinstance(lease_seconds, int)
            or lease_seconds <= 0
        ):
            raise ValueError("lease_seconds must be a positive integer.")

        return timedelta(seconds=lease_seconds)

    @staticmethod
    def _validate_max_attempts(max_attempts: int) -> None:
        if (
            isinstance(max_attempts, bool)
            or not isinstance(max_attempts, int)
            or max_attempts < 1
        ):
            raise ValueError("max_attempts must be a positive integer.")

    @classmethod
    def _validate_payload_hash(cls, payload_hash: str) -> None:
        if not isinstance(payload_hash, str):
            raise TypeError("payload_hash must be a string.")

        if not cls._HASH_PATTERN.fullmatch(payload_hash):
            raise ValueError(
                "payload_hash must be a lowercase SHA-256 hex digest."
            )

    @classmethod
    def _validate_envelope(
        cls,
        original_envelope: dict[str, Any],
        event_id: UUID,
    ) -> None:
        if not isinstance(original_envelope, dict):
            raise TypeError("original_envelope must be a dictionary.")

        envelope_event_id = original_envelope.get("event_id")

        if envelope_event_id != str(event_id):
            raise ValueError(
                "original_envelope event_id does not match event_id."
            )

        try:
            json.dumps(
                original_envelope,
                allow_nan=False,
                ensure_ascii=False,
            )
        except (TypeError, ValueError) as exc:
            raise ValueError(
                "original_envelope must contain valid JSON-compatible values."
            ) from exc

    @staticmethod
    def _validate_delivery_count(delivery_count: int) -> None:
        if (
            isinstance(delivery_count, bool)
            or not isinstance(delivery_count, int)
            or not 1 <= delivery_count <= DeadLetterRepository.MAX_POSTGRES_INTEGER
        ):
            raise ValueError("delivery_count must be a valid positive PostgreSQL integer.")

    async def enqueue(
        self,
        session: AsyncSession,
        *,
        source_stream: str,
        source_message_id: str,
        consumer_group: str,
        event_id: UUID,
        failure_reason: str,
        payload_hash: str,
        original_envelope: dict[str, Any],
        delivery_count: int = 1,
    ) -> tuple[EventDeadLetterModel, bool]:
        """Persist a failed event idempotently.

        Returns:
            (record, created)

        The caller must commit the transaction before acknowledging Redis.
        This method never commits.
        """
        self._validate_identity(
            source_stream,
            source_message_id,
            consumer_group,
        )
        self._validate_payload_hash(payload_hash)
        self._validate_delivery_count(delivery_count)

        if not isinstance(event_id, UUID):
            raise TypeError("event_id must be a UUID.")

        self._validate_envelope(original_envelope, event_id)

        if not isinstance(failure_reason, str) or not failure_reason.strip():
            raise ValueError("failure_reason must not be empty.")

        safe_reason = failure_reason[: self.MAX_ERROR_LENGTH]
        dead_letter_id = uuid4()
        now = func.clock_timestamp()

        stmt = (
            insert(EventDeadLetterModel)
            .values(
                dead_letter_id=dead_letter_id,
                event_id=event_id,
                source_stream=source_stream,
                source_message_id=source_message_id,
                consumer_group=consumer_group,
                failure_reason=safe_reason,
                payload_hash=payload_hash,
                original_envelope=original_envelope,
                delivery_count=delivery_count,
                status="PENDING",
                redrive_attempt_count=0,
                locked_by=None,
                locked_until=None,
                lease_token=None,
                redriven_at=None,
                created_at=now,
                updated_at=now,
            )
            .on_conflict_do_nothing(
                index_elements=[
                    "source_stream",
                    "source_message_id",
                    "consumer_group",
                ]
            )
            .returning(EventDeadLetterModel.dead_letter_id)
        )

        inserted_id = await session.scalar(stmt)

        if inserted_id is not None:
            record = await session.get(EventDeadLetterModel, inserted_id)

            if record is None:
                raise RuntimeError(
                    "Inserted dead-letter record could not be retrieved."
                )

            return record, True

        existing = await session.scalar(
            select(EventDeadLetterModel).where(
                EventDeadLetterModel.source_stream == source_stream,
                EventDeadLetterModel.source_message_id == source_message_id,
                EventDeadLetterModel.consumer_group == consumer_group,
            )
        )

        if existing is None:
            raise RuntimeError(
                "DLQ conflict occurred but the existing record is missing. "
                "Retry the transaction if its isolation level is REPEATABLE READ."
            )

        if (
            existing.event_id != event_id
            or existing.payload_hash != payload_hash
            or existing.original_envelope != original_envelope
        ):
            raise ValueError(
                "DLQ idempotency conflict: origin key maps to different event content."
            )

        return existing, False

    async def get_by_id(
        self,
        session: AsyncSession,
        *,
        dead_letter_id: UUID,
    ) -> EventDeadLetterModel | None:
        """Retrieve a dead-letter record by primary key."""
        stmt = (
            select(EventDeadLetterModel)
            .where(EventDeadLetterModel.dead_letter_id == dead_letter_id)
            .execution_options(populate_existing=True)
        )

        return await session.scalar(stmt)

    async def get_by_origin(
        self,
        session: AsyncSession,
        *,
        source_stream: str,
        source_message_id: str,
        consumer_group: str,
    ) -> EventDeadLetterModel | None:
        """Retrieve a dead-letter record using its unique origin key."""
        self._validate_identity(
            source_stream,
            source_message_id,
            consumer_group,
        )

        return await session.scalar(
            select(EventDeadLetterModel).where(
                EventDeadLetterModel.source_stream == source_stream,
                EventDeadLetterModel.source_message_id == source_message_id,
                EventDeadLetterModel.consumer_group == consumer_group,
            )
        )

    async def claim(
        self,
        session: AsyncSession,
        *,
        dead_letter_id: UUID,
        worker_id: str,
        lease_seconds: int = 60,
        max_attempts: int = 5,
    ) -> EventDeadLetterModel | None:
        """Claim a pending record or reclaim an expired redrive lease.

        Records whose attempts are exhausted are transitioned to EXHAUSTED.
        Returns None when the record is unavailable or exhausted.
        """
        self._validate_worker(worker_id)
        lease_duration = self._validate_lease(lease_seconds)
        self._validate_max_attempts(max_attempts)

        now = func.clock_timestamp()

        exhausted_stmt = (
            update(EventDeadLetterModel)
            .where(
                EventDeadLetterModel.dead_letter_id == dead_letter_id,
                EventDeadLetterModel.redrive_attempt_count >= max_attempts,
                or_(
                    EventDeadLetterModel.status == "PENDING",
                    and_(
                        EventDeadLetterModel.status == "REDRIVING",
                        EventDeadLetterModel.locked_until <= now,
                    ),
                ),
            )
            .values(
                status="EXHAUSTED",
                locked_by=None,
                locked_until=None,
                lease_token=None,
                updated_at=func.clock_timestamp(),
            )
            .returning(EventDeadLetterModel.dead_letter_id)
        )

        await session.scalar(exhausted_stmt)

        claim_stmt = (
            select(EventDeadLetterModel)
            .where(
                EventDeadLetterModel.dead_letter_id == dead_letter_id,
                EventDeadLetterModel.redrive_attempt_count < max_attempts,
                or_(
                    EventDeadLetterModel.status == "PENDING",
                    and_(
                        EventDeadLetterModel.status == "REDRIVING",
                        EventDeadLetterModel.locked_until <= func.clock_timestamp(),
                    ),
                ),
            )
            .with_for_update(skip_locked=True)
        )

        record = await session.scalar(claim_stmt)

        if record is None:
            return None

        record.status = "REDRIVING"
        record.redrive_attempt_count += 1
        record.locked_by = worker_id
        record.locked_until = func.clock_timestamp() + lease_duration
        record.lease_token = uuid4()
        record.updated_at = func.clock_timestamp()

        await session.flush()

        await session.refresh(
            record,
            attribute_names=[
                "locked_until",
                "updated_at",
            ],
        )

        return record

    async def renew_lease(
        self,
        session: AsyncSession,
        *,
        dead_letter_id: UUID,
        lease_token: UUID,
        worker_id: str,
        lease_seconds: int = 60,
    ) -> bool:
        """Renew an active redrive lease owned by the calling worker."""
        self._validate_worker(worker_id)
        lease_duration = self._validate_lease(lease_seconds)

        stmt = (
            update(EventDeadLetterModel)
            .where(
                EventDeadLetterModel.dead_letter_id == dead_letter_id,
                EventDeadLetterModel.status == "REDRIVING",
                EventDeadLetterModel.lease_token == lease_token,
                EventDeadLetterModel.locked_by == worker_id,
                EventDeadLetterModel.locked_until > func.clock_timestamp(),
            )
            .values(
                locked_until=func.clock_timestamp() + lease_duration,
                updated_at=func.clock_timestamp(),
            )
            .returning(EventDeadLetterModel.dead_letter_id)
        )

        return (await session.scalar(stmt)) is not None

    async def mark_redriven(
        self,
        session: AsyncSession,
        *,
        dead_letter_id: UUID,
        lease_token: UUID,
        worker_id: str,
    ) -> bool:
        """Mark a record successfully republished using its valid lease.

        REDRIVEN means the event was successfully republished, not consumed.
        """
        self._validate_worker(worker_id)

        stmt = (
            update(EventDeadLetterModel)
            .where(
                EventDeadLetterModel.dead_letter_id == dead_letter_id,
                EventDeadLetterModel.status == "REDRIVING",
                EventDeadLetterModel.lease_token == lease_token,
                EventDeadLetterModel.locked_by == worker_id,
                EventDeadLetterModel.locked_until > func.clock_timestamp(),
            )
            .values(
                status="REDRIVEN",
                redriven_at=func.clock_timestamp(),
                locked_by=None,
                locked_until=None,
                lease_token=None,
                updated_at=func.clock_timestamp(),
            )
            .returning(EventDeadLetterModel.dead_letter_id)
        )

        return (await session.scalar(stmt)) is not None

    async def release(
        self,
        session: AsyncSession,
        *,
        dead_letter_id: UUID,
        lease_token: UUID,
        worker_id: str,
        max_attempts: int = 5,
    ) -> bool:
        """Release a failed redrive lease or exhaust the record."""
        self._validate_worker(worker_id)
        self._validate_max_attempts(max_attempts)

        stmt = (
            update(EventDeadLetterModel)
            .where(
                EventDeadLetterModel.dead_letter_id == dead_letter_id,
                EventDeadLetterModel.status == "REDRIVING",
                EventDeadLetterModel.lease_token == lease_token,
                EventDeadLetterModel.locked_by == worker_id,
                EventDeadLetterModel.locked_until > func.clock_timestamp(),
            )
            .values(
                status=case(
                    (
                        EventDeadLetterModel.redrive_attempt_count >= max_attempts,
                        "EXHAUSTED",
                    ),
                    else_="PENDING",
                ),
                locked_by=None,
                locked_until=None,
                lease_token=None,
                updated_at=func.clock_timestamp(),
            )
            .returning(EventDeadLetterModel.dead_letter_id)
        )

        return (await session.scalar(stmt)) is not None

    async def discard(
        self,
        session: AsyncSession,
        *,
        dead_letter_id: UUID,
        lease_token: UUID,
        worker_id: str,
    ) -> bool:
        """Explicitly discard a record owned by the calling worker."""
        self._validate_worker(worker_id)

        stmt = (
            update(EventDeadLetterModel)
            .where(
                EventDeadLetterModel.dead_letter_id == dead_letter_id,
                EventDeadLetterModel.status == "REDRIVING",
                EventDeadLetterModel.lease_token == lease_token,
                EventDeadLetterModel.locked_by == worker_id,
                EventDeadLetterModel.locked_until > func.clock_timestamp(),
            )
            .values(
                status="DISCARDED",
                locked_by=None,
                locked_until=None,
                lease_token=None,
                updated_at=func.clock_timestamp(),
            )
            .returning(EventDeadLetterModel.dead_letter_id)
        )

        return (await session.scalar(stmt)) is not None
