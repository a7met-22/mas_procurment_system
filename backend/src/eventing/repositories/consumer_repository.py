
"""مسؤوليات الملف:
1. ضمان Idempotency باستخدام (consumer_group, event_id).
2. منع أكثر من Worker من معالجة نفس الحدث بالتزامن.
3. استخدام Lease Token لمنع Worker قديم من تعديل نتيجة Worker أحدث.
4. استعادة المعالجة بعد انتهاء الـ Lease.
5. منع إعادة تنفيذ الأحداث التي وصلت إلى PROCESSED.
6. دعم max_attempts وإعادة المحاولة."""


from __future__ import annotations

import hashlib
import re
from dataclasses import dataclass
from datetime import timedelta
from typing import Literal
from uuid import UUID, uuid4

from sqlalchemy import func, select , update
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession


from src.eventing.persistence.models import EventConsumerReceiptModel


ReceiptStatus = Literal[
    "CLAIMED",
    "BUSY",
    "ALREADY_PROCESSED",
    "EXHAUSTED",
]


@dataclass(frozen=True, slots=True)
class ConsumerClaimResult:
    status: ReceiptStatus
    receipt_id: UUID | None = None
    lease_token: UUID | None = None
    attempt_count: int = 0

    @property
    def claimed(self) -> bool:
        return self.status == "CLAIMED"


class ConsumerRepository:
    _HASH_PATTERN = re.compile(r"^[a-f0-9]{64}$")
    _MAX_WORKER_ID_LENGTH = 128
    _MAX_ERROR_LENGTH = 4000

    @staticmethod
    def calculate_payload_hash(payload: bytes) -> str:
        if not isinstance(payload, bytes):
            raise TypeError("Payload must be bytes.")

        return hashlib.sha256(payload).hexdigest()

    @classmethod
    def _validate_hash(cls, payload_hash: str) -> None:
        if not isinstance(payload_hash, str):
            raise TypeError("Payload hash must be a string.")

        if not cls._HASH_PATTERN.fullmatch(payload_hash):
            raise ValueError("Invalid SHA-256 payload hash.")

    @staticmethod
    def _validate_identity(
        consumer_group: str,
        event_id: UUID,
    ) -> None:
        if (
            not isinstance(consumer_group, str)
            or not consumer_group.strip()
            or len(consumer_group) > 128
        ):
            raise ValueError("Invalid consumer group.")

        if not isinstance(event_id, UUID):
            raise TypeError("event_id must be a UUID.")

    @classmethod
    def _validate_worker(cls, worker_id: str) -> None:
        if (
            not isinstance(worker_id, str)
            or not worker_id.strip()
            or len(worker_id) > cls._MAX_WORKER_ID_LENGTH
        ):
            raise ValueError("Invalid worker ID.")

    @staticmethod
    def _validate_positive_integer(value: int, name: str) -> None:
        if isinstance(value, bool) or not isinstance(value, int) or value <= 0:
            raise ValueError(f"{name} must be a positive integer.")

    @classmethod
    def _lease_duration(cls, lease_seconds: int) -> timedelta:
        cls._validate_positive_integer(lease_seconds, "lease_seconds")
        return timedelta(seconds=lease_seconds)

    @classmethod
    def _validate_max_attempts(cls, max_attempts: int) -> None:
        cls._validate_positive_integer(max_attempts, "max_attempts")

    @staticmethod
    def _result(
        status: ReceiptStatus,
        receipt: EventConsumerReceiptModel | None = None,
        lease_token: UUID | None = None,
    ) -> ConsumerClaimResult:
        return ConsumerClaimResult(
            status=status,
            receipt_id=receipt.receipt_id if receipt else None,
            lease_token=lease_token,
            attempt_count=receipt.attempt_count if receipt else 0,
        )

    async def claim(
        self,
        session: AsyncSession,
        consumer_group: str,
        event_id: UUID,
        payload_hash: str,
        worker_id: str,
        lease_seconds: int = 60,
        max_attempts: int = 5,
    ) -> ConsumerClaimResult:
        """Atomically claim a new receipt or reclaim an expired lease."""

        self._validate_identity(consumer_group, event_id)
        self._validate_hash(payload_hash)
        self._validate_worker(worker_id)
        lease_duration = self._lease_duration(lease_seconds)
        self._validate_max_attempts(max_attempts)

        new_token = uuid4()

        statement = (
            insert(EventConsumerReceiptModel)
            .values(
                consumer_group=consumer_group,
                event_id=event_id,
                payload_hash=payload_hash,
                status="PROCESSING",
                attempt_count=1,
                locked_by=worker_id,
                locked_until=func.clock_timestamp() + lease_duration,
                lease_token=new_token,
                created_at=func.clock_timestamp(),
                updated_at=func.clock_timestamp(),
            )
            .on_conflict_do_nothing(
                constraint="uq_event_consumer_receipt"
            )
            .returning(EventConsumerReceiptModel.receipt_id)
        )

        inserted_id = await session.scalar(statement)

        if inserted_id is not None:
            receipt = await session.get(
                EventConsumerReceiptModel,
                inserted_id,
            )
            if receipt is None:
                raise RuntimeError("Inserted consumer receipt disappeared.")

            return self._result("CLAIMED", receipt, new_token)

        receipt = await session.scalar(
            select(EventConsumerReceiptModel)
            .where(
                EventConsumerReceiptModel.consumer_group == consumer_group,
                EventConsumerReceiptModel.event_id == event_id,
            )
            .with_for_update()
        )

        # The conflicting transaction may have rolled back.
        # The caller can safely retry this claim.
        if receipt is None:
            return self._result("BUSY")

        if receipt.payload_hash != payload_hash:
            raise ValueError(
                "Event ID was reused with a different payload."
            )

        if receipt.status == "PROCESSED":
            return self._result("ALREADY_PROCESSED", receipt)

        if receipt.status not in ("PROCESSING", "FAILED"):
            raise RuntimeError(
                f"Unexpected consumer receipt status: {receipt.status}"
            )

        lease_expired = True

        if receipt.status == "PROCESSING":
            lease_expired = bool(
                await session.scalar(
                    select(
                        EventConsumerReceiptModel.locked_until
                        <= func.clock_timestamp()
                    ).where(
                        EventConsumerReceiptModel.receipt_id
                        == receipt.receipt_id
                    )
                )
            )

            if not lease_expired:
                return self._result("BUSY", receipt)

        if receipt.attempt_count >= max_attempts:
            # A PROCESSING receipt with an expired lease must not
            # remain permanently PROCESSING after exhausting retries.
            if receipt.status == "PROCESSING":
                receipt.status = "FAILED"
                receipt.locked_by = None
                receipt.locked_until = None
                receipt.lease_token = None
                receipt.last_error = "Maximum processing attempts exhausted."
                receipt.updated_at = func.clock_timestamp()
                await session.flush()

            return self._result("EXHAUSTED", receipt)

        receipt.status = "PROCESSING"
        receipt.attempt_count += 1
        receipt.locked_by = worker_id
        receipt.locked_until = func.clock_timestamp() + lease_duration
        receipt.lease_token = new_token
        receipt.last_error = None
        receipt.updated_at = func.clock_timestamp()

        await session.flush()

        return self._result("CLAIMED", receipt, new_token)

    async def renew_lease(
        self,
        session: AsyncSession,
        receipt_id: UUID,
        lease_token: UUID,
        worker_id: str,
        lease_seconds: int = 60,
    ) -> bool:
        """Renew a lease only while the current owner still holds it."""

        self._validate_worker(worker_id)
        lease_duration = self._lease_duration(lease_seconds)

        result = await session.execute(
            (
                update(EventConsumerReceiptModel)
                .where(
                    EventConsumerReceiptModel.receipt_id == receipt_id,
                    EventConsumerReceiptModel.status == "PROCESSING",
                    EventConsumerReceiptModel.lease_token == lease_token,
                    EventConsumerReceiptModel.locked_by == worker_id,
                    EventConsumerReceiptModel.locked_until
                    > func.clock_timestamp(),
                )
                .values(
                    locked_until=func.clock_timestamp() + lease_duration,
                    updated_at=func.clock_timestamp(),
                )
            )
        )

        return result.rowcount == 1

    async def mark_processed(
        self,
        session: AsyncSession,
        receipt_id: UUID,
        lease_token: UUID,
        worker_id: str,
    ) -> bool:
        """Complete processing if the worker still owns a valid lease."""

        self._validate_worker(worker_id)

        result = await session.execute(
            (
                update(EventConsumerReceiptModel)
                .where(
                    EventConsumerReceiptModel.receipt_id == receipt_id,
                    EventConsumerReceiptModel.status == "PROCESSING",
                    EventConsumerReceiptModel.lease_token == lease_token,
                    EventConsumerReceiptModel.locked_by == worker_id,
                    EventConsumerReceiptModel.locked_until
                    > func.clock_timestamp(),
                )
                .values(
                    status="PROCESSED",
                    processed_at=func.clock_timestamp(),
                    locked_by=None,
                    locked_until=None,
                    lease_token=None,
                    last_error=None,
                    updated_at=func.clock_timestamp(),
                )
            )
        )

        return result.rowcount == 1

    async def mark_failed(
        self,
        session: AsyncSession,
        receipt_id: UUID,
        lease_token: UUID,
        worker_id: str,
        error: str,
    ) -> bool:
        """Mark processing as failed if the worker still owns a valid lease."""

        self._validate_worker(worker_id)

        if not isinstance(error, str):
            raise TypeError("error must be a string.")

        safe_error = error[: self._MAX_ERROR_LENGTH]

        result = await session.execute(
            (
                update(EventConsumerReceiptModel)
                .where(
                    EventConsumerReceiptModel.receipt_id == receipt_id,
                    EventConsumerReceiptModel.status == "PROCESSING",
                    EventConsumerReceiptModel.lease_token == lease_token,
                    EventConsumerReceiptModel.locked_by == worker_id,
                    EventConsumerReceiptModel.locked_until
                    > func.clock_timestamp(),
                )
                .values(
                    status="FAILED",
                    locked_by=None,
                    locked_until=None,
                    lease_token=None,
                    last_error=safe_error,
                    updated_at=func.clock_timestamp(),
                )
            )
        )

        return result.rowcount == 1

    async def get_receipt(
        self,
        session: AsyncSession,
        consumer_group: str,
        event_id: UUID,
    ) -> EventConsumerReceiptModel | None:
        """Retrieve a receipt by its idempotency identity."""

        self._validate_identity(consumer_group, event_id)

        return await session.scalar(
            select(EventConsumerReceiptModel).where(
                EventConsumerReceiptModel.consumer_group == consumer_group,
                EventConsumerReceiptModel.event_id == event_id,
            )
        )
