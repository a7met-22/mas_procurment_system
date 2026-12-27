
"""مسؤوليته إدارة domain_event_outbox 
فقط: الإدراج المتكرر بأمان، حجز الأحداث بالتزامن، وتجديد/إنهاء المحاولات باستخدام 
Lease Token وFencing."""


from __future__ import annotations

from datetime import timedelta
from typing import Any
from uuid import UUID

from sqlalchemy import and_, func, or_, select, update
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession

from src.eventing.persistence.models import (
    DomainEventOutboxModel,
    EventPublicationModel,
)


class DomainOutboxRepository:
    """Repository for durable SYSTEM_DOMAIN event outbox operations."""

    @staticmethod
    def _validate_worker(worker_id: str) -> None:
        if not worker_id or not worker_id.strip() or len(worker_id) > 128:
            raise ValueError("Invalid worker_id")

    async def enqueue(
        self,
        session: AsyncSession,
        *,
        event_id: UUID,
        event_type: str,
        producer: str,
        payload: dict[str, Any],
        schema_version: int = 1,
        correlation_id: str | None = None,
    ) -> DomainEventOutboxModel:
        """Insert an event idempotently inside the caller's transaction."""

        if not event_type.strip() or len(event_type) > 128:
            raise ValueError("Invalid event_type")

        if not producer.strip() or len(producer) > 128:
            raise ValueError("Invalid producer")

        if not isinstance(payload, dict):
            raise ValueError("payload must be a dictionary")

        if schema_version < 1:
            raise ValueError("schema_version must be positive")

        if correlation_id is not None and len(correlation_id) > 128:
            raise ValueError("correlation_id exceeds maximum length")

        statement = (
            insert(DomainEventOutboxModel)
            .values(
                event_id=event_id,
                event_type=event_type,
                event_scope="SYSTEM_DOMAIN",
                producer=producer,
                schema_version=schema_version,
                payload=payload,
                correlation_id=correlation_id,
                status="PENDING",
            )
            .on_conflict_do_nothing(
                index_elements=[DomainEventOutboxModel.event_id]
            )
            .returning(DomainEventOutboxModel.event_id)
        )

        result = await session.execute(statement)
        inserted_id = result.scalar_one_or_none()

        if inserted_id is not None:
            await session.flush()

            created = await session.get(DomainEventOutboxModel, event_id)
            if created is None:
                raise RuntimeError("Inserted event could not be retrieved")

            return created

        existing_result = await session.execute(
            select(DomainEventOutboxModel).where(
                DomainEventOutboxModel.event_id == event_id
            )
        )
        existing = existing_result.scalar_one_or_none()

        if existing is None:
            raise RuntimeError("Event conflict occurred but existing event was not found")

        if (
            existing.event_type != event_type
            or existing.producer != producer
            or existing.schema_version != schema_version
            or existing.payload != payload
            or existing.correlation_id != correlation_id
        ):
            raise ValueError(
                "Idempotency conflict: event_id already exists with different content"
            )

        return existing

    async def claim_batch(
        self,
        session: AsyncSession,
        *,
        worker_id: str,
        batch_size: int = 100,
        lease_seconds: int = 30,
    ) -> list[DomainEventOutboxModel]:
        """Claim pending or expired events using SKIP LOCKED and fencing tokens."""

        self._validate_worker(worker_id)

        if not 1 <= batch_size <= 1000:
            raise ValueError("batch_size must be between 1 and 1000")

        if lease_seconds < 1:
            raise ValueError("lease_seconds must be positive")

        now = func.clock_timestamp()

        candidates = (
            select(DomainEventOutboxModel.event_id)
            .where(
                or_(
                    and_(
                        DomainEventOutboxModel.status == "PENDING",
                        DomainEventOutboxModel.available_at <= now,
                    ),
                    and_(
                        DomainEventOutboxModel.status == "PROCESSING",
                        DomainEventOutboxModel.locked_until <= now,
                    ),
                )
            )
            .order_by(
                DomainEventOutboxModel.available_at,
                DomainEventOutboxModel.created_at,
                DomainEventOutboxModel.event_id,
            )
            .limit(batch_size)
            .with_for_update(skip_locked=True)
            .cte("candidate_events")
        )

        statement = (
            update(DomainEventOutboxModel)
            .where(
                DomainEventOutboxModel.event_id.in_(
                    select(candidates.c.event_id)
                )
            )
            .values(
                status="PROCESSING",
                attempt_count=DomainEventOutboxModel.attempt_count + 1,
                locked_by=worker_id,
                locked_until=now + timedelta(seconds=lease_seconds),
                lease_token=func.gen_random_uuid(),
            )
            .returning(DomainEventOutboxModel)
        )

        result = await session.execute(statement)
        return list(result.scalars().all())

    async def mark_published(
        self,
        session: AsyncSession,
        *,
        event_id: UUID,
        worker_id: str,
        lease_token: UUID,
    ) -> bool:
        """
        Mark source as published only after durable publication state exists.
        Publication record and source update must share the same transaction.
        """

        self._validate_worker(worker_id)

        await session.flush()

        durable_publication = select(EventPublicationModel.publication_id).where(
            EventPublicationModel.source_type == "DOMAIN_OUTBOX",
            EventPublicationModel.source_event_id == event_id,
            EventPublicationModel.event_id == event_id,
            EventPublicationModel.status == "PUBLISHED",
        ).exists()

        statement = (
            update(DomainEventOutboxModel)
            .where(
                DomainEventOutboxModel.event_id == event_id,
                DomainEventOutboxModel.status == "PROCESSING",
                DomainEventOutboxModel.locked_by == worker_id,
                DomainEventOutboxModel.lease_token == lease_token,
                DomainEventOutboxModel.locked_until
                > func.clock_timestamp(),
                durable_publication,
            )
            .values(
                status="PUBLISHED",
                published_at=func.now(),
                locked_by=None,
                locked_until=None,
                lease_token=None,
                last_error=None,
            )
            .returning(DomainEventOutboxModel.event_id)
        )

        result = await session.execute(statement)
        return result.scalar_one_or_none() is not None

    async def schedule_retry(
        self,
        session: AsyncSession,
        *,
        event_id: UUID,
        worker_id: str,
        lease_token: UUID,
        retry_delay_seconds: int,
        error: str,
    ) -> bool:
        """Release an event for retry if the worker still owns its lease."""

        self._validate_worker(worker_id)

        if retry_delay_seconds < 0:
            raise ValueError("retry_delay_seconds cannot be negative")

        statement = (
            update(DomainEventOutboxModel)
            .where(
                DomainEventOutboxModel.locked_until > func.clock_timestamp(),
                DomainEventOutboxModel.event_id == event_id,
                DomainEventOutboxModel.status == "PROCESSING",
                DomainEventOutboxModel.locked_by == worker_id,
                DomainEventOutboxModel.lease_token == lease_token,
            )
            .values(
                status="PENDING",
                available_at=func.now() + timedelta(
                    seconds=retry_delay_seconds
                ),
                locked_by=None,
                locked_until=None,
                lease_token=None,
                last_error=error[:4000],
            )
            .returning(DomainEventOutboxModel.event_id)
        )

        result = await session.execute(statement)
        return result.scalar_one_or_none() is not None

    async def mark_dead(
        self,
        session: AsyncSession,
        *,
        event_id: UUID,
        worker_id: str,
        lease_token: UUID,
        error: str,
        max_attempts: int,
    ) -> bool:
        """Move an exhausted event to DEAD using lease ownership verification."""

        self._validate_worker(worker_id)

        if max_attempts < 1:
            raise ValueError("max_attempts must be positive")

        statement = (
            update(DomainEventOutboxModel)
            .where(
                DomainEventOutboxModel.locked_until > func.clock_timestamp(),
                DomainEventOutboxModel.event_id == event_id,
                DomainEventOutboxModel.status == "PROCESSING",
                DomainEventOutboxModel.locked_by == worker_id,
                DomainEventOutboxModel.lease_token == lease_token,
                DomainEventOutboxModel.attempt_count >= max_attempts,
            )
            .values(
                status="DEAD",
                locked_by=None,
                locked_until=None,
                lease_token=None,
                last_error=error[:4000],
            )
            .returning(DomainEventOutboxModel.event_id)
        )

        result = await session.execute(statement)
        return result.scalar_one_or_none() is not None

    async def get_by_id(
        self,
        session: AsyncSession,
        event_id: UUID,
    ) -> DomainEventOutboxModel | None:
        result = await session.execute(
            select(DomainEventOutboxModel).where(
                DomainEventOutboxModel.event_id == event_id
            )
        )
        return result.scalar_one_or_none()
