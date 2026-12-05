





"""Read-only repository for ORDER_WORKFLOW source events."""

from __future__ import annotations

from uuid import UUID

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from src.database.models import OutboxEventModel


class ExistingOutboxRepository:
    """Read existing order events without modifying their source lifecycle."""

    async def get_event(
        self,
        session: AsyncSession,
        *,
        event_id: UUID,
    ) -> OutboxEventModel | None:
        result = await session.execute(
            select(OutboxEventModel).where(
                OutboxEventModel.event_id == event_id
            )
        )
        return result.scalar_one_or_none()

    async def get_next_event(
        self,
        session: AsyncSession,
        *,
        order_id: str,
        after_sequence: int,
        through_sequence: int | None = None,
    ) -> OutboxEventModel | None:
        """Return exactly the next sequence; never skip a missing event."""

        if not order_id or not order_id.strip() or len(order_id) > 128:
            raise ValueError("Invalid order_id")

        if after_sequence < 0:
            raise ValueError("after_sequence cannot be negative")

        next_sequence = after_sequence + 1

        statement = select(OutboxEventModel).where(
            OutboxEventModel.order_id == order_id,
            OutboxEventModel.aggregate_sequence == next_sequence,
        )

        if through_sequence is not None:
            if through_sequence < 0:
                raise ValueError("through_sequence cannot be negative")

            if next_sequence > through_sequence:
                return None

        result = await session.execute(statement)
        return result.scalar_one_or_none()

    async def get_events_after(
        self,
        session: AsyncSession,
        *,
        order_id: str,
        after_sequence: int,
        limit: int = 100,
        through_sequence: int | None = None,
    ) -> list[OutboxEventModel]:
        """Read ordered source events; callers must verify sequence continuity."""

        if not order_id or not order_id.strip() or len(order_id) > 128:
            raise ValueError("Invalid order_id")

        if after_sequence < 0:
            raise ValueError("after_sequence cannot be negative")

        if not 1 <= limit <= 1000:
            raise ValueError("limit must be between 1 and 1000")

        if through_sequence is not None:
            if through_sequence < 0:
                raise ValueError("through_sequence cannot be negative")

            if through_sequence <= after_sequence:
                return []

        statement = (
            select(OutboxEventModel)
            .where(
                OutboxEventModel.order_id == order_id,
                OutboxEventModel.aggregate_sequence > after_sequence,
            )
            .order_by(OutboxEventModel.aggregate_sequence)
            .limit(limit)
        )

        if through_sequence is not None:
            statement = statement.where(
                OutboxEventModel.aggregate_sequence <= through_sequence
            )

        result = await session.execute(statement)
        return list(result.scalars().all())
