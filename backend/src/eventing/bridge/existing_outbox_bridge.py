"""Bridge between legacy outbox_events (ORDER_WORKFLOW) and the Event Bus.

(العقل المنظم للنقل)

مسؤوليات الملف:
1. اكتشاف الطلبات التي لديها أحداث غير منقولة في outbox_events.
2. ضمان إنشاء مسار ثابت (Route) لكل طلب عند أول حدث له.
3. قراءة الأحداث بالترتيب الصارم (last_bridged_sequence + 1) دون قفز أي حدث.
4. احترام حواجز الترحيل (Migration Barriers) وإيقاف الجسر للطلب مؤقتاً عند الحاجز.
5. تسجيل الحدث في event_publications دون تعديل حالة outbox_events (للحفاظ على عمل OutboxRelayWorker القديم).
6. عدم تنفيذ commit؛ ملكية المعاملة تعود للـ Worker المستدعي.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import timedelta

from sqlalchemy import and_, func, or_, select, update
from sqlalchemy.ext.asyncio import AsyncSession

from src.database.models import OutboxEventModel
from src.eventing.config.event_settings import (
    EventBusSettings,
    get_event_settings,
)
from src.eventing.persistence.models import (
    EventOrderRouteModel,
    EventPublicationModel,
)
from src.eventing.repositories.existing_outbox_repository import (
    ExistingOutboxRepository,
)
from src.eventing.repositories.publication_repository import (
    PublicationRepository,
)
from src.eventing.repositories.topology_repository import TopologyRepository
from src.eventing.topology.migration import TopologyMigrationManager
from src.eventing.topology.router import EventRouter


@dataclass(frozen=True, slots=True)
class OrderBridgeOutcome:
    """Result of bridging events for a single order."""

    order_id: str
    bridged_count: int
    held_by_barrier: bool


class ExistingOutboxBridge:
    """Register ORDER_WORKFLOW events for Event Bus publication."""

    def __init__(
        self,
        *,
        existing_outbox_repo: ExistingOutboxRepository | None = None,
        topology_repo: TopologyRepository | None = None,
        publication_repo: PublicationRepository | None = None,
        router: EventRouter | None = None,
        migration_manager: TopologyMigrationManager | None = None,
        settings: EventBusSettings | None = None,
    ) -> None:
        self._settings = settings or get_event_settings()
        self._existing_repo = (
            existing_outbox_repo or ExistingOutboxRepository()
        )
        self._topology_repo = topology_repo or TopologyRepository()
        self._publication_repo = publication_repo or PublicationRepository()
        self._router = router or EventRouter(self._topology_repo)
        self._migration_manager = migration_manager or TopologyMigrationManager(
            repository=self._topology_repo,
            router=self._router,
        )

    async def find_candidate_orders(
        self,
        session: AsyncSession,
        *,
        limit: int | None = None,
    ) -> list[str]:
        """Find orders with unregistered events eligible for bridging."""

        effective_limit = (
            limit if limit is not None else self._settings.bridge_batch_size
        )

        if (
            not isinstance(effective_limit, int)
            or isinstance(effective_limit, bool)
            or not 1 <= effective_limit <= 10000
        ):
            raise ValueError("limit must be between 1 and 10000")

        now = func.now()

        already_bridged = (
            select(EventPublicationModel.publication_id)
            .where(
                EventPublicationModel.source_type == "EXISTING_OUTBOX",
                EventPublicationModel.source_event_id
                == OutboxEventModel.event_id,
            )
            .exists()
        )

        route_eligible = or_(
            EventOrderRouteModel.order_id.is_(None),
            and_(
                EventOrderRouteModel.bridge_attempt_count
                < self._settings.max_attempts,
                EventOrderRouteModel.bridge_available_at <= now,
            ),
        )

        stmt = (
            select(OutboxEventModel.order_id)
            .outerjoin(
                EventOrderRouteModel,
                EventOrderRouteModel.order_id == OutboxEventModel.order_id,
            )
            .where(~already_bridged, route_eligible)
            .order_by(OutboxEventModel.created_at.asc())
            .limit(effective_limit * 5)
        )

        result = await session.execute(stmt)
        raw_order_ids = result.scalars().all()

        unique_orders = list(dict.fromkeys(raw_order_ids))
        return unique_orders[:effective_limit]

    async def _get_last_bridged_sequence(
        self,
        session: AsyncSession,
        order_id: str,
    ) -> int:
        """Return the highest registered sequence for an order."""

        stmt = select(
            func.coalesce(
                func.max(EventPublicationModel.aggregate_sequence),
                0,
            )
        ).where(
            EventPublicationModel.source_type == "EXISTING_OUTBOX",
            EventPublicationModel.order_id == order_id,
        )

        result = await session.scalar(stmt)
        return int(result or 0)

    async def bridge_single_order(
        self,
        session: AsyncSession,
        *,
        order_id: str,
        max_events_per_order: int | None = None,
    ) -> OrderBridgeOutcome:
        """Register contiguous order events within the caller's transaction."""

        if (
            not isinstance(order_id, str)
            or not order_id
            or not order_id.strip()
            or len(order_id) > 128
        ):
            raise ValueError("Invalid order_id")

        effective_max = (
            max_events_per_order
            if max_events_per_order is not None
            else self._settings.bridge_max_events_per_order
        )

        if (
            not isinstance(effective_max, int)
            or isinstance(effective_max, bool)
            or not 1 <= effective_max <= 1000
        ):
            raise ValueError(
                "max_events_per_order must be between 1 and 1000"
            )

        # Serialize bridge registration for this order.
        route = await self._topology_repo.get_order_route(
            session,
            order_id,
            for_update=True,
        )

        if route is None:
            shard_index = await self._router.calculate_new_order_shard(
                session,
                order_id,
            )
            route = await self._topology_repo.ensure_order_route(
                session,
                order_id=order_id,
                shard_index=shard_index,
            )

        if route.bridge_attempt_count >= self._settings.max_attempts:
            return OrderBridgeOutcome(order_id, 0, False)

        current_seq = await self._get_last_bridged_sequence(
            session,
            order_id,
        )

        bridged_count = 0

        for _ in range(effective_max):
            next_event = await self._existing_repo.get_next_event(
                session,
                order_id=order_id,
                after_sequence=current_seq,
            )

            if next_event is None:
                break

            destination = (
                await self._migration_manager.resolve_order_event_destination(
                    session,
                    order_id=order_id,
                    aggregate_sequence=next_event.aggregate_sequence,
                )
            )

            if destination is None:
                route.bridge_attempt_count = 0
                route.bridge_last_error = None
                await session.flush()

                return OrderBridgeOutcome(
                    order_id,
                    bridged_count,
                    True,
                )

            await self._publication_repo.create_or_get(
                session,
                source_type="EXISTING_OUTBOX",
                source_event_id=next_event.event_id,
                event_id=next_event.event_id,
                topology_version=destination.topology_version,
                routing_revision=destination.routing_revision,
                order_id=next_event.order_id,
                aggregate_sequence=next_event.aggregate_sequence,
            )

            current_seq = next_event.aggregate_sequence
            bridged_count += 1

        if bridged_count > 0 or route.bridge_attempt_count > 0:
            route.bridge_attempt_count = 0
            route.bridge_last_error = None
            await session.flush()

        return OrderBridgeOutcome(order_id, bridged_count, False)

    async def record_bridge_failure(
        self,
        session: AsyncSession,
        *,
        order_id: str,
        error: str,
        backoff_seconds: float,
    ) -> None:
        """Persist a retry delay after a bridge failure."""

        if (
            not isinstance(backoff_seconds, (int, float))
            or isinstance(backoff_seconds, bool)
            or backoff_seconds < 0
        ):
            raise ValueError("backoff_seconds must be non-negative")

        if not isinstance(error, str):
            raise ValueError("error must be a string")

        stmt = (
            update(EventOrderRouteModel)
            .where(EventOrderRouteModel.order_id == order_id)
            .values(
                bridge_attempt_count=(
                    EventOrderRouteModel.bridge_attempt_count + 1
                ),
                bridge_available_at=(
                    func.now() + timedelta(seconds=backoff_seconds)
                ),
                bridge_last_error=error[:2000],
                updated_at=func.now(),
            )
        )

        await session.execute(stmt)
