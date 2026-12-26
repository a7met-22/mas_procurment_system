


"""Coordinates per-order topology migration with sequence barriers.
ينشئ Migration Job بين إصدارين من الـTopology.

يتحقق من وجود الإصدارين وصلاحية حالتهما.

ينقل الطلب إلى MIGRATING مع حفظ آخر Sequence منشور كـBarrier.

لا يسمح بإكمال الترحيل إلا بعد تأكيد وصول الـBarrier.

يعتمد على Repository وRouter دون تنفيذ commit."""



from __future__ import annotations

from datetime import datetime
from uuid import UUID

from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession

from src.database.models import OrderModel
from src.eventing.persistence.models import (
    EventOrderRouteModel,
    EventTopologyMigrationModel,
)
from src.eventing.repositories.topology_repository import TopologyRepository
from src.eventing.topology.router import EventRouter


class TopologyMigrationManager:
    """Coordinate topology migration without prematurely changing active routes."""

    def __init__(
        self,
        repository: TopologyRepository | None = None,
        router: EventRouter | None = None,
    ) -> None:
        self._repository = repository or TopologyRepository()
        self._router = router or EventRouter(self._repository)

    
    async def resolve_order_event_destination(
        self,
        session: AsyncSession,
        *,
        order_id: str,
        aggregate_sequence: int,
    ):
        """Resolve whether an order event can be published during migration."""

        if not order_id or not order_id.strip() or len(order_id) > 128:
            raise ValueError("Invalid order_id")

        if (
            not isinstance(aggregate_sequence, int)
            or isinstance(aggregate_sequence, bool)
            or aggregate_sequence < 1
        ):
            raise ValueError("aggregate_sequence must be positive")

        route = await self._router.resolve_order_route(
            session,
            order_id,
        )

        if route.migration_state == "MIGRATING":
            barrier = route.migration_barrier_sequence

            if barrier is None:
                raise RuntimeError("Migration barrier is missing")

            if aggregate_sequence > barrier:
                return None

        return route
    

    async def create_migration(
        self,
        session: AsyncSession,
        *,
        source_topology_version: int,
        target_topology_version: int,
        total_orders: int = 0,
    ) -> EventTopologyMigrationModel:
        """Create a migration between an existing source and active target."""

        if source_topology_version == target_topology_version:
            raise ValueError("Source and target topology versions must differ")

        if total_orders < 0:
            raise ValueError("total_orders cannot be negative")

        # Lock topology rows in deterministic order to prevent deadlocks.
        versions = sorted(
            (source_topology_version, target_topology_version)
        )
        topologies = {}

        for version in versions:
            topology = await self._repository.get_topology(
                session,
                version,
                for_update=True,
            )
            if topology is None:
                raise ValueError(f"Topology {version} does not exist")
            topologies[version] = topology

        source = topologies[source_topology_version]
        target = topologies[target_topology_version]

        if source.status not in {"ACTIVE", "MIGRATING"}:
            raise ValueError("Source topology is not available for migration")

        if target.status != "ACTIVE":
            raise ValueError("Target topology must be ACTIVE")

        return await self._repository.create_migration(
            session,
            source_topology_version=source_topology_version,
            target_topology_version=target_topology_version,
            total_orders=total_orders,
        )

    async def begin_order_migration(
        self,
        session: AsyncSession,
        *,
        migration_id: UUID,
        order_id: str,
    ) -> EventOrderRouteModel:
        """Capture a stable order sequence and prepare its target route."""

        if not order_id or not order_id.strip() or len(order_id) > 128:
            raise ValueError("Invalid order_id")

        # Read migration metadata first without locking it.
        migration_snapshot = await self._repository.get_migration(
            session,
            migration_id,
        )
        if migration_snapshot is None:
            raise ValueError("Migration does not exist")

        # All business writers must lock this same order row before
        # incrementing last_aggregate_sequence.
        order_result = await session.execute(
            select(OrderModel)
            .where(OrderModel.order_id == order_id)
            .with_for_update()
        )
        order = order_result.scalar_one_or_none()

        if order is None:
            raise ValueError("Order does not exist")

        # Lock order -> migration -> route consistently.
        migration = await self._repository.get_migration(
            session,
            migration_id,
            for_update=True,
        )
        if migration is None:
            raise ValueError("Migration does not exist")

        if migration.status not in {"PENDING", "RUNNING"}:
            raise ValueError(
                f"Cannot add orders to migration with status {migration.status}"
            )

        route = await self._repository.get_order_route(
            session,
            order_id,
            for_update=True,
        )
        if route is None:
            raise ValueError("Order route does not exist")

        # Idempotent retry: the same migration may safely resume this order.
        if route.migration_state == "MIGRATING":
            if route.migration_id == migration_id:
                return route
            raise ValueError("Order is already part of another migration")

        if route.topology_version != migration.source_topology_version:
            raise ValueError("Order route does not belong to migration source")

        target = await self._repository.get_topology(
            session,
            migration.target_topology_version,
        )
        if target is None or target.status != "ACTIVE":
            raise ValueError("Migration target topology is not ACTIVE")

        target_shard = self._router.calculate_shard(
            order_id,
            shard_count=target.shard_count,
            hash_algorithm=target.hash_algorithm,
            hash_version=target.hash_version,
        )

        # Capture the barrier while holding the order lock.
        barrier_sequence = order.last_aggregate_sequence

        if route.last_published_sequence > barrier_sequence:
            raise RuntimeError(
                "Published sequence exceeds the order aggregate sequence"
            )

        migrated_route = await self._repository.begin_order_route_migration(
            session,
            order_id=order_id,
            target_topology_version=migration.target_topology_version,
            target_shard_index=target_shard,
            migration_barrier_sequence=barrier_sequence,
            migration_id=migration_id,
        )

        if migration.status == "PENDING":
            migration.status = "RUNNING"
            migration.started_at = func.now()

        migration.updated_at = func.now()

        await session.flush()
        return migrated_route

    async def complete_order_migration(
        self,
        session: AsyncSession,
        *,
        order_id: str,
    ) -> EventOrderRouteModel:
        """Cut over an order only after its complete barrier is published."""

        if not order_id or not order_id.strip() or len(order_id) > 128:
            raise ValueError("Invalid order_id")

        # Serialize completion with business writes and migration start.
        order_result = await session.execute(
            select(OrderModel)
            .where(OrderModel.order_id == order_id)
            .with_for_update()
        )
        order = order_result.scalar_one_or_none()

        if order is None:
            raise ValueError("Order does not exist")

        # Read route to discover the migration ID, then lock in the
        # consistent order -> migration -> route.
        route_snapshot = await self._repository.get_order_route(
            session,
            order_id,
        )
        if route_snapshot is None:
            raise ValueError("Order route does not exist")

        if route_snapshot.migration_state == "STABLE":
            return route_snapshot

        migration_id = route_snapshot.migration_id
        if migration_id is None:
            raise RuntimeError("Migrating route has no migration_id")

        migration = await self._repository.get_migration(
            session,
            migration_id,
            for_update=True,
        )
        if migration is None:
            raise RuntimeError("Referenced migration does not exist")

        route = await self._repository.get_order_route(
            session,
            order_id,
            for_update=True,
        )
        if route is None:
            raise RuntimeError("Order route disappeared during migration")

        if route.migration_state != "MIGRATING":
            raise RuntimeError("Order route migration state changed unexpectedly")

        if route.migration_id != migration_id:
            raise RuntimeError("Order route migration ownership changed")

        if route.migration_barrier_sequence is None:
            raise RuntimeError("Migration barrier is missing")

        if route.last_published_sequence < route.migration_barrier_sequence:
            raise RuntimeError(
                "Cannot cut over before all events through the barrier "
                "are durably published"
            )

        if migration.status not in {"RUNNING", "PENDING"}:
            raise ValueError(
                f"Cannot complete order for migration status {migration.status}"
            )

        completed_route = await self._repository.complete_order_route_migration(
            session,
            order_id,
            migration_id=migration_id,
        )

        migration.migrated_orders += 1
        migration.updated_at = func.now()

        if (
            migration.total_orders > 0
            and migration.migrated_orders >= migration.total_orders
        ):
            migration.status = "COMPLETED"
            migration.completed_at = func.now()

        await session.flush()
        return completed_route

    async def get_migration(
        self,
        session: AsyncSession,
        migration_id: UUID,
        *,
        for_update: bool = False,
    ) -> EventTopologyMigrationModel | None:
        """Retrieve migration state."""

        return await self._repository.get_migration(
            session,
            migration_id,
            for_update=for_update,
        )
