
"""مسؤول عن إدارة إصدارات الـTopology وتوزيع الطلبات عليها، مع حماية التزامن ومنع إنشاء Routing غير صالح."""


from __future__ import annotations

from typing import Any
from uuid import UUID

from sqlalchemy import func, select
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession

from src.eventing.persistence.models import (
    EventOrderRouteModel,
    EventTopologyMigrationModel,
    EventTopologyModel,
)


class TopologyRepository:
    """Persistence operations for event topology and order routing."""

    async def create_topology(
        self,
        session: AsyncSession,
        *,
        topology_version: int,
        shard_count: int,
        stream_prefix: str,
        config: dict[str, Any] | None = None,
        hash_algorithm: str = "CRC32",
        hash_version: int = 1,
    ) -> EventTopologyModel:
        if not 1 <= shard_count <= 256:
            raise ValueError("shard_count must be between 1 and 256")

        if topology_version < 1:
            raise ValueError("topology_version must be positive")

        if not stream_prefix or not stream_prefix.strip():
            raise ValueError("stream_prefix cannot be empty")

        if hash_algorithm != "CRC32":
            raise ValueError("Unsupported hash algorithm")

        if hash_version < 1:
            raise ValueError("hash_version must be positive")

        topology = EventTopologyModel(
            topology_version=topology_version,
            status="DRAFT",
            shard_count=shard_count,
            hash_algorithm=hash_algorithm,
            hash_version=hash_version,
            stream_prefix=stream_prefix,
            config=config or {},
        )

        session.add(topology)
        await session.flush()

        return topology

    async def get_topology(
        self,
        session: AsyncSession,
        topology_version: int,
        *,
        for_update: bool = False,
    ) -> EventTopologyModel | None:
        statement = select(EventTopologyModel).where(
            EventTopologyModel.topology_version == topology_version
        )

        if for_update:
            statement = statement.with_for_update()

        result = await session.execute(statement)
        return result.scalar_one_or_none()

    async def get_active_topology(
        self,
        session: AsyncSession,
        *,
        for_update: bool = False,
    ) -> EventTopologyModel | None:
        statement = select(EventTopologyModel).where(
            EventTopologyModel.status == "ACTIVE"
        )

        if for_update:
            statement = statement.with_for_update()

        result = await session.execute(statement)
        return result.scalar_one_or_none()

    async def activate_topology(
        self,
        session: AsyncSession,
        topology_version: int,
    ) -> EventTopologyModel:
        target = await self.get_topology(
            session,
            topology_version,
            for_update=True,
        )

        if target is None:
            raise ValueError("Target topology does not exist")

        if target.status not in {"DRAFT", "MIGRATING"}:
            raise ValueError(
                f"Cannot activate topology with status {target.status}"
            )

        active = await self.get_active_topology(
            session,
            for_update=True,
        )

        if active is not None and active.topology_version != topology_version:
            active.status = "MIGRATING"

        target.status = "ACTIVE"
        target.activated_at = func.now()

        await session.flush()
        return target

    async def ensure_order_route(
        self,
        session: AsyncSession,
        *,
        order_id: str,
        shard_index: int,
    ) -> EventOrderRouteModel:
        """Create a route once without overwriting an existing assignment."""

        if not order_id or not order_id.strip() or len(order_id) > 128:
            raise ValueError("Invalid order_id")

        topology = await self.get_active_topology(
            session,
            for_update=True,
        )

        if topology is None:
            raise ValueError("No active event topology configured")

        if not 0 <= shard_index < topology.shard_count:
            raise ValueError("shard_index is outside the active topology")

        statement = (
            insert(EventOrderRouteModel)
            .values(
                order_id=order_id,
                topology_version=topology.topology_version,
                shard_index=shard_index,
                routing_revision=1,
                migration_state="STABLE",
                last_published_sequence=0,
            )
            .on_conflict_do_nothing(
                index_elements=[EventOrderRouteModel.order_id]
            )
        )

        await session.execute(statement)

        result = await session.execute(
            select(EventOrderRouteModel)
            .where(EventOrderRouteModel.order_id == order_id)
            .with_for_update()
        )

        route = result.scalar_one_or_none()

        if route is None:
            raise RuntimeError("Order route creation failed")

        return route

    async def get_order_route(
        self,
        session: AsyncSession,
        order_id: str,
        *,
        for_update: bool = False,
    ) -> EventOrderRouteModel | None:
        statement = select(EventOrderRouteModel).where(
            EventOrderRouteModel.order_id == order_id
        )

        if for_update:
            statement = statement.with_for_update()

        result = await session.execute(statement)
        return result.scalar_one_or_none()

    async def begin_order_route_migration(
        self,
        session: AsyncSession,
        *,
        order_id: str,
        target_topology_version: int,
        target_shard_index: int,
        migration_barrier_sequence: int,
        migration_id: UUID,
    ) -> EventOrderRouteModel:
        """Record a target route while preserving the current source route."""

        if not order_id or not order_id.strip() or len(order_id) > 128:
            raise ValueError("Invalid order_id")

        if migration_barrier_sequence < 0:
            raise ValueError("Migration barrier cannot be negative")

        route = await self.get_order_route(
            session,
            order_id,
            for_update=True,
        )

        if route is None:
            raise ValueError("Order route does not exist")

        if route.migration_state != "STABLE":
            raise ValueError("Order route is already migrating")

        migration = await self.get_migration(
            session,
            migration_id,
        )

        if migration is None:
            raise ValueError("Migration does not exist")

        if migration.status not in {"PENDING", "RUNNING"}:
            raise ValueError("Migration is not active")

        if migration.target_topology_version != target_topology_version:
            raise ValueError("Target topology does not match migration")

        if route.topology_version != migration.source_topology_version:
            raise ValueError("Order route does not belong to migration source")

        target = await self.get_topology(
            session,
            target_topology_version,
        )

        if target is None or target.status != "ACTIVE":
            raise ValueError("Target topology is not ACTIVE")

        if not 0 <= target_shard_index < target.shard_count:
            raise ValueError("Target shard index is invalid")

        if target_topology_version == route.topology_version:
            raise ValueError("Source and target topology are identical")

        if migration_barrier_sequence < route.last_published_sequence:
            raise ValueError("Migration barrier precedes published sequence")

        # Keep topology_version and shard_index unchanged until cutover.
        route.target_topology_version = target_topology_version
        route.target_shard_index = target_shard_index
        route.migration_barrier_sequence = migration_barrier_sequence
        route.migration_id = migration_id
        route.migration_state = "MIGRATING"
        route.updated_at = func.now()

        await session.flush()
        return route

    async def complete_order_route_migration(
        self,
        session: AsyncSession,
        order_id: str,
        *,
        migration_id: UUID,
    ) -> EventOrderRouteModel:
        """Atomically switch to the target route after barrier publication."""

        route = await self.get_order_route(
            session,
            order_id,
            for_update=True,
        )

        if route is None:
            raise ValueError("Order route does not exist")

        if route.migration_state != "MIGRATING":
            raise ValueError("Order route is not migrating")

        if route.migration_id != migration_id:
            raise ValueError("Migration ownership mismatch")

        if (
            route.target_topology_version is None
            or route.target_shard_index is None
            or route.migration_barrier_sequence is None
        ):
            raise RuntimeError("Migration target metadata is incomplete")

        if route.last_published_sequence < route.migration_barrier_sequence:
            raise RuntimeError("Migration barrier has not been published")

        target = await self.get_topology(
            session,
            route.target_topology_version,
        )

        if target is None or target.status != "ACTIVE":
            raise RuntimeError("Migration target topology is no longer ACTIVE")

        if not 0 <= route.target_shard_index < target.shard_count:
            raise RuntimeError("Migration target shard is invalid")

        # Cutover occurs atomically within the caller's transaction.
        route.topology_version = route.target_topology_version
        route.shard_index = route.target_shard_index
        route.routing_revision += 1

        route.target_topology_version = None
        route.target_shard_index = None
        route.migration_barrier_sequence = None
        route.migration_id = None
        route.migration_state = "STABLE"
        route.updated_at = func.now()

        await session.flush()
        return route

    async def create_migration(
        self,
        session: AsyncSession,
        *,
        source_topology_version: int,
        target_topology_version: int,
        total_orders: int = 0,
    ) -> EventTopologyMigrationModel:
        if source_topology_version == target_topology_version:
            raise ValueError("Source and target versions must differ")

        if total_orders < 0:
            raise ValueError("total_orders cannot be negative")

        migration = EventTopologyMigrationModel(
            source_topology_version=source_topology_version,
            target_topology_version=target_topology_version,
            status="PENDING",
            total_orders=total_orders,
            migrated_orders=0,
        )

        session.add(migration)
        await session.flush()

        return migration

    async def get_migration(
        self,
        session: AsyncSession,
        migration_id: UUID,
        *,
        for_update: bool = False,
    ) -> EventTopologyMigrationModel | None:
        statement = select(EventTopologyMigrationModel).where(
            EventTopologyMigrationModel.migration_id == migration_id
        )

        if for_update:
            statement = statement.with_for_update()

        result = await session.execute(statement)
        return result.scalar_one_or_none()
