


"""Deterministic shard routing for versioned event topologies.
1. يحسب توزيع الطلبات على Shards باستخدام CRC32 بشكل deterministic.
2. يتحقق من إصدار خوارزمية التجزئة وعدد الـShards.
3. يبني أسماء Redis Streams اعتماداً على إصدار الـTopology.
4. يسترجع Routing المحفوظ للطلب دون إعادة حسابه أو تغييره.
5. يدعم قراءة حالة الترحيل دون تنفيذ Dual Publishing.
ملاحظة مهمة: معالجة migration_barrier_sequence وتوجيه الأحداث القديمة والجديدة ستُحسم في ملف migration.py؛ لا نريد أن يوجّه هذا الملف الحدث مرتين."""

from __future__ import annotations

import zlib
from dataclasses import dataclass

from sqlalchemy.ext.asyncio import AsyncSession

from src.eventing.persistence.models import EventOrderRouteModel
from src.eventing.repositories.topology_repository import TopologyRepository


@dataclass(frozen=True, slots=True)
class RouteDestination:
    """Resolved authoritative destination for an order event."""

    order_id: str
    topology_version: int
    shard_index: int
    routing_revision: int
    stream_name: str
    migration_state: str
    migration_barrier_sequence: int | None = None


class EventRouter:
    """Resolves persisted routes and calculates deterministic shard assignments."""

    def __init__(
        self,
        repository: TopologyRepository | None = None,
    ) -> None:
        self._repository = repository or TopologyRepository()

    @staticmethod
    def calculate_shard(
        order_id: str,
        *,
        shard_count: int,
        hash_algorithm: str = "CRC32",
        hash_version: int = 1,
    ) -> int:
        """Calculate a deterministic shard index."""

        if not order_id or not order_id.strip() or len(order_id) > 128:
            raise ValueError("Invalid order_id")

        if not 1 <= shard_count <= 256:
            raise ValueError("shard_count must be between 1 and 256")

        if hash_algorithm != "CRC32":
            raise ValueError("Unsupported hash algorithm")

        if hash_version != 1:
            raise ValueError("Unsupported CRC32 hash version")

        hash_value = zlib.crc32(order_id.encode("utf-8")) & 0xFFFFFFFF
        return hash_value % shard_count

    @staticmethod
    def build_stream_name(
        *,
        stream_prefix: str,
        topology_version: int,
        shard_index: int,
        shard_count: int,
    ) -> str:
        """Build a deterministic Redis Stream name."""

        if not stream_prefix or not stream_prefix.strip():
            raise ValueError("stream_prefix cannot be empty")

        if topology_version < 1:
            raise ValueError("topology_version must be positive")

        if not 1 <= shard_count <= 256:
            raise ValueError("shard_count must be between 1 and 256")

        if not 0 <= shard_index < shard_count:
            raise ValueError("shard_index is outside the topology")

        return (
            f"{stream_prefix}:v{topology_version}:{{shard:{shard_index}}}"
        )

    async def resolve_order_route(
        self,
        session: AsyncSession,
        order_id: str,
        *,
        for_update: bool = False,
    ) -> RouteDestination:
        """Resolve the persisted source-authoritative route for an order."""

        if not order_id or not order_id.strip() or len(order_id) > 128:
            raise ValueError("Invalid order_id")

        route: EventOrderRouteModel | None = (
            await self._repository.get_order_route(
                session,
                order_id,
                for_update=for_update,
            )
        )

        if route is None:
            raise ValueError("Order route does not exist")

        topology = await self._repository.get_topology(
            session,
            route.topology_version,
        )

        if topology is None:
            raise RuntimeError("Assigned topology does not exist")

        if not 0 <= route.shard_index < topology.shard_count:
            raise RuntimeError("Persisted shard index is invalid")

        if route.migration_state == "MIGRATING":
            if (
                route.migration_barrier_sequence is None
                or route.target_topology_version is None
                or route.target_shard_index is None
                or route.migration_id is None
            ):
                raise RuntimeError("Incomplete migration route metadata")

        elif route.migration_state == "STABLE":
            if (
                route.migration_barrier_sequence is not None
                or route.target_topology_version is not None
                or route.target_shard_index is not None
                or route.migration_id is not None
            ):
                raise RuntimeError("Unexpected migration metadata on stable route")

        else:
            raise RuntimeError("Unsupported migration state")

        stream_name = self.build_stream_name(
            stream_prefix=topology.stream_prefix,
            topology_version=topology.topology_version,
            shard_index=route.shard_index,
            shard_count=topology.shard_count,
        )

        return RouteDestination(
            order_id=order_id,
            topology_version=route.topology_version,
            shard_index=route.shard_index,
            routing_revision=route.routing_revision,
            stream_name=stream_name,
            migration_state=route.migration_state,
            migration_barrier_sequence=route.migration_barrier_sequence,
        )

    async def resolve_event_destination(
        self,
        session: AsyncSession,
        *,
        order_id: str,
        aggregate_sequence: int,
    ) -> RouteDestination | None:
        """Resolve an event destination without dual publishing.

        Events beyond an active migration barrier remain held until cutover.
        """

        if aggregate_sequence < 1:
            raise ValueError("aggregate_sequence must be positive")

        route = await self.resolve_order_route(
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

    async def calculate_new_order_shard(
        self,
        session: AsyncSession,
        order_id: str,
    ) -> int:
        """Calculate a shard using the currently active topology."""

        topology = await self._repository.get_active_topology(session)

        if topology is None:
            raise ValueError("No active event topology configured")

        return self.calculate_shard(
            order_id,
            shard_count=topology.shard_count,
            hash_algorithm=topology.hash_algorithm,
            hash_version=topology.hash_version,
        )
