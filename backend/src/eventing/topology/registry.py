
"""Application-level registry for event topology lifecycle management.
يمثل الواجهة المسؤولة عن إدارة إصدارات الـTopology.

يسجل إصدارات جديدة بحالة DRAFT.

يوفر الوصول إلى إصدار محدد أو الإصدار النشط.

ينشط إصداراً جديداً مع التعامل مع تكرار طلب التنشيط.

يفوض عمليات قاعدة البيانات إلى TopologyRepository دون امتلاك Transaction أو تنفيذ commit."""

from __future__ import annotations

from typing import Any

from sqlalchemy.ext.asyncio import AsyncSession

from src.eventing.persistence.models import EventTopologyModel
from src.eventing.repositories.topology_repository import TopologyRepository


class EventTopologyRegistry:
    """Coordinates topology creation, lookup, and activation."""

    def __init__(self, repository: TopologyRepository | None = None) -> None:
        self._repository = repository or TopologyRepository()

    async def register(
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
        """Register a new topology version as DRAFT."""

        return await self._repository.create_topology(
            session,
            topology_version=topology_version,
            shard_count=shard_count,
            stream_prefix=stream_prefix,
            config=config,
            hash_algorithm=hash_algorithm,
            hash_version=hash_version,
        )

    async def get(
        self,
        session: AsyncSession,
        topology_version: int,
        *,
        for_update: bool = False,
    ) -> EventTopologyModel | None:
        """Retrieve a topology by its immutable version."""

        return await self._repository.get_topology(
            session,
            topology_version,
            for_update=for_update,
        )

    async def get_active(
        self,
        session: AsyncSession,
        *,
        for_update: bool = False,
    ) -> EventTopologyModel | None:
        """Retrieve the currently active topology."""

        return await self._repository.get_active_topology(
            session,
            for_update=for_update,
        )

    async def activate(
        self,
        session: AsyncSession,
        topology_version: int,
    ) -> EventTopologyModel:
        """Activate a topology version with an idempotent active-state check."""

        target = await self._repository.get_topology(
            session,
            topology_version,
            for_update=True,
        )

        if target is None:
            raise ValueError("Target topology does not exist")

        if target.status == "ACTIVE":
            return target

        return await self._repository.activate_topology(
            session,
            topology_version,
        )