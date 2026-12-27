

"""مسؤول عن تسجيل ومتابعة نشر الأحداث إلى Redis Streams، مع Idempotency وLeases وFencing Tokens."""



from __future__ import annotations



from datetime import timedelta

from uuid import UUID



from sqlalchemy import and_, func, or_, select, update

from sqlalchemy.dialects.postgresql import insert

from sqlalchemy.ext.asyncio import AsyncSession



from src.eventing.persistence.models import (

    EventOrderRouteModel,

    EventPublicationModel,

)



class PublicationRepository:

    """Durable publication state management for Event Bus."""



    @staticmethod

    def _validate_worker(worker_id: str) -> None:

        if not worker_id or not worker_id.strip() or len(worker_id) > 128:

            raise ValueError("Invalid worker_id")



    async def create_or_get(

        self,

        session: AsyncSession,

        *,

        source_type: str,

        source_event_id: UUID,

        event_id: UUID,

        topology_version: int,

        routing_revision: int = 1,

        order_id: str | None = None,

        aggregate_sequence: int | None = None,

    ) -> EventPublicationModel:

        """Create a publication record idempotently."""



        if source_type not in {"EXISTING_OUTBOX", "DOMAIN_OUTBOX"}:

            raise ValueError("Invalid source_type")



        if topology_version < 1 or routing_revision < 1:

            raise ValueError("Invalid topology or routing revision")



        statement = (

            insert(EventPublicationModel)

            .values(

                source_type=source_type,

                source_event_id=source_event_id,

                event_id=event_id,

                topology_version=topology_version,

                routing_revision=routing_revision,

                status="PENDING",

                order_id=order_id,

                aggregate_sequence=aggregate_sequence,

            )

            .on_conflict_do_nothing(

                index_elements=[

                    EventPublicationModel.source_type,

                    EventPublicationModel.source_event_id,

                ]

            )

            .returning(EventPublicationModel.publication_id)

        )



        result = await session.execute(statement)

        inserted_id = result.scalar_one_or_none()



        if inserted_id is not None:

            publication = await session.get(EventPublicationModel, inserted_id)

            if publication is None:

                raise RuntimeError("Publication record could not be retrieved")

            return publication



        result = await session.execute(

            select(EventPublicationModel)

            .where(

                EventPublicationModel.source_type == source_type,

                EventPublicationModel.source_event_id == source_event_id,

            )

            .with_for_update()

        )



        existing = result.scalar_one_or_none()



        if existing is None:

            raise RuntimeError("Publication conflict without existing record")



        if (

            existing.event_id != event_id

            or existing.order_id != order_id

            or existing.aggregate_sequence != aggregate_sequence

            or existing.topology_version != topology_version

            or existing.routing_revision != routing_revision

        ):

            raise ValueError(

                "Publication identity conflict: existing routing or event identity differs"

            )



        return existing



    async def get_by_source(

        self,

        session: AsyncSession,

        *,

        source_type: str,

        source_event_id: UUID,

        for_update: bool = False,

    ) -> EventPublicationModel | None:

        statement = select(EventPublicationModel).where(

            EventPublicationModel.source_type == source_type,

            EventPublicationModel.source_event_id == source_event_id,

        )



        if for_update:

            statement = statement.with_for_update()



        result = await session.execute(statement)

        return result.scalar_one_or_none()



    async def claim_one(

        self,

        session: AsyncSession,

        *,

        publication_id: UUID,

        worker_id: str,

        lease_seconds: int = 30,

    ) -> EventPublicationModel | None:

        """Atomically claim one eligible publication with a new fencing token."""



        self._validate_worker(worker_id)



        if not isinstance(publication_id, UUID):

            raise ValueError("publication_id must be a UUID")



        if (

            not isinstance(lease_seconds, int)

            or isinstance(lease_seconds, bool)

            or lease_seconds < 1

        ):

            raise ValueError("lease_seconds must be a positive integer")



        now = func.clock_timestamp()



        eligible = or_(

            and_(

                EventPublicationModel.status == "PENDING",

                EventPublicationModel.available_at <= now,

            ),

            and_(

                EventPublicationModel.status == "PROCESSING",

                EventPublicationModel.locked_until <= now,

            ),

        )



        statement = (

            update(EventPublicationModel)

            .where(

                EventPublicationModel.publication_id == publication_id,

                eligible,

            )

            .values(

                status="PROCESSING",

                attempt_count=EventPublicationModel.attempt_count + 1,

                locked_by=worker_id,

                locked_until=now + timedelta(seconds=lease_seconds),

                lease_token=func.gen_random_uuid(),

                updated_at=now,

            )

            .returning(EventPublicationModel)

        )



        result = await session.execute(statement)

        return result.scalars().one_or_none()



    async def claim_batch(

        self,

        session: AsyncSession,

        *,

        worker_id: str,

        batch_size: int = 100,

        lease_seconds: int = 30,

    ) -> list[EventPublicationModel]:

        """Claim pending or expired publications using SKIP LOCKED."""



        self._validate_worker(worker_id)



        if not 1 <= batch_size <= 1000:

            raise ValueError("batch_size must be between 1 and 1000")



        if lease_seconds < 1:

            raise ValueError("lease_seconds must be positive")



        now = func.clock_timestamp()



        candidates = (

            select(EventPublicationModel.publication_id)

            .where(

                or_(

                    and_(

                        EventPublicationModel.status == "PENDING",

                        EventPublicationModel.available_at <= now,

                    ),

                    and_(

                        EventPublicationModel.status == "PROCESSING",

                        EventPublicationModel.locked_until <= now,

                    ),

                )

            )

            .order_by(

                EventPublicationModel.available_at,

                EventPublicationModel.created_at,

                EventPublicationModel.publication_id,

            )

            .limit(batch_size)

            .with_for_update(skip_locked=True)

            .cte("candidate_publications")

        )



        statement = (

            update(EventPublicationModel)

            .where(

                EventPublicationModel.publication_id.in_(

                    select(candidates.c.publication_id)

                )

            )

            .values(

                status="PROCESSING",

                attempt_count=EventPublicationModel.attempt_count + 1,

                locked_by=worker_id,

                locked_until=now + timedelta(seconds=lease_seconds),

                lease_token=func.gen_random_uuid(),

                updated_at=now,

            )

            .returning(EventPublicationModel)

        )



        result = await session.execute(statement)

        return list(result.scalars().all())





    async def claim_order_workflow_batch(

        self,

        session: AsyncSession,

        *,

        worker_id: str,

        batch_size: int = 100,

        lease_seconds: int = 30,

    ) -> list[EventPublicationModel]:

        """Claim only the next unpublished sequence for each order.



        Different orders can be processed concurrently, but an order cannot

        advance until its previous publication is durably finalized.

        """



        self._validate_worker(worker_id)



        if (

            isinstance(batch_size, bool)

            or not isinstance(batch_size, int)

            or not 1 <= batch_size <= 1000

        ):

            raise ValueError("batch_size must be between 1 and 1000")



        if (

            isinstance(lease_seconds, bool)

            or not isinstance(lease_seconds, int)

            or lease_seconds < 1

        ):

            raise ValueError("lease_seconds must be positive")



        now = func.clock_timestamp()



        eligible = or_(

            and_(

                EventPublicationModel.status == "PENDING",

                EventPublicationModel.available_at <= now,

            ),

            and_(

                EventPublicationModel.status == "PROCESSING",

                EventPublicationModel.locked_until <= now,

            ),

        )

        route_eligible = or_(

            EventOrderRouteModel.migration_state == "STABLE",

            and_(

                EventOrderRouteModel.migration_state == "MIGRATING",

                EventOrderRouteModel.migration_barrier_sequence.is_not(None),

                EventPublicationModel.aggregate_sequence

                <= EventOrderRouteModel.migration_barrier_sequence,

            ),

        )



        candidates = (

            select(EventPublicationModel.publication_id)

            .join(

                EventOrderRouteModel,

                EventOrderRouteModel.order_id

                == EventPublicationModel.order_id,

            )

            .where(

                EventPublicationModel.source_type == "EXISTING_OUTBOX",

                EventPublicationModel.aggregate_sequence

                == EventOrderRouteModel.last_published_sequence + 1,

                route_eligible,

                eligible,

            )

            .order_by(

                EventPublicationModel.available_at,

                EventPublicationModel.created_at,

                EventPublicationModel.publication_id,

            )

            .limit(batch_size)

            .with_for_update(

                of=EventPublicationModel,

                skip_locked=True,

            )

            .cte("candidate_order_publications")

        )



        statement = (

            update(EventPublicationModel)

            .where(

                EventPublicationModel.publication_id.in_(

                    select(candidates.c.publication_id)

                ),

                EventPublicationModel.source_type == "EXISTING_OUTBOX",

            )

            .values(

                status="PROCESSING",

                attempt_count=EventPublicationModel.attempt_count + 1,

                locked_by=worker_id,

                locked_until=now + timedelta(seconds=lease_seconds),

                lease_token=func.gen_random_uuid(),

                updated_at=now,

            )

            .returning(EventPublicationModel)

        )



        result = await session.execute(statement)

        return list(result.scalars().all())





    async def mark_published(

        self,

        session: AsyncSession,

        *,

        publication_id: UUID,

        worker_id: str,

        lease_token: UUID,

        stream_name: str,

        broker_message_id: str,

    ) -> bool:

        """Persist successful Redis publication with lease verification."""



        self._validate_worker(worker_id)



        if not stream_name or len(stream_name) > 256:

            raise ValueError("Invalid stream_name")



        if not broker_message_id or len(broker_message_id) > 64:

            raise ValueError("Invalid broker_message_id")



        statement = (

            update(EventPublicationModel)

            .where(

                EventPublicationModel.locked_until > func.clock_timestamp(),

                EventPublicationModel.publication_id == publication_id,

                EventPublicationModel.status == "PROCESSING",

                EventPublicationModel.locked_by == worker_id,

                EventPublicationModel.lease_token == lease_token,

            )

            .values(

                status="PUBLISHED",

                stream_name=stream_name,

                broker_message_id=broker_message_id,

                published_at=func.now(),

                locked_by=None,

                locked_until=None,

                lease_token=None,

                last_error=None,

                updated_at=func.now(),

            )

            .returning(EventPublicationModel.publication_id)

        )



        result = await session.execute(statement)

        return result.scalar_one_or_none() is not None





    async def mark_order_workflow_published(

        self,

        session: AsyncSession,

        *,

        publication_id: UUID,

        worker_id: str,

        lease_token: UUID,

        order_id: str,

        aggregate_sequence: int,

        topology_version: int,

        routing_revision: int,

        stream_name: str,

        broker_message_id: str,

    ) -> bool:

        """Atomically finalize an order publication and advance its sequence."""



        self._validate_worker(worker_id)



        if not isinstance(publication_id, UUID):

            raise ValueError("publication_id must be a UUID")



        if not isinstance(lease_token, UUID):

            raise ValueError("lease_token must be a UUID")



        if (

            not isinstance(order_id, str)

            or not order_id.strip()

            or len(order_id) > 128

        ):

            raise ValueError("Invalid order_id")



        for value, field_name in (

            (aggregate_sequence, "aggregate_sequence"),

            (topology_version, "topology_version"),

            (routing_revision, "routing_revision"),

        ):

            if (

                not isinstance(value, int)

                or isinstance(value, bool)

                or value < 1

            ):

                raise ValueError(f"{field_name} must be positive")



        if not isinstance(stream_name, str) or not stream_name.strip():

            raise ValueError("Invalid stream_name")



        if len(stream_name) > 256:

            raise ValueError("stream_name exceeds maximum length")



        if (

            not isinstance(broker_message_id, str)

            or not broker_message_id

            or len(broker_message_id) > 64

        ):

            raise ValueError("Invalid broker_message_id")



        # Serialize sequence advancement for this order.

        route_result = await session.execute(

            select(EventOrderRouteModel)

            .where(EventOrderRouteModel.order_id == order_id)

            .with_for_update()

        )

        route = route_result.scalar_one_or_none()



        if route is None:

            raise RuntimeError("Order route does not exist")



        if route.migration_state == "MIGRATING":

            if (

                route.migration_barrier_sequence is None

                or aggregate_sequence > route.migration_barrier_sequence

            ):

                raise RuntimeError(

                    "Publication cannot cross the active migration barrier"

                )

        elif route.migration_state != "STABLE":

            raise RuntimeError("Unsupported order route migration state")



        # Fail closed if this publication belongs to an obsolete route.

        if (

            route.topology_version != topology_version

            or route.routing_revision != routing_revision

        ):

            raise RuntimeError(

                "Publication routing metadata does not match "

                "the current order route"

            )



        expected_sequence = route.last_published_sequence + 1



        if aggregate_sequence != expected_sequence:

            raise RuntimeError(

                f"Non-contiguous publication: expected sequence "

                f"{expected_sequence}, received {aggregate_sequence}"

            )



        publication_result = await session.execute(

            select(EventPublicationModel)

            .where(

                EventPublicationModel.publication_id == publication_id,

                EventPublicationModel.source_type == "EXISTING_OUTBOX",

                EventPublicationModel.order_id == order_id,

                EventPublicationModel.aggregate_sequence == aggregate_sequence,

            )

            .with_for_update()

        )

        publication = publication_result.scalar_one_or_none()



        if publication is None:

            return False



        if (

            publication.topology_version != topology_version

            or publication.routing_revision != routing_revision

        ):

            raise RuntimeError(

                "Publication routing identity changed unexpectedly"

            )



        # Lease fencing is enforced by the existing publication update.

        publication_updated = await self.mark_published(

            session,

            publication_id=publication_id,

            worker_id=worker_id,

            lease_token=lease_token,

            stream_name=stream_name,

            broker_message_id=broker_message_id,

        )



        if not publication_updated:

            return False



        # Advance only after the publication was successfully finalized.

        route.last_published_sequence = aggregate_sequence

        route.updated_at = func.now()



        await session.flush()



        return True





    async def schedule_retry(

        self,

        session: AsyncSession,

        *,

        publication_id: UUID,

        worker_id: str,

        lease_token: UUID,

        retry_delay_seconds: int,

        error: str,

    ) -> bool:

        """Release a failed publication for retry."""



        self._validate_worker(worker_id)



        if retry_delay_seconds < 0:

            raise ValueError("retry_delay_seconds cannot be negative")



        statement = (

            update(EventPublicationModel)

            .where(

                EventPublicationModel.locked_until > func.clock_timestamp(),

                EventPublicationModel.publication_id == publication_id,

                EventPublicationModel.status == "PROCESSING",

                EventPublicationModel.locked_by == worker_id,

                EventPublicationModel.lease_token == lease_token,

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

                updated_at=func.now(),

            )

            .returning(EventPublicationModel.publication_id)

        )



        result = await session.execute(statement)

        return result.scalar_one_or_none() is not None



    async def mark_dead(

        self,

        session: AsyncSession,

        *,

        publication_id: UUID,

        worker_id: str,

        lease_token: UUID,

        error: str,

        max_attempts: int,

    ) -> bool:

        """Mark an exhausted publication as DEAD."""



        self._validate_worker(worker_id)



        if max_attempts < 1:

            raise ValueError("max_attempts must be positive")



        statement = (

            update(EventPublicationModel)

            .where(

                EventPublicationModel.locked_until > func.clock_timestamp(),

                EventPublicationModel.publication_id == publication_id,

                EventPublicationModel.status == "PROCESSING",

                EventPublicationModel.locked_by == worker_id,

                EventPublicationModel.lease_token == lease_token,

                EventPublicationModel.attempt_count >= max_attempts,

            )

            .values(

                status="DEAD",

                locked_by=None,

                locked_until=None,

                lease_token=None,

                last_error=error[:4000],

                updated_at=func.now(),

            )

            .returning(EventPublicationModel.publication_id)

        )



        result = await session.execute(statement)

        return result.scalar_one_or_none() is not None



    async def count_published(

        self,

        session: AsyncSession,

        *,

        source_type: str,

    ) -> int:

        if source_type not in {"EXISTING_OUTBOX", "DOMAIN_OUTBOX"}:

            raise ValueError("Invalid source_type")



        result = await session.execute(

            select(func.count())

            .select_from(EventPublicationModel)

            .where(

                EventPublicationModel.source_type == source_type,

                EventPublicationModel.status == "PUBLISHED",

            )

        )



        return result.scalar_one()
