

"""Transactional repository for archiving published outbox events..



1. يؤرشف أحداث outbox_events بعد التأكد من PROCESSED وPUBLISHED.

2. يؤرشف أحداث domain_event_outbox بعد وصولها إلى PUBLISHED.

3. يحفظ الـ envelope الأصلي وبيانات الحدث داخل event_archive.

4. يستخدم SELECT FOR UPDATE لمنع تعارض عمليات الأرشفة المتزامنة.

5. ينفذ الإدراج والحذف ضمن transaction واحدة؛ لا ينفذ commit بنفسه.

ملاحظة: سوف نمرّر existing_outbox_producer بالقيمة المعتمدة عند إنشاء المستودع؛ لأن نموذج OutboxEventModel لا يحتوي على حقل producer"""





from __future__ import annotations



import json

from datetime import datetime

from typing import Any

from uuid import UUID



from sqlalchemy import select

from sqlalchemy.ext.asyncio import AsyncSession



from src.database.models import OutboxEventModel

from src.eventing.persistence.models import (

    DomainEventOutboxModel,

    EventArchiveModel,

    EventPublicationModel,

)





class ArchiveRepository:

    """Archives published events and removes their source records atomically."""



    def __init__(

    self,

    *,

    existing_outbox_producer: str,

    ) -> None:

        if (

            not isinstance(existing_outbox_producer, str)

            or not existing_outbox_producer.strip()

            or len(existing_outbox_producer) > 128

        ):

             raise ValueError("Invalid existing_outbox_producer.")



        self._producer = existing_outbox_producer



    @staticmethod

    def _validate_event_id(event_id: UUID) -> None:

        if not isinstance(event_id, UUID):

            raise TypeError("event_id must be a UUID.")





    @staticmethod

    def _validate_schema_version(value: Any) -> int:

        if (

            isinstance(value, bool)

            or not isinstance(value, int)

            or value < 1

        ):

            raise ValueError(

                "Source event schema_version must be a positive integer."

            )



        return value



    @staticmethod

    def _validate_envelope(

        envelope: dict[str, Any],

        event_id: UUID,

    ) -> None:

        if not isinstance(envelope, dict):

            raise TypeError("original_envelope must be a dictionary.")



        if envelope.get("event_id") != str(event_id):

            raise ValueError("Envelope event_id does not match source event_id.")



        try:

            json.dumps(

                envelope,

                allow_nan=False,

                ensure_ascii=False,

            )

        except (TypeError, ValueError) as exc:

            raise ValueError(

                "original_envelope contains invalid JSON-compatible values."

            ) from exc



    async def archive_existing_outbox(

        self,

        session: AsyncSession,

        event_id: UUID,

    ) -> bool:

        """Archive an existing outbox event after relay and bridge completion."""



        self._validate_event_id(event_id)



        source = await session.scalar(

            select(OutboxEventModel)

            .where(OutboxEventModel.event_id == event_id)

            .with_for_update()

        )



        if source is None or source.status != "PROCESSED":

            return False



        schema_version = self._validate_schema_version(

        source.schema_version

    )



        publication = await session.scalar(

            select(EventPublicationModel)

            .where(

                EventPublicationModel.source_type == "EXISTING_OUTBOX",

                EventPublicationModel.source_event_id == source.event_id,

            )

            .with_for_update()

        )



        if publication is None:

            return False



        if (

            publication.status != "PUBLISHED"

            or publication.event_id != source.event_id

            or publication.order_id != source.order_id

            or publication.aggregate_sequence != source.aggregate_sequence

        ):

            return False



        if source.created_at is None:

            raise ValueError("Source event created_at cannot be NULL.")



        envelope: dict[str, Any] = {

            "event_id": str(source.event_id),

            "event_type": source.event_type,

            "event_scope": "ORDER_WORKFLOW",

            "producer": self._producer,

            "order_id": source.order_id,

            "aggregate_sequence": source.aggregate_sequence,

            "schema_version": schema_version,

            "payload": source.payload,

            "order_revision": source.order_revision,

            "slot_revision": source.slot_revision,

            "created_at": source.created_at.isoformat(),

        }



        self._validate_envelope(envelope, source.event_id)



        await self._insert_archive(

            session=session,

            source_type="EXISTING_OUTBOX",

            source_event_id=source.event_id,

            event_id=source.event_id,

            event_type=source.event_type,

            event_scope="ORDER_WORKFLOW",

            producer=self._producer,

            order_id=source.order_id,

            aggregate_sequence=source.aggregate_sequence,

            schema_version=schema_version,

            original_envelope=envelope,

            source_status="PROCESSED",

            occurred_at=source.created_at,

        )



        await session.delete(source)

        await session.flush()



        return True



    async def archive_domain_outbox(

        self,

        session: AsyncSession,

        event_id: UUID,

    ) -> bool:

        """Archive a domain event after successful publication."""



        self._validate_event_id(event_id)



        source = await session.scalar(

            select(DomainEventOutboxModel)

            .where(DomainEventOutboxModel.event_id == event_id)

            .with_for_update()

        )



        if source is None or source.status != "PUBLISHED":

            return False



        if source.occurred_at is None:

            raise ValueError("Source event occurred_at cannot be NULL.")



        envelope: dict[str, Any] = {

            "event_id": str(source.event_id),

            "event_type": source.event_type,

            "event_scope": source.event_scope,

            "producer": source.producer,

            "schema_version": source.schema_version,

            "payload": source.payload,

            "correlation_id": source.correlation_id,

            "occurred_at": source.occurred_at.isoformat(),

        }



        self._validate_envelope(envelope, source.event_id)



        await self._insert_archive(

            session=session,

            source_type="DOMAIN_OUTBOX",

            source_event_id=source.event_id,

            event_id=source.event_id,

            event_type=source.event_type,

            event_scope=source.event_scope,

            producer=source.producer,

            order_id=None,

            aggregate_sequence=None,

            schema_version=source.schema_version,

            original_envelope=envelope,

            source_status="PUBLISHED",

            occurred_at=source.occurred_at,

        )



        await session.delete(source)

        await session.flush()



        return True



    @staticmethod

    async def _insert_archive(

        session: AsyncSession,

        *,

        source_type: str,

        source_event_id: UUID,

        event_id: UUID,

        event_type: str,

        event_scope: str,

        producer: str,

        order_id: str | None,

        aggregate_sequence: int | None,

        schema_version: int,

        original_envelope: dict[str, Any],

        source_status: str,

        occurred_at: datetime,

    ) -> None:

        """Insert an archive record without silently ignoring conflicts."""



        existing = await session.scalar(

            select(EventArchiveModel)

            .where(

                EventArchiveModel.source_type == source_type,

                EventArchiveModel.source_event_id == source_event_id,

            )

            .with_for_update()

        )



        if existing is not None:

            if existing.event_id != event_id:

                raise ValueError("Archive source identity conflict.")



            raise ValueError(

                "Archive record already exists while source record is present."

            )



        session.add(

            EventArchiveModel(

                source_type=source_type,

                source_event_id=source_event_id,

                event_id=event_id,

                event_type=event_type,

                event_scope=event_scope,

                producer=producer,

                order_id=order_id,

                aggregate_sequence=aggregate_sequence,

                schema_version=schema_version,

                original_envelope=original_envelope,

                source_status=source_status,

                occurred_at=occurred_at,

            )

        )



        await session.flush()
