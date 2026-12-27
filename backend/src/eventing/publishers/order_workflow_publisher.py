"""Publish ORDER_WORKFLOW events from the legacy outbox to Redis Streams.

PostgreSQL remains the durable source of truth.
The legacy OutboxRelayWorker retains ownership of outbox_events.status.
"""

from __future__ import annotations

import asyncio
import json
import logging
from datetime import date, datetime
from typing import Any
from uuid import UUID

from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from src.database.models import OutboxEventModel
from src.eventing.config.event_settings import EventBusSettings
from src.eventing.contracts.event_adapter import EventAdapter
from src.eventing.persistence.models import EventPublicationModel
from src.eventing.repositories.existing_outbox_repository import (
    ExistingOutboxRepository,
)
from src.eventing.repositories.publication_repository import (
    PublicationRepository,
)
from src.eventing.topology.router import EventRouter


logger = logging.getLogger(__name__)

EXISTING_OUTBOX_SOURCE = "EXISTING_OUTBOX"

# OutboxEventModel does not store a producer column.
# Keep this identifier stable across publishing and archiving.
DEFAULT_ORDER_WORKFLOW_PRODUCER = "blackboard"

MAX_RETRY_DELAY_SECONDS = 60
BASE_RETRY_DELAY_SECONDS = 2


_IDEMPOTENT_XADD_SCRIPT = """
local existing_raw = redis.call('GET', KEYS[1])

if existing_raw then
    local ok, marker = pcall(cjson.decode, existing_raw)

    if not ok or type(marker) ~= 'table' then
        return redis.error_reply('INVALID_PUBLISH_DEDUPE_MARKER')
    end

    if type(marker.stream_name) ~= 'string'
        or type(marker.message_id) ~= 'string' then
        return redis.error_reply('INVALID_PUBLISH_DEDUPE_MARKER')
    end

    if marker.stream_name ~= ARGV[1] then
        return redis.error_reply('EVENT_STREAM_ROUTE_CONFLICT')
    end

    local existing_entries = redis.call(
        'XRANGE',
        KEYS[2],
        marker.message_id,
        marker.message_id,
        'COUNT',
        1
    )

    if #existing_entries > 0 then
        redis.call('EXPIRE', KEYS[1], tonumber(ARGV[4]))
        return {marker.message_id, 0}
    end
end

local message_id = redis.call(
    'XADD',
    KEYS[2],
    '*',
    'event_id',
    ARGV[2],
    'data',
    ARGV[3]
)

local marker = cjson.encode({
    stream_name = ARGV[1],
    message_id = message_id
})

redis.call(
    'SET',
    KEYS[1],
    marker,
    'EX',
    tonumber(ARGV[4])
)

return {message_id, 1}
"""


class OrderWorkflowPublisher:
    """Publish durable ORDER_WORKFLOW publications in per-order sequence."""

    def __init__(
        self,
        *,
        session_factory: async_sessionmaker[AsyncSession],
        redis_client: Any,
        existing_outbox_repository: ExistingOutboxRepository,
        publication_repository: PublicationRepository,
        event_router: EventRouter,
        event_adapter: EventAdapter,
        settings: EventBusSettings,
        worker_id: str,
        producer: str = DEFAULT_ORDER_WORKFLOW_PRODUCER,
    ) -> None:
        if (
            not isinstance(worker_id, str)
            or not worker_id.strip()
            or len(worker_id) > 128
        ):
            raise ValueError("Invalid worker_id")

        if (
            not isinstance(producer, str)
            or not producer.strip()
            or len(producer) > 128
        ):
            raise ValueError("Invalid producer")

        self._session_factory = session_factory
        self._redis = redis_client
        self._existing_outbox = existing_outbox_repository
        self._publications = publication_repository
        self._router = event_router
        self._adapter = event_adapter
        self._settings = settings
        self._worker_id = worker_id
        self._producer = producer

    async def publish_batch(self) -> int:
        """Claim and process one batch of ORDER_WORKFLOW publications."""

        async with self._session_factory() as session:
            async with session.begin():
                publications = (
                    await self._publications.claim_order_workflow_batch(
                        session,
                        worker_id=self._worker_id,
                        batch_size=self._settings.batch_size,
                        lease_seconds=self._settings.lease_seconds,
                    )
                )

        published_count = 0

        for publication in publications:
            try:
                was_published = await self._process_publication(publication)

                if was_published:
                    published_count += 1

            except asyncio.CancelledError:
                raise

            except Exception:
                logger.exception(
                    "Unexpected ORDER_WORKFLOW publication failure",
                    extra={
                        "publication_id": str(publication.publication_id),
                        "event_id": str(publication.event_id),
                        "worker_id": self._worker_id,
                    },
                )

        return published_count

    async def _process_publication(
        self,
        claimed_publication: EventPublicationModel,
    ) -> bool:
        """Build, append and finalize one claimed publication."""

        try:
            envelope, stream_name = await self._build_message(
                claimed_publication
            )

            serialized_envelope = json.dumps(
                envelope,
                ensure_ascii=False,
                allow_nan=False,
                separators=(",", ":"),
                default=self._json_default,
            )

            # Redis I/O must not run inside a PostgreSQL transaction.
            broker_message_id, was_appended = (
                await self._append_to_stream_idempotently(
                    event_id=claimed_publication.event_id,
                    stream_name=stream_name,
                    serialized_envelope=serialized_envelope,
                )
            )

            if not was_appended:
                logger.info(
                    "order_workflow_redis_append_deduplicated",
                    extra={
                        "event_id": str(claimed_publication.event_id),
                        "stream_name": stream_name,
                        "broker_message_id": broker_message_id,
                    },
                )

            return await self._finalize_publication(
                claimed_publication=claimed_publication,
                stream_name=stream_name,
                broker_message_id=broker_message_id,
            )

        except asyncio.CancelledError:
            raise

        except Exception as exc:
            logger.exception(
                "ORDER_WORKFLOW Redis publication failed",
                extra={
                    "publication_id": str(
                        claimed_publication.publication_id
                    ),
                    "event_id": str(claimed_publication.event_id),
                    "worker_id": self._worker_id,
                },
            )

            await self._handle_publication_failure(
                claimed_publication=claimed_publication,
                error=f"{type(exc).__name__}: {exc}",
            )
            return False

    async def _build_message(
        self,
        publication: EventPublicationModel,
    ) -> tuple[dict[str, Any], str]:
        """Load the source event and validate its persisted route and schema."""

        if publication.source_type != EXISTING_OUTBOX_SOURCE:
            raise ValueError("Unexpected publication source_type")

        if (
            publication.order_id is None
            or publication.aggregate_sequence is None
        ):
            raise ValueError(
                "ORDER_WORKFLOW publication is missing ordering metadata"
            )

        async with self._session_factory() as session:
            source = await self._existing_outbox.get_event(
                session,
                event_id=publication.source_event_id,
            )

            if source is None:
                raise RuntimeError(
                    "Existing outbox source event no longer exists"
                )

            self._validate_source_identity(
                source=source,
                publication=publication,
            )

            destination = await self._router.resolve_order_route(
                session,
                publication.order_id,
            )

            if (
                destination.topology_version
                != publication.topology_version
                or destination.routing_revision
                != publication.routing_revision
            ):
                raise RuntimeError(
                    "Publication route differs from the persisted order route"
                )

            if destination.migration_state == "MIGRATING":
                barrier = destination.migration_barrier_sequence

                if barrier is None:
                    raise RuntimeError(
                        "Migration barrier is missing"
                    )

                if publication.aggregate_sequence > barrier:
                    raise RuntimeError(
                        "Publication is beyond the active migration barrier"
                    )

            elif destination.migration_state != "STABLE":
                raise RuntimeError("Unsupported order route migration state")

            schema_version = self._validate_schema_version(
                source.schema_version
            )

            envelope = self._adapter.order_to_envelope(
                source,
                producer=self._producer,
                schema_version=schema_version,
                topology_version=publication.topology_version,
                routing_revision=publication.routing_revision,
            )

            return envelope, destination.stream_name

    @staticmethod
    def _validate_source_identity(
        *,
        source: OutboxEventModel,
        publication: EventPublicationModel,
    ) -> None:
        """Fail closed when source and publication identities differ."""

        if (
            source.event_id != publication.source_event_id
            or source.event_id != publication.event_id
            or source.order_id != publication.order_id
            or source.aggregate_sequence != publication.aggregate_sequence
        ):
            raise RuntimeError(
                "Outbox source identity does not match publication identity"
            )

    @staticmethod
    def _validate_schema_version(value: Any) -> int:
        if (
            isinstance(value, bool)
            or not isinstance(value, int)
            or value < 1
        ):
            raise ValueError(
                "Outbox schema_version must be a positive integer"
            )

        return value

    async def _finalize_publication(
        self,
        *,
        claimed_publication: EventPublicationModel,
        stream_name: str,
        broker_message_id: str,
    ) -> bool:
        """Finalize the publication and advance the order sequence atomically."""

        if (
            claimed_publication.order_id is None
            or claimed_publication.aggregate_sequence is None
            or claimed_publication.lease_token is None
        ):
            raise RuntimeError(
                "Claimed ORDER_WORKFLOW publication has incomplete metadata"
            )

        async with self._session_factory() as session:
            async with session.begin():
                return await self._publications.mark_order_workflow_published(
                    session,
                    publication_id=claimed_publication.publication_id,
                    worker_id=self._worker_id,
                    lease_token=claimed_publication.lease_token,
                    order_id=claimed_publication.order_id,
                    aggregate_sequence=(
                        claimed_publication.aggregate_sequence
                    ),
                    topology_version=claimed_publication.topology_version,
                    routing_revision=claimed_publication.routing_revision,
                    stream_name=stream_name,
                    broker_message_id=broker_message_id,
                )

    async def _handle_publication_failure(
        self,
        *,
        claimed_publication: EventPublicationModel,
        error: str,
    ) -> None:
        """Retry or mark the publication DEAD using its current fencing token."""

        lease_token = claimed_publication.lease_token

        if lease_token is None:
            logger.error(
                "Cannot recover publication without lease token",
                extra={
                    "publication_id": str(
                        claimed_publication.publication_id
                    )
                },
            )
            return

        async with self._session_factory() as session:
            async with session.begin():
                if (
                    claimed_publication.attempt_count
                    >= self._settings.max_attempts
                ):
                    marked_dead = await self._publications.mark_dead(
                        session,
                        publication_id=claimed_publication.publication_id,
                        worker_id=self._worker_id,
                        lease_token=lease_token,
                        error=error,
                        max_attempts=self._settings.max_attempts,
                    )

                    if not marked_dead:
                        logger.warning(
                            "order_workflow_publication_dead_transition_rejected",
                            extra={
                                "publication_id": str(
                                    claimed_publication.publication_id
                                )
                            },
                        )
                    return

                retry_delay = self._calculate_retry_delay(
                    claimed_publication.attempt_count
                )

                scheduled = await self._publications.schedule_retry(
                    session,
                    publication_id=claimed_publication.publication_id,
                    worker_id=self._worker_id,
                    lease_token=lease_token,
                    retry_delay_seconds=retry_delay,
                    error=error,
                )

                if not scheduled:
                    logger.warning(
                        "order_workflow_publication_retry_rejected",
                        extra={
                            "publication_id": str(
                                claimed_publication.publication_id
                            )
                        },
                    )

    @staticmethod
    def _calculate_retry_delay(attempt: int) -> int:
        """Calculate capped exponential backoff without unbounded exponentiation."""

        exponent = min(max(attempt - 1, 0), 6)
        return min(
            BASE_RETRY_DELAY_SECONDS**exponent,
            MAX_RETRY_DELAY_SECONDS,
        )

    @staticmethod
    def _normalize_message_id(message_id: Any) -> str:
        if isinstance(message_id, bytes):
            return message_id.decode("utf-8")

        if not isinstance(message_id, str) or not message_id:
            raise TypeError("Redis XADD returned an invalid message ID")

        return message_id

    @staticmethod
    def _json_default(value: Any) -> str:
        if isinstance(value, (datetime, date)):
            return value.isoformat()

        raise TypeError(
            f"Unsupported JSON value type: {type(value).__name__}"
        )

    async def _append_to_stream_idempotently(
        self,
        *,
        event_id: UUID,
        stream_name: str,
        serialized_envelope: str,
    ) -> tuple[str, bool]:
        """Append once within the configured Redis deduplication window."""

        if not isinstance(event_id, UUID):
            raise ValueError("event_id must be a UUID")

        if not isinstance(stream_name, str) or not stream_name.strip():
            raise ValueError("stream_name must not be empty")

        if (
            not isinstance(serialized_envelope, str)
            or not serialized_envelope
        ):
            raise ValueError("serialized_envelope must not be empty")

        dedupe_ttl = self._settings.redis_publish_dedupe_ttl_seconds
        marker_key = f"eventbus:publish-dedupe:v1:{event_id}"

        result = await self._redis.eval(
            _IDEMPOTENT_XADD_SCRIPT,
            2,
            marker_key,
            stream_name,
            stream_name,
            str(event_id),
            serialized_envelope,
            dedupe_ttl,
        )

        if not isinstance(result, (list, tuple)) or len(result) != 2:
            raise RuntimeError(
                "Redis idempotent append returned an invalid response"
            )

        message_id = self._normalize_message_id(result[0])

        try:
            append_status = int(result[1])
        except (TypeError, ValueError) as exc:
            raise RuntimeError(
                "Redis idempotent append returned an invalid status"
            ) from exc

        if append_status not in (0, 1):
            raise RuntimeError(
                "Redis idempotent append returned an unknown status"
            )

        return message_id, append_status == 1