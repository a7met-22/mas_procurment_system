
"""Publish SYSTEM_DOMAIN events from PostgreSQL Outbox to Redis Streams.

PostgreSQL remains the durable source of truth.
Redis Streams is the event transport layer.
"""

from __future__ import annotations
from uuid import UUID
import json
import logging
from datetime import date, datetime
from typing import Any

from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from src.eventing.config.event_settings import EventBusSettings
from src.eventing.contracts.event_adapter import EventAdapter
from src.eventing.repositories.outbox_repository import DomainOutboxRepository
from src.eventing.repositories.publication_repository import PublicationRepository
from src.eventing.repositories.topology_repository import TopologyRepository
from src.eventing.topology.router import EventRouter


logger = logging.getLogger(__name__)

DOMAIN_OUTBOX_SOURCE = "DOMAIN_OUTBOX"
PUBLISHED_STATUS = "PUBLISHED"
DEAD_STATUS = "DEAD"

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


class DomainPublisher:
    """Coordinate the durable publication lifecycle for SYSTEM_DOMAIN events."""

    def __init__(
        self,
        *,
        session_factory: async_sessionmaker[AsyncSession],
        redis_client: Any,
        outbox_repository: DomainOutboxRepository,
        publication_repository: PublicationRepository,
        topology_repository: TopologyRepository,
        event_router: EventRouter,
        event_adapter: EventAdapter,
        settings: EventBusSettings,
        worker_id: str,
    ) -> None:
        if not worker_id or not worker_id.strip():
            raise ValueError("worker_id must be a non-empty string")

        self._session_factory = session_factory
        self._redis = redis_client
        self._outbox = outbox_repository
        self._publications = publication_repository
        self._topologies = topology_repository
        self._router = event_router
        self._adapter = event_adapter
        self._settings = settings
        self._worker_id = worker_id

    async def publish_batch(self) -> int:
        """Claim and process one batch of SYSTEM_DOMAIN outbox events.

        Returns the number of events successfully finalized in PostgreSQL.
        """

        async with self._session_factory() as session:
            async with session.begin():
                events = await self._outbox.claim_batch(
                    session,
                    worker_id=self._worker_id,
                    batch_size=self._settings.batch_size,
                    lease_seconds=self._settings.lease_seconds,
                )

        published_count = 0

        for event in events:
            try:
                was_published = await self._process_event(event)
                if was_published:
                    published_count += 1
            except Exception:
                logger.exception(
                    "Unexpected failure while processing domain event %s",
                    event.event_id,
                )

        return published_count

    async def _process_event(self, claimed_event: Any) -> bool:
        """Register, publish, and finalize one claimed outbox event."""

        event_id = claimed_event.event_id
        source_lease_token = claimed_event.lease_token

        publication = await self._get_or_create_publication(event_id)

        if publication is None:
            await self._retry_source(
                claimed_event,
                error="Unable to create or retrieve publication record",
            )
            return False

        publication_status = self._status_value(publication.status)

        if publication_status == PUBLISHED_STATUS:
            return await self._finalize_source(
                event_id=event_id,
                source_lease_token=source_lease_token,
            )

        if publication_status == DEAD_STATUS:
            await self._retry_source(
                claimed_event,
                error="Publication is already marked DEAD",
            )
            return False

        async with self._session_factory() as session:
            async with session.begin():
                publication_claim = await self._publications.claim_one(
                    session,
                    publication_id=publication.publication_id,
                    worker_id=self._worker_id,
                    lease_seconds=self._settings.lease_seconds,
                )

        if publication_claim is None:
            # Another worker may currently own this publication.
            # The source lease will be recovered after its expiration.
            return False

        try:
            envelope, stream_name = await self._build_message(
                event_id=event_id,
                topology_version=publication_claim.topology_version,
            )

            serialized_envelope = json.dumps(
                envelope,
                ensure_ascii=False,
                allow_nan=False,
                separators=(",", ":"),
                default=self._json_default,
            )

            # Redis I/O deliberately runs outside the PostgreSQL transaction.
            broker_message_id, was_appended = (
                await self._append_to_stream_idempotently(
                    event_id=event_id,
                    stream_name=stream_name,
                    serialized_envelope=serialized_envelope,
                )
            )

            if not was_appended:
                logger.info(
                    "domain_event_redis_append_deduplicated",
                    event_id=str(event_id),
                    stream_name=stream_name,
                    broker_message_id=broker_message_id,
                )

            return await self._finalize_publication(
                event_id=event_id,
                source_lease_token=source_lease_token,
                publication_claim=publication_claim,
                stream_name=stream_name,
                broker_message_id=broker_message_id,
            )

        except Exception as exc:
            logger.exception(
                "Redis publication failed for domain event %s",
                event_id,
            )
            await self._handle_publication_failure(
                claimed_event=claimed_event,
                publication_claim=publication_claim,
                error=str(exc),
            )
            return False

    async def _get_or_create_publication(self, event_id: Any) -> Any | None:
        """Create a publication once, preserving its original topology."""

        async with self._session_factory() as session:
            async with session.begin():
                publication = await self._publications.get_by_source(
                    session,
                    source_type=DOMAIN_OUTBOX_SOURCE,
                    source_event_id=event_id,
                    for_update=True,
                )

                if publication is not None:
                    return publication

                topology = await self._topologies.get_active_topology(
                    session
                )

                if topology is None:
                    raise RuntimeError("No active Event Bus topology found")

                return await self._publications.create_or_get(
                    session,
                    source_type=DOMAIN_OUTBOX_SOURCE,
                    source_event_id=event_id,
                    event_id=event_id,
                    topology_version=topology.topology_version,
                    routing_revision=1,
                    order_id=None,
                    aggregate_sequence=None,
                )

    async def _build_message(
        self,
        *,
        event_id: Any,
        topology_version: int,
    ) -> tuple[dict[str, Any], str]:
        """Build the envelope and deterministic Redis Stream destination."""

        async with self._session_factory() as session:
            event = await self._outbox.get_by_id(session, event_id)

            if event is None:
                raise RuntimeError(
                    f"Domain outbox event {event_id} no longer exists"
                )

            topology = await self._topologies.get_topology(
                session,
                topology_version,
            )

            if topology is None:
                raise RuntimeError(
                    f"Topology version {topology_version} was not found"
                )

            shard_index = self._router.calculate_shard(
                str(event.event_id),
                topology.shard_count,
                topology.hash_algorithm,
                topology.hash_version,
            )

            stream_name = self._router.build_stream_name(
                topology.stream_prefix,
                topology.topology_version,
                shard_index,
                topology.shard_count,
            )

            envelope = self._adapter.to_envelope(
                event,
                topology_version=topology.topology_version,
                routing_revision=1,
            )

            return envelope, stream_name

    async def _finalize_publication(
        self,
        *,
        event_id: Any,
        source_lease_token: Any,
        publication_claim: Any,
        stream_name: str,
        broker_message_id: str,
    ) -> bool:
        """Persist publication success and finalize its source atomically."""

        async with self._session_factory() as session:
            async with session.begin():
                publication_updated = (
                    await self._publications.mark_published(
                        session,
                        publication_id=publication_claim.publication_id,
                        worker_id=self._worker_id,
                        lease_token=publication_claim.lease_token,
                        stream_name=stream_name,
                        broker_message_id=broker_message_id,
                    )
                )

                if not publication_updated:
                    return False

                source_updated = await self._outbox.mark_published(
                    session,
                    event_id=event_id,
                    worker_id=self._worker_id,
                    lease_token=source_lease_token,
                )

                # The publication may be committed even if the source lease
                # was reclaimed. A later source claim can finalize it safely.
                return source_updated

    async def _finalize_source(
        self,
        *,
        event_id: Any,
        source_lease_token: Any,
    ) -> bool:
        """Finalize a source whose publication is already durable."""

        async with self._session_factory() as session:
            async with session.begin():
                return await self._outbox.mark_published(
                    session,
                    event_id=event_id,
                    worker_id=self._worker_id,
                    lease_token=source_lease_token,
                )

    async def _handle_publication_failure(
        self,
        *,
        claimed_event: Any,
        publication_claim: Any,
        error: str,
    ) -> None:
        """Retry or dead-letter both records using their current leases."""

        source_attempts = claimed_event.attempt_count
        publication_attempts = publication_claim.attempt_count

        should_mark_dead = (
            source_attempts >= self._settings.max_attempts
            and publication_attempts >= self._settings.max_attempts
        )

        async with self._session_factory() as session:
            async with session.begin():
                if should_mark_dead:
                    await self._publications.mark_dead(
                        session,
                        publication_id=publication_claim.publication_id,
                        worker_id=self._worker_id,
                        lease_token=publication_claim.lease_token,
                        error=error,
                        max_attempts=self._settings.max_attempts,
                    )

                    await self._outbox.mark_dead(
                        session,
                        event_id=claimed_event.event_id,
                        worker_id=self._worker_id,
                        lease_token=claimed_event.lease_token,
                        error=error,
                        max_attempts=self._settings.max_attempts,
                    )
                    return

                retry_attempt = max(
                    source_attempts,
                    publication_attempts,
                )
                retry_delay = self._calculate_retry_delay(retry_attempt)

                await self._publications.schedule_retry(
                    session,
                    publication_id=publication_claim.publication_id,
                    worker_id=self._worker_id,
                    lease_token=publication_claim.lease_token,
                    retry_delay_seconds=retry_delay,
                    error=error,
                )

                await self._outbox.schedule_retry(
                    session,
                    event_id=claimed_event.event_id,
                    worker_id=self._worker_id,
                    lease_token=claimed_event.lease_token,
                    retry_delay_seconds=retry_delay,
                    error=error,
                )

    async def _retry_source(
        self,
        claimed_event: Any,
        *,
        error: str,
    ) -> None:
        """Release a source claim for a later retry."""

        retry_delay = self._calculate_retry_delay(
            claimed_event.attempt_count
        )

        async with self._session_factory() as session:
            async with session.begin():
                if claimed_event.attempt_count >= self._settings.max_attempts:
                    await self._outbox.mark_dead(
                        session,
                        event_id=claimed_event.event_id,
                        worker_id=self._worker_id,
                        lease_token=claimed_event.lease_token,
                        error=error,
                        max_attempts=self._settings.max_attempts,
                    )
                    return

                await self._outbox.schedule_retry(
                    session,
                    event_id=claimed_event.event_id,
                    worker_id=self._worker_id,
                    lease_token=claimed_event.lease_token,
                    retry_delay_seconds=retry_delay,
                    error=error,
                )

    @staticmethod
    def _calculate_retry_delay(attempt: int) -> int:
        """Calculate capped exponential backoff."""

        exponent = max(attempt - 1, 0)
        return min(
            BASE_RETRY_DELAY_SECONDS**exponent,
            MAX_RETRY_DELAY_SECONDS,
        )

    @staticmethod
    def _status_value(status: Any) -> str:
        """Normalize plain strings and Enum status values."""

        return str(getattr(status, "value", status)).upper()

    @staticmethod
    def _normalize_message_id(message_id: Any) -> str:
        """Normalize Redis message IDs returned as bytes or strings."""

        if isinstance(message_id, bytes):
            return message_id.decode("utf-8")

        if not isinstance(message_id, str):
            raise TypeError("Redis XADD returned an invalid message ID")

        return message_id

    @staticmethod
    def _json_default(value: Any) -> str:
        """Serialize supported date/time values without lossy coercion."""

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
        """Append an event once within the configured deduplication window."""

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

        marker_key = (
            f"eventbus:publish-dedupe:v1:{event_id}"
        )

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