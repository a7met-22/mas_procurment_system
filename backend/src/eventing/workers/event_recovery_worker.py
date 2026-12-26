
from __future__ import annotations

import asyncio
import hashlib
import json
from typing import Any
from uuid import UUID

from redis.asyncio import Redis
from redis.exceptions import RedisError, ResponseError

from src.core.logger import get_logger
from src.eventing.consumers.event_processor import (
    EventProcessor,
    ProcessingStatus,
)
from src.eventing.recovery.recovery_manager import (
    RecoveredMessage,
    RecoveryManager,
)
from src.eventing.repositories.dlq_repository import (
    DeadLetterRepository,
)

logger = get_logger("event_recovery_worker")


class EventRecoveryWorker:
    """
    Recover and process Redis Stream pending messages.

    RecoveryManager owns discovery and Redis claiming.
    This worker owns processing decisions, DLQ persistence and ACK.

    PostgreSQL DLQ commit must succeed before Redis XACK.
    """

    def __init__(
        self,
        *,
        redis_client: Redis,
        recovery_manager: RecoveryManager,
        processor: EventProcessor,
        dead_letter_repository: DeadLetterRepository,
        session_factory: Any,
        stream_name: str,
        consumer_group: str,
        consumer_name: str,
        concurrency: int = 5,
        poll_interval_seconds: float = 2.0,
    ) -> None:
        if not stream_name.strip():
            raise ValueError("stream_name must not be empty")

        if not consumer_group.strip():
            raise ValueError("consumer_group must not be empty")

        if not consumer_name.strip():
            raise ValueError("consumer_name must not be empty")

        if concurrency <= 0:
            raise ValueError("concurrency must be positive")

        if poll_interval_seconds <= 0:
            raise ValueError(
                "poll_interval_seconds must be positive"
            )

        self._redis = redis_client
        self._recovery_manager = recovery_manager
        self._processor = processor
        self._dlq_repository = dead_letter_repository
        self._session_factory = session_factory

        self._stream_name = stream_name
        self._consumer_group = consumer_group
        self._consumer_name = consumer_name

        self._concurrency = concurrency
        self._poll_interval = poll_interval_seconds

        self._stop_event = asyncio.Event()
        self._running = False

    async def ensure_consumer_group(self) -> None:
        """Ensure the Redis consumer group exists."""

        try:
            await self._redis.xgroup_create(
                name=self._stream_name,
                groupname=self._consumer_group,
                id="0-0",
                mkstream=True,
            )

        except ResponseError as exc:
            if not str(exc).startswith("BUSYGROUP"):
                raise

    async def run(self) -> None:
        """Run recovery cycles until graceful shutdown."""

        if self._running:
            raise RuntimeError(
                "Recovery worker is already running"
            )

        self._running = True

        try:
            await self.ensure_consumer_group()

            logger.info(
                "Recovery worker started: stream=%s group=%s consumer=%s",
                self._stream_name,
                self._consumer_group,
                self._consumer_name,
            )

            while not self._stop_event.is_set():
                try:
                    recovered = (
                        await self._recovery_manager.recover_pending()
                    )

                    if recovered:
                        await self._process_batch(recovered)

                except asyncio.CancelledError:
                    raise

                except RedisError:
                    logger.exception(
                        "Redis recovery operation failed"
                    )

                except Exception:
                    logger.exception(
                        "Unexpected recovery cycle failure"
                    )

                await self._wait_for_next_cycle()

        finally:
            self._running = False

            logger.info(
                "Recovery worker stopped: %s",
                self._consumer_name,
            )

    async def _process_batch(
        self,
        messages: list[RecoveredMessage],
    ) -> None:
        """Process a bounded batch with limited concurrency."""

        semaphore = asyncio.Semaphore(self._concurrency)

        async def process_one(
            message: RecoveredMessage,
        ) -> None:
            async with semaphore:
                await self._process_message(message)

        tasks = [
            asyncio.create_task(process_one(message))
            for message in messages
        ]

        results = await asyncio.gather(
            *tasks,
            return_exceptions=True,
        )

        for result in results:
            if isinstance(result, BaseException):
                if isinstance(result, asyncio.CancelledError):
                    raise result

                logger.error(
                    "Recovery batch task failed",
                    exc_info=(
                        type(result),
                        result,
                        result.__traceback__,
                    ),
                )

    async def _process_message(
        self,
        message: RecoveredMessage,
    ) -> None:
        """Process one recovered message and ACK only when safe."""

        try:
            result = await self._processor.process_message(
                message.fields
            )

            if result.status in {
                ProcessingStatus.PROCESSED,
                ProcessingStatus.ALREADY_PROCESSED,
            }:
                await self._ack(message.message_id)
                return

            if result.status == ProcessingStatus.EXHAUSTED:
                await self._persist_to_dlq_and_ack(
                    message=message,
                    failure_reason=(
                        "MAX_PROCESSING_ATTEMPTS_EXHAUSTED"
                    ),
                )
                return

            if result.status == ProcessingStatus.INVALID:
                # Valid identifiable envelopes can use the existing DLQ.
                # Messages without a valid UUID remain pending for raw quarantine.
                persisted = await self._try_quarantine_invalid(
                    message=message,
                    failure_reason=(
                        result.error or "INVALID_EVENT_MESSAGE"
                    ),
                )

                if persisted:
                    return

            logger.warning(
                "Recovered message remains pending: "
                "stream=%s message_id=%s status=%s",
                self._stream_name,
                message.message_id,
                result.status.value,
            )

        except asyncio.CancelledError:
            raise

        except Exception:
            # Never ACK when processing or durable persistence is uncertain.
            logger.exception(
                "Recovered message processing failed: "
                "stream=%s message_id=%s",
                self._stream_name,
                message.message_id,
            )

    async def _try_quarantine_invalid(
        self,
        *,
        message: RecoveredMessage,
        failure_reason: str,
    ) -> bool:
        """
        Persist identifiable invalid envelopes in the existing DLQ.

        Raw messages without a valid canonical event UUID cannot be
        represented by the current DLQ schema and remain pending.
        """

        try:
            envelope, event_id, payload_hash = (
                self._parse_dlq_payload(message.fields)
            )

        except (KeyError, TypeError, ValueError, UnicodeDecodeError,
                json.JSONDecodeError):
            logger.error(
                "Invalid message cannot be represented by current DLQ; "
                "leaving pending: %s",
                message.message_id,
            )
            return False

        await self._persist_to_dlq_and_ack(
            message=message,
            failure_reason=failure_reason,
            envelope=envelope,
            event_id=event_id,
            payload_hash=payload_hash,
        )

        return True

    async def _persist_to_dlq_and_ack(
        self,
        *,
        message: RecoveredMessage,
        failure_reason: str,
        envelope: dict[str, Any] | None = None,
        event_id: UUID | None = None,
        payload_hash: str | None = None,
    ) -> None:
        """
        Persist the DLQ record and commit before acknowledging Redis.

        Repeated execution is safe because DLQ identity is based on
        source_stream + source_message_id + consumer_group.
        """

        if envelope is None or event_id is None or payload_hash is None:
            envelope, event_id, payload_hash = (
                self._parse_dlq_payload(message.fields)
            )

        async with self._session_factory() as session:
            async with session.begin():
                await self._dlq_repository.enqueue(
                    session,
                    source_stream=self._stream_name,
                    source_message_id=message.message_id,
                    consumer_group=self._consumer_group,
                    event_id=event_id,
                    failure_reason=failure_reason,
                    payload_hash=payload_hash,
                    original_envelope=envelope,
                    delivery_count=message.delivery_count,
                )

        # The PostgreSQL transaction has committed at this point.
        await self._ack(message.message_id)

    @staticmethod
    def _parse_dlq_payload(
        fields: dict[Any, Any],
    ) -> tuple[dict[str, Any], UUID, str]:
        """Parse the original envelope and calculate its exact payload hash."""

        raw_data = fields.get("data")

        if raw_data is None:
            raw_data = fields.get(b"data")

        if raw_data is None:
            raise ValueError(
                "Redis message is missing the data field"
            )

        if isinstance(raw_data, bytes):
            payload_bytes = raw_data
            raw_text = raw_data.decode("utf-8")

        elif isinstance(raw_data, str):
            payload_bytes = raw_data.encode("utf-8")
            raw_text = raw_data

        else:
            raise TypeError(
                "Redis data field must be bytes or str"
            )

        envelope = json.loads(raw_text)

        if not isinstance(envelope, dict):
            raise ValueError(
                "Event envelope must be a JSON object"
            )

        raw_event_id = envelope.get("event_id")

        if not isinstance(raw_event_id, str):
            raise ValueError(
                "Envelope event_id must be a string"
            )

        event_id = UUID(raw_event_id)

        # Preserve the original envelope. Do not silently normalize its ID.
        if raw_event_id != str(event_id):
            raise ValueError(
                "Envelope event_id must use canonical UUID format"
            )

        payload_hash = hashlib.sha256(
            payload_bytes
        ).hexdigest()

        return envelope, event_id, payload_hash

    async def _ack(
        self,
        message_id: str,
    ) -> None:
        """Acknowledge only after durable processing or DLQ commit."""

        acknowledged = await self._redis.xack(
            self._stream_name,
            self._consumer_group,
            message_id,
        )

        if acknowledged == 0:
            logger.warning(
                "Redis ACK did not remove a pending entry: "
                "stream=%s message_id=%s",
                self._stream_name,
                message_id,
            )

    async def _wait_for_next_cycle(self) -> None:
        """Wait for the next recovery cycle or shutdown."""

        try:
            await asyncio.wait_for(
                self._stop_event.wait(),
                timeout=self._poll_interval,
            )

        except asyncio.TimeoutError:
            pass

    def stop(self) -> None:
        """Request graceful shutdown."""

        self._stop_event.set()
