from __future__ import annotations

import asyncio
from typing import Any

from redis.asyncio import Redis
from redis.exceptions import ResponseError, RedisError

from src.core.logger import get_logger
from src.eventing.consumers.event_processor import EventProcessor

logger = get_logger("event_consumer_worker")


class EventConsumerWorker:
    """
    Consume Redis Stream events through the EventProcessor.

    PostgreSQL owns processing idempotency.
    This worker owns Redis delivery acknowledgements.
    """

    def __init__(
        self,
        *,
        redis_client: Redis,
        processor: EventProcessor,
        stream_name: str,
        consumer_group: str,
        consumer_name: str,
        batch_size: int = 10,
        concurrency: int = 5,
        block_ms: int = 1000,
        retry_delay_seconds: float = 2.0,
    ) -> None:

        if not stream_name.strip():
            raise ValueError("stream_name must not be empty")

        if not consumer_group.strip():
            raise ValueError("consumer_group must not be empty")

        if not consumer_name.strip():
            raise ValueError("consumer_name must not be empty")

        if batch_size <= 0:
            raise ValueError("batch_size must be positive")

        if concurrency <= 0:
            raise ValueError("concurrency must be positive")

        if block_ms <= 0:
            raise ValueError("block_ms must be positive")

        if retry_delay_seconds <= 0:
            raise ValueError("retry_delay_seconds must be positive")

        self._redis = redis_client
        self._processor = processor

        self._stream_name = stream_name
        self._consumer_group = consumer_group
        self._consumer_name = consumer_name

        self._batch_size = batch_size
        self._concurrency = concurrency
        self._block_ms = block_ms
        self._retry_delay_seconds = retry_delay_seconds

        self._stop_event = asyncio.Event()
        self._running = False

    async def ensure_consumer_group(self) -> None:
        """Create the consumer group if it does not exist."""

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
        """Run the consumer loop until shutdown is requested."""

        if self._running:
            raise RuntimeError("Consumer worker is already running")

        self._running = True

        try:
            await self.ensure_consumer_group()

            logger.info(
                "Consumer started: stream=%s group=%s consumer=%s",
                self._stream_name,
                self._consumer_group,
                self._consumer_name,
            )

            while not self._stop_event.is_set():

                try:
                    messages = await self._redis.xreadgroup(
                        groupname=self._consumer_group,
                        consumername=self._consumer_name,
                        streams={self._stream_name: ">"},
                        count=self._batch_size,
                        block=self._block_ms,
                    )

                    for _, entries in messages:
                        await self._process_batch(entries)

                except asyncio.CancelledError:
                    raise

                except RedisError:
                    logger.exception(
                        "Redis consumer operation failed"
                    )

                    await self._wait_before_retry()

                except Exception:
                    logger.exception(
                        "Unexpected consumer worker error"
                    )

                    await self._wait_before_retry()

        finally:
            self._running = False

            logger.info(
                "Consumer stopped: %s",
                self._consumer_name,
            )

    async def _process_batch(
        self,
        entries: list[Any],
    ) -> None:
        """Process a bounded batch with limited concurrency."""

        semaphore = asyncio.Semaphore(self._concurrency)

        async def process_entry(
            message_id: Any,
            fields: dict[Any, Any],
        ) -> None:

            async with semaphore:
                await self._process_message(
                    message_id=message_id,
                    fields=fields,
                )

        await asyncio.gather(
            *(
                process_entry(message_id, fields)
                for message_id, fields in entries
            )
        )

    async def _process_message(
        self,
        *,
        message_id: Any,
        fields: dict[Any, Any],
    ) -> None:
        """Process one message and ACK only when safe."""

        try:
            result = await self._processor.process_message(fields)

            if result.acknowledged:
                await self._redis.xack(
                    self._stream_name,
                    self._consumer_group,
                    message_id,
                )

                return

            logger.warning(
                "Message remains pending: "
                "stream=%s message_id=%s status=%s",
                self._stream_name,
                message_id,
                result.status.value,
            )

        except asyncio.CancelledError:
            raise

        except Exception:
            # Never ACK an event whose processing is uncertain.
            logger.exception(
                "Message processing failed: "
                "stream=%s message_id=%s",
                self._stream_name,
                message_id,
            )

    async def _wait_before_retry(self) -> None:
        """Wait for retry delay or shutdown."""

        try:
            await asyncio.wait_for(
                self._stop_event.wait(),
                timeout=self._retry_delay_seconds,
            )

        except asyncio.TimeoutError:
            pass

    def stop(self) -> None:
        """Request graceful shutdown."""

        self._stop_event.set()