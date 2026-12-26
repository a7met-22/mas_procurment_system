
"""Independent background worker for publishing SYSTEM_DOMAIN events.

publisher_factory	ينشئ Publisher مستقلاً لكل Worker
publisher_workers	عدد Workers المتوازية
poll_interval_seconds	فترة الانتظار بين دورات الفحص
shutdown_timeout_seconds	أقصى انتظار للإيقاف المنظم
worker_group_id	هوية مجموعة العمال، وتُولّد تلقائياً عند عدم تمريرها"""

from __future__ import annotations

import asyncio
from collections.abc import Callable
from uuid import uuid4

from src.core.logger import get_logger
from src.eventing.config.event_settings import (
    EventBusSettings,
    get_event_settings,
)
from src.eventing.publishers.domain_publisher import DomainPublisher


logger = get_logger("event_publisher_worker")


class EventPublisherWorker:
    """Run independent DomainPublisher instances concurrently."""

    def __init__(
        self,
        publisher_factory: Callable[[str], DomainPublisher],
        *,
        settings: EventBusSettings | None = None,
        shutdown_timeout_seconds: float = 30.0,
        worker_group_id: str | None = None,
    ) -> None:
        if shutdown_timeout_seconds <= 0:
            raise ValueError("shutdown_timeout_seconds must be positive")

        self._settings = settings or get_event_settings()
        self._publisher_factory = publisher_factory
        self._shutdown_timeout_seconds = shutdown_timeout_seconds
        self._worker_group_id = worker_group_id or f"publisher-{uuid4().hex[:12]}"

        self._stop_event = asyncio.Event()
        self._running = False
        self._tasks: list[asyncio.Task[None]] = []

    async def _worker_loop(
        self,
        *,
        worker_index: int,
        publisher: DomainPublisher,
    ) -> None:
        """Continuously publish batches until shutdown is requested."""

        worker_id = f"{self._worker_group_id}-{worker_index}"

        logger.info(
            "event_publisher_worker_started",
            worker_id=worker_id,
            batch_size=self._settings.batch_size,
            poll_interval=self._settings.poll_interval_seconds,
        )

        try:
            while not self._stop_event.is_set():
                try:
                    published_count = await publisher.publish_batch()

                    logger.debug(
                        "event_publisher_batch_completed",
                        worker_id=worker_id,
                        published_count=published_count,
                    )

                    if published_count == 0:
                        await self._wait_for_next_poll()

                except asyncio.CancelledError:
                    raise

                except Exception as exc:
                    logger.exception(
                        "event_publisher_loop_error",
                        worker_id=worker_id,
                        error=str(exc),
                    )
                    await self._wait_for_next_poll()

        finally:
            logger.info(
                "event_publisher_worker_stopped",
                worker_id=worker_id,
            )

    async def _wait_for_next_poll(self) -> None:
        """Wait for the polling interval or an immediate shutdown signal."""

        try:
            await asyncio.wait_for(
                self._stop_event.wait(),
                timeout=self._settings.poll_interval_seconds,
            )
        except asyncio.TimeoutError:
            pass

    async def run_forever(self) -> None:
        """Start all publisher workers and wait for graceful shutdown."""

        if self._running:
            raise RuntimeError("EventPublisherWorker is already running")

        self._running = True
        self._stop_event.clear()

        logger.info(
            "event_publisher_group_started",
            worker_group_id=self._worker_group_id,
            publisher_workers=self._settings.publisher_workers,
            batch_size=self._settings.batch_size,
        )

        try:
            for worker_index in range(self._settings.publisher_workers):
                worker_id = f"{self._worker_group_id}-{worker_index}"

                publisher = self._publisher_factory(worker_id)

                if not isinstance(publisher, DomainPublisher):
                    raise TypeError(
                        "publisher_factory must return DomainPublisher"
                    )

                task = asyncio.create_task(
                    self._worker_loop(
                        worker_index=worker_index,
                        publisher=publisher,
                    ),
                    name=f"event-publisher-{worker_id}",
                )
                self._tasks.append(task)

            await asyncio.gather(*self._tasks)

        finally:
            self._stop_event.set()
            self._running = False
            self._tasks.clear()

            logger.info(
                "event_publisher_group_stopped",
                worker_group_id=self._worker_group_id,
            )

    async def stop(self) -> None:
        """Request shutdown and wait for workers within a bounded timeout."""

        if not self._running:
            return

        logger.info(
            "event_publisher_shutdown_requested",
            worker_group_id=self._worker_group_id,
            timeout_seconds=self._shutdown_timeout_seconds,
        )

        self._stop_event.set()

        tasks = list(self._tasks)

        if not tasks:
            return

        try:
            await asyncio.wait_for(
                asyncio.gather(*tasks, return_exceptions=True),
                timeout=self._shutdown_timeout_seconds,
            )

        except asyncio.TimeoutError:
            logger.warning(
                "event_publisher_shutdown_timeout",
                worker_group_id=self._worker_group_id,
                timeout_seconds=self._shutdown_timeout_seconds,
            )

            for task in tasks:
                if not task.done():
                    task.cancel()

            await asyncio.gather(*tasks, return_exceptions=True)
