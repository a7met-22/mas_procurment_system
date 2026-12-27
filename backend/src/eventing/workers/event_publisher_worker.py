"""Independent background worker group for SYSTEM_DOMAIN publication."""

from __future__ import annotations

import asyncio
from collections.abc import Callable
from math import isfinite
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
        if not callable(publisher_factory):
            raise TypeError("publisher_factory must be callable")

        if (
            isinstance(shutdown_timeout_seconds, bool)
            or not isinstance(shutdown_timeout_seconds, (int, float))
            or not isfinite(shutdown_timeout_seconds)
            or shutdown_timeout_seconds <= 0
        ):
            raise ValueError(
                "shutdown_timeout_seconds must be a positive finite number"
            )

        if worker_group_id is not None:
            if (
                not isinstance(worker_group_id, str)
                or not worker_group_id.strip()
                or len(worker_group_id) > 128
            ):
                raise ValueError("Invalid worker_group_id")

        self._settings = settings or get_event_settings()
        self._publisher_factory = publisher_factory
        self._shutdown_timeout_seconds = float(
            shutdown_timeout_seconds
        )

        self._worker_group_id = (
            worker_group_id
            or f"publisher-{uuid4().hex[:12]}"
        )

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
        """Wait for polling interval or immediate shutdown."""

        try:
            await asyncio.wait_for(
                self._stop_event.wait(),
                timeout=self._settings.poll_interval_seconds,
            )
        except asyncio.TimeoutError:
            pass

    def _build_publishers(self) -> list[DomainPublisher]:
        """Create and validate every publisher before starting any task."""

        publishers: list[DomainPublisher] = []
        publisher_ids: set[int] = set()

        for worker_index in range(self._settings.publisher_workers):
            worker_id = f"{self._worker_group_id}-{worker_index}"

            publisher = self._publisher_factory(worker_id)

            if not isinstance(publisher, DomainPublisher):
                raise TypeError(
                    "publisher_factory must return DomainPublisher"
                )

            publisher_identity = id(publisher)

            if publisher_identity in publisher_ids:
                raise ValueError(
                    "publisher_factory must return a fresh "
                    "DomainPublisher for every worker"
                )

            publisher_ids.add(publisher_identity)
            publishers.append(publisher)

        return publishers

    async def _drain_tasks(
        self,
        tasks: tuple[asyncio.Task[None], ...],
    ) -> None:
        """Drain workers with bounded waiting and cancellation."""

        if not tasks:
            return

        _, pending = await asyncio.wait(
            tasks,
            timeout=self._shutdown_timeout_seconds,
        )

        if pending:
            logger.warning(
                "event_publisher_shutdown_timeout",
                worker_group_id=self._worker_group_id,
                pending_workers=len(pending),
            )

            for task in pending:
                task.cancel()

            _, still_pending = await asyncio.wait(
                pending,
                timeout=min(1.0, self._shutdown_timeout_seconds),
            )

            if still_pending:
                logger.critical(
                    "event_publisher_tasks_not_stopped",
                    worker_group_id=self._worker_group_id,
                    pending_workers=len(still_pending),
                )

        for task in tasks:
            if not task.done() or task.cancelled():
                continue

            try:
                error = task.exception()
            except asyncio.CancelledError:
                continue

            if error is not None:
                logger.error(
                    "event_publisher_task_failed_during_shutdown",
                    worker_group_id=self._worker_group_id,
                    error=str(error),
                )

    async def run_forever(self) -> None:
        """Start the publisher group and supervise its task lifecycle."""

        if self._running:
            raise RuntimeError(
                "EventPublisherWorker is already running"
            )

        self._running = True
        self._stop_event.clear()

        logger.info(
            "event_publisher_group_started",
            worker_group_id=self._worker_group_id,
            publisher_workers=self._settings.publisher_workers,
            batch_size=self._settings.batch_size,
        )

        try:
            # Build all publishers before starting concurrent tasks.
            publishers = self._build_publishers()

            self._tasks = [
                asyncio.create_task(
                    self._worker_loop(
                        worker_index=worker_index,
                        publisher=publisher,
                    ),
                    name=(
                        f"event-publisher-"
                        f"{self._worker_group_id}-{worker_index}"
                    ),
                )
                for worker_index, publisher in enumerate(publishers)
            ]

            await asyncio.gather(*self._tasks)

            if not self._stop_event.is_set():
                raise RuntimeError(
                    "Publisher group exited unexpectedly"
                )

        finally:
            # This method owns task shutdown and cleanup.
            self._stop_event.set()

            tasks = tuple(self._tasks)

            try:
                await self._drain_tasks(tasks)
            finally:
                self._tasks.clear()
                self._running = False

                logger.info(
                    "event_publisher_group_stopped",
                    worker_group_id=self._worker_group_id,
                )

    async def stop(self) -> None:
        """Signal graceful shutdown; runtime supervises task completion."""

        if not self._running:
            return

        logger.info(
            "event_publisher_shutdown_requested",
            worker_group_id=self._worker_group_id,
        )

        self._stop_event.set()