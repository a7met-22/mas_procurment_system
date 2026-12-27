"""Supervise the ORDER_WORKFLOW publisher lifecycle."""

from __future__ import annotations

import asyncio

from src.core.logger import get_logger
from src.eventing.config.event_settings import (
    EventBusSettings,
    get_event_settings,
)
from src.eventing.publishers.order_workflow_publisher import (
    OrderWorkflowPublisher,
)


logger = get_logger("order_workflow_publisher_worker")


class OrderWorkflowPublisherWorker:
    """Run one ORDER_WORKFLOW publisher until graceful shutdown."""

    def __init__(
        self,
        publisher: OrderWorkflowPublisher,
        *,
        settings: EventBusSettings | None = None,
        worker_id: str,
    ) -> None:
        if not isinstance(publisher, OrderWorkflowPublisher):
            raise TypeError("publisher must be an OrderWorkflowPublisher")

        if (
            not isinstance(worker_id, str)
            or not worker_id.strip()
            or len(worker_id) > 128
        ):
            raise ValueError("Invalid worker_id")

        self._publisher = publisher
        self._settings = settings or get_event_settings()
        self._worker_id = worker_id

        self._stop_event = asyncio.Event()
        self._running = False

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
        """Run publication cycles until graceful shutdown is requested."""

        if self._running:
            raise RuntimeError(
                "OrderWorkflowPublisherWorker is already running"
            )

        self._running = True
        self._stop_event.clear()

        logger.info(
            "order_workflow_publisher_worker_started",
            worker_id=self._worker_id,
            batch_size=self._settings.batch_size,
            poll_interval=self._settings.poll_interval_seconds,
        )

        try:
            while not self._stop_event.is_set():
                try:
                    published_count = await self._publisher.publish_batch()

                    logger.debug(
                        "order_workflow_publication_batch_completed",
                        worker_id=self._worker_id,
                        published_count=published_count,
                    )

                    if published_count == 0:
                        await self._wait_for_next_poll()

                except asyncio.CancelledError:
                    raise

                except Exception as exc:
                    logger.exception(
                        "order_workflow_publisher_loop_error",
                        worker_id=self._worker_id,
                        error=str(exc),
                    )

                    await self._wait_for_next_poll()

        finally:
            self._stop_event.set()
            self._running = False

            logger.info(
                "order_workflow_publisher_worker_stopped",
                worker_id=self._worker_id,
            )

    def stop(self) -> None:
        """Request graceful shutdown without blocking the event loop."""

        if not self._running:
            return

        logger.info(
            "order_workflow_publisher_shutdown_requested",
            worker_id=self._worker_id,
        )

        self._stop_event.set()