"""Background worker running ExistingOutboxBridge with settings & CircuitBreaker."""

from __future__ import annotations

import asyncio
import random
from uuid import uuid4

from sqlalchemy.exc import DBAPIError, OperationalError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from src.core.circuit_breaker import (
    AsyncCircuitBreaker,
    CircuitBreakerOpenError,
)
from src.core.logger import get_logger
from src.eventing.bridge.existing_outbox_bridge import ExistingOutboxBridge
from src.eventing.config.event_settings import (
    EventBusSettings,
    get_event_settings,
)

logger = get_logger("existing_outbox_bridge_worker")


class ExistingOutboxBridgeWorker:
    """Stateless worker bridging ORDER_WORKFLOW events into Event Bus publications."""

    def __init__(
        self,
        session_factory: async_sessionmaker[AsyncSession],
        bridge: ExistingOutboxBridge | None = None,
        *,
        settings: EventBusSettings | None = None,
        circuit_breaker: AsyncCircuitBreaker | None = None,
        worker_id: str | None = None,
    ) -> None:
        self._settings = settings or get_event_settings()
        self._session_factory = session_factory
        self._bridge = bridge or ExistingOutboxBridge(settings=self._settings)
        self._worker_id = worker_id or f"bridge-{uuid4().hex[:12]}"
        self._cb = circuit_breaker or AsyncCircuitBreaker(
            service_name="existing_outbox_bridge_db",
            retryable_exceptions=(
                OperationalError,
                DBAPIError,
                asyncio.TimeoutError,
            ),
        )
        self._running = False

    async def _fetch_candidates(self) -> list[str]:
        async with self._session_factory() as session:
            return await self._bridge.find_candidate_orders(
                session,
                limit=self._settings.bridge_batch_size,
            )

    async def _bridge_order_tx(self, order_id: str) -> int:
        async with self._session_factory() as session:
            async with session.begin():
                outcome = await self._bridge.bridge_single_order(
                    session,
                    order_id=order_id,
                    max_events_per_order=self._settings.bridge_max_events_per_order,
                )
                return outcome.bridged_count

    async def _process_single_order(self, order_id: str) -> int:
        """Execute per-order transaction protected by the system Circuit Breaker."""

        try:
            return await self._cb.call(self._bridge_order_tx, order_id)

        except CircuitBreakerOpenError:
            # الدائرة مفتوحة بسبب تعطل عام في الداتابيز؛ لا نسجل خطأ على الطلب
            raise

        except Exception as exc:
            error_msg = f"{type(exc).__name__}: {exc}"
            # نستخدم إعدادات الـ Circuit Breaker لحساب التأخير العشوائي الموحد
            delay = random.uniform(
                self._cb.base_delay,
                self._cb.max_delay,
            )

            logger.warning(
                "order_bridge_failed_scheduling_backoff",
                worker_id=self._worker_id,
                order_id=order_id,
                backoff_seconds=round(delay, 2),
                error=error_msg,
            )

            try:
                async with self._session_factory() as err_session:
                    async with err_session.begin():
                        await self._bridge.record_bridge_failure(
                            err_session,
                            order_id=order_id,
                            error=error_msg,
                            backoff_seconds=delay,
                        )
            except Exception as record_exc:
                logger.error(
                    "order_bridge_failure_record_error",
                    order_id=order_id,
                    error=str(record_exc),
                )

            return 0

    async def run_once(self) -> int:
        """Discover candidate orders and bridge each in an isolated transaction."""

        candidate_orders = await self._cb.call(self._fetch_candidates)

        if not candidate_orders:
            return 0

        total_bridged = 0
        for order_id in candidate_orders:
            if not self._running:
                break
            total_bridged += await self._process_single_order(order_id)

        return total_bridged

    async def run_forever(self) -> None:
        self._running = True
        logger.info(
            "existing_outbox_bridge_worker_started",
            worker_id=self._worker_id,
            batch_size=self._settings.bridge_batch_size,
            max_events_per_order=self._settings.bridge_max_events_per_order,
            poll_interval=self._settings.bridge_poll_interval_seconds,
        )

        try:
            while self._running:
                try:
                    bridged_count = await self.run_once()
                    if bridged_count == 0:
                        await asyncio.sleep(self._settings.bridge_poll_interval_seconds)

                except CircuitBreakerOpenError:
                    logger.warning(
                        "existing_outbox_bridge_circuit_open_backing_off",
                        worker_id=self._worker_id,
                        sleep_seconds=self._cb.recovery_timeout_seconds,
                    )
                    await asyncio.sleep(self._cb.recovery_timeout_seconds)

                except asyncio.CancelledError:
                    raise

                except Exception as loop_exc:
                    logger.error(
                        "existing_outbox_bridge_loop_error",
                        worker_id=self._worker_id,
                        error=str(loop_exc),
                    )
                    await asyncio.sleep(self._settings.bridge_poll_interval_seconds)
        finally:
            logger.info(
                "existing_outbox_bridge_worker_stopped",
                worker_id=self._worker_id,
            )

    def stop(self) -> None:
        self._running = False
