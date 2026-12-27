from __future__ import annotations

import asyncio
import inspect
import random
from collections.abc import Awaitable, Callable, Sequence
from dataclasses import dataclass
from enum import Enum
from math import isfinite
from typing import TypeAlias

from src.core.logger import get_logger


logger = get_logger("event_bus_runtime")


AsyncOperation: TypeAlias = Callable[[], Awaitable[None]]
LifecycleOperation: TypeAlias = Callable[[], Awaitable[None] | None]
WorkerFactory: TypeAlias = Callable[[], "WorkerInstance"]


class RuntimeState(str, Enum):
    STOPPED = "STOPPED"
    STARTING = "STARTING"
    RUNNING = "RUNNING"
    DEGRADED = "DEGRADED"
    STOPPING = "STOPPING"
    FAILED = "FAILED"


@dataclass(frozen=True, slots=True)
class WorkerInstance:
    """
    One disposable worker instance.

    The runtime creates a fresh instance for every execution attempt.
    Shared infrastructure resources remain owned by the application.
    """

    run: AsyncOperation
    stop: LifecycleOperation
    cleanup: LifecycleOperation | None = None

    def __post_init__(self) -> None:
        if not callable(self.run):
            raise TypeError("Worker run must be callable")

        if not callable(self.stop):
            raise TypeError("Worker stop must be callable")

        if self.cleanup is not None and not callable(self.cleanup):
            raise TypeError("Worker cleanup must be callable")


@dataclass(frozen=True, slots=True)
class RuntimeWorker:
    """Factory-backed registration for a logical worker."""

    name: str
    factory: WorkerFactory

    def __post_init__(self) -> None:
        if not self.name or not self.name.strip():
            raise ValueError("Worker name must not be empty")

        if not callable(self.factory):
            raise TypeError("Worker factory must be callable")


class EventBusRuntime:
    """
    Supervise event-bus workers with bounded restart attempts.

    Each restart creates a new worker instance. The runtime does not own
    shared Redis or PostgreSQL clients.
    """

    def __init__(
        self,
        *,
        workers: Sequence[RuntimeWorker],
        shutdown_timeout_seconds: float = 30.0,
        max_restart_attempts: int = 5,
        restart_base_delay_seconds: float = 1.0,
        restart_max_delay_seconds: float = 30.0,
        restart_jitter_ratio: float = 0.2,
        stable_after_seconds: float = 300.0,
    ) -> None:
        self._validate_positive_finite(
            "shutdown_timeout_seconds",
            shutdown_timeout_seconds,
        )
        self._validate_positive_finite(
            "restart_base_delay_seconds",
            restart_base_delay_seconds,
        )
        self._validate_positive_finite(
            "restart_max_delay_seconds",
            restart_max_delay_seconds,
        )
        self._validate_positive_finite(
            "stable_after_seconds",
            stable_after_seconds,
        )

        if max_restart_attempts < 0:
            raise ValueError("max_restart_attempts must not be negative")

        if restart_jitter_ratio < 0 or restart_jitter_ratio > 1:
            raise ValueError("restart_jitter_ratio must be between 0 and 1")

        if restart_max_delay_seconds < restart_base_delay_seconds:
            raise ValueError(
                "restart_max_delay_seconds must be greater than or "
                "equal to restart_base_delay_seconds"
            )

        self._workers = tuple(workers)

        if not self._workers:
            raise ValueError("At least one worker must be registered")

        names = [worker.name for worker in self._workers]

        if len(names) != len(set(names)):
            raise ValueError("Worker names must be unique")

        self._shutdown_timeout = shutdown_timeout_seconds
        self._max_restart_attempts = max_restart_attempts
        self._restart_base_delay = restart_base_delay_seconds
        self._restart_max_delay = restart_max_delay_seconds
        self._restart_jitter_ratio = restart_jitter_ratio
        self._stable_after = stable_after_seconds

        self._state = RuntimeState.STOPPED

        self._supervisor_tasks: dict[str, asyncio.Task[None]] = {}
        self._active_instances: dict[str, WorkerInstance] = {}
        self._restarting_workers: set[str] = set()

        self._shutdown_event = asyncio.Event()
        self._failure_event = asyncio.Event()
        self._lifecycle_lock = asyncio.Lock()

    @staticmethod
    def _validate_positive_finite(name: str, value: float) -> None:
        if not isfinite(value) or value <= 0:
            raise ValueError(f"{name} must be a positive finite number")

    @property
    def state(self) -> RuntimeState:
        return self._state

    @property
    def running(self) -> bool:
        return self._state in {
            RuntimeState.RUNNING,
            RuntimeState.DEGRADED,
        }

    @property
    def failure_event(self) -> asyncio.Event:
        """
        Event set when a worker exhausts its restart budget.

        Application lifecycle can await this event in a later integration.
        """

        return self._failure_event

    async def wait_failed(self) -> None:
        """Wait until a worker exhausts its restart budget."""

        await self._failure_event.wait()

    async def start(self) -> None:
        """Start one supervisor task per registered logical worker."""

        async with self._lifecycle_lock:
            if self._state in {
                RuntimeState.STARTING,
                RuntimeState.RUNNING,
                RuntimeState.DEGRADED,
                RuntimeState.STOPPING,
            }:
                raise RuntimeError(
                    f"Cannot start runtime while state is {self._state.value}"
                )

            if any(
                not task.done()
                for task in self._supervisor_tasks.values()
            ):
                raise RuntimeError(
                    "Previous supervisor tasks are still running"
                )

            self._supervisor_tasks.clear()
            self._active_instances.clear()
            self._restarting_workers.clear()

            self._shutdown_event = asyncio.Event()
            self._failure_event = asyncio.Event()

            self._state = RuntimeState.STARTING

            try:
                for worker in self._workers:
                    task = asyncio.create_task(
                        self._supervise(worker),
                        name=f"event-bus:supervisor:{worker.name}",
                    )
                    self._supervisor_tasks[worker.name] = task

                self._state = RuntimeState.RUNNING

            except Exception:
                self._state = RuntimeState.FAILED
                self._shutdown_event.set()

                for task in self._supervisor_tasks.values():
                    task.cancel()

                raise

            logger.info(
                "event_bus_runtime_started",
                worker_count=len(self._workers),
            )

    async def _supervise(self, worker: RuntimeWorker) -> None:
        """Run and supervise one logical worker."""

        restart_count = 0

        while not self._shutdown_event.is_set():
            attempt_started_at = asyncio.get_running_loop().time()
            instance: WorkerInstance | None = None
            failure: Exception | None = None

            try:
                instance = worker.factory()

                if not isinstance(instance, WorkerInstance):
                    raise TypeError(
                        f"Factory for {worker.name} must return "
                        "WorkerInstance"
                    )

                if self._shutdown_event.is_set():
                    return

                self._active_instances[worker.name] = instance
                self._restarting_workers.discard(worker.name)
                self._refresh_state()

                logger.info(
                    "event_bus_worker_started",
                    worker_name=worker.name,
                    restart_count=restart_count,
                )

                await instance.run()

                if not self._shutdown_event.is_set():
                    raise RuntimeError(
                        f"Worker {worker.name} exited unexpectedly"
                    )

                return

            except asyncio.CancelledError:
                raise

            except Exception as exc:
                failure = exc

            finally:
                if instance is not None:
                    active = self._active_instances.get(worker.name)

                    if active is instance:
                        self._active_instances.pop(worker.name, None)

                    await self._cleanup_instance(
                        worker_name=worker.name,
                        instance=instance,
                    )

            if self._shutdown_event.is_set():
                return

            elapsed = (
                asyncio.get_running_loop().time() - attempt_started_at
            )

            if elapsed >= self._stable_after:
                restart_count = 0

            if restart_count >= self._max_restart_attempts:
                self._mark_failed(
                    worker_name=worker.name,
                    error=failure,
                    restart_count=restart_count,
                )
                return

            restart_count += 1
            self._restarting_workers.add(worker.name)
            self._refresh_state()

            delay = self._calculate_restart_delay(restart_count)

            logger.warning(
                "event_bus_worker_restart_scheduled",
                worker_name=worker.name,
                restart_count=restart_count,
                max_restart_attempts=self._max_restart_attempts,
                delay_seconds=delay,
                error=str(failure) if failure else None,
            )

            try:
                await asyncio.wait_for(
                    self._shutdown_event.wait(),
                    timeout=delay,
                )
            except TimeoutError:
                continue

            return

    async def _cleanup_instance(
        self,
        *,
        worker_name: str,
        instance: WorkerInstance,
    ) -> None:
        """Run instance cleanup without hiding the original failure."""

        if instance.cleanup is None:
            return

        try:
            await self._invoke(instance.cleanup)
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            logger.error(
                "event_bus_worker_cleanup_failed",
                worker_name=worker_name,
                error=str(exc),
            )

    @staticmethod
    async def _invoke(operation: LifecycleOperation) -> None:
        """Invoke either a synchronous or asynchronous lifecycle callback."""

        result = operation()

        if inspect.isawaitable(result):
            await result

    def _calculate_restart_delay(self, restart_count: int) -> float:
        """Calculate capped exponential backoff with bounded jitter."""

        exponential_delay = min(
            self._restart_base_delay * (2 ** (restart_count - 1)),
            self._restart_max_delay,
        )

        jitter = random.uniform(
            -self._restart_jitter_ratio,
            self._restart_jitter_ratio,
        )

        return max(0.0, exponential_delay * (1 + jitter))

    def _refresh_state(self) -> None:
        """Refresh runtime state without overriding terminal states."""

        if self._state in {
            RuntimeState.STOPPING,
            RuntimeState.STOPPED,
            RuntimeState.FAILED,
        }:
            return

        if self._restarting_workers:
            self._state = RuntimeState.DEGRADED
        else:
            self._state = RuntimeState.RUNNING

    def _mark_failed(
        self,
        *,
        worker_name: str,
        error: Exception | None,
        restart_count: int,
    ) -> None:
        """Publish terminal supervision failure."""

        self._state = RuntimeState.FAILED
        self._failure_event.set()

        logger.critical(
            "event_bus_worker_restart_exhausted",
            worker_name=worker_name,
            restart_count=restart_count,
            error=str(error) if error else None,
        )

    async def stop(self) -> None:
        """Stop all workers within one global shutdown deadline."""

        async with self._lifecycle_lock:
            if self._state == RuntimeState.STOPPED:
                return

            self._state = RuntimeState.STOPPING
            self._shutdown_event.set()

            logger.info("event_bus_runtime_stopping")

            loop = asyncio.get_running_loop()
            deadline = loop.time() + self._shutdown_timeout

            stop_tasks = [
                asyncio.create_task(
                    self._stop_instance(
                        worker_name=name,
                        instance=instance,
                    ),
                    name=f"event-bus:stop:{name}",
                )
                for name, instance in tuple(self._active_instances.items())
            ]

            all_tasks: set[asyncio.Task] = set(stop_tasks)
            all_tasks.update(
                task
                for task in self._supervisor_tasks.values()
                if not task.done()
            )

            pending: set[asyncio.Task] = set()

            if all_tasks:
                remaining = max(0.0, deadline - loop.time())

                _, pending = await asyncio.wait(
                    all_tasks,
                    timeout=remaining,
                )

            if pending:
                logger.warning(
                    "event_bus_shutdown_timeout",
                    pending_count=len(pending),
                )

                for task in pending:
                    task.cancel()

                # Cancellation is cooperative. Bound the final wait too.
                _, still_pending = await asyncio.wait(
                    pending,
                    timeout=1.0,
                )
            else:
                still_pending = set()

            for task in all_tasks - pending:
                if not task.done():
                    continue

                if task.cancelled():
                    continue

                try:
                    error = task.exception()
                except asyncio.CancelledError:
                    continue

                if error is not None:
                    logger.error(
                        "event_bus_shutdown_task_failed",
                        error=str(error),
                    )

            self._active_instances.clear()
            self._restarting_workers.clear()

            if still_pending:
                self._state = RuntimeState.FAILED
                logger.critical(
                    "event_bus_shutdown_incomplete",
                    pending_count=len(still_pending),
                )
            else:
                self._state = RuntimeState.STOPPED

            logger.info(
                "event_bus_runtime_stopped",
                state=self._state.value,
            )

    async def _stop_instance(
        self,
        *,
        worker_name: str,
        instance: WorkerInstance,
    ) -> None:
        """Request graceful stop for one active worker instance."""

        try:
            await self._invoke(instance.stop)

            logger.info(
                "event_bus_worker_stop_requested",
                worker_name=worker_name,
            )

        except asyncio.CancelledError:
            raise

        except Exception as exc:
            logger.error(
                "event_bus_worker_stop_failed",
                worker_name=worker_name,
                error=str(exc),
            )