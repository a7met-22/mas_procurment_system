from __future__ import annotations

import asyncio

import pytest

from src.eventing.runtime import (
    EventBusRuntime,
    RuntimeState,
    RuntimeWorker,
    WorkerInstance,
)


def make_runtime(
    workers: list[RuntimeWorker],
    *,
    max_restart_attempts: int = 1,
    restart_base_delay_seconds: float = 0.001,
    restart_max_delay_seconds: float = 0.01,
    restart_jitter_ratio: float = 0.0,
    stable_after_seconds: float = 300.0,
    shutdown_timeout_seconds: float = 1.0,
) -> EventBusRuntime:
    return EventBusRuntime(
        workers=workers,
        max_restart_attempts=max_restart_attempts,
        restart_base_delay_seconds=restart_base_delay_seconds,
        restart_max_delay_seconds=restart_max_delay_seconds,
        restart_jitter_ratio=restart_jitter_ratio,
        stable_after_seconds=stable_after_seconds,
        shutdown_timeout_seconds=shutdown_timeout_seconds,
    )


@pytest.mark.asyncio
async def test_runtime_starts_and_stops_worker_with_sync_stop():
    started = asyncio.Event()
    stopped = asyncio.Event()
    factory_calls = 0

    def factory() -> WorkerInstance:
        nonlocal factory_calls
        factory_calls += 1

        async def run() -> None:
            started.set()
            await stopped.wait()

        def stop() -> None:
            stopped.set()

        return WorkerInstance(run=run, stop=stop)

    runtime = make_runtime(
        [RuntimeWorker(name="worker-1", factory=factory)]
    )

    await runtime.start()
    await asyncio.wait_for(started.wait(), timeout=1.0)

    assert runtime.running
    assert runtime.state == RuntimeState.RUNNING
    assert factory_calls == 1

    await runtime.stop()

    assert runtime.state == RuntimeState.STOPPED
    assert not runtime.running


@pytest.mark.asyncio
async def test_runtime_supports_async_stop_and_cleanup():
    started = asyncio.Event()
    stopped = asyncio.Event()
    cleanup_called = asyncio.Event()

    async def run() -> None:
        started.set()
        await stopped.wait()

    async def stop() -> None:
        stopped.set()

    async def cleanup() -> None:
        cleanup_called.set()

    worker = RuntimeWorker(
        name="worker-1",
        factory=lambda: WorkerInstance(
            run=run,
            stop=stop,
            cleanup=cleanup,
        ),
    )

    runtime = make_runtime([worker])

    await runtime.start()
    await asyncio.wait_for(started.wait(), timeout=1.0)
    await runtime.stop()

    assert cleanup_called.is_set()
    assert runtime.state == RuntimeState.STOPPED


@pytest.mark.asyncio
async def test_worker_failure_creates_a_fresh_instance_on_restart():
    factory_calls = 0
    second_instance_started = asyncio.Event()
    stop_event = asyncio.Event()

    def factory() -> WorkerInstance:
        nonlocal factory_calls
        factory_calls += 1

        if factory_calls == 1:

            async def failing_run() -> None:
                raise RuntimeError("simulated worker failure")

            return WorkerInstance(
                run=failing_run,
                stop=lambda: None,
            )

        async def successful_run() -> None:
            second_instance_started.set()
            await stop_event.wait()

        return WorkerInstance(
            run=successful_run,
            stop=stop_event.set,
        )

    runtime = make_runtime(
        [RuntimeWorker(name="worker-1", factory=factory)]
    )

    await runtime.start()

    await asyncio.wait_for(
        second_instance_started.wait(),
        timeout=1.0,
    )

    assert factory_calls == 2
    assert runtime.state == RuntimeState.RUNNING

    await runtime.stop()

    assert runtime.state == RuntimeState.STOPPED


@pytest.mark.asyncio
async def test_unexpected_normal_exit_is_treated_as_failure():
    factory_calls = 0
    second_instance_started = asyncio.Event()
    stop_event = asyncio.Event()

    def factory() -> WorkerInstance:
        nonlocal factory_calls
        factory_calls += 1

        if factory_calls == 1:

            async def unexpected_exit() -> None:
                return None

            return WorkerInstance(
                run=unexpected_exit,
                stop=lambda: None,
            )

        async def running_worker() -> None:
            second_instance_started.set()
            await stop_event.wait()

        return WorkerInstance(
            run=running_worker,
            stop=stop_event.set,
        )

    runtime = make_runtime(
        [RuntimeWorker(name="worker-1", factory=factory)]
    )

    await runtime.start()

    await asyncio.wait_for(
        second_instance_started.wait(),
        timeout=1.0,
    )

    assert factory_calls == 2

    await runtime.stop()


@pytest.mark.asyncio
async def test_restart_budget_exhaustion_sets_failed_state():
    factory_calls = 0

    def factory() -> WorkerInstance:
        nonlocal factory_calls
        factory_calls += 1

        async def failing_run() -> None:
            raise RuntimeError("permanent failure")

        return WorkerInstance(
            run=failing_run,
            stop=lambda: None,
        )

    runtime = make_runtime(
        [RuntimeWorker(name="worker-1", factory=factory)],
        max_restart_attempts=1,
    )

    await runtime.start()
    await asyncio.wait_for(runtime.wait_failed(), timeout=1.0)

    assert factory_calls == 2
    assert runtime.state == RuntimeState.FAILED
    assert runtime.failure_event.is_set()

    await runtime.stop()

    assert runtime.state == RuntimeState.STOPPED


@pytest.mark.asyncio
async def test_factory_failure_is_also_retried():
    factory_calls = 0
    second_instance_started = asyncio.Event()
    stop_event = asyncio.Event()

    def factory() -> WorkerInstance:
        nonlocal factory_calls
        factory_calls += 1

        if factory_calls == 1:
            raise RuntimeError("factory initialization failed")

        async def run() -> None:
            second_instance_started.set()
            await stop_event.wait()

        return WorkerInstance(
            run=run,
            stop=stop_event.set,
        )

    runtime = make_runtime(
        [RuntimeWorker(name="worker-1", factory=factory)]
    )

    await runtime.start()

    await asyncio.wait_for(
        second_instance_started.wait(),
        timeout=1.0,
    )

    assert factory_calls == 2
    assert runtime.state == RuntimeState.RUNNING

    await runtime.stop()


@pytest.mark.asyncio
async def test_cleanup_failure_does_not_prevent_restart():
    factory_calls = 0
    second_instance_started = asyncio.Event()
    stop_event = asyncio.Event()

    def factory() -> WorkerInstance:
        nonlocal factory_calls
        factory_calls += 1

        if factory_calls == 1:

            async def run() -> None:
                raise RuntimeError("worker failed")

            async def cleanup() -> None:
                raise RuntimeError("cleanup failed")

            return WorkerInstance(
                run=run,
                stop=lambda: None,
                cleanup=cleanup,
            )

        async def run() -> None:
            second_instance_started.set()
            await stop_event.wait()

        return WorkerInstance(
            run=run,
            stop=stop_event.set,
        )

    runtime = make_runtime(
        [RuntimeWorker(name="worker-1", factory=factory)]
    )

    await runtime.start()

    await asyncio.wait_for(
        second_instance_started.wait(),
        timeout=1.0,
    )

    assert factory_calls == 2

    await runtime.stop()


@pytest.mark.asyncio
async def test_stop_is_idempotent():
    started = asyncio.Event()
    stopped = asyncio.Event()

    async def run() -> None:
        started.set()
        await stopped.wait()

    worker = RuntimeWorker(
        name="worker-1",
        factory=lambda: WorkerInstance(
            run=run,
            stop=stopped.set,
        ),
    )

    runtime = make_runtime([worker])

    await runtime.start()
    await asyncio.wait_for(started.wait(), timeout=1.0)

    await runtime.stop()
    await runtime.stop()

    assert runtime.state == RuntimeState.STOPPED


def test_runtime_rejects_empty_worker_registry():
    with pytest.raises(ValueError, match="At least one worker"):
        make_runtime([])


def test_runtime_rejects_duplicate_worker_names():
    worker = RuntimeWorker(
        name="duplicate",
        factory=lambda: WorkerInstance(
            run=lambda: asyncio.sleep(0),
            stop=lambda: None,
        ),
    )

    with pytest.raises(ValueError, match="unique"):
        make_runtime([worker, worker])


@pytest.mark.parametrize(
    "kwargs",
    [
        {"max_restart_attempts": -1},
        {"restart_jitter_ratio": -0.1},
        {"restart_jitter_ratio": 1.1},
        {"restart_base_delay_seconds": 0},
        {"restart_max_delay_seconds": 0},
        {"stable_after_seconds": 0},
        {"shutdown_timeout_seconds": 0},
        {
            "restart_base_delay_seconds": 5,
            "restart_max_delay_seconds": 1,
        },
    ],
)
def test_runtime_rejects_invalid_configuration(kwargs):
    worker = RuntimeWorker(
        name="worker-1",
        factory=lambda: WorkerInstance(
            run=lambda: asyncio.sleep(0),
            stop=lambda: None,
        ),
    )

    with pytest.raises(ValueError):
        make_runtime([worker], **kwargs)


@pytest.mark.asyncio
async def test_runtime_enters_degraded_state_during_restart_backoff():
    first_attempt_finished = asyncio.Event()
    release_second_attempt = asyncio.Event()
    second_attempt_started = asyncio.Event()
    factory_calls = 0

    def factory() -> WorkerInstance:
        nonlocal factory_calls
        factory_calls += 1

        if factory_calls == 1:

            async def failing_run() -> None:
                first_attempt_finished.set()
                raise RuntimeError("temporary failure")

            return WorkerInstance(
                run=failing_run,
                stop=lambda: None,
            )

        async def run() -> None:
            second_attempt_started.set()
            await release_second_attempt.wait()

        return WorkerInstance(
            run=run,
            stop=release_second_attempt.set,
        )

    runtime = make_runtime(
        [RuntimeWorker(name="worker-1", factory=factory)],
        restart_base_delay_seconds=0.2,
        restart_max_delay_seconds=0.2,
    )

    await runtime.start()

    await asyncio.wait_for(
        first_attempt_finished.wait(),
        timeout=1.0,
    )

    # Allow the supervisor to process the failure and enter backoff.
    for _ in range(100):
        if runtime.state == RuntimeState.DEGRADED:
            break
        await asyncio.sleep(0.001)

    assert runtime.state == RuntimeState.DEGRADED

    await asyncio.wait_for(
        second_attempt_started.wait(),
        timeout=1.0,
    )

    assert runtime.state == RuntimeState.RUNNING

    await runtime.stop()