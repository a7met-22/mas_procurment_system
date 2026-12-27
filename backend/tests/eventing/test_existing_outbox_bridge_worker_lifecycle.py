import asyncio

import pytest

from src.eventing.config.event_settings import EventBusSettings
from src.eventing.workers.existing_outbox_bridge_worker import (
    ExistingOutboxBridgeWorker,
)


def build_worker() -> ExistingOutboxBridgeWorker:
    return ExistingOutboxBridgeWorker(
        session_factory=object(),
        bridge=object(),
        settings=EventBusSettings(
            bridge_poll_interval_seconds=3600,
        ),
    )


@pytest.mark.asyncio
async def test_stop_interrupts_polling_wait() -> None:
    worker = build_worker()
    first_cycle_started = asyncio.Event()

    async def fake_run_once() -> int:
        first_cycle_started.set()
        return 0

    worker.run_once = fake_run_once

    task = asyncio.create_task(worker.run_forever())

    await asyncio.wait_for(
        first_cycle_started.wait(),
        timeout=1,
    )

    worker.stop()

    await asyncio.wait_for(task, timeout=1)

    assert not worker._running


@pytest.mark.asyncio
async def test_concurrent_run_forever_is_rejected() -> None:
    worker = build_worker()

    first_cycle_started = asyncio.Event()
    release_first_cycle = asyncio.Event()

    async def fake_run_once() -> int:
        first_cycle_started.set()
        await release_first_cycle.wait()
        return 1

    worker.run_once = fake_run_once

    task = asyncio.create_task(worker.run_forever())

    await asyncio.wait_for(
        first_cycle_started.wait(),
        timeout=1,
    )

    with pytest.raises(
        RuntimeError,
        match="already running",
    ):
        await worker.run_forever()

    worker.stop()
    release_first_cycle.set()

    await asyncio.wait_for(task, timeout=1)

    assert not worker._running


@pytest.mark.asyncio
async def test_cancellation_resets_worker_lifecycle_state() -> None:
    worker = build_worker()
    first_cycle_started = asyncio.Event()

    async def fake_run_once() -> int:
        first_cycle_started.set()
        await asyncio.Event().wait()
        return 0

    worker.run_once = fake_run_once

    task = asyncio.create_task(worker.run_forever())

    await asyncio.wait_for(
        first_cycle_started.wait(),
        timeout=1,
    )

    task.cancel()

    with pytest.raises(asyncio.CancelledError):
        await task

    assert not worker._running
    assert worker._stop_event.is_set()