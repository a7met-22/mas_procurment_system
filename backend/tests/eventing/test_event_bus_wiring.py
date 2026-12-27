from src.eventing.config.event_settings import EventBusSettings
from src.eventing.runtime.wiring import build_event_bus_runtime


def test_runtime_registers_publisher_and_configured_bridge_workers() -> None:
    settings = EventBusSettings(
        publisher_workers=2,
        bridge_workers=3,
    )

    runtime = build_event_bus_runtime(
        session_factory=object(),
        redis_client=object(),
        settings=settings,
    )

    worker_names = [
        worker.name
        for worker in runtime._workers
    ]

    assert worker_names == [
    "domain-publisher",
    "order-workflow-publisher-0",
    "order-workflow-publisher-1",
    "existing-outbox-bridge-0",
    "existing-outbox-bridge-1",
    "existing-outbox-bridge-2",
]

def test_publisher_factory_returns_fresh_worker_instances() -> None:
    runtime = build_event_bus_runtime(
        session_factory=object(),
        redis_client=object(),
        settings=EventBusSettings(),
    )

    publisher_registration = next(
        worker
        for worker in runtime._workers
        if worker.name == "domain-publisher"
    )

    first_instance = publisher_registration.factory()
    second_instance = publisher_registration.factory()

    assert first_instance is not second_instance
    assert first_instance.run.__self__ is not second_instance.run.__self__


def test_order_workflow_publisher_factory_returns_fresh_worker_instances() -> None:
    runtime = build_event_bus_runtime(
        session_factory=object(),
        redis_client=object(),
        settings=EventBusSettings(),
    )

    publisher_registration = next(
        worker
        for worker in runtime._workers
        if worker.name == "order-workflow-publisher-0"
    )

    first_instance = publisher_registration.factory()
    second_instance = publisher_registration.factory()

    assert first_instance is not second_instance
    assert first_instance.run.__self__ is not second_instance.run.__self__


def test_bridge_factory_returns_fresh_worker_instances() -> None:
    runtime = build_event_bus_runtime(
        session_factory=object(),
        redis_client=object(),
        settings=EventBusSettings(),
    )

    bridge_registration = next(
        worker
        for worker in runtime._workers
        if worker.name == "existing-outbox-bridge-0"
    )

    first_instance = bridge_registration.factory()
    second_instance = bridge_registration.factory()

    assert first_instance is not second_instance
    assert first_instance.run.__self__ is not second_instance.run.__self__