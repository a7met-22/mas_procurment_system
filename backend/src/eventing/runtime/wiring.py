"""Application-level factories for Event Bus runtime workers."""

from __future__ import annotations

from redis.asyncio import Redis
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from src.eventing.config.event_settings import (
    EventBusSettings,
    get_event_settings,
)
from src.eventing.contracts.event_adapter import EventAdapter
from src.eventing.publishers.domain_publisher import DomainPublisher
from src.eventing.repositories.outbox_repository import DomainOutboxRepository
from src.eventing.repositories.publication_repository import (
    PublicationRepository,
)
from src.eventing.repositories.topology_repository import TopologyRepository
from src.eventing.runtime.event_bus_runtime import (
    EventBusRuntime,
    RuntimeWorker,
    WorkerInstance,
)
from src.eventing.topology.router import EventRouter
from src.eventing.workers.event_publisher_worker import EventPublisherWorker
from src.eventing.workers.existing_outbox_bridge_worker import (
    ExistingOutboxBridgeWorker,
)

from src.eventing.repositories.existing_outbox_repository import (
    ExistingOutboxRepository,
)
from src.eventing.publishers.order_workflow_publisher import (
    OrderWorkflowPublisher,
)
from src.eventing.workers.order_workflow_publisher_worker import (
    OrderWorkflowPublisherWorker,
)


def build_event_bus_runtime(
    *,
    session_factory: async_sessionmaker[AsyncSession],
    redis_client: Redis,
    settings: EventBusSettings | None = None,
) -> EventBusRuntime:
    """Build supervised publisher and bridge workers."""

    event_settings = settings or get_event_settings()

    def build_domain_publisher(worker_id: str) -> DomainPublisher:
        """Create a publisher with fresh repository instances."""

        topology_repository = TopologyRepository()

        return DomainPublisher(
            session_factory=session_factory,
            redis_client=redis_client,
            outbox_repository=DomainOutboxRepository(),
            publication_repository=PublicationRepository(),
            topology_repository=topology_repository,
            event_router=EventRouter(topology_repository),
            event_adapter=EventAdapter(),
            settings=event_settings,
            worker_id=worker_id,
        )

    def build_order_workflow_publisher(
        worker_id: str,
    ) -> OrderWorkflowPublisher:
        """Create an ORDER_WORKFLOW publisher with fresh repositories."""

        topology_repository = TopologyRepository()

        return OrderWorkflowPublisher(
            session_factory=session_factory,
            redis_client=redis_client,
            existing_outbox_repository=ExistingOutboxRepository(),
            publication_repository=PublicationRepository(),
            event_router=EventRouter(topology_repository),
            event_adapter=EventAdapter(),
            settings=event_settings,
            worker_id=worker_id,
            producer="blackboard",
        )

    def create_publisher_group() -> WorkerInstance:
        """Create a fresh publisher group for each runtime attempt."""

        worker = EventPublisherWorker(
            publisher_factory=build_domain_publisher,
            settings=event_settings,
            shutdown_timeout_seconds=(
                event_settings.runtime_shutdown_timeout_seconds
            ),
        )

        return WorkerInstance(
            run=worker.run_forever,
            stop=worker.stop,
        )

    def create_order_workflow_publisher_worker(
        worker_index: int,
    ) -> WorkerInstance:
        """Create one supervised ORDER_WORKFLOW publisher worker."""

        worker_id = f"order-workflow-publisher-{worker_index}"

        publisher = build_order_workflow_publisher(worker_id)

        worker = OrderWorkflowPublisherWorker(
            publisher=publisher,
            settings=event_settings,
            worker_id=worker_id,
        )

        return WorkerInstance(
            run=worker.run_forever,
            stop=worker.stop,
        )

    workers: list[RuntimeWorker] = [
        RuntimeWorker(
            name="domain-publisher",
            factory=create_publisher_group,
        )
    ]

    for worker_index in range(event_settings.publisher_workers):
        workers.append(
            RuntimeWorker(
                name=f"order-workflow-publisher-{worker_index}",
                factory=lambda index=worker_index: (
                    create_order_workflow_publisher_worker(index)
                ),
            )
        )

    def create_bridge_worker() -> WorkerInstance:
        """Create a fresh bridge worker for each runtime attempt."""

        worker = ExistingOutboxBridgeWorker(
            session_factory=session_factory,
            settings=event_settings,
        )

        return WorkerInstance(
            run=worker.run_forever,
            stop=worker.stop,
        )

    for worker_index in range(event_settings.bridge_workers):
        workers.append(
            RuntimeWorker(
                name=f"existing-outbox-bridge-{worker_index}",
                factory=create_bridge_worker,
            )
        )

    return EventBusRuntime(
        workers=workers,
        shutdown_timeout_seconds=(
            event_settings.runtime_shutdown_timeout_seconds
        ),
        max_restart_attempts=(
            event_settings.runtime_max_restart_attempts
        ),
        restart_base_delay_seconds=(
            event_settings.runtime_restart_base_delay_seconds
        ),
        restart_max_delay_seconds=(
            event_settings.runtime_restart_max_delay_seconds
        ),
        restart_jitter_ratio=(
            event_settings.runtime_restart_jitter_ratio
        ),
        stable_after_seconds=(
            event_settings.runtime_stable_after_seconds
        ),
    )