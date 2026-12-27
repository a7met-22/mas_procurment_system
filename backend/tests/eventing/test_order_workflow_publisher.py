import json
from datetime import datetime, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import uuid4

import pytest

from src.eventing.config.event_settings import EventBusSettings
from src.eventing.contracts.event_adapter import EventAdapter
from src.eventing.publishers.order_workflow_publisher import (
    OrderWorkflowPublisher,
)
from src.eventing.topology.router import RouteDestination


class FakeTransaction:
    async def __aenter__(self):
        return self

    async def __aexit__(self, exc_type, exc, traceback):
        return False


class FakeSession:
    def begin(self):
        return FakeTransaction()


class FakeSessionContext:
    def __init__(self, session):
        self._session = session

    async def __aenter__(self):
        return self._session

    async def __aexit__(self, exc_type, exc, traceback):
        return False


class FakeSessionFactory:
    def __init__(self):
        self.session = FakeSession()

    def __call__(self):
        return FakeSessionContext(self.session)


class FakeExistingOutboxRepository:
    def __init__(self, event):
        self.event = event

    async def get_event(self, session, *, event_id):
        if event_id != self.event.event_id:
            return None
        return self.event


class FakeEventRouter:
    def __init__(self, destination):
        self.destination = destination

    async def resolve_order_route(self, session, order_id):
        if order_id != self.destination.order_id:
            raise ValueError("Unexpected order_id")
        return self.destination


def make_payload(event_type):
    if event_type == "ORDER_UPDATED":
        return {
            "order_id": "ORDER-001",
            "order_revision": 5,
            "aggregate_sequence": 3,
            "order_updates": {
                "status": "UNDER_REVIEW",
            },
            "orchestrator_meta_updates": {
                "routing_decision": "PROCUREMENT",
            },
        }

    if event_type == "AGENT_SLOT_COMMITTED":
        return {
            "order_id": "ORDER-001",
            "board_type": "PROCUREMENT",
            "agent_name": "procurement_agent",
            "slot_name": "supplier_analysis",
            "slot_revision": 2,
            "order_revision": 5,
            "aggregate_sequence": 3,
            "slot_payload": {
                "supplier_id": "SUP-001",
                "score": 90,
            },
        }

    raise ValueError(f"Unsupported test event: {event_type}")


def make_case(
    event_type="ORDER_UPDATED",
    *,
    sequence=3,
    schema_version=1,
    destination=None,
):
    event_id = uuid4()

    event = SimpleNamespace(
        event_id=event_id,
        order_id="ORDER-001",
        aggregate_sequence=sequence,
        order_revision=5,
        slot_revision=2 if event_type == "AGENT_SLOT_COMMITTED" else None,
        event_type=event_type,
        schema_version=schema_version,
        payload=make_payload(event_type),
        created_at=datetime.now(timezone.utc),
    )

    publication = SimpleNamespace(
        publication_id=uuid4(),
        source_type="EXISTING_OUTBOX",
        source_event_id=event_id,
        event_id=event_id,
        order_id=event.order_id,
        aggregate_sequence=sequence,
        topology_version=1,
        routing_revision=1,
        lease_token=uuid4(),
        attempt_count=1,
    )

    route = destination or RouteDestination(
        order_id=event.order_id,
        topology_version=1,
        shard_index=0,
        routing_revision=1,
        stream_name="mas:events:v1:{shard:0}",
        migration_state="STABLE",
    )

    return event, publication, route


def make_publisher(
    event,
    destination,
    *,
    redis_client=None,
    publication_repository=None,
):
    redis_client = redis_client or SimpleNamespace(
        eval=AsyncMock(return_value=[b"1000-0", 1])
    )

    publication_repository = publication_repository or SimpleNamespace(
        mark_order_workflow_published=AsyncMock(return_value=True),
        schedule_retry=AsyncMock(return_value=True),
        mark_dead=AsyncMock(return_value=True),
    )

    publisher = OrderWorkflowPublisher(
        session_factory=FakeSessionFactory(),
        redis_client=redis_client,
        existing_outbox_repository=FakeExistingOutboxRepository(event),
        publication_repository=publication_repository,
        event_router=FakeEventRouter(destination),
        event_adapter=EventAdapter(),
        settings=EventBusSettings(),
        worker_id="order-publisher-test",
    )

    return publisher, redis_client, publication_repository


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "event_type",
    [
        "ORDER_UPDATED",
        "AGENT_SLOT_COMMITTED",
    ],
)
async def test_publisher_builds_and_publishes_catalog_validated_order_events(
    event_type,
):
    event, publication, destination = make_case(event_type)

    publisher, redis_client, publication_repository = make_publisher(
        event,
        destination,
    )

    result = await publisher._process_publication(publication)

    assert result is True

    redis_client.eval.assert_awaited_once()

    redis_args = redis_client.eval.await_args.args
    envelope = json.loads(redis_args[6])

    assert envelope["event_id"] == str(event.event_id)
    assert envelope["event_type"] == event_type
    assert envelope["event_scope"] == "ORDER_WORKFLOW"
    assert envelope["producer"] == "blackboard"
    assert envelope["schema_version"] == event.schema_version
    assert envelope["topology_version"] == publication.topology_version
    assert envelope["routing_revision"] == publication.routing_revision
    assert envelope["aggregate_sequence"] == event.aggregate_sequence

    publication_repository.mark_order_workflow_published.assert_awaited_once()

    finalized_kwargs = (
        publication_repository
        .mark_order_workflow_published
        .await_args.kwargs
    )

    assert finalized_kwargs["lease_token"] == publication.lease_token
    assert finalized_kwargs["aggregate_sequence"] == 3
    assert finalized_kwargs["stream_name"] == destination.stream_name


@pytest.mark.asyncio
async def test_publisher_rejects_publication_with_different_source_identity():
    event, publication, destination = make_case()

    publication.event_id = uuid4()

    publisher, redis_client, _ = make_publisher(
        event,
        destination,
    )

    result = await publisher._process_publication(publication)

    assert result is False
    redis_client.eval.assert_not_awaited()


@pytest.mark.asyncio
async def test_publisher_rejects_publication_with_stale_route_metadata():
    event, publication, _ = make_case()

    destination = RouteDestination(
        order_id=event.order_id,
        topology_version=2,
        shard_index=0,
        routing_revision=2,
        stream_name="mas:events:v2:{shard:0}",
        migration_state="STABLE",
    )

    publisher, redis_client, _ = make_publisher(
        event,
        destination,
    )

    with pytest.raises(RuntimeError, match="persisted order route"):
        await publisher._build_message(publication)

    redis_client.eval.assert_not_awaited()


@pytest.mark.asyncio
async def test_publisher_rejects_event_beyond_migration_barrier():
    event, publication, _ = make_case(sequence=3)

    destination = RouteDestination(
        order_id=event.order_id,
        topology_version=1,
        shard_index=0,
        routing_revision=1,
        stream_name="mas:events:v1:{shard:0}",
        migration_state="MIGRATING",
        migration_barrier_sequence=2,
    )

    publisher, redis_client, _ = make_publisher(
        event,
        destination,
    )

    with pytest.raises(RuntimeError, match="migration barrier"):
        await publisher._build_message(publication)

    redis_client.eval.assert_not_awaited()


@pytest.mark.asyncio
async def test_publisher_accepts_event_at_migration_barrier():
    event, publication, _ = make_case(sequence=2)

    destination = RouteDestination(
        order_id=event.order_id,
        topology_version=1,
        shard_index=0,
        routing_revision=1,
        stream_name="mas:events:v1:{shard:0}",
        migration_state="MIGRATING",
        migration_barrier_sequence=2,
    )

    publisher, _, _ = make_publisher(
        event,
        destination,
    )

    envelope, stream_name = await publisher._build_message(publication)

    assert envelope["aggregate_sequence"] == 2
    assert stream_name == destination.stream_name


@pytest.mark.asyncio
@pytest.mark.parametrize("invalid_version", [0, -1, True, "1", None])
async def test_publisher_rejects_invalid_source_schema_version(
    invalid_version,
):
    with pytest.raises(ValueError):
        OrderWorkflowPublisher._validate_schema_version(invalid_version)


@pytest.mark.asyncio
async def test_redis_append_uses_event_identity_and_configured_dedupe_ttl():
    event, publication, destination = make_case()

    redis_client = SimpleNamespace(
        eval=AsyncMock(return_value=[b"1000-0", 0])
    )

    publisher, _, _ = make_publisher(
        event,
        destination,
        redis_client=redis_client,
    )

    message_id, was_appended = (
        await publisher._append_to_stream_idempotently(
            event_id=event.event_id,
            stream_name=destination.stream_name,
            serialized_envelope='{"event_id":"test"}',
        )
    )

    assert message_id == "1000-0"
    assert was_appended is False

    args = redis_client.eval.await_args.args

    assert args[1] == 2
    assert args[2] == f"eventbus:publish-dedupe:v1:{event.event_id}"
    assert args[3] == destination.stream_name
    assert args[4] == destination.stream_name
    assert args[5] == str(event.event_id)
    assert args[6] == '{"event_id":"test"}'


@pytest.mark.asyncio
async def test_uncertain_redis_result_is_deduplicated_after_database_failure():
    event, first_publication, destination = make_case()

    redis_client = SimpleNamespace(
        eval=AsyncMock(
            side_effect=[
                [b"1000-0", 1],
                [b"1000-0", 0],
            ]
        )
    )

    publication_repository = SimpleNamespace(
        mark_order_workflow_published=AsyncMock(
            side_effect=[
                RuntimeError("simulated PostgreSQL connection loss"),
                True,
            ]
        ),
        schedule_retry=AsyncMock(return_value=True),
        mark_dead=AsyncMock(return_value=True),
    )

    publisher, _, _ = make_publisher(
        event,
        destination,
        redis_client=redis_client,
        publication_repository=publication_repository,
    )

    first_result = await publisher._process_publication(
        first_publication
    )

    assert first_result is False
    publication_repository.schedule_retry.assert_awaited_once()

    second_publication = SimpleNamespace(
        **{
            **vars(first_publication),
            "lease_token": uuid4(),
            "attempt_count": 2,
        }
    )

    second_result = await publisher._process_publication(
        second_publication
    )

    assert second_result is True
    assert redis_client.eval.await_count == 2

    first_serialized = redis_client.eval.await_args_list[0].args[6]
    second_serialized = redis_client.eval.await_args_list[1].args[6]

    assert first_serialized == second_serialized

    assert (
        publication_repository.mark_order_workflow_published.await_count
        == 2
    )


@pytest.mark.asyncio
async def test_failed_publication_is_retried_with_fenced_lease():
    event, publication, destination = make_case()

    publication_repository = SimpleNamespace(
        mark_order_workflow_published=AsyncMock(return_value=False),
        schedule_retry=AsyncMock(return_value=True),
        mark_dead=AsyncMock(return_value=True),
    )

    publisher, _, _ = make_publisher(
        event,
        destination,
        publication_repository=publication_repository,
    )

    await publisher._handle_publication_failure(
        claimed_publication=publication,
        error="temporary Redis failure",
    )

    publication_repository.schedule_retry.assert_awaited_once()

    kwargs = publication_repository.schedule_retry.await_args.kwargs

    assert kwargs["publication_id"] == publication.publication_id
    assert kwargs["lease_token"] == publication.lease_token
    assert kwargs["worker_id"] == "order-publisher-test"


@pytest.mark.asyncio
async def test_exhausted_publication_is_marked_dead():
    event, publication, destination = make_case()

    publication.attempt_count = 5

    settings = EventBusSettings(max_attempts=5)

    repository = SimpleNamespace(
        mark_order_workflow_published=AsyncMock(return_value=False),
        schedule_retry=AsyncMock(return_value=True),
        mark_dead=AsyncMock(return_value=True),
    )

    publisher = OrderWorkflowPublisher(
        session_factory=FakeSessionFactory(),
        redis_client=SimpleNamespace(eval=AsyncMock()),
        existing_outbox_repository=FakeExistingOutboxRepository(event),
        publication_repository=repository,
        event_router=FakeEventRouter(destination),
        event_adapter=EventAdapter(),
        settings=settings,
        worker_id="order-publisher-test",
    )

    await publisher._handle_publication_failure(
        claimed_publication=publication,
        error="maximum attempts reached",
    )

    repository.mark_dead.assert_awaited_once()
    repository.schedule_retry.assert_not_awaited()
