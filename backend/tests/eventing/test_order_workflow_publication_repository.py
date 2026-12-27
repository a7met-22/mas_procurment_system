
from types import SimpleNamespace
from uuid import uuid4

import pytest
from sqlalchemy.dialects import postgresql

from src.eventing.repositories.publication_repository import (
    PublicationRepository,
)


class FakeResult:
    def __init__(self, value=None):
        self.value = value

    def scalar_one_or_none(self):
        return self.value

    def scalars(self):
        return self

    def all(self):
        return []


class CapturingSession:
    def __init__(self):
        self.statement = None
        self.flushed = False

    async def execute(self, statement):
        self.statement = statement
        return FakeResult()

    async def flush(self):
        self.flushed = True


class SequencedSession:
    def __init__(self, values):
        self.values = iter(values)
        self.statements = []
        self.flushed = False

    async def execute(self, statement):
        self.statements.append(statement)
        return FakeResult(next(self.values))

    async def flush(self):
        self.flushed = True


def make_route(
    *,
    last_published_sequence=4,
    migration_state="STABLE",
    migration_barrier_sequence=None,
    topology_version=1,
    routing_revision=1,
):
    return SimpleNamespace(
        order_id="ORDER-001",
        last_published_sequence=last_published_sequence,
        migration_state=migration_state,
        migration_barrier_sequence=migration_barrier_sequence,
        topology_version=topology_version,
        routing_revision=routing_revision,
        updated_at=None,
    )


def make_publication(
    *,
    order_id="ORDER-001",
    aggregate_sequence=5,
    topology_version=1,
    routing_revision=1,
):
    return SimpleNamespace(
        publication_id=uuid4(),
        source_type="EXISTING_OUTBOX",
        order_id=order_id,
        aggregate_sequence=aggregate_sequence,
        topology_version=topology_version,
        routing_revision=routing_revision,
    )


@pytest.mark.asyncio
async def test_order_claim_sql_enforces_source_sequence_and_migration_barrier():
    repository = PublicationRepository()
    session = CapturingSession()

    await repository.claim_order_workflow_batch(
        session,
        worker_id="order-publisher-1",
        batch_size=20,
        lease_seconds=30,
    )

    compiled = str(
        session.statement.compile(
            dialect=postgresql.dialect(),
            compile_kwargs={"literal_binds": True},
        )
    ).lower()

    normalized = " ".join(compiled.split())

    assert "join event_order_routes" in normalized

    assert (
        "event_publications.aggregate_sequence "
        "= event_order_routes.last_published_sequence + 1"
    ) in normalized

    assert (
        "event_publications.source_type = 'existing_outbox'"
    ) in normalized

    assert "event_order_routes.migration_state = 'stable'" in normalized
    assert "event_order_routes.migration_state = 'migrating'" in normalized

    assert (
        "event_publications.aggregate_sequence "
        "<= event_order_routes.migration_barrier_sequence"
    ) in normalized

    assert "for update of event_publications skip locked" in normalized


@pytest.mark.asyncio
async def test_order_claim_rejects_boolean_batch_size():
    repository = PublicationRepository()
    session = CapturingSession()

    with pytest.raises(ValueError, match="batch_size"):
        await repository.claim_order_workflow_batch(
            session,
            worker_id="order-publisher-1",
            batch_size=True,
        )


@pytest.mark.asyncio
async def test_order_publication_advances_sequence_atomically():
    repository = PublicationRepository()

    route = make_route(last_published_sequence=4)
    publication = make_publication(aggregate_sequence=5)
    publication_id = publication.publication_id

    session = SequencedSession(
        [
            route,
            publication,
            publication_id,
        ]
    )

    result = await repository.mark_order_workflow_published(
        session,
        publication_id=publication_id,
        worker_id="order-publisher-1",
        lease_token=uuid4(),
        order_id="ORDER-001",
        aggregate_sequence=5,
        topology_version=1,
        routing_revision=1,
        stream_name="mas:events:v1:{shard:0}",
        broker_message_id="1000-0",
    )

    assert result is True
    assert route.last_published_sequence == 5
    assert route.updated_at is not None
    assert session.flushed is True
    assert len(session.statements) == 3

    update_sql = str(
        session.statements[2].compile(
            dialect=postgresql.dialect(),
        )
    ).lower()

    normalized = " ".join(update_sql.split())

    assert "locked_until > clock_timestamp()" in normalized
    assert "lease_token" in normalized


@pytest.mark.asyncio
async def test_rejected_expired_lease_does_not_advance_sequence():
    repository = PublicationRepository()

    route = make_route(last_published_sequence=4)
    publication = make_publication(aggregate_sequence=5)

    session = SequencedSession(
        [
            route,
            publication,
            None,
        ]
    )

    result = await repository.mark_order_workflow_published(
        session,
        publication_id=publication.publication_id,
        worker_id="order-publisher-1",
        lease_token=uuid4(),
        order_id="ORDER-001",
        aggregate_sequence=5,
        topology_version=1,
        routing_revision=1,
        stream_name="mas:events:v1:{shard:0}",
        broker_message_id="1000-0",
    )

    assert result is False
    assert route.last_published_sequence == 4


@pytest.mark.asyncio
async def test_non_contiguous_sequence_is_rejected():
    repository = PublicationRepository()

    route = make_route(last_published_sequence=4)
    session = SequencedSession([route])

    with pytest.raises(RuntimeError, match="Non-contiguous publication"):
        await repository.mark_order_workflow_published(
            session,
            publication_id=uuid4(),
            worker_id="order-publisher-1",
            lease_token=uuid4(),
            order_id="ORDER-001",
            aggregate_sequence=6,
            topology_version=1,
            routing_revision=1,
            stream_name="mas:events:v1:{shard:0}",
            broker_message_id="1000-0",
        )

    assert route.last_published_sequence == 4
    assert len(session.statements) == 1


@pytest.mark.asyncio
async def test_publication_cannot_cross_migration_barrier():
    repository = PublicationRepository()

    route = make_route(
        last_published_sequence=4,
        migration_state="MIGRATING",
        migration_barrier_sequence=5,
    )

    session = SequencedSession([route])

    with pytest.raises(RuntimeError, match="migration barrier"):
        await repository.mark_order_workflow_published(
            session,
            publication_id=uuid4(),
            worker_id="order-publisher-1",
            lease_token=uuid4(),
            order_id="ORDER-001",
            aggregate_sequence=6,
            topology_version=1,
            routing_revision=1,
            stream_name="mas:events:v1:{shard:0}",
            broker_message_id="1000-0",
        )

    assert route.last_published_sequence == 4
    assert len(session.statements) == 1


@pytest.mark.asyncio
async def test_publication_with_stale_topology_is_rejected():
    repository = PublicationRepository()

    route = make_route(
        last_published_sequence=4,
        topology_version=2,
        routing_revision=2,
    )

    session = SequencedSession([route])

    with pytest.raises(RuntimeError, match="routing metadata"):
        await repository.mark_order_workflow_published(
            session,
            publication_id=uuid4(),
            worker_id="order-publisher-1",
            lease_token=uuid4(),
            order_id="ORDER-001",
            aggregate_sequence=5,
            topology_version=1,
            routing_revision=1,
            stream_name="mas:events:v1:{shard:0}",
            broker_message_id="1000-0",
        )

    assert route.last_published_sequence == 4
    assert len(session.statements) == 1
