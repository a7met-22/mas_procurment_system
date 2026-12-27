from uuid import uuid4

import pytest
from sqlalchemy.dialects import postgresql

from src.eventing.repositories.outbox_repository import (
    DomainOutboxRepository,
)
from src.eventing.repositories.publication_repository import (
    PublicationRepository,
)


class FakeResult:
    def scalar_one_or_none(self):
        return None


class CapturingSession:
    def __init__(self):
        self.statement = None

    async def flush(self):
        return None

    async def execute(self, statement):
        self.statement = statement
        return FakeResult()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("repository", "method_name", "kwargs"),
    [
        (
            DomainOutboxRepository(),
            "mark_published",
            {
                "event_id": uuid4(),
                "worker_id": "publisher-1",
                "lease_token": uuid4(),
            },
        ),
        (
            DomainOutboxRepository(),
            "schedule_retry",
            {
                "event_id": uuid4(),
                "worker_id": "publisher-1",
                "lease_token": uuid4(),
                "retry_delay_seconds": 5,
                "error": "temporary failure",
            },
        ),
        (
            DomainOutboxRepository(),
            "mark_dead",
            {
                "event_id": uuid4(),
                "worker_id": "publisher-1",
                "lease_token": uuid4(),
                "error": "maximum attempts reached",
                "max_attempts": 5,
            },
        ),
        (
            PublicationRepository(),
            "mark_published",
            {
                "publication_id": uuid4(),
                "worker_id": "publisher-1",
                "lease_token": uuid4(),
                "stream_name": "stream:domain:v1:shard:0",
                "broker_message_id": "1000-0",
            },
        ),
        (
            PublicationRepository(),
            "schedule_retry",
            {
                "publication_id": uuid4(),
                "worker_id": "publisher-1",
                "lease_token": uuid4(),
                "retry_delay_seconds": 5,
                "error": "temporary failure",
            },
        ),
        (
            PublicationRepository(),
            "mark_dead",
            {
                "publication_id": uuid4(),
                "worker_id": "publisher-1",
                "lease_token": uuid4(),
                "error": "maximum attempts reached",
                "max_attempts": 5,
            },
        ),
    ],
)
async def test_mutations_require_an_active_lease(
    repository,
    method_name,
    kwargs,
):
    session = CapturingSession()

    method = getattr(repository, method_name)
    await method(session, **kwargs)

    assert session.statement is not None

    compiled = str(
        session.statement.compile(
            dialect=postgresql.dialect(),
        )
    ).lower()

    normalized_sql = " ".join(compiled.split())

    assert "locked_until > clock_timestamp()" in normalized_sql