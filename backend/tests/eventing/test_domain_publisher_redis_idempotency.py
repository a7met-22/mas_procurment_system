import os
from uuid import uuid4

import pytest
from redis.asyncio import Redis
from redis.exceptions import ResponseError

from src.eventing.config.event_settings import EventBusSettings
from src.eventing.publishers.domain_publisher import DomainPublisher


@pytest.mark.asyncio
@pytest.mark.skipif(
    not os.getenv("REDIS_TEST_URL"),
    reason="REDIS_TEST_URL is required for Redis integration tests",
)
async def test_redis_append_is_deduplicated_and_recovers_trimmed_entries():
    redis = Redis.from_url(
        os.environ["REDIS_TEST_URL"],
        decode_responses=True,
    )

    event_id = uuid4()
    stream_name = f"test:eventbus:{uuid4().hex}"
    conflicting_stream = f"test:eventbus:{uuid4().hex}"
    marker_key = f"eventbus:publish-dedupe:v1:{event_id}"

    publisher = DomainPublisher(
        session_factory=object(),
        redis_client=redis,
        outbox_repository=object(),
        publication_repository=object(),
        topology_repository=object(),
        event_router=object(),
        event_adapter=object(),
        settings=EventBusSettings(
            redis_publish_dedupe_ttl_seconds=60,
        ),
        worker_id="test-publisher",
    )

    payload = '{"event_id":"' + str(event_id) + '","payload":{}}'

    try:
        await redis.ping()

        first_id, first_append = (
            await publisher._append_to_stream_idempotently(
                event_id=event_id,
                stream_name=stream_name,
                serialized_envelope=payload,
            )
        )

        second_id, second_append = (
            await publisher._append_to_stream_idempotently(
                event_id=event_id,
                stream_name=stream_name,
                serialized_envelope=payload,
            )
        )

        assert first_append is True
        assert second_append is False
        assert first_id == second_id
        assert await redis.xlen(stream_name) == 1

        # Simulate stream trimming before PostgreSQL finalization.
        await redis.xdel(stream_name, first_id)

        replacement_id, replacement_append = (
            await publisher._append_to_stream_idempotently(
                event_id=event_id,
                stream_name=stream_name,
                serialized_envelope=payload,
            )
        )

        assert replacement_append is True
        assert replacement_id != first_id
        assert await redis.xlen(stream_name) == 1

        with pytest.raises(ResponseError):
            await publisher._append_to_stream_idempotently(
                event_id=event_id,
                stream_name=conflicting_stream,
                serialized_envelope=payload,
            )

    finally:
        await redis.delete(
            marker_key,
            stream_name,
            conflicting_stream,
        )
        await redis.aclose()