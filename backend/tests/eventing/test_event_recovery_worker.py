from __future__ import annotations

import asyncio
import hashlib
import json
from contextlib import asynccontextmanager
from types import SimpleNamespace
from unittest.mock import AsyncMock, call
from uuid import uuid4

import pytest
from redis.exceptions import ResponseError

from src.eventing.consumers.event_processor import ProcessingStatus
from src.eventing.recovery.recovery_manager import RecoveredMessage
from src.eventing.workers.event_recovery_worker import EventRecoveryWorker


STREAM = "stream:orders:shard:0"
GROUP = "event-consumers"
CONSUMER = "recovery-worker"


def make_message(
    *,
    message_id: str = "100-0",
    delivery_count: int = 3,
    fields: dict | None = None,
) -> RecoveredMessage:
    event_id = str(uuid4())

    if fields is None:
        fields = {
            "data": json.dumps(
                {
                    "event_id": event_id,
                    "event_type": "ORDER_CREATED",
                    "payload": {"order_id": "order-1"},
                }
            )
        }

    return RecoveredMessage(
        message_id=message_id,
        fields=fields,
        delivery_count=delivery_count,
    )


class FakeSession:
    def __init__(self, events: list[str]) -> None:
        self.events = events

    @asynccontextmanager
    async def begin(self):
        self.events.append("transaction.begin")

        try:
            yield self
        except BaseException:
            self.events.append("transaction.rollback")
            raise
        else:
            self.events.append("transaction.commit")


class FakeSessionFactory:
    def __init__(self, events: list[str]) -> None:
        self.events = events

    def __call__(self):
        return self

    async def __aenter__(self):
        self.events.append("session.open")
        return FakeSession(self.events)

    async def __aexit__(self, exc_type, exc, tb):
        self.events.append("session.close")
        return False


def make_worker(
    *,
    processor=None,
    redis_client=None,
    recovery_manager=None,
    dlq_repository=None,
    session_factory=None,
    concurrency: int = 2,
    poll_interval_seconds: float = 0.01,
) -> EventRecoveryWorker:
    if redis_client is None:
        redis_client = SimpleNamespace(
            xack=AsyncMock(return_value=1),
            xgroup_create=AsyncMock(),
        )

    if processor is None:
        processor = SimpleNamespace(
            process_message=AsyncMock(
                return_value=SimpleNamespace(
                    status=ProcessingStatus.PROCESSED,
                    error=None,
                )
            )
        )

    if recovery_manager is None:
        recovery_manager = SimpleNamespace(
            recover_pending=AsyncMock(return_value=[])
        )

    if dlq_repository is None:
        dlq_repository = SimpleNamespace(
            enqueue=AsyncMock(return_value=(object(), True))
        )

    if session_factory is None:
        events: list[str] = []
        session_factory = FakeSessionFactory(events)

    return EventRecoveryWorker(
        redis_client=redis_client,
        recovery_manager=recovery_manager,
        processor=processor,
        dead_letter_repository=dlq_repository,
        session_factory=session_factory,
        stream_name=STREAM,
        consumer_group=GROUP,
        consumer_name=CONSUMER,
        concurrency=concurrency,
        poll_interval_seconds=poll_interval_seconds,
    )


@pytest.mark.parametrize(
    "status",
    [
        ProcessingStatus.PROCESSED,
        ProcessingStatus.ALREADY_PROCESSED,
    ],
)
@pytest.mark.asyncio
async def test_acknowledges_successfully_processed_messages(status):
    redis = SimpleNamespace(xack=AsyncMock(return_value=1))
    processor = SimpleNamespace(
        process_message=AsyncMock(
            return_value=SimpleNamespace(status=status, error=None)
        )
    )
    worker = make_worker(redis_client=redis, processor=processor)
    message = make_message()

    await worker._process_message(message)

    processor.process_message.assert_awaited_once_with(message.fields)
    redis.xack.assert_awaited_once_with(STREAM, GROUP, message.message_id)


@pytest.mark.parametrize(
    "status",
    [
        ProcessingStatus.BUSY,
        ProcessingStatus.FAILED,
        ProcessingStatus.LEASE_LOST,
    ],
)
@pytest.mark.asyncio
async def test_does_not_acknowledge_retryable_processing_results(status):
    redis = SimpleNamespace(xack=AsyncMock(return_value=1))
    processor = SimpleNamespace(
        process_message=AsyncMock(
            return_value=SimpleNamespace(status=status, error="retry later")
        )
    )
    worker = make_worker(redis_client=redis, processor=processor)

    await worker._process_message(make_message())

    redis.xack.assert_not_awaited()


@pytest.mark.asyncio
async def test_exhausted_message_is_persisted_before_ack():
    events: list[str] = []
    message = make_message()

    redis = SimpleNamespace(
        xack=AsyncMock(
            side_effect=lambda *args: events.append("redis.ack") or 1
        )
    )

    processor = SimpleNamespace(
        process_message=AsyncMock(
            return_value=SimpleNamespace(
                status=ProcessingStatus.EXHAUSTED,
                error="attempt limit reached",
            )
        )
    )

    session_factory = FakeSessionFactory(events)

    async def enqueue(session, **kwargs):
        events.append("dlq.enqueue")
        assert session is not None
        assert kwargs["source_stream"] == STREAM
        assert kwargs["source_message_id"] == message.message_id
        assert kwargs["consumer_group"] == GROUP
        assert kwargs["failure_reason"] == "MAX_PROCESSING_ATTEMPTS_EXHAUSTED"

    dlq = SimpleNamespace(enqueue=AsyncMock(side_effect=enqueue))

    worker = make_worker(
        redis_client=redis,
        processor=processor,
        dlq_repository=dlq,
        session_factory=session_factory,
    )

    await worker._process_message(message)

    assert events == [
        "session.open",
        "transaction.begin",
        "dlq.enqueue",
        "transaction.commit",
        "session.close",
        "redis.ack",
    ]


@pytest.mark.asyncio
async def test_dlq_persistence_failure_prevents_ack():
    redis = SimpleNamespace(xack=AsyncMock(return_value=1))
    processor = SimpleNamespace(
        process_message=AsyncMock(
            return_value=SimpleNamespace(
                status=ProcessingStatus.EXHAUSTED,
                error="attempt limit reached",
            )
        )
    )
    dlq = SimpleNamespace(
        enqueue=AsyncMock(side_effect=RuntimeError("database unavailable"))
    )

    worker = make_worker(
        redis_client=redis,
        processor=processor,
        dlq_repository=dlq,
    )

    await worker._process_message(make_message())

    dlq.enqueue.assert_awaited_once()
    redis.xack.assert_not_awaited()


@pytest.mark.asyncio
async def test_invalid_identifiable_envelope_is_quarantined_before_ack():
    events: list[str] = []
    event_id = str(uuid4())
    raw_data = json.dumps(
        {
            "event_id": event_id,
            "event_type": "UNKNOWN_EVENT",
            "payload": {},
        }
    )
    message = make_message(fields={"data": raw_data})

    redis = SimpleNamespace(
        xack=AsyncMock(
            side_effect=lambda *args: events.append("redis.ack") or 1
        )
    )
    processor = SimpleNamespace(
        process_message=AsyncMock(
            return_value=SimpleNamespace(
                status=ProcessingStatus.INVALID,
                error="unknown event type",
            )
        )
    )

    async def enqueue(session, **kwargs):
        events.append("dlq.enqueue")
        assert kwargs["event_id"] == __import__("uuid").UUID(event_id)
        assert kwargs["payload_hash"] == hashlib.sha256(
            raw_data.encode("utf-8")
        ).hexdigest()
        assert kwargs["failure_reason"] == "unknown event type"

    dlq = SimpleNamespace(enqueue=AsyncMock(side_effect=enqueue))

    worker = make_worker(
        redis_client=redis,
        processor=processor,
        dlq_repository=dlq,
        session_factory=FakeSessionFactory(events),
    )

    await worker._process_message(message)

    assert events.index("transaction.commit") < events.index("redis.ack")
    assert events.index("dlq.enqueue") < events.index("redis.ack")
    redis.xack.assert_awaited_once()


@pytest.mark.asyncio
async def test_invalid_message_without_valid_uuid_remains_pending():
    redis = SimpleNamespace(xack=AsyncMock(return_value=1))
    processor = SimpleNamespace(
        process_message=AsyncMock(
            return_value=SimpleNamespace(
                status=ProcessingStatus.INVALID,
                error="invalid envelope",
            )
        )
    )
    dlq = SimpleNamespace(enqueue=AsyncMock())

    worker = make_worker(
        redis_client=redis,
        processor=processor,
        dlq_repository=dlq,
    )

    message = make_message(
        fields={"data": '{"event_id":"not-a-uuid","event_type":"INVALID"}'}
    )

    await worker._process_message(message)

    dlq.enqueue.assert_not_awaited()
    redis.xack.assert_not_awaited()


@pytest.mark.asyncio
async def test_invalid_message_with_missing_data_remains_pending():
    redis = SimpleNamespace(xack=AsyncMock(return_value=1))
    processor = SimpleNamespace(
        process_message=AsyncMock(
            return_value=SimpleNamespace(
                status=ProcessingStatus.INVALID,
                error="missing data",
            )
        )
    )
    dlq = SimpleNamespace(enqueue=AsyncMock())

    worker = make_worker(
        redis_client=redis,
        processor=processor,
        dlq_repository=dlq,
    )

    await worker._process_message(
        make_message(fields={"event_id": str(uuid4())})
    )

    dlq.enqueue.assert_not_awaited()
    redis.xack.assert_not_awaited()


@pytest.mark.asyncio
async def test_invalid_message_dlq_failure_prevents_ack():
    redis = SimpleNamespace(xack=AsyncMock(return_value=1))
    processor = SimpleNamespace(
        process_message=AsyncMock(
            return_value=SimpleNamespace(
                status=ProcessingStatus.INVALID,
                error="invalid event",
            )
        )
    )
    dlq = SimpleNamespace(
        enqueue=AsyncMock(side_effect=RuntimeError("database failure"))
    )

    worker = make_worker(
        redis_client=redis,
        processor=processor,
        dlq_repository=dlq,
    )

    await worker._process_message(make_message())

    redis.xack.assert_not_awaited()


@pytest.mark.asyncio
async def test_processor_exception_does_not_acknowledge_message():
    redis = SimpleNamespace(xack=AsyncMock(return_value=1))
    processor = SimpleNamespace(
        process_message=AsyncMock(side_effect=RuntimeError("processor failed"))
    )
    worker = make_worker(redis_client=redis, processor=processor)

    await worker._process_message(make_message())

    redis.xack.assert_not_awaited()


@pytest.mark.asyncio
async def test_ack_failure_does_not_repeat_processing_inside_same_call():
    redis = SimpleNamespace(
        xack=AsyncMock(side_effect=RuntimeError("redis unavailable"))
    )
    processor = SimpleNamespace(
        process_message=AsyncMock(
            return_value=SimpleNamespace(
                status=ProcessingStatus.PROCESSED,
                error=None,
            )
        )
    )
    worker = make_worker(redis_client=redis, processor=processor)

    await worker._process_message(make_message())

    processor.process_message.assert_awaited_once()
    redis.xack.assert_awaited_once()


@pytest.mark.asyncio
async def test_zero_ack_count_is_handled_without_retrying_processing():
    redis = SimpleNamespace(xack=AsyncMock(return_value=0))
    processor = SimpleNamespace(
        process_message=AsyncMock(
            return_value=SimpleNamespace(
                status=ProcessingStatus.PROCESSED,
                error=None,
            )
        )
    )
    worker = make_worker(redis_client=redis, processor=processor)

    await worker._process_message(make_message())

    processor.process_message.assert_awaited_once()
    redis.xack.assert_awaited_once()


def test_parse_dlq_payload_preserves_exact_raw_payload_hash():
    event_id = str(uuid4())
    raw_data = (
        '{ "event_id": "' + event_id
        + '", "event_type": "ORDER_CREATED", "payload": {"x": 1} }'
    )

    envelope, parsed_id, payload_hash = (
        EventRecoveryWorker._parse_dlq_payload(
            {"data": raw_data.encode("utf-8")}
        )
    )

    assert envelope["event_id"] == event_id
    assert str(parsed_id) == event_id
    assert payload_hash == hashlib.sha256(
        raw_data.encode("utf-8")
    ).hexdigest()


@pytest.mark.parametrize(
    "fields",
    [
        {},
        {"data": None},
        {"data": 123},
        {"data": b"\xff"},
        {"data": "[]"},
        {"data": '{"event_id": 123}'},
        {"data": '{"event_id": "not-a-uuid"}'},
    ],
)
def test_parse_dlq_payload_rejects_invalid_envelopes(fields):
    with pytest.raises((TypeError, ValueError, UnicodeDecodeError)):
        EventRecoveryWorker._parse_dlq_payload(fields)


@pytest.mark.asyncio
async def test_existing_dlq_identity_is_still_acknowledged_after_commit():
    events: list[str] = []
    message = make_message()

    redis = SimpleNamespace(
        xack=AsyncMock(
            side_effect=lambda *args: events.append("redis.ack") or 1
        )
    )
    processor = SimpleNamespace(
        process_message=AsyncMock(
            return_value=SimpleNamespace(
                status=ProcessingStatus.EXHAUSTED,
                error=None,
            )
        )
    )
    dlq = SimpleNamespace(
        enqueue=AsyncMock(
            side_effect=lambda *args, **kwargs: (
                events.append("dlq.existing"),
                (object(), False),
            )[1]
        )
    )

    worker = make_worker(
        redis_client=redis,
        processor=processor,
        dlq_repository=dlq,
        session_factory=FakeSessionFactory(events),
    )

    await worker._process_message(message)

    assert "transaction.commit" in events
    assert events.index("transaction.commit") < events.index("redis.ack")
    redis.xack.assert_awaited_once()


@pytest.mark.asyncio
async def test_ensure_consumer_group_creates_group():
    redis = SimpleNamespace(xgroup_create=AsyncMock())
    worker = make_worker(redis_client=redis)

    await worker.ensure_consumer_group()

    redis.xgroup_create.assert_awaited_once_with(
        name=STREAM,
        groupname=GROUP,
        id="0-0",
        mkstream=True,
    )


@pytest.mark.asyncio
async def test_ensure_consumer_group_ignores_only_busygroup():
    redis = SimpleNamespace(
        xgroup_create=AsyncMock(
            side_effect=ResponseError(
                "BUSYGROUP Consumer Group name already exists"
            )
        )
    )
    worker = make_worker(redis_client=redis)

    await worker.ensure_consumer_group()


@pytest.mark.asyncio
async def test_ensure_consumer_group_propagates_other_response_errors():
    redis = SimpleNamespace(
        xgroup_create=AsyncMock(
            side_effect=ResponseError("NOGROUP stream does not exist")
        )
    )
    worker = make_worker(redis_client=redis)

    with pytest.raises(ResponseError):
        await worker.ensure_consumer_group()


@pytest.mark.asyncio
async def test_process_batch_respects_configured_concurrency():
    active = 0
    max_active = 0
    lock = asyncio.Lock()

    async def process_message(fields):
        nonlocal active, max_active

        async with lock:
            active += 1
            max_active = max(max_active, active)

        await asyncio.sleep(0.02)

        async with lock:
            active -= 1

        return SimpleNamespace(
            status=ProcessingStatus.PROCESSED,
            error=None,
        )

    processor = SimpleNamespace(
        process_message=AsyncMock(side_effect=process_message)
    )
    redis = SimpleNamespace(xack=AsyncMock(return_value=1))
    worker = make_worker(
        redis_client=redis,
        processor=processor,
        concurrency=2,
    )

    messages = [
        make_message(message_id=f"{index}-0")
        for index in range(7)
    ]

    await worker._process_batch(messages)

    assert processor.process_message.await_count == 7
    assert redis.xack.await_count == 7
    assert max_active == 2


@pytest.mark.asyncio
async def test_process_batch_continues_after_individual_message_failure():
    redis = SimpleNamespace(xack=AsyncMock(return_value=1))

    async def process_message(fields):
        if fields.get("fail"):
            raise RuntimeError("simulated failure")

        return SimpleNamespace(
            status=ProcessingStatus.PROCESSED,
            error=None,
        )

    processor = SimpleNamespace(
        process_message=AsyncMock(side_effect=process_message)
    )
    worker = make_worker(
        redis_client=redis,
        processor=processor,
        concurrency=2,
    )

    messages = [
        make_message(fields={"fail": True}),
        make_message(fields={"data": "{}"}),
        make_message(fields={"data": "{}"}),
    ]

    await worker._process_batch(messages)

    assert processor.process_message.await_count == 3
    assert redis.xack.await_count == 2


@pytest.mark.parametrize(
    "kwargs",
    [
        {"stream_name": ""},
        {"consumer_group": ""},
        {"consumer_name": ""},
        {"concurrency": 0},
        {"poll_interval_seconds": 0},
    ],
)
def test_constructor_rejects_invalid_configuration(kwargs):
    config = {
        "stream_name": STREAM,
        "consumer_group": GROUP,
        "consumer_name": CONSUMER,
        "concurrency": 2,
        "poll_interval_seconds": 1.0,
    }
    config.update(kwargs)

    with pytest.raises(ValueError):
        EventRecoveryWorker(
            redis_client=SimpleNamespace(),
            recovery_manager=SimpleNamespace(),
            processor=SimpleNamespace(),
            dead_letter_repository=SimpleNamespace(),
            session_factory=SimpleNamespace(),
            **config,
        )


def test_stop_sets_shutdown_event():
    worker = make_worker()

    assert not worker._stop_event.is_set()

    worker.stop()

    assert worker._stop_event.is_set()


@pytest.mark.asyncio
async def test_run_rejects_concurrent_invocation():
    worker = make_worker()

    worker._running = True

    with pytest.raises(RuntimeError, match="already running"):
        await worker.run()

    worker._running = False
