from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import uuid4

import pytest

from src.eventing.recovery.recovery_manager import RecoveryManager


STREAM = "stream:orders:shard:0"
GROUP = "recovery-test-group"
CONSUMER = "recovery-worker"


class FakeSession:
    def __init__(self, scalar_result=None):
        self.scalar = AsyncMock(return_value=scalar_result)


class FakeSessionFactory:
    def __init__(self, scalar_result=None):
        self.session = FakeSession(scalar_result)

    def __call__(self):
        return FakeAsyncContext(self.session)


class FakeAsyncContext:
    def __init__(self, value):
        self.value = value

    async def __aenter__(self):
        return self.value

    async def __aexit__(self, exc_type, exc, tb):
        return False


def make_manager(
    *,
    redis_client=None,
    session_factory=None,
    scan_batch_size=100,
    base_backoff_seconds=2.0,
    max_backoff_seconds=300.0,
):
    redis = redis_client or SimpleNamespace(
        xpending_range=AsyncMock(return_value=[]),
        xrange=AsyncMock(return_value=[]),
        xclaim=AsyncMock(return_value=[]),
    )

    sessions = session_factory or FakeSessionFactory()

    manager = RecoveryManager(
        redis_client=redis,
        session_factory=sessions,
        stream_name=STREAM,
        consumer_group=GROUP,
        consumer_name=CONSUMER,
        scan_batch_size=scan_batch_size,
        base_backoff_seconds=base_backoff_seconds,
        max_backoff_seconds=max_backoff_seconds,
    )

    return manager, redis, sessions


def make_pending(
    message_id="1-0",
    *,
    delivery_count=2,
    idle_ms=100_000,
):
    return {
        "message_id": message_id,
        "times_delivered": delivery_count,
        "time_since_delivered": idle_ms,
    }


def make_envelope_fields(event_id=None):
    event_id = event_id or uuid4()

    return event_id, {
        b"data": (
            b'{"event_id":"' + str(event_id).encode("ascii")
            + b'","event_type":"order.created"}'
        )
    }


@pytest.mark.asyncio
async def test_empty_pending_page_resets_cursor():
    manager, redis, _ = make_manager()

    manager._pending_cursor = "(10-0"

    result = await manager.recover_pending()

    assert result == []
    assert manager._pending_cursor == "-"
    redis.xpending_range.assert_awaited_once_with(
        name=STREAM,
        groupname=GROUP,
        min="(10-0",
        max="+",
        count=100,
    )


@pytest.mark.asyncio
async def test_full_pending_page_advances_exclusive_cursor():
    manager, redis, _ = make_manager(scan_batch_size=2)

    redis.xpending_range.return_value = [
        make_pending("1-0", idle_ms=0),
        make_pending("2-0", idle_ms=0),
    ]

    result = await manager.recover_pending()

    assert result == []
    assert manager._pending_cursor == "(2-0"


@pytest.mark.asyncio
async def test_partial_pending_page_resets_cursor_to_start():
    manager, redis, _ = make_manager(scan_batch_size=2)

    manager._pending_cursor = "(2-0"
    redis.xpending_range.return_value = [
        make_pending("3-0", idle_ms=0),
    ]

    result = await manager.recover_pending()

    assert result == []
    assert manager._pending_cursor == "-"


@pytest.mark.asyncio
async def test_cursor_advances_even_when_messages_are_not_eligible():
    manager, redis, _ = make_manager(scan_batch_size=2)

    redis.xpending_range.return_value = [
        make_pending("1-0", delivery_count=1, idle_ms=0),
        make_pending("2-0", delivery_count=1, idle_ms=0),
    ]

    result = await manager.recover_pending()

    assert result == []
    assert manager._pending_cursor == "(2-0"
    redis.xrange.assert_not_awaited()
    redis.xclaim.assert_not_awaited()


@pytest.mark.asyncio
async def test_message_is_claimed_when_idle_and_no_active_lease():
    event_id, fields = make_envelope_fields()
    manager, redis, sessions = make_manager()

    redis.xpending_range.return_value = [
        make_pending("10-0", delivery_count=2, idle_ms=100_000)
    ]
    redis.xrange.return_value = [("10-0", fields)]
    redis.xclaim.return_value = [("10-0", fields)]

    manager._backoff_seconds = lambda **kwargs: 1.0

    result = await manager.recover_pending()

    assert len(result) == 1
    assert result[0].message_id == "10-0"
    assert result[0].fields == fields
    assert result[0].delivery_count == 3

    sessions.session.scalar.assert_awaited_once()

    redis.xclaim.assert_awaited_once_with(
        name=STREAM,
        groupname=GROUP,
        consumername=CONSUMER,
        min_idle_time=1000,
        message_ids=["10-0"],
    )


@pytest.mark.asyncio
async def test_bytes_message_ids_are_supported():
    _, fields = make_envelope_fields()
    manager, redis, _ = make_manager()

    redis.xpending_range.return_value = [
        {
            b"message_id": b"11-0",
            b"times_delivered": 1,
            b"time_since_delivered": 100_000,
        }
    ]
    redis.xrange.return_value = [(b"11-0", fields)]
    redis.xclaim.return_value = [(b"11-0", fields)]

    manager._backoff_seconds = lambda **kwargs: 1.0

    result = await manager.recover_pending()

    assert len(result) == 1
    assert result[0].message_id == "11-0"
    assert result[0].delivery_count == 2


@pytest.mark.asyncio
async def test_active_postgres_lease_prevents_xclaim():
    _, fields = make_envelope_fields()
    sessions = FakeSessionFactory(scalar_result=uuid4())
    manager, redis, _ = make_manager(session_factory=sessions)

    redis.xpending_range.return_value = [
        make_pending("12-0", delivery_count=2, idle_ms=100_000)
    ]
    redis.xrange.return_value = [("12-0", fields)]

    manager._backoff_seconds = lambda **kwargs: 1.0

    result = await manager.recover_pending()

    assert result == []
    sessions.session.scalar.assert_awaited_once()
    redis.xclaim.assert_not_awaited()


@pytest.mark.asyncio
async def test_deleted_stream_message_is_not_claimed():
    manager, redis, _ = make_manager()

    redis.xpending_range.return_value = [
        make_pending("13-0", delivery_count=2, idle_ms=100_000)
    ]
    redis.xrange.return_value = []

    manager._backoff_seconds = lambda **kwargs: 1.0

    result = await manager.recover_pending()

    assert result == []
    redis.xclaim.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "fields",
    [
        {},
        {b"data": b"not-json"},
        {b"data": b"[]"},
        {b"data": b'{"event_type":"order.created"}'},
        {b"data": b'{"event_id":"not-a-uuid"}'},
        {b"data": b'{"event_id":123}'},
        {b"data": {"event_id": "not-json-compatible"}},
    ],
)
async def test_invalid_event_envelope_is_left_pending(fields):
    manager, redis, _ = make_manager()

    redis.xpending_range.return_value = [
        make_pending("14-0", delivery_count=2, idle_ms=100_000)
    ]
    redis.xrange.return_value = [("14-0", fields)]

    manager._backoff_seconds = lambda **kwargs: 1.0

    result = await manager.recover_pending()

    assert result == []
    redis.xclaim.assert_not_awaited()


@pytest.mark.asyncio
async def test_xclaim_empty_result_is_treated_as_lost_claim_race():
    _, fields = make_envelope_fields()
    manager, redis, _ = make_manager()

    redis.xpending_range.return_value = [
        make_pending("15-0", delivery_count=2, idle_ms=100_000)
    ]
    redis.xrange.return_value = [("15-0", fields)]
    redis.xclaim.return_value = []

    manager._backoff_seconds = lambda **kwargs: 1.0

    result = await manager.recover_pending()

    assert result == []
    redis.xclaim.assert_awaited_once()


@pytest.mark.asyncio
async def test_backoff_is_deterministic_for_same_message_and_attempt():
    manager, _, _ = make_manager()

    first = manager._backoff_seconds(
        message_id="20-0",
        delivery_count=4,
    )
    second = manager._backoff_seconds(
        message_id="20-0",
        delivery_count=4,
    )

    assert first == second


@pytest.mark.asyncio
async def test_backoff_is_bounded_by_exponential_cap():
    manager, _, _ = make_manager(
        base_backoff_seconds=2.0,
        max_backoff_seconds=8.0,
    )

    assert 0 <= manager._backoff_seconds(
        message_id="21-0",
        delivery_count=1,
    ) < 2.0

    assert 0 <= manager._backoff_seconds(
        message_id="21-0",
        delivery_count=2,
    ) < 4.0

    assert 0 <= manager._backoff_seconds(
        message_id="21-0",
        delivery_count=3,
    ) < 8.0

    assert 0 <= manager._backoff_seconds(
        message_id="21-0",
        delivery_count=20,
    ) < 8.0


def test_backoff_rejects_non_positive_delivery_count():
    manager, _, _ = make_manager()

    with pytest.raises(ValueError):
        manager._backoff_seconds(
            message_id="22-0",
            delivery_count=0,
        )


@pytest.mark.parametrize(
    "kwargs",
    [
        {"stream_name": ""},
        {"consumer_group": ""},
        {"consumer_name": ""},
        {"scan_batch_size": 0},
        {"base_backoff_seconds": 0},
        {"base_backoff_seconds": 5, "max_backoff_seconds": 4},
    ],
)
def test_invalid_recovery_manager_configuration_is_rejected(kwargs):
    config = {
        "stream_name": STREAM,
        "consumer_group": GROUP,
        "consumer_name": CONSUMER,
        "scan_batch_size": 100,
        "base_backoff_seconds": 2.0,
        "max_backoff_seconds": 300.0,
    }
    config.update(kwargs)

    with pytest.raises(ValueError):
        RecoveryManager(
            redis_client=SimpleNamespace(),
            session_factory=FakeSessionFactory(),
            **config,
        )


@pytest.mark.asyncio
async def test_invalid_pending_metadata_is_skipped():
    manager, redis, _ = make_manager(scan_batch_size=2)

    redis.xpending_range.return_value = [
        make_pending("23-0", delivery_count=0, idle_ms=100),
        make_pending("24-0", delivery_count=2, idle_ms=-1),
    ]

    result = await manager.recover_pending()

    assert result == []
    assert manager._pending_cursor == "(24-0"
    redis.xrange.assert_not_awaited()
    redis.xclaim.assert_not_awaited()


@pytest.mark.asyncio
async def test_missing_pending_metadata_does_not_crash_scan():
    manager, redis, _ = make_manager(scan_batch_size=2)

    redis.xpending_range.return_value = [
        {
            "message_id": "25-0",
            "times_delivered": 2,
        }
    ]

    result = await manager.recover_pending()

    assert result == []
    assert manager._pending_cursor == "-"
    redis.xrange.assert_not_awaited()
    redis.xclaim.assert_not_awaited()


@pytest.mark.asyncio
async def test_backoff_threshold_is_enforced_before_stream_lookup():
    manager, redis, _ = make_manager()

    redis.xpending_range.return_value = [
        make_pending("26-0", delivery_count=3, idle_ms=999)
    ]

    manager._backoff_seconds = lambda **kwargs: 1.0

    result = await manager.recover_pending()

    assert result == []
    redis.xrange.assert_not_awaited()
    redis.xclaim.assert_not_awaited()
