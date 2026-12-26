import asyncio
import json
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import uuid4

import pytest

from src.eventing.consumers.event_processor import (
    EventProcessor,
    ProcessingStatus,
)


class AsyncContext:
    def __init__(self, value=None):
        self.value = value

    async def __aenter__(self):
        return self.value

    async def __aexit__(self, exc_type, exc, tb):
        return False


class FakeSession:
    def begin(self):
        return AsyncContext()


class FakeSessionFactory:
    def __call__(self):
        return AsyncContext(FakeSession())


def make_claim(status="CLAIMED", *, receipt_id=None, lease_token=None):
    claimed = status == "CLAIMED"

    return SimpleNamespace(
        status=status,
        claimed=claimed,
        receipt_id=receipt_id or (uuid4() if claimed else None),
        lease_token=lease_token or (uuid4() if claimed else None),
        attempt_count=1,
    )


def make_processor(
    *,
    claim=None,
    dispatch=None,
    renew_lease=None,
    mark_processed=None,
    mark_failed=None,
    renewal_interval=30,
):
    repository = SimpleNamespace(
        claim=AsyncMock(return_value=claim or make_claim()),
        renew_lease=AsyncMock(
            return_value=True if renew_lease is None else renew_lease
        ),
        mark_processed=AsyncMock(
            return_value=True if mark_processed is None else mark_processed
        ),
        mark_failed=AsyncMock(
            return_value=True if mark_failed is None else mark_failed
        ),
    )

    dispatcher = SimpleNamespace(
        dispatch=dispatch or AsyncMock(return_value=None)
    )

    processor = EventProcessor(
        session_factory=FakeSessionFactory(),
        consumer_repository=repository,
        dispatcher=dispatcher,
        consumer_group="processor-test-group",
        worker_id="processor-test-worker",
        lease_seconds=60,
        lease_renewal_interval_seconds=renewal_interval,
        max_attempts=5,
    )

    return processor, repository, dispatcher


def make_message(event_id=None, *, event_type="order.created", data=None):
    event_id = event_id or uuid4()

    envelope = {
        "event_id": str(event_id),
        "event_type": event_type,
        "payload": {"order_id": "order-123"},
    }

    raw_data = (
        data
        if data is not None
        else json.dumps(envelope, separators=(",", ":")).encode("utf-8")
    )

    return event_id, envelope, {
        b"data": raw_data,
        b"event_id": str(event_id).encode("utf-8"),
    }


@pytest.mark.asyncio
async def test_valid_message_is_processed_and_marked_processed():
    event_id, envelope, fields = make_message()
    processor, repository, dispatcher = make_processor()

    result = await processor.process_message(fields)

    assert result.status == ProcessingStatus.PROCESSED
    assert result.event_id == event_id
    assert result.acknowledged is True

    dispatcher.dispatch.assert_awaited_once_with(envelope)
    repository.claim.assert_awaited_once()
    repository.mark_processed.assert_awaited_once()
    repository.mark_failed.assert_not_awaited()


@pytest.mark.asyncio
async def test_claim_receives_sha256_of_exact_original_payload():
    import hashlib

    _, _, fields = make_message()
    processor, repository, _ = make_processor()

    await processor.process_message(fields)

    claim_kwargs = repository.claim.await_args.kwargs

    assert claim_kwargs["payload_hash"] == hashlib.sha256(
        fields[b"data"]
    ).hexdigest()


@pytest.mark.asyncio
async def test_string_fields_are_supported():
    event_id, _, fields = make_message()

    string_fields = {
        "data": fields[b"data"].decode("utf-8"),
        "event_id": str(event_id),
    }

    processor, _, dispatcher = make_processor()
    result = await processor.process_message(string_fields)

    assert result.status == ProcessingStatus.PROCESSED
    dispatcher.dispatch.assert_awaited_once()


@pytest.mark.parametrize(
    "fields",
    [
        {},
        {b"data": b""},
        {b"data": b"not-json"},
        {b"data": b"[]"},
        {b"data": b'{"event_id":"invalid","event_type":"order.created"}'},
        {
            b"data": b'{"event_id":"00000000-0000-0000-0000-000000000001"}'
        },
        {
            b"data": b'{"event_id":"00000000-0000-0000-0000-000000000001",'
            b'"event_type":"order.created"}',
            b"event_id": b"00000000-0000-0000-0000-000000000002",
        },
    ],
)
@pytest.mark.asyncio
async def test_invalid_messages_are_rejected_before_claim(fields):
    processor, repository, dispatcher = make_processor()

    result = await processor.process_message(fields)

    assert result.status == ProcessingStatus.INVALID
    assert result.acknowledged is False
    repository.claim.assert_not_awaited()
    dispatcher.dispatch.assert_not_awaited()


@pytest.mark.asyncio
async def test_non_string_payload_is_rejected():
    event_id = uuid4()
    fields = {
        b"data": {"event_id": str(event_id), "event_type": "order.created"}
    }

    processor, repository, dispatcher = make_processor()
    result = await processor.process_message(fields)

    assert result.status == ProcessingStatus.INVALID
    repository.claim.assert_not_awaited()
    dispatcher.dispatch.assert_not_awaited()


@pytest.mark.parametrize(
    ("claim_status", "expected_status", "expected_ack"),
    [
        ("ALREADY_PROCESSED", ProcessingStatus.ALREADY_PROCESSED, True),
        ("BUSY", ProcessingStatus.BUSY, False),
        ("EXHAUSTED", ProcessingStatus.EXHAUSTED, False),
    ],
)
@pytest.mark.asyncio
async def test_non_claimed_receipt_statuses_do_not_dispatch(
    claim_status,
    expected_status,
    expected_ack,
):
    _, _, fields = make_message()
    processor, repository, dispatcher = make_processor(
        claim=make_claim(claim_status)
    )

    result = await processor.process_message(fields)

    assert result.status == expected_status
    assert result.acknowledged is expected_ack
    dispatcher.dispatch.assert_not_awaited()
    repository.mark_processed.assert_not_awaited()
    repository.mark_failed.assert_not_awaited()


@pytest.mark.asyncio
async def test_unexpected_claim_result_fails_closed():
    _, _, fields = make_message()
    processor, repository, dispatcher = make_processor(
        claim=SimpleNamespace(
            status="UNKNOWN",
            claimed=False,
            receipt_id=None,
            lease_token=None,
        )
    )

    result = await processor.process_message(fields)

    assert result.status == ProcessingStatus.FAILED
    assert result.acknowledged is False
    dispatcher.dispatch.assert_not_awaited()
    repository.mark_processed.assert_not_awaited()


@pytest.mark.asyncio
async def test_handler_exception_marks_receipt_failed():
    _, _, fields = make_message()
    handler = AsyncMock(side_effect=RuntimeError("temporary handler failure"))

    processor, repository, _ = make_processor(dispatch=handler)

    result = await processor.process_message(fields)

    assert result.status == ProcessingStatus.FAILED
    assert result.error == "temporary handler failure"
    assert result.acknowledged is False
    repository.mark_failed.assert_awaited_once()
    repository.mark_processed.assert_not_awaited()


@pytest.mark.asyncio
async def test_failed_receipt_update_returns_lease_lost():
    _, _, fields = make_message()
    handler = AsyncMock(side_effect=RuntimeError("handler failure"))

    processor, repository, _ = make_processor(
        dispatch=handler,
        mark_failed=False,
    )

    result = await processor.process_message(fields)

    assert result.status == ProcessingStatus.LEASE_LOST
    assert result.acknowledged is False
    repository.mark_failed.assert_awaited_once()


@pytest.mark.asyncio
async def test_rejected_completion_update_returns_lease_lost():
    _, _, fields = make_message()
    processor, repository, _ = make_processor(mark_processed=False)

    result = await processor.process_message(fields)

    assert result.status == ProcessingStatus.LEASE_LOST
    assert result.acknowledged is False
    repository.mark_processed.assert_awaited_once()


@pytest.mark.asyncio
async def test_lease_renewal_rejection_cancels_handler():
    _, _, fields = make_message()
    handler_started = asyncio.Event()
    handler_cancelled = asyncio.Event()

    async def blocking_handler(envelope):
        handler_started.set()

        try:
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            handler_cancelled.set()
            raise

    processor, repository, _ = make_processor(
        dispatch=AsyncMock(side_effect=blocking_handler),
        renew_lease=False,
        renewal_interval=0.01,
    )

    result = await asyncio.wait_for(
        processor.process_message(fields),
        timeout=2,
    )

    assert handler_started.is_set()
    assert handler_cancelled.is_set()
    assert result.status == ProcessingStatus.LEASE_LOST
    assert result.acknowledged is False
    repository.mark_processed.assert_not_awaited()
    repository.mark_failed.assert_not_awaited()


@pytest.mark.asyncio
async def test_lease_renewal_exception_fails_closed():
    _, _, fields = make_message()
    handler_cancelled = asyncio.Event()

    async def blocking_handler(envelope):
        try:
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            handler_cancelled.set()
            raise

    processor, repository, _ = make_processor(
        dispatch=AsyncMock(side_effect=blocking_handler),
        renew_lease=RuntimeError("database unavailable"),
        renewal_interval=0.01,
    )

    # AsyncMock(return_value=exception) returns the exception object.
    # Replace it with an actual raising async operation.
    async def raise_renewal_error(*args, **kwargs):
        raise RuntimeError("database unavailable")

    repository.renew_lease.side_effect = raise_renewal_error

    result = await asyncio.wait_for(
        processor.process_message(fields),
        timeout=2,
    )

    assert handler_cancelled.is_set()
    assert result.status == ProcessingStatus.LEASE_LOST
    repository.mark_processed.assert_not_awaited()
    repository.mark_failed.assert_not_awaited()


@pytest.mark.asyncio
async def test_external_cancellation_propagates_without_marking_failed():
    _, _, fields = make_message()
    handler_started = asyncio.Event()
    handler_cancelled = asyncio.Event()

    async def blocking_handler(envelope):
        handler_started.set()

        try:
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            handler_cancelled.set()
            raise

    processor, repository, _ = make_processor(
        dispatch=AsyncMock(side_effect=blocking_handler),
        renewal_interval=30,
    )

    task = asyncio.create_task(processor.process_message(fields))

    await asyncio.wait_for(handler_started.wait(), timeout=2)
    task.cancel()

    with pytest.raises(asyncio.CancelledError):
        await task

    assert handler_cancelled.is_set()
    repository.mark_failed.assert_not_awaited()
    repository.mark_processed.assert_not_awaited()


@pytest.mark.asyncio
async def test_missing_stream_event_id_is_allowed():
    event_id, _, fields = make_message()
    fields.pop(b"event_id")

    processor, _, _ = make_processor()
    result = await processor.process_message(fields)

    assert result.status == ProcessingStatus.PROCESSED
    assert result.event_id == event_id


@pytest.mark.asyncio
async def test_claimed_result_without_receipt_id_fails_closed():
    _, _, fields = make_message()
    processor, repository, dispatcher = make_processor(
        claim=SimpleNamespace(
            status="CLAIMED",
            claimed=True,
            receipt_id=None,
            lease_token=uuid4(),
        )
    )

    result = await processor.process_message(fields)

    assert result.status == ProcessingStatus.FAILED
    dispatcher.dispatch.assert_not_awaited()
    repository.mark_processed.assert_not_awaited()
