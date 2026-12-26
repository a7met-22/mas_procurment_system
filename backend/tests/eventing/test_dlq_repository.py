from __future__ import annotations

import asyncio
import hashlib
from uuid import uuid4

import pytest
from sqlalchemy import select, text

from src.eventing.persistence.models import EventDeadLetterModel
from src.eventing.repositories.dlq_repository import DeadLetterRepository


STREAM = "stream:orders:shard:0"
GROUP = "event-consumers"


def make_payload():
    event_id = uuid4()
    envelope = {
        "event_id": str(event_id),
        "event_type": "ORDER_CREATED",
        "payload": {"order_id": "order-100"},
    }
    payload_hash = hashlib.sha256(
        b'{"event_id":"original-payload"}'
    ).hexdigest()

    return event_id, envelope, payload_hash


async def enqueue_valid(
    repository,
    session,
    *,
    source_message_id="100-0",
    event_id=None,
    envelope=None,
    payload_hash=None,
    delivery_count=3,
):
    if event_id is None:
        event_id, generated_envelope, generated_hash = make_payload()
        envelope = envelope or generated_envelope
        payload_hash = payload_hash or generated_hash

    return await repository.enqueue(
        session,
        source_stream=STREAM,
        source_message_id=source_message_id,
        consumer_group=GROUP,
        event_id=event_id,
        failure_reason="MAX_PROCESSING_ATTEMPTS_EXHAUSTED",
        payload_hash=payload_hash,
        original_envelope=envelope,
        delivery_count=delivery_count,
    )


@pytest.mark.asyncio
async def test_enqueue_creates_pending_record(dlq_session_factory):
    repository = DeadLetterRepository()
    event_id, envelope, payload_hash = make_payload()

    async with dlq_session_factory() as session:
        async with session.begin():
            record, created = await enqueue_valid(
                repository,
                session,
                event_id=event_id,
                envelope=envelope,
                payload_hash=payload_hash,
            )

            assert created is True
            assert record.event_id == event_id
            assert record.status == "PENDING"
            assert record.delivery_count == 3
            assert record.redrive_attempt_count == 0
            assert record.locked_by is None
            assert record.lease_token is None

    async with dlq_session_factory() as session:
        stored = await repository.get_by_origin(
            session,
            source_stream=STREAM,
            source_message_id="100-0",
            consumer_group=GROUP,
        )

        assert stored is not None
        assert stored.event_id == event_id


@pytest.mark.asyncio
async def test_enqueue_is_idempotent_for_same_origin_and_payload(
    dlq_session_factory,
):
    repository = DeadLetterRepository()
    event_id, envelope, payload_hash = make_payload()

    async with dlq_session_factory() as session:
        async with session.begin():
            first, created_first = await enqueue_valid(
                repository,
                session,
                event_id=event_id,
                envelope=envelope,
                payload_hash=payload_hash,
            )

        async with session.begin():
            second, created_second = await enqueue_valid(
                repository,
                session,
                event_id=event_id,
                envelope=envelope,
                payload_hash=payload_hash,
            )

        assert created_first is True
        assert created_second is False
        assert first.dead_letter_id == second.dead_letter_id

        count = await session.scalar(
            select(text("count(*)")).select_from(
                EventDeadLetterModel
            )
        )
        assert count == 1


@pytest.mark.asyncio
async def test_enqueue_rejects_same_origin_with_different_payload(
    dlq_session_factory,
):
    repository = DeadLetterRepository()
    event_id, envelope, payload_hash = make_payload()

    async with dlq_session_factory() as session:
        async with session.begin():
            await enqueue_valid(
                repository,
                session,
                event_id=event_id,
                envelope=envelope,
                payload_hash=payload_hash,
            )

        changed_envelope = {
            **envelope,
            "payload": {"order_id": "different-order"},
        }
        changed_hash = hashlib.sha256(
            b"different-payload"
        ).hexdigest()

        with pytest.raises(ValueError, match="idempotency conflict"):
            async with session.begin():
                await enqueue_valid(
                    repository,
                    session,
                    event_id=event_id,
                    envelope=changed_envelope,
                    payload_hash=changed_hash,
                )


@pytest.mark.asyncio
async def test_get_by_id_and_get_by_origin(dlq_session_factory):
    repository = DeadLetterRepository()
    event_id, envelope, payload_hash = make_payload()

    async with dlq_session_factory() as session:
        async with session.begin():
            record, _ = await enqueue_valid(
                repository,
                session,
                event_id=event_id,
                envelope=envelope,
                payload_hash=payload_hash,
            )
            record_id = record.dead_letter_id

        by_id = await repository.get_by_id(
            session,
            dead_letter_id=record_id,
        )
        by_origin = await repository.get_by_origin(
            session,
            source_stream=STREAM,
            source_message_id="100-0",
            consumer_group=GROUP,
        )

        assert by_id is not None
        assert by_origin is not None
        assert by_id.dead_letter_id == by_origin.dead_letter_id


@pytest.mark.asyncio
async def test_claim_assigns_fenced_lease(dlq_session_factory):
    repository = DeadLetterRepository()
    event_id, envelope, payload_hash = make_payload()

    async with dlq_session_factory() as session:
        async with session.begin():
            record, _ = await enqueue_valid(
                repository,
                session,
                event_id=event_id,
                envelope=envelope,
                payload_hash=payload_hash,
            )
            record_id = record.dead_letter_id

        async with session.begin():
            claimed = await repository.claim(
                session,
                dead_letter_id=record_id,
                worker_id="worker-a",
                lease_seconds=60,
                max_attempts=5,
            )

            assert claimed is not None
            assert claimed.status == "REDRIVING"
            assert claimed.locked_by == "worker-a"
            assert claimed.locked_until is not None
            assert claimed.lease_token is not None
            assert claimed.redrive_attempt_count == 1


@pytest.mark.asyncio
async def test_active_lease_cannot_be_claimed_by_another_worker(
    dlq_session_factory,
):
    repository = DeadLetterRepository()
    event_id, envelope, payload_hash = make_payload()

    async with dlq_session_factory() as session:
        async with session.begin():
            record, _ = await enqueue_valid(
                repository,
                session,
                event_id=event_id,
                envelope=envelope,
                payload_hash=payload_hash,
            )
            record_id = record.dead_letter_id

        async with session.begin():
            first = await repository.claim(
                session,
                dead_letter_id=record_id,
                worker_id="worker-a",
            )
            assert first is not None

        async with session.begin():
            second = await repository.claim(
                session,
                dead_letter_id=record_id,
                worker_id="worker-b",
            )
            assert second is None


@pytest.mark.asyncio
async def test_skip_locked_prevents_two_concurrent_claimers(
    dlq_session_factory,
):
    repository = DeadLetterRepository()
    event_id, envelope, payload_hash = make_payload()

    async with dlq_session_factory() as session:
        async with session.begin():
            record, _ = await enqueue_valid(
                repository,
                session,
                event_id=event_id,
                envelope=envelope,
                payload_hash=payload_hash,
            )
            record_id = record.dead_letter_id

    first_claimed = asyncio.Event()
    release_first = asyncio.Event()

    async def first_worker():
        async with dlq_session_factory() as session:
            async with session.begin():
                claimed = await repository.claim(
                    session,
                    dead_letter_id=record_id,
                    worker_id="worker-a",
                )
                assert claimed is not None
                first_claimed.set()
                await release_first.wait()
                return claimed.lease_token

    async def second_worker():
        await first_claimed.wait()

        async with dlq_session_factory() as session:
            async with session.begin():
                return await repository.claim(
                    session,
                    dead_letter_id=record_id,
                    worker_id="worker-b",
                )

    first_task = asyncio.create_task(first_worker())
    second_task = asyncio.create_task(second_worker())

    try:
        second_result = await asyncio.wait_for(
            second_task,
            timeout=5,
        )
        assert second_result is None
    finally:
        release_first.set()
        await asyncio.wait_for(first_task, timeout=5)


@pytest.mark.asyncio
async def test_expired_lease_can_be_reclaimed_with_new_token(
    dlq_session_factory,
):
    repository = DeadLetterRepository()
    event_id, envelope, payload_hash = make_payload()

    async with dlq_session_factory() as session:
        async with session.begin():
            record, _ = await enqueue_valid(
                repository,
                session,
                event_id=event_id,
                envelope=envelope,
                payload_hash=payload_hash,
            )
            record_id = record.dead_letter_id

        async with session.begin():
            first = await repository.claim(
                session,
                dead_letter_id=record_id,
                worker_id="worker-a",
            )
            old_token = first.lease_token

        async with session.begin():
            await session.execute(
                text(
                    """
                    UPDATE event_dead_letters
                    SET locked_until = clock_timestamp() - INTERVAL '1 second'
                    WHERE dead_letter_id = :record_id
                    """
                ),
                {"record_id": record_id},
            )

        async with session.begin():
            second = await repository.claim(
                session,
                dead_letter_id=record_id,
                worker_id="worker-b",
            )

            assert second is not None
            assert second.locked_by == "worker-b"
            assert second.lease_token != old_token
            assert second.redrive_attempt_count == 2


@pytest.mark.asyncio
async def test_old_worker_cannot_renew_reclaimed_lease(
    dlq_session_factory,
):
    repository = DeadLetterRepository()
    event_id, envelope, payload_hash = make_payload()

    async with dlq_session_factory() as session:
        async with session.begin():
            record, _ = await enqueue_valid(
                repository,
                session,
                event_id=event_id,
                envelope=envelope,
                payload_hash=payload_hash,
            )
            record_id = record.dead_letter_id

        async with session.begin():
            first = await repository.claim(
                session,
                dead_letter_id=record_id,
                worker_id="worker-a",
            )
            old_token = first.lease_token

        async with session.begin():
            await session.execute(
                text(
                    """
                    UPDATE event_dead_letters
                    SET locked_until = clock_timestamp() - INTERVAL '1 second'
                    WHERE dead_letter_id = :record_id
                    """
                ),
                {"record_id": record_id},
            )

        async with session.begin():
            second = await repository.claim(
                session,
                dead_letter_id=record_id,
                worker_id="worker-b",
            )
            assert second is not None

        async with session.begin():
            renewed = await repository.renew_lease(
                session,
                dead_letter_id=record_id,
                lease_token=old_token,
                worker_id="worker-a",
            )
            assert renewed is False


@pytest.mark.asyncio
async def test_current_worker_can_renew_active_lease(dlq_session_factory):
    repository = DeadLetterRepository()
    event_id, envelope, payload_hash = make_payload()

    async with dlq_session_factory() as session:
        async with session.begin():
            record, _ = await enqueue_valid(
                repository,
                session,
                event_id=event_id,
                envelope=envelope,
                payload_hash=payload_hash,
            )
            record_id = record.dead_letter_id

        async with session.begin():
            claimed = await repository.claim(
                session,
                dead_letter_id=record_id,
                worker_id="worker-a",
            )
            token = claimed.lease_token

        async with session.begin():
            renewed = await repository.renew_lease(
                session,
                dead_letter_id=record_id,
                lease_token=token,
                worker_id="worker-a",
                lease_seconds=120,
            )
            assert renewed is True


@pytest.mark.asyncio
async def test_wrong_token_cannot_renew_lease(dlq_session_factory):
    repository = DeadLetterRepository()
    event_id, envelope, payload_hash = make_payload()

    async with dlq_session_factory() as session:
        async with session.begin():
            record, _ = await enqueue_valid(
                repository,
                session,
                event_id=event_id,
                envelope=envelope,
                payload_hash=payload_hash,
            )
            record_id = record.dead_letter_id

        async with session.begin():
            await repository.claim(
                session,
                dead_letter_id=record_id,
                worker_id="worker-a",
            )

        async with session.begin():
            renewed = await repository.renew_lease(
                session,
                dead_letter_id=record_id,
                lease_token=uuid4(),
                worker_id="worker-a",
            )
            assert renewed is False


@pytest.mark.asyncio
async def test_mark_redriven_requires_valid_lease(dlq_session_factory):
    repository = DeadLetterRepository()
    event_id, envelope, payload_hash = make_payload()

    async with dlq_session_factory() as session:
        async with session.begin():
            record, _ = await enqueue_valid(
                repository,
                session,
                event_id=event_id,
                envelope=envelope,
                payload_hash=payload_hash,
            )
            record_id = record.dead_letter_id

        async with session.begin():
            claimed = await repository.claim(
                session,
                dead_letter_id=record_id,
                worker_id="worker-a",
            )
            token = claimed.lease_token

        async with session.begin():
            marked = await repository.mark_redriven(
                session,
                dead_letter_id=record_id,
                lease_token=token,
                worker_id="worker-a",
            )
            assert marked is True

        stored = await repository.get_by_id(
            session,
            dead_letter_id=record_id,
        )
        assert stored.status == "REDRIVEN"
        assert stored.redriven_at is not None
        assert stored.locked_by is None
        assert stored.lease_token is None


@pytest.mark.asyncio
async def test_old_worker_cannot_mark_record_redriven(
    dlq_session_factory,
):
    repository = DeadLetterRepository()
    event_id, envelope, payload_hash = make_payload()

    async with dlq_session_factory() as session:
        async with session.begin():
            record, _ = await enqueue_valid(
                repository,
                session,
                event_id=event_id,
                envelope=envelope,
                payload_hash=payload_hash,
            )
            record_id = record.dead_letter_id

        async with session.begin():
            claimed = await repository.claim(
                session,
                dead_letter_id=record_id,
                worker_id="worker-a",
            )
            old_token = claimed.lease_token

        async with session.begin():
            await session.execute(
                text(
                    """
                    UPDATE event_dead_letters
                    SET locked_until = clock_timestamp() - INTERVAL '1 second'
                    WHERE dead_letter_id = :record_id
                    """
                ),
                {"record_id": record_id},
            )

        async with session.begin():
            await repository.claim(
                session,
                dead_letter_id=record_id,
                worker_id="worker-b",
            )

        async with session.begin():
            marked = await repository.mark_redriven(
                session,
                dead_letter_id=record_id,
                lease_token=old_token,
                worker_id="worker-a",
            )
            assert marked is False


@pytest.mark.asyncio
async def test_release_returns_record_to_pending(dlq_session_factory):
    repository = DeadLetterRepository()
    event_id, envelope, payload_hash = make_payload()

    async with dlq_session_factory() as session:
        async with session.begin():
            record, _ = await enqueue_valid(
                repository,
                session,
                event_id=event_id,
                envelope=envelope,
                payload_hash=payload_hash,
            )
            record_id = record.dead_letter_id

        async with session.begin():
            claimed = await repository.claim(
                session,
                dead_letter_id=record_id,
                worker_id="worker-a",
            )
            token = claimed.lease_token

        async with session.begin():
            released = await repository.release(
                session,
                dead_letter_id=record_id,
                lease_token=token,
                worker_id="worker-a",
                max_attempts=5,
            )
            assert released is True

        stored = await repository.get_by_id(
            session,
            dead_letter_id=record_id,
        )
        assert stored.status == "PENDING"
        assert stored.locked_by is None
        assert stored.lease_token is None


@pytest.mark.asyncio
async def test_release_exhausts_record_at_attempt_limit(
    dlq_session_factory,
):
    repository = DeadLetterRepository()
    event_id, envelope, payload_hash = make_payload()

    async with dlq_session_factory() as session:
        async with session.begin():
            record, _ = await enqueue_valid(
                repository,
                session,
                event_id=event_id,
                envelope=envelope,
                payload_hash=payload_hash,
            )
            record_id = record.dead_letter_id

        async with session.begin():
            claimed = await repository.claim(
                session,
                dead_letter_id=record_id,
                worker_id="worker-a",
                max_attempts=1,
            )
            token = claimed.lease_token

        async with session.begin():
            released = await repository.release(
                session,
                dead_letter_id=record_id,
                lease_token=token,
                worker_id="worker-a",
                max_attempts=1,
            )
            assert released is True

        stored = await repository.get_by_id(
            session,
            dead_letter_id=record_id,
        )
        assert stored.status == "EXHAUSTED"
        assert stored.locked_by is None


@pytest.mark.asyncio
async def test_claim_transitions_pending_to_exhausted_when_limit_reached(
    dlq_session_factory,
):
    repository = DeadLetterRepository()
    event_id, envelope, payload_hash = make_payload()

    async with dlq_session_factory() as session:
        async with session.begin():
            record, _ = await enqueue_valid(
                repository,
                session,
                event_id=event_id,
                envelope=envelope,
                payload_hash=payload_hash,
            )
            record_id = record.dead_letter_id

        async with session.begin():
            claimed = await repository.claim(
                session,
                dead_letter_id=record_id,
                worker_id="worker-a",
                max_attempts=1,
            )
            assert claimed is not None

        async with session.begin():
            released = await repository.release(
                session,
                dead_letter_id=record_id,
                lease_token=claimed.lease_token,
                worker_id="worker-a",
                max_attempts=1,
            )
            assert released is True

        async with session.begin():
            result = await repository.claim(
                session,
                dead_letter_id=record_id,
                worker_id="worker-b",
                max_attempts=1,
            )
            assert result is None

        stored = await repository.get_by_id(
            session,
            dead_letter_id=record_id,
        )
        assert stored.status == "EXHAUSTED"


@pytest.mark.asyncio
async def test_discard_requires_valid_lease(dlq_session_factory):
    repository = DeadLetterRepository()
    event_id, envelope, payload_hash = make_payload()

    async with dlq_session_factory() as session:
        async with session.begin():
            record, _ = await enqueue_valid(
                repository,
                session,
                event_id=event_id,
                envelope=envelope,
                payload_hash=payload_hash,
            )
            record_id = record.dead_letter_id

        async with session.begin():
            claimed = await repository.claim(
                session,
                dead_letter_id=record_id,
                worker_id="worker-a",
            )
            token = claimed.lease_token

        async with session.begin():
            discarded = await repository.discard(
                session,
                dead_letter_id=record_id,
                lease_token=token,
                worker_id="worker-a",
            )
            assert discarded is True

        stored = await repository.get_by_id(
            session,
            dead_letter_id=record_id,
        )
        assert stored.status == "DISCARDED"
        assert stored.locked_by is None
        assert stored.lease_token is None


@pytest.mark.asyncio
async def test_discard_rejects_wrong_worker(dlq_session_factory):
    repository = DeadLetterRepository()
    event_id, envelope, payload_hash = make_payload()

    async with dlq_session_factory() as session:
        async with session.begin():
            record, _ = await enqueue_valid(
                repository,
                session,
                event_id=event_id,
                envelope=envelope,
                payload_hash=payload_hash,
            )
            record_id = record.dead_letter_id

        async with session.begin():
            claimed = await repository.claim(
                session,
                dead_letter_id=record_id,
                worker_id="worker-a",
            )
            token = claimed.lease_token

        async with session.begin():
            discarded = await repository.discard(
                session,
                dead_letter_id=record_id,
                lease_token=token,
                worker_id="worker-b",
            )
            assert discarded is False


@pytest.mark.asyncio
async def test_expired_lease_cannot_be_renewed(dlq_session_factory):
    repository = DeadLetterRepository()
    event_id, envelope, payload_hash = make_payload()

    async with dlq_session_factory() as session:
        async with session.begin():
            record, _ = await enqueue_valid(
                repository,
                session,
                event_id=event_id,
                envelope=envelope,
                payload_hash=payload_hash,
            )
            record_id = record.dead_letter_id

        async with session.begin():
            claimed = await repository.claim(
                session,
                dead_letter_id=record_id,
                worker_id="worker-a",
            )
            token = claimed.lease_token

        async with session.begin():
            await session.execute(
                text(
                    """
                    UPDATE event_dead_letters
                    SET locked_until = clock_timestamp() - INTERVAL '1 second'
                    WHERE dead_letter_id = :record_id
                    """
                ),
                {"record_id": record_id},
            )

        async with session.begin():
            renewed = await repository.renew_lease(
                session,
                dead_letter_id=record_id,
                lease_token=token,
                worker_id="worker-a",
            )
            assert renewed is False


@pytest.mark.asyncio
async def test_expired_lease_cannot_be_marked_redriven(
    dlq_session_factory,
):
    repository = DeadLetterRepository()
    event_id, envelope, payload_hash = make_payload()

    async with dlq_session_factory() as session:
        async with session.begin():
            record, _ = await enqueue_valid(
                repository,
                session,
                event_id=event_id,
                envelope=envelope,
                payload_hash=payload_hash,
            )
            record_id = record.dead_letter_id

        async with session.begin():
            claimed = await repository.claim(
                session,
                dead_letter_id=record_id,
                worker_id="worker-a",
            )
            token = claimed.lease_token

        async with session.begin():
            await session.execute(
                text(
                    """
                    UPDATE event_dead_letters
                    SET locked_until = clock_timestamp() - INTERVAL '1 second'
                    WHERE dead_letter_id = :record_id
                    """
                ),
                {"record_id": record_id},
            )

        async with session.begin():
            marked = await repository.mark_redriven(
                session,
                dead_letter_id=record_id,
                lease_token=token,
                worker_id="worker-a",
            )
            assert marked is False


@pytest.mark.asyncio
async def test_enqueue_rejects_invalid_delivery_count(dlq_session_factory):
    repository = DeadLetterRepository()
    event_id, envelope, payload_hash = make_payload()

    async with dlq_session_factory() as session:
        with pytest.raises(ValueError):
            async with session.begin():
                await enqueue_valid(
                    repository,
                    session,
                    event_id=event_id,
                    envelope=envelope,
                    payload_hash=payload_hash,
                    delivery_count=0,
                )


@pytest.mark.asyncio
async def test_enqueue_rejects_noncanonical_payload_hash(
    dlq_session_factory,
):
    repository = DeadLetterRepository()
    event_id, envelope, _ = make_payload()

    async with dlq_session_factory() as session:
        with pytest.raises(ValueError):
            async with session.begin():
                await enqueue_valid(
                    repository,
                    session,
                    event_id=event_id,
                    envelope=envelope,
                    payload_hash="INVALID",
                )


@pytest.mark.asyncio
async def test_enqueue_rejects_envelope_event_id_mismatch(
    dlq_session_factory,
):
    repository = DeadLetterRepository()
    event_id, envelope, payload_hash = make_payload()
    envelope["event_id"] = str(uuid4())

    async with dlq_session_factory() as session:
        with pytest.raises(ValueError, match="does not match"):
            async with session.begin():
                await enqueue_valid(
                    repository,
                    session,
                    event_id=event_id,
                    envelope=envelope,
                    payload_hash=payload_hash,
                )


@pytest.mark.asyncio
async def test_database_rejects_invalid_dlq_status(dlq_session_factory):
    repository = DeadLetterRepository()
    event_id, envelope, payload_hash = make_payload()

    async with dlq_session_factory() as session:
        async with session.begin():
            record, _ = await enqueue_valid(
                repository,
                session,
                event_id=event_id,
                envelope=envelope,
                payload_hash=payload_hash,
            )
            record_id = record.dead_letter_id

        with pytest.raises(Exception):
            async with session.begin():
                await session.execute(
                    text(
                        """
                        UPDATE event_dead_letters
                        SET status = 'UNKNOWN'
                        WHERE dead_letter_id = :record_id
                        """
                    ),
                    {"record_id": record_id},
                )
