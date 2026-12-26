import asyncio
from uuid import uuid4

import pytest
from sqlalchemy import text

from src.eventing.repositories.consumer_repository import ConsumerRepository


CONSUMER_GROUP = "test-consumer-group"
WORKER_ONE = "test-worker-1"
WORKER_TWO = "test-worker-2"
PAYLOAD_HASH = "a" * 64


async def claim_event(
    session_factory,
    *,
    event_id,
    payload_hash=PAYLOAD_HASH,
    worker_id=WORKER_ONE,
    lease_seconds=60,
    max_attempts=5,
):
    async with session_factory() as session:
        async with session.begin():
            return await ConsumerRepository().claim(
                session=session,
                consumer_group=CONSUMER_GROUP,
                event_id=event_id,
                payload_hash=payload_hash,
                worker_id=worker_id,
                lease_seconds=lease_seconds,
                max_attempts=max_attempts,
            )


@pytest.mark.asyncio
async def test_new_event_is_claimed(db_session_factory):
    event_id = uuid4()

    result = await claim_event(
        db_session_factory,
        event_id=event_id,
    )

    assert result.status == "CLAIMED"
    assert result.claimed is True
    assert result.receipt_id is not None
    assert result.lease_token is not None
    assert result.attempt_count == 1


@pytest.mark.asyncio
async def test_processed_event_cannot_be_claimed_again(db_session_factory):
    event_id = uuid4()

    first_claim = await claim_event(
        db_session_factory,
        event_id=event_id,
    )

    async with db_session_factory() as session:
        async with session.begin():
            marked = await ConsumerRepository().mark_processed(
                session=session,
                receipt_id=first_claim.receipt_id,
                lease_token=first_claim.lease_token,
                worker_id=WORKER_ONE,
            )

    assert marked is True

    second_claim = await claim_event(
        db_session_factory,
        event_id=event_id,
        worker_id=WORKER_TWO,
    )

    assert second_claim.status == "ALREADY_PROCESSED"
    assert second_claim.claimed is False


@pytest.mark.asyncio
async def test_same_event_with_different_payload_hash_is_rejected(
    db_session_factory,
):
    event_id = uuid4()

    await claim_event(
        db_session_factory,
        event_id=event_id,
        payload_hash=PAYLOAD_HASH,
    )

    with pytest.raises(ValueError):
        await claim_event(
            db_session_factory,
            event_id=event_id,
            payload_hash="b" * 64,
            worker_id=WORKER_TWO,
        )


@pytest.mark.asyncio
async def test_active_lease_prevents_second_worker_from_claiming(
    db_session_factory,
):
    event_id = uuid4()

    first_claim = await claim_event(
        db_session_factory,
        event_id=event_id,
        worker_id=WORKER_ONE,
        lease_seconds=60,
    )

    second_claim = await claim_event(
        db_session_factory,
        event_id=event_id,
        worker_id=WORKER_TWO,
    )

    assert first_claim.status == "CLAIMED"
    assert second_claim.status == "BUSY"


@pytest.mark.asyncio
async def test_expired_lease_can_be_reclaimed_and_old_token_is_fenced(
    db_session_factory,
):
    event_id = uuid4()

    first_claim = await claim_event(
        db_session_factory,
        event_id=event_id,
        worker_id=WORKER_ONE,
    )

    async with db_session_factory() as session:
        async with session.begin():
            await session.execute(
                text(
                    """
                    UPDATE event_consumer_receipts
                    SET locked_until = clock_timestamp() - INTERVAL '1 second'
                    WHERE receipt_id = :receipt_id
                    """
                ),
                {"receipt_id": first_claim.receipt_id},
            )

    second_claim = await claim_event(
        db_session_factory,
        event_id=event_id,
        worker_id=WORKER_TWO,
    )

    assert second_claim.status == "CLAIMED"
    assert second_claim.attempt_count == 2
    assert second_claim.lease_token != first_claim.lease_token

    async with db_session_factory() as session:
        async with session.begin():
            old_worker_result = await ConsumerRepository().mark_processed(
                session=session,
                receipt_id=first_claim.receipt_id,
                lease_token=first_claim.lease_token,
                worker_id=WORKER_ONE,
            )

    assert old_worker_result is False


@pytest.mark.asyncio
async def test_expired_lease_reaches_attempt_limit(db_session_factory):
    event_id = uuid4()

    first_claim = await claim_event(
        db_session_factory,
        event_id=event_id,
        max_attempts=1,
    )

    async with db_session_factory() as session:
        async with session.begin():
            await session.execute(
                text(
                    """
                    UPDATE event_consumer_receipts
                    SET locked_until = clock_timestamp() - INTERVAL '1 second'
                    WHERE receipt_id = :receipt_id
                    """
                ),
                {"receipt_id": first_claim.receipt_id},
            )

    result = await claim_event(
        db_session_factory,
        event_id=event_id,
        worker_id=WORKER_TWO,
        max_attempts=1,
    )

    assert result.status == "EXHAUSTED"
    assert result.claimed is False


@pytest.mark.asyncio
async def test_concurrent_workers_cannot_claim_same_event(
    db_session_factory,
):
    event_id = uuid4()

    results = await asyncio.gather(
        claim_event(
            db_session_factory,
            event_id=event_id,
            worker_id=WORKER_ONE,
        ),
        claim_event(
            db_session_factory,
            event_id=event_id,
            worker_id=WORKER_TWO,
        ),
    )

    statuses = sorted(result.status for result in results)

    assert statuses == ["BUSY", "CLAIMED"]
