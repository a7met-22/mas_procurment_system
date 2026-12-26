from uuid import uuid4

import pytest
from sqlalchemy import text

from src.eventing.repositories.consumer_repository import ConsumerRepository


CONSUMER_GROUP = "test-consumer-group"
WORKER_ONE = "lease-worker-1"
WORKER_TWO = "lease-worker-2"
PAYLOAD_HASH = "c" * 64


async def claim_event(session_factory, event_id, worker_id=WORKER_ONE):
    async with session_factory() as session:
        async with session.begin():
            return await ConsumerRepository().claim(
                session=session,
                consumer_group=CONSUMER_GROUP,
                event_id=event_id,
                payload_hash=PAYLOAD_HASH,
                worker_id=worker_id,
                lease_seconds=60,
                max_attempts=5,
            )


@pytest.mark.asyncio
async def test_valid_worker_can_renew_active_lease(db_session_factory):
    event_id = uuid4()
    claim = await claim_event(db_session_factory, event_id)

    async with db_session_factory() as session:
        async with session.begin():
            # Keep the lease valid, but close to expiry.
            await session.execute(
                text(
                    """
                    UPDATE event_consumer_receipts
                    SET locked_until = clock_timestamp() + INTERVAL '1 second'
                    WHERE receipt_id = :receipt_id
                    """
                ),
                {"receipt_id": claim.receipt_id},
            )

    async with db_session_factory() as session:
        async with session.begin():
            renewed = await ConsumerRepository().renew_lease(
                session=session,
                receipt_id=claim.receipt_id,
                lease_token=claim.lease_token,
                worker_id=WORKER_ONE,
                lease_seconds=60,
            )

    assert renewed is True

    async with db_session_factory() as session:
        remaining_seconds = await session.scalar(
            text(
                """
                SELECT EXTRACT(
                    EPOCH FROM (
                        locked_until - clock_timestamp()
                    )
                )
                FROM event_consumer_receipts
                WHERE receipt_id = :receipt_id
                """
            ),
            {"receipt_id": claim.receipt_id},
        )

    assert remaining_seconds > 30


@pytest.mark.asyncio
async def test_wrong_worker_cannot_renew_lease(db_session_factory):
    event_id = uuid4()
    claim = await claim_event(db_session_factory, event_id)

    async with db_session_factory() as session:
        async with session.begin():
            renewed = await ConsumerRepository().renew_lease(
                session=session,
                receipt_id=claim.receipt_id,
                lease_token=claim.lease_token,
                worker_id=WORKER_TWO,
                lease_seconds=60,
            )

    assert renewed is False


@pytest.mark.asyncio
async def test_wrong_lease_token_cannot_renew_lease(db_session_factory):
    event_id = uuid4()
    claim = await claim_event(db_session_factory, event_id)

    async with db_session_factory() as session:
        async with session.begin():
            renewed = await ConsumerRepository().renew_lease(
                session=session,
                receipt_id=claim.receipt_id,
                lease_token=uuid4(),
                worker_id=WORKER_ONE,
                lease_seconds=60,
            )

    assert renewed is False


@pytest.mark.asyncio
async def test_failed_receipt_can_be_reclaimed(db_session_factory):
    event_id = uuid4()
    first_claim = await claim_event(db_session_factory, event_id)

    async with db_session_factory() as session:
        async with session.begin():
            marked_failed = await ConsumerRepository().mark_failed(
                session=session,
                receipt_id=first_claim.receipt_id,
                lease_token=first_claim.lease_token,
                worker_id=WORKER_ONE,
                error="Temporary downstream failure",
            )

    assert marked_failed is True

    async with db_session_factory() as session:
        receipt = await ConsumerRepository().get_receipt(
            session=session,
            consumer_group=CONSUMER_GROUP,
            event_id=event_id,
        )

    assert receipt is not None
    assert receipt.status == "FAILED"
    assert receipt.last_error == "Temporary downstream failure"
    assert receipt.locked_by is None
    assert receipt.locked_until is None
    assert receipt.lease_token is None

    second_claim = await claim_event(
        db_session_factory,
        event_id,
        worker_id=WORKER_TWO,
    )

    assert second_claim.status == "CLAIMED"
    assert second_claim.attempt_count == 2
    assert second_claim.lease_token != first_claim.lease_token


@pytest.mark.asyncio
async def test_old_worker_cannot_mark_reclaimed_receipt_failed(
    db_session_factory,
):
    event_id = uuid4()
    first_claim = await claim_event(db_session_factory, event_id)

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
        event_id,
        worker_id=WORKER_TWO,
    )

    assert second_claim.status == "CLAIMED"

    async with db_session_factory() as session:
        async with session.begin():
            old_worker_result = await ConsumerRepository().mark_failed(
                session=session,
                receipt_id=first_claim.receipt_id,
                lease_token=first_claim.lease_token,
                worker_id=WORKER_ONE,
                error="Late failure from stale worker",
            )

    assert old_worker_result is False

    async with db_session_factory() as session:
        receipt = await ConsumerRepository().get_receipt(
            session=session,
            consumer_group=CONSUMER_GROUP,
            event_id=event_id,
        )

    assert receipt.status == "PROCESSING"
    assert receipt.locked_by == WORKER_TWO
    assert receipt.lease_token == second_claim.lease_token
