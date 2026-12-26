
from __future__ import annotations

import asyncio
import hashlib
import json
from dataclasses import dataclass
from enum import Enum
from typing import Any, Mapping
from uuid import UUID

from src.core.logger import get_logger
from src.eventing.repositories.consumer_repository import ConsumerRepository

logger = get_logger("event_consumer_processing")


class ProcessingStatus(str, Enum):
    PROCESSED = "PROCESSED"
    ALREADY_PROCESSED = "ALREADY_PROCESSED"
    BUSY = "BUSY"
    FAILED = "FAILED"
    EXHAUSTED = "EXHAUSTED"
    INVALID = "INVALID"
    LEASE_LOST = "LEASE_LOST"


@dataclass(frozen=True, slots=True)
class ProcessingResult:
    status: ProcessingStatus
    event_id: UUID | None = None
    receipt_id: UUID | None = None
    error: str | None = None

    @property
    def acknowledged(self) -> bool:
        """
        A message is safe to ACK only after durable processing.
        DLQ persistence for exhausted messages is handled separately.
        """
        return self.status in {
            ProcessingStatus.PROCESSED,
            ProcessingStatus.ALREADY_PROCESSED,
        }


class EventProcessor:
    """
    Process Redis Stream events using durable PostgreSQL receipts.

    PostgreSQL owns processing idempotency and lease ownership.
    Redis ACK is exclusively managed by the consumer worker.
    """

    def __init__(
        self,
        *,
        session_factory: Any,
        consumer_repository: ConsumerRepository,
        dispatcher: Any,
        consumer_group: str,
        worker_id: str,
        lease_seconds: int = 60,
        lease_renewal_interval_seconds: int = 20,
        max_attempts: int = 5,
    ) -> None:
        if not consumer_group.strip():
            raise ValueError("consumer_group must not be empty")

        if not worker_id.strip():
            raise ValueError("worker_id must not be empty")

        if lease_seconds <= 0:
            raise ValueError("lease_seconds must be positive")

        if not 0 < lease_renewal_interval_seconds < lease_seconds:
            raise ValueError(
                "lease_renewal_interval_seconds must be positive "
                "and smaller than lease_seconds"
            )

        if max_attempts <= 0:
            raise ValueError("max_attempts must be positive")

        self._session_factory = session_factory
        self._repository = consumer_repository
        self._dispatcher = dispatcher
        self._consumer_group = consumer_group
        self._worker_id = worker_id
        self._lease_seconds = lease_seconds
        self._renewal_interval = lease_renewal_interval_seconds
        self._max_attempts = max_attempts

    async def process_message(
        self,
        fields: Mapping[Any, Any],
    ) -> ProcessingResult:
        """
        Validate, claim, and process one Redis Stream message.

        Expected Redis fields:
            event_id: UUID string
            data: serialized JSON event envelope
        """

        try:
            raw_data = self._get_field(fields, "data")

            if raw_data is None:
                return ProcessingResult(
                    status=ProcessingStatus.INVALID,
                    error="Redis message is missing the data field",
                )

            payload_bytes = self._to_bytes(raw_data)
            envelope = json.loads(payload_bytes)

            if not isinstance(envelope, dict):
                raise ValueError("Event envelope must be a JSON object")

            event_id = UUID(str(envelope["event_id"]))
            event_type = envelope.get("event_type")

            if not isinstance(event_type, str) or not event_type.strip():
                raise ValueError("Event envelope has an invalid event_type")

            stream_event_id = self._get_field(fields, "event_id")

            if stream_event_id is not None:
                if UUID(str(self._to_text(stream_event_id))) != event_id:
                    raise ValueError(
                        "Redis event_id does not match envelope event_id"
                    )

            payload_hash = hashlib.sha256(payload_bytes).hexdigest()

        except (
            KeyError,
            TypeError,
            ValueError,
            UnicodeDecodeError,
            json.JSONDecodeError,
        ) as exc:
            logger.warning("Invalid event message: %s", exc)

            return ProcessingResult(
                status=ProcessingStatus.INVALID,
                error=str(exc),
            )

        claim = await self._claim_event(
            event_id=event_id,
            payload_hash=payload_hash,
        )

        if claim.status == "ALREADY_PROCESSED":
            return ProcessingResult(
                status=ProcessingStatus.ALREADY_PROCESSED,
                event_id=event_id,
                receipt_id=claim.receipt_id,
            )

        if claim.status == "BUSY":
            return ProcessingResult(
                status=ProcessingStatus.BUSY,
                event_id=event_id,
                receipt_id=claim.receipt_id,
            )

        if claim.status == "EXHAUSTED":
            return ProcessingResult(
                status=ProcessingStatus.EXHAUSTED,
                event_id=event_id,
                receipt_id=claim.receipt_id,
            )

        if not claim.claimed or claim.receipt_id is None:
            return ProcessingResult(
                status=ProcessingStatus.FAILED,
                event_id=event_id,
                error=f"Unexpected claim status: {claim.status}",
            )

        return await self._execute_claimed_event(
            event_id=event_id,
            receipt_id=claim.receipt_id,
            lease_token=claim.lease_token,
            envelope=envelope,
        )

    async def _claim_event(
        self,
        *,
        event_id: UUID,
        payload_hash: str,
    ) -> Any:
        async with self._session_factory() as session:
            async with session.begin():
                return await self._repository.claim(
                    session,
                    consumer_group=self._consumer_group,
                    event_id=event_id,
                    payload_hash=payload_hash,
                    worker_id=self._worker_id,
                    lease_seconds=self._lease_seconds,
                    max_attempts=self._max_attempts,
                )

    async def _execute_claimed_event(
        self,
        *,
        event_id: UUID,
        receipt_id: UUID,
        lease_token: Any,
        envelope: dict[str, Any],
    ) -> ProcessingResult:
        lease_lost = asyncio.Event()
        stop_renewal = asyncio.Event()

        renewal_task = asyncio.create_task(
            self._renew_lease_loop(
                receipt_id=receipt_id,
                lease_token=lease_token,
                lease_lost=lease_lost,
                stop_event=stop_renewal,
            ),
            name=f"consumer-lease-renewal-{event_id}",
        )

        handler_task = asyncio.create_task(
            self._dispatcher.dispatch(envelope),
            name=f"consumer-handler-{event_id}",
        )

        lease_lost_task = asyncio.create_task(
            lease_lost.wait(),
            name=f"consumer-lease-monitor-{event_id}",
        )

        try:
            done, _ = await asyncio.wait(
                {handler_task, lease_lost_task},
                return_when=asyncio.FIRST_COMPLETED,
            )

            if lease_lost_task in done and lease_lost.is_set():
                await self._cancel_and_wait(handler_task)

                return ProcessingResult(
                    status=ProcessingStatus.LEASE_LOST,
                    event_id=event_id,
                    receipt_id=receipt_id,
                    error="Consumer lease was lost during processing",
                )

            await handler_task

        except asyncio.CancelledError:
            # Do not mark the receipt as FAILED here.
            # The handler outcome may be uncertain.
            await self._cancel_and_wait(handler_task)
            raise

        except Exception as exc:
            await self._stop_renewal(
                stop_renewal,
                renewal_task,
                lease_lost_task,
            )

            if lease_lost.is_set():
                return ProcessingResult(
                    status=ProcessingStatus.LEASE_LOST,
                    event_id=event_id,
                    receipt_id=receipt_id,
                    error="Lease was lost before failure could be recorded",
                )

            failed = await self._mark_failed(
                receipt_id=receipt_id,
                lease_token=lease_token,
                error=str(exc),
            )

            return ProcessingResult(
                status=(
                    ProcessingStatus.FAILED
                    if failed
                    else ProcessingStatus.LEASE_LOST
                ),
                event_id=event_id,
                receipt_id=receipt_id,
                error=str(exc),
            )

        else:
            await self._stop_renewal(
                stop_renewal,
                renewal_task,
                lease_lost_task,
            )

            if lease_lost.is_set():
                return ProcessingResult(
                    status=ProcessingStatus.LEASE_LOST,
                    event_id=event_id,
                    receipt_id=receipt_id,
                    error="Lease was lost before completion was recorded",
                )

            processed = await self._mark_processed(
                receipt_id=receipt_id,
                lease_token=lease_token,
            )

            return ProcessingResult(
                status=(
                    ProcessingStatus.PROCESSED
                    if processed
                    else ProcessingStatus.LEASE_LOST
                ),
                event_id=event_id,
                receipt_id=receipt_id,
                error=(
                    None
                    if processed
                    else "Fenced completion update rejected"
                ),
            )

        finally:
            stop_renewal.set()

            if not renewal_task.done():
                renewal_task.cancel()

            if not lease_lost_task.done():
                lease_lost_task.cancel()

            await asyncio.gather(
                renewal_task,
                lease_lost_task,
                return_exceptions=True,
            )

    async def _renew_lease_loop(
        self,
        *,
        receipt_id: UUID,
        lease_token: Any,
        lease_lost: asyncio.Event,
        stop_event: asyncio.Event,
    ) -> None:
        while not stop_event.is_set():
            try:
                await asyncio.wait_for(
                    stop_event.wait(),
                    timeout=self._renewal_interval,
                )
                return

            except asyncio.TimeoutError:
                pass

            try:
                async with self._session_factory() as session:
                    async with session.begin():
                        renewed = await self._repository.renew_lease(
                            session,
                            receipt_id=receipt_id,
                            worker_id=self._worker_id,
                            lease_token=lease_token,
                            lease_seconds=self._lease_seconds,
                        )

                if not renewed:
                    lease_lost.set()
                    return

            except asyncio.CancelledError:
                raise

            except Exception:
                logger.exception(
                    "Failed to renew consumer lease for receipt %s",
                    receipt_id,
                )

                # Fail closed: ownership cannot be guaranteed.
                lease_lost.set()
                return

    async def _mark_processed(
        self,
        *,
        receipt_id: UUID,
        lease_token: Any,
    ) -> bool:
        async with self._session_factory() as session:
            async with session.begin():
                return await self._repository.mark_processed(
                    session,
                    receipt_id=receipt_id,
                    worker_id=self._worker_id,
                    lease_token=lease_token,
                )

    async def _mark_failed(
        self,
        *,
        receipt_id: UUID,
        lease_token: Any,
        error: str,
    ) -> bool:
        async with self._session_factory() as session:
            async with session.begin():
                return await self._repository.mark_failed(
                    session,
                    receipt_id=receipt_id,
                    worker_id=self._worker_id,
                    lease_token=lease_token,
                    error=error[:4000],
                )

    @staticmethod
    async def _cancel_and_wait(task: asyncio.Task) -> None:
        if not task.done():
            task.cancel()

        await asyncio.gather(task, return_exceptions=True)

    @staticmethod
    async def _stop_renewal(
        stop_event: asyncio.Event,
        renewal_task: asyncio.Task,
        lease_lost_task: asyncio.Task,
    ) -> None:
        stop_event.set()

        if not renewal_task.done():
            renewal_task.cancel()

        await asyncio.gather(
            renewal_task,
            return_exceptions=True,
        )

        if not lease_lost_task.done():
            lease_lost_task.cancel()

        await asyncio.gather(
            lease_lost_task,
            return_exceptions=True,
        )

    @staticmethod
    def _get_field(
        fields: Mapping[Any, Any],
        name: str,
    ) -> Any | None:
        value = fields.get(name)

        if value is not None:
            return value

        return fields.get(name.encode("utf-8"))

    @staticmethod
    def _to_bytes(value: Any) -> bytes:
        if isinstance(value, bytes):
            return value

        if isinstance(value, str):
            return value.encode("utf-8")

        raise TypeError("Redis message data must be bytes or str")

    @staticmethod
    def _to_text(value: Any) -> str:
        if isinstance(value, bytes):
            return value.decode("utf-8")

        if isinstance(value, str):
            return value

        raise TypeError("Redis event_id must be bytes or str")
