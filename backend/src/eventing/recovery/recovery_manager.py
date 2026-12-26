
from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass
from typing import Any
from uuid import UUID

from redis.asyncio import Redis
from sqlalchemy import func, select

from src.core.logger import get_logger
from src.eventing.persistence.models import EventConsumerReceiptModel

logger = get_logger("event_recovery_manager")


@dataclass(frozen=True, slots=True)
class RecoveredMessage:
    message_id: str
    fields: dict[Any, Any]
    delivery_count: int


class RecoveryManager:
    """
    Discover and claim eligible Redis Stream pending messages.

    PostgreSQL is authoritative for processing leases.
    Redis delivery count controls recovery backoff only.

    This manager never:
    - Processes events.
    - Writes to the DLQ.
    - Acknowledges Redis messages.
    - Decides processing-attempt exhaustion.
    """

    def __init__(
        self,
        *,
        redis_client: Redis,
        session_factory: Any,
        stream_name: str,
        consumer_group: str,
        consumer_name: str,
        scan_batch_size: int = 100,
        base_backoff_seconds: float = 2.0,
        max_backoff_seconds: float = 300.0,
    ) -> None:
        if not stream_name.strip():
            raise ValueError("stream_name must not be empty")

        if not consumer_group.strip():
            raise ValueError("consumer_group must not be empty")

        if not consumer_name.strip():
            raise ValueError("consumer_name must not be empty")

        if scan_batch_size <= 0:
            raise ValueError("scan_batch_size must be positive")

        if base_backoff_seconds <= 0:
            raise ValueError("base_backoff_seconds must be positive")

        if max_backoff_seconds < base_backoff_seconds:
            raise ValueError(
                "max_backoff_seconds must be >= base_backoff_seconds"
            )

        self._redis = redis_client
        self._session_factory = session_factory

        self._stream_name = stream_name
        self._consumer_group = consumer_group
        self._consumer_name = consumer_name

        self._scan_batch_size = scan_batch_size
        self._base_backoff = base_backoff_seconds
        self._max_backoff = max_backoff_seconds

        # Exclusive Redis PEL cursor. Starts from the beginning.
        self._pending_cursor = "-"

    async def recover_pending(self) -> list[RecoveredMessage]:
        """
        Scan one bounded PEL page and claim eligible messages.

        The cursor advances past every inspected message, including
        messages that are not currently eligible.
        """

        pending_entries = await self._redis.xpending_range(
            name=self._stream_name,
            groupname=self._consumer_group,
            min=self._pending_cursor,
            max="+",
            count=self._scan_batch_size,
        )

        if not pending_entries:
            self._pending_cursor = "-"
            return []

        recovered: list[RecoveredMessage] = []

        last_scanned_id: str | None = None

        for pending in pending_entries:
            try:
                raw_message_id = self._read_pending_value(
                    pending,
                    "message_id",
                )

                message_id = self._to_text(raw_message_id)
                last_scanned_id = message_id

                delivery_count = int(
                    self._read_pending_value(
                        pending,
                        "times_delivered",
                    )
                )

                idle_ms = int(
                    self._read_pending_value(
                        pending,
                        "time_since_delivered",
                    )
                )

                if delivery_count <= 0 or idle_ms < 0:
                    logger.warning(
                        "Invalid PEL metadata: message_id=%s",
                        message_id,
                    )
                    continue

                required_delay_ms = int(
                    self._backoff_seconds(
                        message_id=message_id,
                        delivery_count=delivery_count,
                    ) * 1000
                )

                if idle_ms < required_delay_ms:
                    continue

                claimed = await self._claim_if_eligible(
                    message_id=message_id,
                    min_idle_time_ms=required_delay_ms,
                )

                if claimed is None:
                    continue

                claimed_id, fields = claimed

                recovered.append(
                    RecoveredMessage(
                        message_id=self._to_text(claimed_id),
                        fields=fields,
                        delivery_count=delivery_count + 1,
                    )
                )

            except Exception:
                logger.exception(
                    "Failed to inspect pending message"
                )

        # Advance beyond the last inspected entry.
        if last_scanned_id is not None:
            if len(pending_entries) >= self._scan_batch_size:
                self._pending_cursor = f"({last_scanned_id}"
            else:
                # The end of the PEL page has been reached.
                self._pending_cursor = "-"

        return recovered

    async def _claim_if_eligible(
        self,
        *,
        message_id: str,
        min_idle_time_ms: int,
    ) -> tuple[Any, dict[Any, Any]] | None:
        """
        Validate the message and claim it only when eligible.

        XCLAIM atomically rechecks the minimum idle duration.
        """

        fields = await self._read_stream_message(message_id)

        if fields is None:
            logger.warning(
                "Pending message payload unavailable: %s",
                message_id,
            )
            return None

        event_id = self._extract_event_id(fields)

        if event_id is None:
            # Invalid messages require a separate raw quarantine path.
            logger.error(
                "Invalid pending event; leaving it pending: %s",
                message_id,
            )
            return None

        if await self._has_active_processing_lease(event_id):
            return None

        claimed_messages = await self._redis.xclaim(
            name=self._stream_name,
            groupname=self._consumer_group,
            consumername=self._consumer_name,
            min_idle_time=min_idle_time_ms,
            message_ids=[message_id],
        )

        if not claimed_messages:
            return None

        claimed_id, claimed_fields = claimed_messages[0]

        return claimed_id, claimed_fields

    async def _read_stream_message(
        self,
        message_id: str,
    ) -> dict[Any, Any] | None:
        messages = await self._redis.xrange(
            name=self._stream_name,
            min=message_id,
            max=message_id,
            count=1,
        )

        if not messages:
            return None

        actual_id, fields = messages[0]

        if self._to_text(actual_id) != message_id:
            return None

        return fields

    async def _has_active_processing_lease(
        self,
        event_id: UUID,
    ) -> bool:
        """
        PostgreSQL clock is authoritative for lease expiration.
        """

        async with self._session_factory() as session:
            statement = (
                select(EventConsumerReceiptModel.receipt_id)
                .where(
                    EventConsumerReceiptModel.consumer_group
                    == self._consumer_group,
                    EventConsumerReceiptModel.event_id == event_id,
                    EventConsumerReceiptModel.status == "PROCESSING",
                    EventConsumerReceiptModel.locked_until
                    > func.clock_timestamp(),
                )
                .limit(1)
            )

            return (
                await session.scalar(statement)
            ) is not None

    def _backoff_seconds(
        self,
        *,
        message_id: str,
        delivery_count: int,
    ) -> float:
        """
        Deterministic full jitter for a specific Redis delivery attempt.

        The delay remains stable across recovery scans and process restarts.
        """

        if delivery_count <= 0:
            raise ValueError("delivery_count must be positive")

        exponent = min(delivery_count - 1, 62)

        exponential_cap = min(
            self._max_backoff,
            self._base_backoff * (2 ** exponent),
        )

        identity = (
            f"{self._stream_name}:"
            f"{self._consumer_group}:"
            f"{message_id}:"
            f"{delivery_count}"
        ).encode("utf-8")

        digest = hashlib.sha256(identity).digest()

        random_fraction = (
            int.from_bytes(digest[:8], byteorder="big")
            / (2**64)
        )

        return exponential_cap * random_fraction

    @staticmethod
    def _extract_event_id(
        fields: dict[Any, Any],
    ) -> UUID | None:
        raw_data = RecoveryManager._get_field(fields, "data")

        if raw_data is None:
            return None

        try:
            if isinstance(raw_data, bytes):
                raw_data = raw_data.decode("utf-8")

            if not isinstance(raw_data, str):
                return None

            envelope = json.loads(raw_data)

            if not isinstance(envelope, dict):
                return None

            return UUID(str(envelope["event_id"]))

        except (
            KeyError,
            TypeError,
            ValueError,
            UnicodeDecodeError,
            json.JSONDecodeError,
        ):
            return None

    @staticmethod
    def _get_field(
        fields: dict[Any, Any],
        name: str,
    ) -> Any | None:
        value = fields.get(name)

        if value is not None:
            return value

        return fields.get(name.encode("utf-8"))

    @staticmethod
    def _read_pending_value(
        pending: dict[Any, Any],
        name: str,
    ) -> Any:
        value = pending.get(name)

        if value is not None:
            return value

        value = pending.get(name.encode("utf-8"))

        if value is None:
            raise KeyError(
                f"Missing pending metadata: {name}"
            )

        return value

    @staticmethod
    def _to_text(value: Any) -> str:
        if isinstance(value, bytes):
            return value.decode("utf-8")

        if isinstance(value, str):
            return value

        raise TypeError(
            "Redis message ID must be bytes or str"
        )
