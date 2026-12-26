
"""Convert persisted domain events into validated Event Bus envelopes.

DomainEventSource: يحدد الحد الأدنى من خصائص المصدر دون استيراد ORM أو تشغيل إعدادات قاعدة البيانات.

to_envelope: يحول الحدث إلى العقد المتفق عليه ويتحقق من الحقول.

safe_payload: يتحقق من صلاحية JSON وينشئ نسخة مستقلة من البيانات.

يرفض أي حدث ليس SYSTEM_DOMAIN أو يحتوي على order_id أو aggregate_sequence.

لا ينفذ أي اتصال خارجي؛ لذلك يبقى قابلاً للاختبار بشكل مستقل."""


from __future__ import annotations

import json
from datetime import datetime
from typing import Any, Protocol
from uuid import UUID


class DomainEventSource(Protocol):
    """Required attributes from a persisted system-domain event."""

    event_id: UUID
    event_type: str
    event_scope: str
    producer: str
    schema_version: int
    occurred_at: datetime
    correlation_id: str | UUID | None
    order_id: str | None
    aggregate_sequence: int | None
    payload: dict[str, Any]


class OrderEventSource(Protocol):
    """Required attributes from a persisted legacy order outbox event."""

    event_id: UUID
    order_id: str
    aggregate_sequence: int
    order_revision: int
    slot_revision: int | None
    event_type: str
    payload: dict[str, Any]
    created_at: datetime


class EventAdapter:
    """Build validated Event Bus envelopes from persisted event records."""

    @staticmethod
    def _validate_positive_integer(value: int, field_name: str) -> None:
        if (
            not isinstance(value, int)
            or isinstance(value, bool)
            or value < 1
        ):
            raise ValueError(f"{field_name} must be a positive integer")

    @staticmethod
    def _validate_text(
        value: str,
        field_name: str,
        *,
        max_length: int = 128,
    ) -> None:
        if (
            not isinstance(value, str)
            or not value.strip()
            or len(value) > max_length
        ):
            raise ValueError(f"Invalid {field_name}")

    @staticmethod
    def _validate_datetime(value: datetime, field_name: str) -> None:
        if not isinstance(value, datetime):
            raise ValueError(f"{field_name} must be a datetime")

        if value.tzinfo is None or value.utcoffset() is None:
            raise ValueError(f"{field_name} must be timezone-aware")

    @staticmethod
    def _safe_payload(payload: dict[str, Any]) -> dict[str, Any]:
        """Validate JSON compatibility and detach mutable source data."""

        if not isinstance(payload, dict):
            raise ValueError("payload must be a JSON object")

        try:
            return json.loads(
                json.dumps(
                    payload,
                    ensure_ascii=False,
                    allow_nan=False,
                )
            )
        except (TypeError, ValueError, OverflowError) as exc:
            raise ValueError(
                "payload must contain valid JSON values"
            ) from exc

    @staticmethod
    def _validate_routing(
        *,
        topology_version: int,
        routing_revision: int,
    ) -> None:
        EventAdapter._validate_positive_integer(
            topology_version,
            "topology_version",
        )
        EventAdapter._validate_positive_integer(
            routing_revision,
            "routing_revision",
        )

    @staticmethod
    def to_envelope(
        event: DomainEventSource,
        *,
        topology_version: int,
        routing_revision: int,
    ) -> dict[str, Any]:
        """Convert a SYSTEM_DOMAIN event into its canonical envelope."""

        if not isinstance(event.event_id, UUID):
            raise ValueError("event_id must be a UUID")

        EventAdapter._validate_text(event.event_type, "event_type")
        EventAdapter._validate_text(event.producer, "producer")

        if event.event_scope != "SYSTEM_DOMAIN":
            raise ValueError("Only SYSTEM_DOMAIN events are supported")

        EventAdapter._validate_positive_integer(
            event.schema_version,
            "schema_version",
        )
        EventAdapter._validate_routing(
            topology_version=topology_version,
            routing_revision=routing_revision,
        )
        EventAdapter._validate_datetime(
            event.occurred_at,
            "occurred_at",
        )

        if event.order_id is not None:
            raise ValueError(
                "SYSTEM_DOMAIN events must not have order_id"
            )

        if event.aggregate_sequence is not None:
            raise ValueError(
                "SYSTEM_DOMAIN events must not have aggregate_sequence"
            )

        correlation_id = event.correlation_id

        if isinstance(correlation_id, UUID):
            correlation_id = str(correlation_id)
        elif correlation_id is not None:
            EventAdapter._validate_text(
                correlation_id,
                "correlation_id",
            )

        return {
            "event_id": str(event.event_id),
            "event_type": event.event_type,
            "event_scope": "SYSTEM_DOMAIN",
            "producer": event.producer,
            "schema_version": event.schema_version,
            "occurred_at": event.occurred_at.isoformat(),
            "correlation_id": correlation_id,
            "topology_version": topology_version,
            "routing_revision": routing_revision,
            "aggregate_sequence": None,
            "payload": EventAdapter._safe_payload(event.payload),
        }

    @staticmethod
    def order_to_envelope(
        event: OrderEventSource,
        *,
        producer: str,
        schema_version: int,
        topology_version: int,
        routing_revision: int,
    ) -> dict[str, Any]:
        """Convert an ORDER_WORKFLOW event into its canonical envelope."""

        if not isinstance(event.event_id, UUID):
            raise ValueError("event_id must be a UUID")

        EventAdapter._validate_text(event.order_id, "order_id")
        EventAdapter._validate_text(event.event_type, "event_type")
        EventAdapter._validate_text(producer, "producer")

        EventAdapter._validate_positive_integer(
            event.aggregate_sequence,
            "aggregate_sequence",
        )
        EventAdapter._validate_positive_integer(
            event.order_revision,
            "order_revision",
        )
        EventAdapter._validate_positive_integer(
            schema_version,
            "schema_version",
        )
        EventAdapter._validate_routing(
            topology_version=topology_version,
            routing_revision=routing_revision,
        )

        if event.slot_revision is not None:
            EventAdapter._validate_positive_integer(
                event.slot_revision,
                "slot_revision",
            )

        EventAdapter._validate_datetime(
            event.created_at,
            "created_at",
        )

        return {
            "event_id": str(event.event_id),
            "event_type": event.event_type,
            "event_scope": "ORDER_WORKFLOW",
            "producer": producer,
            "schema_version": schema_version,
            "occurred_at": event.created_at.isoformat(),
            "order_id": event.order_id,
            "aggregate_sequence": event.aggregate_sequence,
            "order_revision": event.order_revision,
            "slot_revision": event.slot_revision,
            "topology_version": topology_version,
            "routing_revision": routing_revision,
            "payload": EventAdapter._safe_payload(event.payload),
        }
