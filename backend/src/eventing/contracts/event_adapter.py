"""Convert persisted business events into validated Event Bus envelopes."""

from __future__ import annotations

import json
from datetime import datetime
from typing import Any, Protocol
from uuid import UUID

from src.eventing.contracts.business_event_catalog import (
    DEFAULT_EVENT_CATALOG,
    EventCatalog,
)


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
    """Required attributes from a persisted order outbox event."""

    event_id: UUID
    order_id: str
    aggregate_sequence: int
    order_revision: int
    slot_revision: int | None
    event_type: str
    schema_version: int
    payload: dict[str, Any]
    created_at: datetime


class EventAdapter:
    """Build canonical, catalog-validated Event Bus envelopes."""

    @staticmethod
    def _validate_positive_integer(
        value: int,
        field_name: str,
    ) -> None:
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
    def _validate_datetime(
        value: datetime,
        field_name: str,
    ) -> None:
        if not isinstance(value, datetime):
            raise ValueError(f"{field_name} must be a datetime")

        if value.tzinfo is None or value.utcoffset() is None:
            raise ValueError(
                f"{field_name} must be timezone-aware"
            )

    @staticmethod
    def _safe_payload(
        payload: dict[str, Any],
    ) -> dict[str, Any]:
        """Validate JSON compatibility and detach mutable source data."""

        if not isinstance(payload, dict):
            raise ValueError("payload must be a JSON object")

        try:
            return json.loads(
                json.dumps(
                    payload,
                    ensure_ascii=False,
                    allow_nan=False,
                    separators=(",", ":"),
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
        catalog: EventCatalog = DEFAULT_EVENT_CATALOG,
    ) -> dict[str, Any]:
        """Convert and validate a SYSTEM_DOMAIN event."""

        if not isinstance(event.event_id, UUID):
            raise ValueError("event_id must be a UUID")

        EventAdapter._validate_text(event.event_type, "event_type")
        EventAdapter._validate_text(event.producer, "producer")

        if event.event_scope != "SYSTEM_DOMAIN":
            raise ValueError(
                "Only SYSTEM_DOMAIN events are supported"
            )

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

        # Strict contract validation happens before envelope creation.
        validated_payload = catalog.validate(
            event_type=event.event_type,
            event_scope=event.event_scope,
            schema_version=event.schema_version,
            payload=event.payload,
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
            "payload": validated_payload,
        }

    @staticmethod
    def order_to_envelope(
        event: OrderEventSource,
        *,
        producer: str,
        schema_version: int,
        topology_version: int,
        routing_revision: int,
        catalog: EventCatalog = DEFAULT_EVENT_CATALOG,
    ) -> dict[str, Any]:
        """Convert and validate an ORDER_WORKFLOW event."""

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

        # Strict contract validation happens before envelope creation.
        validated_payload = catalog.validate(
            event_type=event.event_type,
            event_scope="ORDER_WORKFLOW",
            schema_version=schema_version,
            payload=event.payload,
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
            "payload": validated_payload,
        }