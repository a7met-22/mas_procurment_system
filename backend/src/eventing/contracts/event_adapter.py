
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
    """Required attributes from a persisted domain event."""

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


class EventAdapter:
    """Build validated Event Bus envelopes from domain outbox records."""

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

        if not isinstance(event.event_type, str) or not event.event_type.strip():
            raise ValueError("event_type must be a non-empty string")

        if len(event.event_type) > 128:
            raise ValueError("event_type exceeds 128 characters")

        if event.event_scope != "SYSTEM_DOMAIN":
            raise ValueError("Only SYSTEM_DOMAIN events are supported")

        if not isinstance(event.producer, str) or not event.producer.strip():
            raise ValueError("producer must be a non-empty string")

        if len(event.producer) > 128:
            raise ValueError("producer exceeds 128 characters")

        if (
            not isinstance(event.schema_version, int)
            or isinstance(event.schema_version, bool)
            or event.schema_version < 1
        ):
            raise ValueError("schema_version must be a positive integer")

        if (
            not isinstance(topology_version, int)
            or isinstance(topology_version, bool)
            or topology_version < 1
        ):
            raise ValueError("topology_version must be a positive integer")

        if (
            not isinstance(routing_revision, int)
            or isinstance(routing_revision, bool)
            or routing_revision < 1
        ):
            raise ValueError("routing_revision must be a positive integer")

        if not isinstance(event.occurred_at, datetime):
            raise ValueError("occurred_at must be a datetime")

        if (
            event.occurred_at.tzinfo is None
            or event.occurred_at.utcoffset() is None
        ):
            raise ValueError("occurred_at must be timezone-aware")

        if event.order_id is not None:
            raise ValueError("SYSTEM_DOMAIN events must not have order_id")

        if event.aggregate_sequence is not None:
            raise ValueError(
                "SYSTEM_DOMAIN events must not have aggregate_sequence"
            )

        if not isinstance(event.payload, dict):
            raise ValueError("payload must be a JSON object")

        correlation_id = event.correlation_id

        if isinstance(correlation_id, UUID):
            correlation_id = str(correlation_id)
        elif correlation_id is not None and not isinstance(
            correlation_id, str
        ):
            raise ValueError("correlation_id must be a string, UUID, or None")

        if isinstance(correlation_id, str) and len(correlation_id) > 128:
            raise ValueError("correlation_id exceeds 128 characters")

        try:
            # Validate and detach the payload from the ORM object's mutable state.
            safe_payload = json.loads(
                json.dumps(
                    event.payload,
                    ensure_ascii=False,
                    allow_nan=False,
                )
            )
        except (TypeError, ValueError, OverflowError) as exc:
            raise ValueError("payload must contain valid JSON values") from exc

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
            "payload": safe_payload,
        }
