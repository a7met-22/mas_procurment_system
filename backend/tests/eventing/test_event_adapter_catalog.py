from datetime import datetime, timezone
from types import SimpleNamespace
from uuid import uuid4

import pytest

from src.eventing.contracts.business_event_catalog import (
    EventContractError,
)
from src.eventing.contracts.event_adapter import EventAdapter


def test_system_event_is_validated_before_envelope_creation() -> None:
    event = SimpleNamespace(
        event_id=uuid4(),
        event_type="SYSTEM_POLICY_UPDATED",
        event_scope="SYSTEM_DOMAIN",
        producer="system-admin",
        schema_version=1,
        occurred_at=datetime.now(timezone.utc),
        correlation_id=None,
        order_id=None,
        aggregate_sequence=None,
        payload={
            "policy_key": "procurement.approval_limit",
            "policy_version": 2,
            "updated_by": "admin-001",
        },
    )

    envelope = EventAdapter.to_envelope(
        event,
        topology_version=1,
        routing_revision=1,
    )

    assert envelope["event_type"] == "SYSTEM_POLICY_UPDATED"
    assert envelope["event_scope"] == "SYSTEM_DOMAIN"
    assert envelope["schema_version"] == 1
    assert envelope["payload"]["policy_version"] == 2


def test_unknown_system_event_is_rejected() -> None:
    event = SimpleNamespace(
        event_id=uuid4(),
        event_type="UNREGISTERED_SYSTEM_EVENT",
        event_scope="SYSTEM_DOMAIN",
        producer="system",
        schema_version=1,
        occurred_at=datetime.now(timezone.utc),
        correlation_id=None,
        order_id=None,
        aggregate_sequence=None,
        payload={},
    )

    with pytest.raises(EventContractError, match="Unregistered event"):
        EventAdapter.to_envelope(
            event,
            topology_version=1,
            routing_revision=1,
        )


def test_system_event_with_invalid_payload_is_rejected() -> None:
    event = SimpleNamespace(
        event_id=uuid4(),
        event_type="SYSTEM_POLICY_UPDATED",
        event_scope="SYSTEM_DOMAIN",
        producer="system",
        schema_version=1,
        occurred_at=datetime.now(timezone.utc),
        correlation_id=None,
        order_id=None,
        aggregate_sequence=None,
        payload={
            "policy_key": "procurement.approval_limit",
            "policy_version": True,
            "updated_by": "admin-001",
        },
    )

    with pytest.raises(EventContractError):
        EventAdapter.to_envelope(
            event,
            topology_version=1,
            routing_revision=1,
        )


def test_order_event_is_validated_before_envelope_creation() -> None:
    event = SimpleNamespace(
        event_id=uuid4(),
        order_id="ORDER-001",
        aggregate_sequence=7,
        order_revision=4,
        slot_revision=2,
        event_type="ORDER_STATUS_CHANGED",
        payload={
            "previous_status": "PENDING",
            "new_status": "UNDER_REVIEW",
            "changed_by": "procurement-agent",
            "reason": "Initial review started.",
        },
        created_at=datetime.now(timezone.utc),
    )

    envelope = EventAdapter.order_to_envelope(
        event,
        producer="procurement-agent",
        schema_version=1,
        topology_version=1,
        routing_revision=1,
    )

    assert envelope["event_type"] == "ORDER_STATUS_CHANGED"
    assert envelope["event_scope"] == "ORDER_WORKFLOW"
    assert envelope["order_id"] == "ORDER-001"
    assert envelope["aggregate_sequence"] == 7
    assert envelope["payload"]["new_status"] == "UNDER_REVIEW"


def test_unknown_order_event_is_rejected() -> None:
    event = SimpleNamespace(
        event_id=uuid4(),
        order_id="ORDER-001",
        aggregate_sequence=1,
        order_revision=1,
        slot_revision=None,
        event_type="UNREGISTERED_ORDER_EVENT",
        payload={},
        created_at=datetime.now(timezone.utc),
    )

    with pytest.raises(EventContractError, match="Unregistered event"):
        EventAdapter.order_to_envelope(
            event,
            producer="procurement-agent",
            schema_version=1,
            topology_version=1,
            routing_revision=1,
        )


def test_order_event_with_unexpected_payload_field_is_rejected() -> None:
    event = SimpleNamespace(
        event_id=uuid4(),
        order_id="ORDER-001",
        aggregate_sequence=1,
        order_revision=1,
        slot_revision=None,
        event_type="ORDER_STATUS_CHANGED",
        payload={
            "previous_status": "PENDING",
            "new_status": "UNDER_REVIEW",
            "changed_by": "procurement-agent",
            "unexpected": "not-registered",
        },
        created_at=datetime.now(timezone.utc),
    )

    with pytest.raises(
        EventContractError,
        match="Unexpected payload fields",
    ):
        EventAdapter.order_to_envelope(
            event,
            producer="procurement-agent",
            schema_version=1,
            topology_version=1,
            routing_revision=1,
        )


def test_invalid_event_scope_is_rejected() -> None:
    event = SimpleNamespace(
        event_id=uuid4(),
        event_type="ORDER_STATUS_CHANGED",
        event_scope="SYSTEM_DOMAIN",
        producer="system",
        schema_version=1,
        occurred_at=datetime.now(timezone.utc),
        correlation_id=None,
        order_id=None,
        aggregate_sequence=None,
        payload={
            "previous_status": "PENDING",
            "new_status": "UNDER_REVIEW",
            "changed_by": "agent",
        },
    )

    with pytest.raises(ValueError):
        EventAdapter.to_envelope(
            event,
            topology_version=1,
            routing_revision=1,
        )