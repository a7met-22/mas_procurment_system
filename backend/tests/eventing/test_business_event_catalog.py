import pytest

from src.eventing.contracts.business_event_catalog import (
    DEFAULT_EVENT_CATALOG,
    EventContractError,
    EventDefinition,
    EventScope,
    EventCategory,
    AggregateType,
    PayloadField,
    build_event_catalog,
)


def test_valid_agent_message_contract() -> None:
    payload = {
        "message_id": "message-001",
        "sender_agent_id": "procurement-agent",
        "content": "Review supplier quotation.",
        "recipient_agent_id": "accounting-agent",
    }

    validated = DEFAULT_EVENT_CATALOG.validate(
        event_type="AGENT_MESSAGE_RECORDED",
        event_scope=EventScope.ORDER_WORKFLOW,
        schema_version=1,
        payload=payload,
    )

    assert validated == payload
    assert validated is not payload


def test_valid_system_policy_event() -> None:
    payload = {
        "policy_key": "procurement.approval_limit",
        "policy_version": 2,
        "updated_by": "system-admin",
    }

    validated = DEFAULT_EVENT_CATALOG.validate(
        event_type="SYSTEM_POLICY_UPDATED",
        event_scope=EventScope.SYSTEM_DOMAIN,
        schema_version=1,
        payload=payload,
    )

    assert validated == payload


def test_unknown_event_fails_closed() -> None:
    with pytest.raises(EventContractError, match="Unregistered event"):
        DEFAULT_EVENT_CATALOG.validate(
            event_type="UNKNOWN_EVENT",
            event_scope=EventScope.SYSTEM_DOMAIN,
            schema_version=1,
            payload={},
        )


def test_wrong_scope_is_rejected() -> None:
    with pytest.raises(EventContractError, match="requires scope"):
        DEFAULT_EVENT_CATALOG.validate(
            event_type="AGENT_MESSAGE_RECORDED",
            event_scope=EventScope.SYSTEM_DOMAIN,
            schema_version=1,
            payload={
                "message_id": "message-001",
                "sender_agent_id": "agent-a",
                "content": "Hello",
            },
        )


def test_missing_required_field_is_rejected() -> None:
    with pytest.raises(
        EventContractError,
        match="Missing required payload fields",
    ):
        DEFAULT_EVENT_CATALOG.validate(
            event_type="AGENT_TASK_ASSIGNED",
            event_scope=EventScope.ORDER_WORKFLOW,
            schema_version=1,
            payload={
                "task_id": "task-001",
                "agent_id": "procurement-agent",
            },
        )


def test_unexpected_field_is_rejected() -> None:
    with pytest.raises(
        EventContractError,
        match="Unexpected payload fields",
    ):
        DEFAULT_EVENT_CATALOG.validate(
            event_type="AGENT_TASK_STARTED",
            event_scope=EventScope.ORDER_WORKFLOW,
            schema_version=1,
            payload={
                "task_id": "task-001",
                "agent_id": "procurement-agent",
                "unexpected_field": "not-registered",
            },
        )


def test_invalid_decision_value_is_rejected() -> None:
    with pytest.raises(
        EventContractError,
        match="unsupported value",
    ):
        DEFAULT_EVENT_CATALOG.validate(
            event_type="HUMAN_REVIEW_DECIDED",
            event_scope=EventScope.ORDER_WORKFLOW,
            schema_version=1,
            payload={
                "review_id": "review-001",
                "reviewer_id": "user-001",
                "decision": "MAYBE",
            },
        )


def test_boolean_is_not_accepted_as_integer_revision() -> None:
    with pytest.raises(EventContractError):
        DEFAULT_EVENT_CATALOG.validate(
            event_type="BLACKBOARD_ENTRY_UPDATED",
            event_scope=EventScope.ORDER_WORKFLOW,
            schema_version=1,
            payload={
                "entry_key": "procurement.status",
                "revision": True,
                "updated_by": "procurement-agent",
                "value": {"status": "REVIEWING"},
            },
        )


def test_catalog_supports_multiple_schema_versions() -> None:
    version_two = EventDefinition(
        event_type="SYSTEM_POLICY_UPDATED",
        scope=EventScope.SYSTEM_DOMAIN,
        category=EventCategory.SYSTEM,
        aggregate_type=AggregateType.SYSTEM,
        schema_version=2,
        description="Version two of the system policy update contract.",
        fields={
            "policy_key": PayloadField((str,)),
            "policy_version": PayloadField((int,), minimum=1),
            "updated_by": PayloadField((str,)),
            "change_reference": PayloadField(
                (str,),
                required=False,
                nullable=True,
            ),
        },
    )

    catalog = build_event_catalog((version_two,))

    assert catalog.resolve("SYSTEM_POLICY_UPDATED", 1).schema_version == 1
    assert catalog.resolve("SYSTEM_POLICY_UPDATED", 2).schema_version == 2


def test_frozen_catalog_rejects_runtime_registration() -> None:
    catalog = build_event_catalog()

    new_definition = EventDefinition(
        event_type="CUSTOM_TEST_EVENT",
        scope=EventScope.SYSTEM_DOMAIN,
        category=EventCategory.SYSTEM,
        aggregate_type=AggregateType.SYSTEM,
        schema_version=1,
        description="Test event.",
        fields={"source": PayloadField((str,))},
    )

    with pytest.raises(RuntimeError, match="frozen"):
        catalog.register(new_definition)