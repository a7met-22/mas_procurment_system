"""Versioned business-event catalog and strict payload validation."""

from __future__ import annotations

import json
import math
import re
from dataclasses import dataclass
from enum import Enum
from threading import RLock
from types import MappingProxyType
from typing import Any, Mapping


class EventContractError(ValueError):
    """Raised when an event violates its registered contract."""


class EventScope(str, Enum):
    ORDER_WORKFLOW = "ORDER_WORKFLOW"
    SYSTEM_DOMAIN = "SYSTEM_DOMAIN"


class AggregateType(str, Enum):
    ORDER = "ORDER"
    SYSTEM = "SYSTEM"


class EventCategory(str, Enum):
    AGENT_COORDINATION = "AGENT_COORDINATION"
    BLACKBOARD = "BLACKBOARD"
    HUMAN_INTERVENTION = "HUMAN_INTERVENTION"
    PROCUREMENT = "PROCUREMENT"
    MANDOUB = "MANDOUB"
    FINANCE = "FINANCE"
    SYSTEM = "SYSTEM"


@dataclass(frozen=True, slots=True)
class PayloadField:
    """Validation contract for one top-level payload field."""

    accepted_types: tuple[type, ...]
    required: bool = True
    nullable: bool = False
    allowed_values: frozenset[str] | None = None
    min_length: int | None = None
    minimum: int | None = None

    def __post_init__(self) -> None:
        if not self.accepted_types:
            raise ValueError("accepted_types cannot be empty")

        if any(not isinstance(item, type) for item in self.accepted_types):
            raise TypeError("accepted_types must contain Python types")

        if self.min_length is not None and self.min_length < 0:
            raise ValueError("min_length cannot be negative")

        if self.minimum is not None and self.minimum < 0:
            raise ValueError("minimum cannot be negative")


@dataclass(frozen=True, slots=True)
class EventDefinition:
    """Immutable definition of one event schema version."""

    event_type: str
    scope: EventScope
    category: EventCategory
    aggregate_type: AggregateType
    schema_version: int
    description: str
    fields: Mapping[str, PayloadField]
    allow_additional_fields: bool = False

    def __post_init__(self) -> None:
        if not isinstance(self.event_type, str) or not re.fullmatch(
            r"[A-Z][A-Z0-9_]{1,127}",
            self.event_type,
        ):
            raise ValueError(f"Invalid event_type: {self.event_type!r}")

        if (
            not isinstance(self.schema_version, int)
            or isinstance(self.schema_version, bool)
            or self.schema_version < 1
        ):
            raise ValueError("schema_version must be a positive integer")

        if not isinstance(self.description, str) or not self.description.strip():
            raise ValueError("description cannot be empty")

        if not isinstance(self.allow_additional_fields, bool):
            raise TypeError("allow_additional_fields must be boolean")

        normalized_scope = EventScope(self.scope)
        normalized_category = EventCategory(self.category)
        normalized_aggregate = AggregateType(self.aggregate_type)

        if (
            normalized_scope == EventScope.ORDER_WORKFLOW
            and normalized_aggregate != AggregateType.ORDER
        ):
            raise ValueError(
                "ORDER_WORKFLOW events must use the ORDER aggregate"
            )

        if (
            normalized_scope == EventScope.SYSTEM_DOMAIN
            and normalized_aggregate != AggregateType.SYSTEM
        ):
            raise ValueError(
                "SYSTEM_DOMAIN events must use the SYSTEM aggregate"
            )

        normalized_fields = dict(self.fields)

        for field_name, contract in normalized_fields.items():
            if not isinstance(field_name, str) or not re.fullmatch(
                r"[a-z][a-z0-9_]*",
                field_name,
            ):
                raise ValueError(
                    f"Invalid payload field name: {field_name!r}"
                )

            if not isinstance(contract, PayloadField):
                raise TypeError(
                    f"Invalid payload contract for field: {field_name}"
                )

        object.__setattr__(self, "scope", normalized_scope)
        object.__setattr__(self, "category", normalized_category)
        object.__setattr__(self, "aggregate_type", normalized_aggregate)
        object.__setattr__(
            self,
            "fields",
            MappingProxyType(normalized_fields),
        )


class EventCatalog:
    """Thread-safe registry for versioned event contracts."""

    def __init__(
        self,
        definitions: tuple[EventDefinition, ...] = (),
    ) -> None:
        self._lock = RLock()
        self._definitions: dict[tuple[str, int], EventDefinition] = {}
        self._frozen = False

        for definition in definitions:
            self.register(definition)

    def register(self, definition: EventDefinition) -> None:
        """Register a new schema version before the catalog is frozen."""

        if not isinstance(definition, EventDefinition):
            raise TypeError("definition must be an EventDefinition")

        key = (definition.event_type, definition.schema_version)

        with self._lock:
            if self._frozen:
                raise RuntimeError("Event catalog is frozen")

            if key in self._definitions:
                raise ValueError(
                    "Duplicate event definition: "
                    f"{definition.event_type} v{definition.schema_version}"
                )

            self._definitions[key] = definition

    def freeze(self) -> EventCatalog:
        """Prevent runtime registration after application initialization."""

        with self._lock:
            self._frozen = True

        return self

    @property
    def is_frozen(self) -> bool:
        with self._lock:
            return self._frozen

    @property
    def definitions(self) -> tuple[EventDefinition, ...]:
        with self._lock:
            return tuple(
                self._definitions[key]
                for key in sorted(self._definitions)
            )

    def resolve(
        self,
        event_type: str,
        schema_version: int,
    ) -> EventDefinition:
        if not isinstance(event_type, str) or not event_type:
            raise EventContractError("Invalid event_type")

        if (
            not isinstance(schema_version, int)
            or isinstance(schema_version, bool)
            or schema_version < 1
        ):
            raise EventContractError("Invalid schema_version")

        key = (event_type, schema_version)

        with self._lock:
            definition = self._definitions.get(key)

        if definition is None:
            raise EventContractError(
                f"Unregistered event contract: "
                f"{event_type} v{schema_version}"
            )

        return definition

    @staticmethod
    def _assert_json_value(value: Any, path: str = "payload") -> None:
        """Reject values that JSON serialization would silently coerce."""

        if value is None or isinstance(value, (str, bool, int)):
            return

        if isinstance(value, float):
            if not math.isfinite(value):
                raise EventContractError(
                    f"{path} contains a non-finite number"
                )
            return

        if isinstance(value, list):
            for index, item in enumerate(value):
                EventCatalog._assert_json_value(
                    item,
                    f"{path}[{index}]",
                )
            return

        if isinstance(value, dict):
            for key, item in value.items():
                if not isinstance(key, str):
                    raise EventContractError(
                        f"{path} contains a non-string object key"
                    )

                EventCatalog._assert_json_value(
                    item,
                    f"{path}.{key}",
                )
            return

        raise EventContractError(
            f"{path} contains a non-JSON value: {type(value).__name__}"
        )

    @staticmethod
    def _copy_json_payload(payload: Mapping[str, Any]) -> dict[str, Any]:
        """Validate JSON compatibility and detach mutable input data."""

        if not isinstance(payload, Mapping):
            raise EventContractError("payload must be a JSON object")

        source = dict(payload)

        EventCatalog._assert_json_value(source)

        try:
            copied = json.loads(
                json.dumps(
                    source,
                    ensure_ascii=False,
                    allow_nan=False,
                    separators=(",", ":"),
                )
            )
        except (TypeError, ValueError, OverflowError) as exc:
            raise EventContractError(
                "payload contains invalid JSON values"
            ) from exc

        if not isinstance(copied, dict):
            raise EventContractError("payload must be a JSON object")

        return copied

    @staticmethod
    def _validate_field(
        field_name: str,
        value: Any,
        contract: PayloadField,
    ) -> None:
        if value is None:
            if contract.nullable:
                return

            raise EventContractError(
                f"Payload field '{field_name}' cannot be null"
            )

        # bool is a subclass of int in Python.
        if isinstance(value, bool) and bool not in contract.accepted_types:
            raise EventContractError(
                f"Payload field '{field_name}' has an invalid type"
            )

        if not isinstance(value, contract.accepted_types):
            expected = ", ".join(
                item.__name__ for item in contract.accepted_types
            )
            raise EventContractError(
                f"Payload field '{field_name}' must be of type: {expected}"
            )

        if (
            contract.min_length is not None
            and isinstance(value, (str, list))
            and len(value) < contract.min_length
        ):
            raise EventContractError(
                f"Payload field '{field_name}' is too short"
            )

        if contract.minimum is not None:
            if not isinstance(value, int) or isinstance(value, bool):
                raise EventContractError(
                    f"Payload field '{field_name}' must be an integer"
                )

            if value < contract.minimum:
                raise EventContractError(
                    f"Payload field '{field_name}' is below its minimum"
                )

        if contract.allowed_values is not None:
            if (
                not isinstance(value, str)
                or value not in contract.allowed_values
            ):
                raise EventContractError(
                   f"Payload field '{field_name}' has an unsupported value"
                )

    def validate(
        self,
        *,
        event_type: str,
        event_scope: str | EventScope,
        schema_version: int,
        payload: Mapping[str, Any],
    ) -> dict[str, Any]:
        """Validate an event and return an independent JSON payload."""

        definition = self.resolve(event_type, schema_version)

        try:
            normalized_scope = EventScope(event_scope)
        except (ValueError, TypeError) as exc:
            raise EventContractError(
                f"Unsupported event scope: {event_scope!r}"
            ) from exc

        if normalized_scope != definition.scope:
            raise EventContractError(
                f"{event_type} v{schema_version} requires scope "
                f"{definition.scope.value}, not {normalized_scope.value}"
            )

        copied_payload = self._copy_json_payload(payload)

        supplied_fields = set(copied_payload)
        declared_fields = definition.fields
        declared_names = set(declared_fields)

        missing_fields = {
            name
            for name, contract in declared_fields.items()
            if contract.required and name not in supplied_fields
        }

        if missing_fields:
            raise EventContractError(
                "Missing required payload fields: "
                + ", ".join(sorted(missing_fields))
            )

        if not definition.allow_additional_fields:
            unexpected_fields = supplied_fields - declared_names

            if unexpected_fields:
                raise EventContractError(
                    "Unexpected payload fields: "
                    + ", ".join(sorted(unexpected_fields))
                )

        for field_name, contract in declared_fields.items():
            if field_name in copied_payload:
                self._validate_field(
                    field_name,
                    copied_payload[field_name],
                    contract,
                )

        return copied_payload


# ---------------------------------------------------------------------------
# Payload contract helpers
# ---------------------------------------------------------------------------

def _text(
    *,
    required: bool = True,
    nullable: bool = False,
    allowed_values: tuple[str, ...] | None = None,
) -> PayloadField:
    return PayloadField(
        accepted_types=(str,),
        required=required,
        nullable=nullable,
        allowed_values=(
            frozenset(allowed_values)
            if allowed_values is not None
            else None
        ),
        min_length=1,
    )


def _integer(
    *,
    minimum: int = 0,
    required: bool = True,
    nullable: bool = False,
) -> PayloadField:
    return PayloadField(
        accepted_types=(int,),
        required=required,
        nullable=nullable,
        minimum=minimum,
    )


def _boolean(
    *,
    required: bool = True,
    nullable: bool = False,
) -> PayloadField:
    return PayloadField(
        accepted_types=(bool,),
        required=required,
        nullable=nullable,
    )


def _object(
    *,
    required: bool = True,
    nullable: bool = False,
) -> PayloadField:
    return PayloadField(
        accepted_types=(dict,),
        required=required,
        nullable=nullable,
    )


def _list(
    *,
    required: bool = True,
    nullable: bool = False,
    min_length: int | None = None,
) -> PayloadField:
    return PayloadField(
        accepted_types=(list,),
        required=required,
        nullable=nullable,
        min_length=min_length,
    )


def _json_value(
    *,
    required: bool = True,
    nullable: bool = True,
) -> PayloadField:
    return PayloadField(
        accepted_types=(dict, list, str, int, float, bool),
        required=required,
        nullable=nullable,
    )


def _optional_text() -> PayloadField:
    return _text(required=False, nullable=True)


def _optional_integer() -> PayloadField:
    return _integer(required=False, nullable=True)


def _optional_object() -> PayloadField:
    return _object(required=False, nullable=True)


def _optional_list() -> PayloadField:
    return _list(required=False, nullable=True)


# ---------------------------------------------------------------------------
# Event definition helpers
# ---------------------------------------------------------------------------

def _order_event(
    event_type: str,
    category: EventCategory,
    description: str,
    fields: Mapping[str, PayloadField],
) -> EventDefinition:
    return EventDefinition(
        event_type=event_type,
        scope=EventScope.ORDER_WORKFLOW,
        category=category,
        aggregate_type=AggregateType.ORDER,
        schema_version=1,
        description=description,
        fields=fields,
    )


def _system_event(
    event_type: str,
    category: EventCategory,
    description: str,
    fields: Mapping[str, PayloadField],
) -> EventDefinition:
    return EventDefinition(
        event_type=event_type,
        scope=EventScope.SYSTEM_DOMAIN,
        category=category,
        aggregate_type=AggregateType.SYSTEM,
        schema_version=1,
        description=description,
        fields=fields,
    )


# ---------------------------------------------------------------------------
# Initial business-event catalog
# ---------------------------------------------------------------------------

DEFAULT_EVENT_DEFINITIONS: tuple[EventDefinition, ...] = (

    # Agent coordination
    _order_event(
        "AGENT_MESSAGE_RECORDED",
        EventCategory.AGENT_COORDINATION,
        "An agent message was recorded in an order workflow.",
        {
            "message_id": _text(),
            "sender_agent_id": _text(),
            "content": _text(),
            "recipient_agent_id": _optional_text(),
            "conversation_id": _optional_text(),
            "message_type": _optional_text(),
            "metadata": _optional_object(),
        },
    ),
    _order_event(
        "AGENT_TASK_ASSIGNED",
        EventCategory.AGENT_COORDINATION,
        "A task was assigned to an agent.",
        {
            "task_id": _text(),
            "agent_id": _text(),
            "assigned_by": _text(),
            "task_type": _text(),
            "blackboard_revision": _optional_integer(),
        },
    ),
    _order_event(
        "AGENT_TASK_STARTED",
        EventCategory.AGENT_COORDINATION,
        "An agent started an assigned task.",
        {
            "task_id": _text(),
            "agent_id": _text(),
        },
    ),
    _order_event(
        "AGENT_TASK_COMPLETED",
        EventCategory.AGENT_COORDINATION,
        "An agent completed an assigned task.",
        {
            "task_id": _text(),
            "agent_id": _text(),
            "outcome": _text(),
            "result_ref": _optional_text(),
        },
    ),
    _order_event(
        "AGENT_TASK_FAILED",
        EventCategory.AGENT_COORDINATION,
        "An agent task failed.",
        {
            "task_id": _text(),
            "agent_id": _text(),
            "error_code": _text(),
            "retryable": _boolean(),
            "error_message": _optional_text(),
        },
    ),
    _order_event(
        "AGENT_DECISION_PROPOSED",
        EventCategory.AGENT_COORDINATION,
        "An agent proposed a decision for an order.",
        {
            "decision_id": _text(),
            "agent_id": _text(),
            "decision_type": _text(),
            "rationale": _optional_text(),
            "blackboard_revision": _optional_integer(),
            "evidence_refs": _optional_list(),
        },
    ),
    _order_event(
        "AGENT_DECISION_RECORDED",
        EventCategory.AGENT_COORDINATION,
        "An agent decision was accepted, rejected, or deferred.",
        {
            "decision_id": _text(),
            "decided_by": _text(),
            "decision_status": _text(
                allowed_values=("ACCEPTED", "REJECTED", "DEFERRED")
            ),
            "reason": _optional_text(),
        },
    ),

    # Blackboard
    _order_event(
        "BLACKBOARD_ENTRY_CREATED",
        EventCategory.BLACKBOARD,
        "A new entry was created on an order blackboard.",
        {
            "entry_key": _text(),
            "revision": _integer(minimum=1),
            "updated_by": _text(),
            "value": _json_value(),
        },
    ),
    _order_event(
        "BLACKBOARD_ENTRY_UPDATED",
        EventCategory.BLACKBOARD,
        "An existing order blackboard entry was updated.",
        {
            "entry_key": _text(),
            "revision": _integer(minimum=1),
            "updated_by": _text(),
            "value": _json_value(),
            "previous_revision": _optional_integer(),
        },
    ),
    _order_event(
        "BLACKBOARD_ENTRY_DELETED",
        EventCategory.BLACKBOARD,
        "An order blackboard entry was deleted.",
        {
            "entry_key": _text(),
            "revision": _integer(minimum=1),
            "deleted_by": _text(),
            "reason": _optional_text(),
        },
    ),
    _order_event(
        "BLACKBOARD_SNAPSHOT_COMMITTED",
        EventCategory.BLACKBOARD,
        "A consistent blackboard snapshot was committed.",
        {
            "revision": _integer(minimum=1),
            "committed_by": _text(),
            "changed_entry_keys": _list(min_length=1),
        },
    ),

    _order_event(
        "ORDER_UPDATED",
        EventCategory.BLACKBOARD,
        "An order and its orchestrator metadata were updated transactionally.",
        {
            "order_id": _text(),
            "order_revision": _integer(minimum=1),
            "aggregate_sequence": _integer(minimum=1),
            "order_updates": _object(),
            "orchestrator_meta_updates": _object(),
        },
    ),
    _order_event(
        "AGENT_SLOT_COMMITTED",
        EventCategory.BLACKBOARD,
        "An agent slot was committed transactionally to an order blackboard.",
        {
            "order_id": _text(),
            "board_type": _text(),
            "agent_name": _text(),
            "slot_name": _text(),
            "slot_revision": _integer(minimum=1),
            "order_revision": _integer(minimum=1),
            "aggregate_sequence": _integer(minimum=1),
            "slot_payload": _object(),
        },
    ),

    # Human intervention
    _order_event(
        "HUMAN_REVIEW_REQUESTED",
        EventCategory.HUMAN_INTERVENTION,
        "An order requires human review or intervention.",
        {
            "review_id": _text(),
            "requested_by": _text(),
            "subject_type": _text(),
            "subject_id": _text(),
            "reason": _text(),
            "priority": _optional_text(),
        },
    ),
    _order_event(
        "HUMAN_REVIEW_DECIDED",
        EventCategory.HUMAN_INTERVENTION,
        "A human reviewer recorded a decision.",
        {
            "review_id": _text(),
            "reviewer_id": _text(),
            "decision": _text(
                allowed_values=(
                    "APPROVED",
                    "REJECTED",
                    "CHANGES_REQUESTED",
                )
            ),
            "reason": _optional_text(),
        },
    ),
    _order_event(
        "HUMAN_INPUT_SUBMITTED",
        EventCategory.HUMAN_INTERVENTION,
        "A human supplied requested information.",
        {
            "review_id": _text(),
            "input_id": _text(),
            "submitted_by": _text(),
            "input_data": _object(),
        },
    ),

    # Procurement and order lifecycle
    _order_event(
        "ORDER_CREATED",
        EventCategory.PROCUREMENT,
        "A procurement order was created.",
        {
            "created_by": _text(),
            "creation_source": _text(),
            "description": _optional_text(),
            "external_reference": _optional_text(),
        },
    ),
    _order_event(
        "ORDER_STATUS_CHANGED",
        EventCategory.PROCUREMENT,
        "The business status of an order changed.",
        {
            "previous_status": _text(),
            "new_status": _text(),
            "changed_by": _text(),
            "reason": _optional_text(),
        },
    ),
    _order_event(
        "ORDER_ITEM_ADDED",
        EventCategory.PROCUREMENT,
        "An item was added to a procurement order.",
        {
            "item_id": _text(),
            "item_description": _text(),
            "quantity": _integer(minimum=1),
            "unit": _optional_text(),
            "estimated_unit_amount_minor": _optional_integer(),
            "currency": _optional_text(),
        },
    ),
    _order_event(
        "ORDER_ITEM_UPDATED",
        EventCategory.PROCUREMENT,
        "A procurement order item was updated.",
        {
            "item_id": _text(),
            "updated_by": _text(),
            "changed_fields": _object(),
        },
    ),
    _order_event(
        "ORDER_ITEM_REMOVED",
        EventCategory.PROCUREMENT,
        "An item was removed from a procurement order.",
        {
            "item_id": _text(),
            "removed_by": _text(),
            "reason": _optional_text(),
        },
    ),
    _order_event(
        "PROCUREMENT_REQUEST_SUBMITTED",
        EventCategory.PROCUREMENT,
        "A procurement request was submitted for processing.",
        {
            "submitted_by": _text(),
            "line_item_count": _integer(minimum=1),
            "purpose": _optional_text(),
        },
    ),
    _order_event(
        "SUPPLIER_SHORTLISTED",
        EventCategory.PROCUREMENT,
        "A supplier was added to the order shortlist.",
        {
            "supplier_id": _text(),
            "shortlisted_by": _text(),
            "evaluation_ref": _optional_text(),
        },
    ),
    _order_event(
        "SUPPLIER_QUOTATION_REQUESTED",
        EventCategory.PROCUREMENT,
        "A quotation was requested from a supplier.",
        {
            "request_id": _text(),
            "supplier_id": _text(),
            "requested_by": _text(),
        },
    ),
    _order_event(
        "SUPPLIER_QUOTATION_RECEIVED",
        EventCategory.PROCUREMENT,
        "A supplier quotation was received.",
        {
            "quotation_id": _text(),
            "supplier_id": _text(),
            "received_by": _text(),
            "total_amount_minor": _integer(minimum=0),
            "currency": _text(),
            "quotation_ref": _optional_text(),
        },
    ),
    _order_event(
        "SUPPLIER_SELECTED",
        EventCategory.PROCUREMENT,
        "A supplier was selected for an order.",
        {
            "supplier_id": _text(),
            "quotation_id": _text(),
            "selected_by": _text(),
            "reason": _optional_text(),
        },
    ),
    _order_event(
        "PURCHASE_ORDER_ISSUED",
        EventCategory.PROCUREMENT,
        "A purchase order was issued to a supplier.",
        {
            "purchase_order_id": _text(),
            "supplier_id": _text(),
            "issued_by": _text(),
            "total_amount_minor": _integer(minimum=0),
            "currency": _text(),
        },
    ),
    _order_event(
        "PURCHASE_ORDER_CONFIRMED",
        EventCategory.PROCUREMENT,
        "A supplier confirmed a purchase order.",
        {
            "purchase_order_id": _text(),
            "supplier_id": _text(),
            "confirmation_reference": _optional_text(),
        },
    ),
    _order_event(
        "DELIVERY_RECORDED",
        EventCategory.PROCUREMENT,
        "A delivery was recorded against an order.",
        {
            "delivery_id": _text(),
            "supplier_id": _text(),
            "recorded_by": _text(),
            "delivered_items": _list(min_length=1),
            "delivery_reference": _optional_text(),
        },
    ),
    _order_event(
        "GOODS_RECEIVED",
        EventCategory.PROCUREMENT,
        "Goods were received and recorded.",
        {
            "receipt_id": _text(),
            "received_by": _text(),
            "received_items": _list(min_length=1),
            "inspection_status": _optional_text(),
        },
    ),
    _order_event(
        "ORDER_COMPLETED",
        EventCategory.PROCUREMENT,
        "An order completed its procurement workflow.",
        {
            "completed_by": _text(),
            "completion_reference": _optional_text(),
        },
    ),
    _order_event(
        "ORDER_CANCELLED",
        EventCategory.PROCUREMENT,
        "An order was cancelled.",
        {
            "cancelled_by": _text(),
            "reason": _text(),
        },
    ),

    # Mandoub operations linked to an individual order
    _order_event(
        "MANDOUB_ASSIGNED_TO_ORDER",
        EventCategory.MANDOUB,
        "A mandoub was assigned to execute an order.",
        {
            "mandoub_id": _text(),
            "assigned_by": _text(),
            "assignment_id": _text(),
        },
    ),
    _order_event(
        "MANDOUB_ASSIGNMENT_ACCEPTED",
        EventCategory.MANDOUB,
        "A mandoub accepted an order assignment.",
        {
            "mandoub_id": _text(),
            "assignment_id": _text(),
        },
    ),
    _order_event(
        "MANDOUB_ASSIGNMENT_REJECTED",
        EventCategory.MANDOUB,
        "A mandoub rejected an order assignment.",
        {
            "mandoub_id": _text(),
            "assignment_id": _text(),
            "reason": _text(),
        },
    ),
    _order_event(
        "MANDOUB_TASK_STARTED",
        EventCategory.MANDOUB,
        "A mandoub started executing an order task.",
        {
            "mandoub_id": _text(),
            "assignment_id": _text(),
            "task_id": _text(),
        },
    ),
    _order_event(
        "MANDOUB_TASK_COMPLETED",
        EventCategory.MANDOUB,
        "A mandoub completed an order task.",
        {
            "mandoub_id": _text(),
            "assignment_id": _text(),
            "task_id": _text(),
            "outcome": _text(),
        },
    ),
    _order_event(
        "MANDOUB_ORDER_EXPENSE_RECORDED",
        EventCategory.MANDOUB,
        "An expense incurred by a mandoub for an order was recorded.",
        {
            "expense_id": _text(),
            "mandoub_id": _text(),
            "expense_type": _text(),
            "amount_minor": _integer(minimum=1),
            "currency": _text(),
            "recorded_by": _text(),
            "receipt_reference": _optional_text(),
        },
    ),

    # Finance events linked to an order
    _order_event(
        "FINANCIAL_INVOICE_RECORDED",
        EventCategory.FINANCE,
        "A supplier invoice associated with an order was recorded.",
        {
            "invoice_id": _text(),
            "supplier_id": _text(),
            "recorded_by": _text(),
            "total_amount_minor": _integer(minimum=0),
            "currency": _text(),
            "invoice_reference": _optional_text(),
        },
    ),
    _order_event(
        "FINANCIAL_INVOICE_REVIEWED",
        EventCategory.FINANCE,
        "A financial invoice review was completed.",
        {
            "invoice_id": _text(),
            "reviewed_by": _text(),
            "decision": _text(
                allowed_values=(
                    "APPROVED",
                    "REJECTED",
                    "NEEDS_INFORMATION",
                )
            ),
            "reason": _optional_text(),
        },
    ),
    _order_event(
        "TAX_INVOICE_VERIFIED",
        EventCategory.FINANCE,
        "A tax invoice was verified.",
        {
            "invoice_id": _text(),
            "verified_by": _text(),
            "verification_status": _text(
                allowed_values=("VALID", "INVALID", "NEEDS_REVIEW")
            ),
            "verification_reference": _optional_text(),
        },
    ),
    _order_event(
        "FINANCIAL_DISCREPANCY_DETECTED",
        EventCategory.FINANCE,
        "A financial discrepancy was detected on an order.",
        {
            "discrepancy_id": _text(),
            "discrepancy_type": _text(),
            "detected_by": _text(),
            "amount_difference_minor": _integer(minimum=0),
            "currency": _text(),
            "details": _optional_object(),
        },
    ),
    _order_event(
        "PAYMENT_STATUS_CHANGED",
        EventCategory.FINANCE,
        "The payment status associated with an order changed.",
        {
            "payment_id": _text(),
            "previous_status": _text(),
            "new_status": _text(),
            "changed_by": _text(),
            "transaction_reference": _optional_text(),
        },
    ),
    _order_event(
        "ORDER_FINANCIAL_SETTLED",
        EventCategory.FINANCE,
        "The financial settlement of an order was completed.",
        {
            "settlement_id": _text(),
            "settled_by": _text(),
            "final_amount_minor": _integer(minimum=0),
            "currency": _text(),
        },
    ),

    # System-wide events that may affect agent decisions
    _system_event(
        "SYSTEM_POLICY_UPDATED",
        EventCategory.SYSTEM,
        "A system-wide policy was updated.",
        {
            "policy_key": _text(),
            "policy_version": _integer(minimum=1),
            "updated_by": _text(),
            "change_reference": _optional_text(),
        },
    ),
    _system_event(
        "SYSTEM_CONFIGURATION_UPDATED",
        EventCategory.SYSTEM,
        "A system-wide configuration was updated.",
        {
            "setting_key": _text(),
            "config_version": _integer(minimum=1),
            "updated_by": _text(),
            "change_reference": _optional_text(),
        },
    ),
    _system_event(
        "WORKFLOW_DEFINITION_UPDATED",
        EventCategory.SYSTEM,
        "A workflow definition used by agents was updated.",
        {
            "workflow_key": _text(),
            "workflow_version": _integer(minimum=1),
            "updated_by": _text(),
            "change_reference": _optional_text(),
        },
    ),
    _system_event(
        "PROCUREMENT_RULE_UPDATED",
        EventCategory.PROCUREMENT,
        "A procurement rule was updated.",
        {
            "rule_id": _text(),
            "rule_version": _integer(minimum=1),
            "updated_by": _text(),
            "change_reference": _optional_text(),
        },
    ),
    _system_event(
        "FINANCE_RULE_UPDATED",
        EventCategory.FINANCE,
        "A financial rule was updated.",
        {
            "rule_id": _text(),
            "rule_version": _integer(minimum=1),
            "updated_by": _text(),
            "change_reference": _optional_text(),
        },
    ),
    _system_event(
        "SUPPLIER_PROFILE_UPDATED",
        EventCategory.PROCUREMENT,
        "A supplier profile relevant to procurement decisions changed.",
        {
            "supplier_id": _text(),
            "profile_version": _integer(minimum=1),
            "updated_by": _text(),
            "change_reference": _optional_text(),
        },
    ),
    _system_event(
        "SUPPLIER_STATUS_CHANGED",
        EventCategory.PROCUREMENT,
        "A supplier's system-wide status changed.",
        {
            "supplier_id": _text(),
            "previous_status": _text(),
            "new_status": _text(),
            "changed_by": _text(),
            "reason": _optional_text(),
        },
    ),
    _system_event(
        "EXCHANGE_RATE_UPDATED",
        EventCategory.FINANCE,
        "A currency exchange rate used by financial decisions changed.",
        {
            "base_currency": _text(),
            "quote_currency": _text(),
            "rate": _text(),
            "effective_at": _text(),
            "source": _text(),
        },
    ),
    _system_event(
        "AGENT_AVAILABILITY_CHANGED",
        EventCategory.AGENT_COORDINATION,
        "The availability of an agent changed system-wide.",
        {
            "agent_id": _text(),
            "availability_status": _text(
                allowed_values=(
                    "AVAILABLE",
                    "BUSY",
                    "UNAVAILABLE",
                    "DISABLED",
                )
            ),
            "changed_by": _optional_text(),
        },
    ),
    _system_event(
        "AGENT_CAPABILITY_CHANGED",
        EventCategory.AGENT_COORDINATION,
        "An agent's registered capabilities changed.",
        {
            "agent_id": _text(),
            "capability_version": _integer(minimum=1),
            "capabilities": _list(min_length=1),
            "changed_by": _text(),
        },
    ),
    _system_event(
        "HUMAN_APPROVER_AVAILABILITY_CHANGED",
        EventCategory.HUMAN_INTERVENTION,
        "A human approver's availability changed.",
        {
            "approver_id": _text(),
            "availability_status": _text(
                allowed_values=(
                    "AVAILABLE",
                    "UNAVAILABLE",
                    "OUT_OF_OFFICE",
                )
            ),
            "changed_by": _optional_text(),
        },
    ),
    _system_event(
        "SYSTEM_MAINTENANCE_STARTED",
        EventCategory.SYSTEM,
        "A system maintenance window started.",
        {
            "maintenance_id": _text(),
            "started_by": _text(),
            "reason": _optional_text(),
        },
    ),
    _system_event(
        "SYSTEM_MAINTENANCE_COMPLETED",
        EventCategory.SYSTEM,
        "A system maintenance window completed.",
        {
            "maintenance_id": _text(),
            "completed_by": _text(),
            "outcome": _text(),
        },
    ),
)


def build_event_catalog(
    additional_definitions: tuple[EventDefinition, ...] = (),
) -> EventCatalog:
    """Build and freeze the application's event catalog."""

    catalog = EventCatalog(DEFAULT_EVENT_DEFINITIONS)

    for definition in additional_definitions:
        catalog.register(definition)

    return catalog.freeze()


DEFAULT_EVENT_CATALOG = build_event_catalog()