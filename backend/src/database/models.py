from __future__ import annotations

from datetime import datetime
from typing import Any, Dict, Optional
from uuid import UUID

from sqlalchemy import (
    BigInteger,
    CheckConstraint,
    DateTime,
    ForeignKey,
    Index,
    Integer,
    String,
    Text,
    UniqueConstraint,
    text,
)
from sqlalchemy.dialects.postgresql import JSONB, UUID as PG_UUID
from sqlalchemy.orm import Mapped, mapped_column

from src.database.connection import Base


class OrderModel(Base):
    __tablename__ = "orders"

    order_id: Mapped[str] = mapped_column(String(128), primary_key=True)
    project_reference_code: Mapped[Optional[str]] = mapped_column(String(64), nullable=True)
    requester_telegram_id: Mapped[int] = mapped_column(BigInteger, nullable=False)
    raw_text: Mapped[str] = mapped_column(Text, nullable=False)

    order_payload: Mapped[Dict[str, Any]] = mapped_column(
        JSONB,
        nullable=False,
        server_default=text("'{}'::jsonb"),
    )
    orchestrator_meta: Mapped[Dict[str, Any]] = mapped_column(
        JSONB,
        nullable=False,
        server_default=text("'{}'::jsonb"),
    )

    status: Mapped[str] = mapped_column(
        String(32),
        nullable=False,
        server_default=text("'NEW'"),
    )
    order_revision: Mapped[int] = mapped_column(
        BigInteger,
        nullable=False,
        server_default=text("1"),
    )
    last_aggregate_sequence: Mapped[int] = mapped_column(
        BigInteger,
        nullable=False,
        server_default=text("0"),
    )

    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        server_default=text("NOW()"),
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        server_default=text("NOW()"),
    )

    __table_args__ = (
        CheckConstraint("order_revision >= 1", name="chk_orders_revision_positive"),
        CheckConstraint("last_aggregate_sequence >= 0", name="chk_orders_sequence_non_negative"),
        Index("idx_orders_project_ref", "project_reference_code"),
        Index("idx_orders_status", "status"),
    )


class OrderAgentSlotModel(Base):
    __tablename__ = "order_agent_slots"

    order_id: Mapped[str] = mapped_column(
        String(128),
        ForeignKey("orders.order_id", ondelete="RESTRICT"),
        primary_key=True,
    )
    board_type: Mapped[str] = mapped_column(String(32), primary_key=True)
    slot_name: Mapped[str] = mapped_column(String(64), primary_key=True)

    agent_name: Mapped[str] = mapped_column(String(64), nullable=False)
    slot_payload: Mapped[Dict[str, Any]] = mapped_column(JSONB, nullable=False)
    slot_revision: Mapped[int] = mapped_column(
        BigInteger,
        nullable=False,
        server_default=text("1"),
    )
    produced_at_order_revision: Mapped[int] = mapped_column(BigInteger, nullable=False)
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        server_default=text("NOW()"),
    )

    __table_args__ = (
        CheckConstraint(
            "board_type IN ('orchestrator', 'procurement', 'accounting')",
            name="chk_slots_board_type",
        ),
        CheckConstraint("slot_revision > 0", name="chk_slots_revision_positive"),
        CheckConstraint("produced_at_order_revision > 0", name="chk_slots_produced_rev_positive"),
    )


class ProcessedIdempotencyRecordModel(Base):
    __tablename__ = "processed_idempotency_records"

    idempotency_key: Mapped[str] = mapped_column(String(64), primary_key=True)
    order_id: Mapped[str] = mapped_column(
        String(128),
        ForeignKey("orders.order_id", ondelete="RESTRICT"),
        nullable=False,
    )
    operation_type: Mapped[str] = mapped_column(String(32), nullable=False)
    payload_hash: Mapped[str] = mapped_column(String(64), nullable=False)
    schema_version: Mapped[int] = mapped_column(
        Integer,
        nullable=False,
        server_default=text("1"),
    )
    result_snapshot: Mapped[Dict[str, Any]] = mapped_column(JSONB, nullable=False)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        server_default=text("NOW()"),
    )

    __table_args__ = (
        CheckConstraint(
            "operation_type IN ('ORDER_UPDATE', 'AGENT_SLOT_COMMIT')",
            name="chk_idempotency_op_type",
        ),
        CheckConstraint("schema_version >= 1", name="chk_idempotency_schema_ver"),
        Index("idx_idempotency_order_id", "order_id"),
        Index("idx_idempotency_created_at", "created_at"),
        CheckConstraint("idempotency_key ~ '^[0-9a-f]{64}$'", name="chk_idempotency_key_sha256"),
        CheckConstraint("payload_hash ~ '^[0-9a-f]{64}$'", name="chk_idempotency_hash_sha256"),
    )


class OutboxEventModel(Base):
    __tablename__ = "outbox_events"

    event_id: Mapped[UUID] = mapped_column(PG_UUID(as_uuid=True), primary_key=True)
    order_id: Mapped[str] = mapped_column(
        String(128),
        ForeignKey("orders.order_id", ondelete="RESTRICT"),
        nullable=False,
    )
    aggregate_sequence: Mapped[int] = mapped_column(BigInteger, nullable=False)
    order_revision: Mapped[int] = mapped_column(BigInteger, nullable=False)
    slot_revision: Mapped[Optional[int]] = mapped_column(BigInteger, nullable=True)

    event_type: Mapped[str] = mapped_column(String(32), nullable=False)

    schema_version: Mapped[int] = mapped_column(
        Integer,
        nullable=False,
        default=1,
        server_default=text("1"),
    )

    payload: Mapped[Dict[str, Any]] = mapped_column(JSONB, nullable=False)

    status: Mapped[str] = mapped_column(
        String(16),
        nullable=False,
        server_default=text("'PENDING'"),
    )
    attempt_count: Mapped[int] = mapped_column(
        Integer,
        nullable=False,
        server_default=text("0"),
    )
    available_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        server_default=text("NOW()"),
    )
    locked_by: Mapped[Optional[str]] = mapped_column(String(128), nullable=True)
    locked_until: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True), nullable=True)
    lease_token: Mapped[Optional[UUID]] = mapped_column(PG_UUID(as_uuid=True), nullable=True)
    processed_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True), nullable=True)
    last_error: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        server_default=text("NOW()"),
    )

    __table_args__ = (
        UniqueConstraint("order_id", "aggregate_sequence", name="uq_outbox_order_sequence"),
        CheckConstraint("aggregate_sequence >= 1", name="chk_outbox_sequence_positive"),
        CheckConstraint("order_revision >= 1", name="chk_outbox_order_rev_positive"),
        CheckConstraint(
            "slot_revision IS NULL OR slot_revision >= 1",
            name="chk_outbox_slot_rev_positive",
        ),
        CheckConstraint(
            "event_type IN ('ORDER_UPDATED', 'AGENT_SLOT_COMMITTED')",
            name="chk_outbox_event_type",
        ),
        CheckConstraint(
            "status IN ('PENDING', 'PROCESSING', 'PROCESSED', 'DEAD')",
            name="chk_outbox_status",
        ),
        CheckConstraint("attempt_count >= 0", name="chk_outbox_attempt_non_negative"),
        CheckConstraint(
            "schema_version >= 1",
             name="chk_outbox_schema_version",
            ),
        

    )
