
"""Base الموحد الموجود، ونلتزم بـ SQLAlchemy 2.0 Typed Mapping، بدون إنشاء Engine أو Session جديد."""

from __future__ import annotations

from datetime import datetime
from typing import Any
from uuid import UUID

from sqlalchemy import (
    BigInteger,
    CheckConstraint,
    DateTime,
    ForeignKey,
    Index,
    Integer,
    SmallInteger,
    String,
    Text,
    UniqueConstraint,
    text,
)
from sqlalchemy.dialects.postgresql import JSONB, UUID as PG_UUID
from sqlalchemy.orm import Mapped, mapped_column

from src.database.connection import Base


class EventTopologyModel(Base):
    __tablename__ = "event_topologies"

    topology_version: Mapped[int] = mapped_column(Integer, primary_key=True)
    status: Mapped[str] = mapped_column(
        String(16), nullable=False, server_default=text("'DRAFT'")
    )
    shard_count: Mapped[int] = mapped_column(SmallInteger, nullable=False)
    hash_algorithm: Mapped[str] = mapped_column(
        String(16), nullable=False, server_default=text("'CRC32'")
    )
    hash_version: Mapped[int] = mapped_column(
        SmallInteger, nullable=False, server_default=text("1")
    )
    stream_prefix: Mapped[str] = mapped_column(String(128), nullable=False)
    config: Mapped[dict[str, Any]] = mapped_column(
        JSONB, nullable=False, server_default=text("'{}'::jsonb")
    )
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=text("NOW()")
    )
    activated_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True
    )
    retired_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True
    )

    __table_args__ = (
        CheckConstraint(
            "status IN ('DRAFT', 'ACTIVE', 'MIGRATING', 'RETIRED')",
            name="ck_event_topologies_status",
        ),
        CheckConstraint(
            "shard_count BETWEEN 1 AND 256",
            name="ck_event_topologies_shard_count",
        ),
        CheckConstraint(
            "hash_algorithm = 'CRC32'",
            name="ck_event_topologies_hash",
        ),
        CheckConstraint("hash_version >= 1", name="ck_event_topologies_hash_version"),
        CheckConstraint(
            "length(trim(stream_prefix)) > 0",
            name="ck_event_topologies_stream_prefix",
        ),
        CheckConstraint(
            "jsonb_typeof(config) = 'object'",
            name="ck_event_topologies_config",
        ),
        Index(
            "uq_event_topologies_single_active",
            text("(1)"),
            unique=True,
            postgresql_where=text("status = 'ACTIVE'"),
        ),
    )



class EventOrderRouteModel(Base):
    __tablename__ = "event_order_routes"

    order_id: Mapped[str] = mapped_column(
        String(128),
        ForeignKey("orders.order_id", ondelete="RESTRICT"),
        primary_key=True,
    )
    topology_version: Mapped[int] = mapped_column(
        Integer,
        ForeignKey("event_topologies.topology_version", ondelete="RESTRICT"),
        nullable=False,
    )
    shard_index: Mapped[int] = mapped_column(SmallInteger, nullable=False)

    routing_revision: Mapped[int] = mapped_column(
        BigInteger,
        nullable=False,
        server_default=text("1"),
    )
    migration_state: Mapped[str] = mapped_column(
        String(16),
        nullable=False,
        server_default=text("'STABLE'"),
    )

    # Target route remains separate until the migration barrier is reached.
    target_topology_version: Mapped[int | None] = mapped_column(
        Integer,
        ForeignKey("event_topologies.topology_version", ondelete="RESTRICT"),
        nullable=True,
    )
    target_shard_index: Mapped[int | None] = mapped_column(
        SmallInteger,
        nullable=True,
    )
    migration_barrier_sequence: Mapped[int | None] = mapped_column(
        BigInteger,
        nullable=True,
    )
    migration_id: Mapped[UUID | None] = mapped_column(
        PG_UUID(as_uuid=True),
        ForeignKey(
            "event_topology_migrations.migration_id",
            ondelete="RESTRICT",
        ),
        nullable=True,
    )

    # Highest contiguous sequence durably published by the Event Bus.
    last_published_sequence: Mapped[int] = mapped_column(
        BigInteger,
        nullable=False,
        server_default=text("0"),
    )

    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        server_default=text("NOW()"),
    )

    ## Bridge state for the Existing Outbox Bridge. لحالات فشل نقل الحدث من النظام القديم للجديد , علشان ما يعطل او يعمل امتلاء الاستعلام بالطلبات العالقة
    bridge_attempt_count: Mapped[int] = mapped_column(
        Integer,
        nullable=False,
        server_default=text("0"),
    )
    bridge_available_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        server_default=text("NOW()"),
    )
    bridge_last_error: Mapped[str | None] = mapped_column(
        Text,
        nullable=True,
    )


    __table_args__ = (
        CheckConstraint(
            "shard_index >= 0",
            name="ck_event_routes_shard",
        ),
        CheckConstraint(
            "routing_revision >= 1",
            name="ck_event_routes_revision",
        ),
        CheckConstraint(
            "last_published_sequence >= 0",
            name="ck_event_routes_sequence",
        ),
        CheckConstraint(
            "migration_state IN ('STABLE', 'MIGRATING')",
            name="ck_event_routes_migration_state",
        ),
        CheckConstraint(
            "target_shard_index IS NULL OR target_shard_index >= 0",
            name="ck_event_routes_target_shard",
        ),
        CheckConstraint(
            """
            migration_barrier_sequence IS NULL
            OR migration_barrier_sequence >= 0
            """,
            name="ck_event_routes_barrier",
        ),
        CheckConstraint(
            """
            (
                migration_state = 'STABLE'
                AND target_topology_version IS NULL
                AND target_shard_index IS NULL
                AND migration_barrier_sequence IS NULL
                AND migration_id IS NULL
            )
            OR
            (
                migration_state = 'MIGRATING'
                AND target_topology_version IS NOT NULL
                AND target_shard_index IS NOT NULL
                AND migration_barrier_sequence IS NOT NULL
                AND migration_id IS NOT NULL
                AND target_topology_version <> topology_version
            )
            """,
            name="ck_event_routes_migration_metadata",
        ),
        Index(
            "idx_event_order_routes_topology_shard",
            "topology_version",
            "shard_index",
        ),
        Index(
            "idx_event_order_routes_migration",
            "migration_id",
            postgresql_where=text("migration_state = 'MIGRATING'"),
        ),
        ## Bridge state constraints and index for failure recovery in migration 006_outbox_bridge_index.sql
        CheckConstraint(
            "bridge_attempt_count >= 0",
            name="ck_event_routes_bridge_attempts",
        ),
        Index(
            "idx_event_order_routes_bridge_ready",
            "bridge_available_at",
            postgresql_where=text("bridge_attempt_count < 5"),
        ),

    )



class EventTopologyMigrationModel(Base):
    __tablename__ = "event_topology_migrations"

    migration_id: Mapped[UUID] = mapped_column(
        PG_UUID(as_uuid=True),
        primary_key=True,
        server_default=text("gen_random_uuid()"),
    )
    source_topology_version: Mapped[int] = mapped_column(
        Integer,
        ForeignKey("event_topologies.topology_version", ondelete="RESTRICT"),
        nullable=False,
    )
    target_topology_version: Mapped[int] = mapped_column(
        Integer,
        ForeignKey("event_topologies.topology_version", ondelete="RESTRICT"),
        nullable=False,
    )
    status: Mapped[str] = mapped_column(
        String(16), nullable=False, server_default=text("'PENDING'")
    )
    last_order_id: Mapped[str | None] = mapped_column(String(128), nullable=True)
    total_orders: Mapped[int] = mapped_column(
        BigInteger, nullable=False, server_default=text("0")
    )
    migrated_orders: Mapped[int] = mapped_column(
        BigInteger, nullable=False, server_default=text("0")
    )
    locked_by: Mapped[str | None] = mapped_column(String(128), nullable=True)
    locked_until: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True
    )
    lease_token: Mapped[UUID | None] = mapped_column(
        PG_UUID(as_uuid=True), nullable=True
    )
    started_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True
    )
    completed_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True
    )
    last_error: Mapped[str | None] = mapped_column(Text, nullable=True)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=text("NOW()")
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=text("NOW()")
    )

    __table_args__ = (
        CheckConstraint(
            "status IN ('PENDING', 'RUNNING', 'COMPLETED', 'FAILED', 'CANCELLED')",
            name="ck_event_migrations_status",
        ),
        CheckConstraint(
            "source_topology_version <> target_topology_version",
            name="ck_event_migrations_different_versions",
        ),
        CheckConstraint(
            "total_orders >= 0 AND migrated_orders >= 0 "
            "AND migrated_orders <= total_orders",
            name="ck_event_migrations_counts",
        ),
        CheckConstraint(
            """
            (locked_by IS NULL AND locked_until IS NULL AND lease_token IS NULL)
            OR
            (locked_by IS NOT NULL AND locked_until IS NOT NULL AND lease_token IS NOT NULL)
            """,
            name="ck_event_migrations_lease",
        ),
        Index(
            "uq_event_topology_active_migration",
            "source_topology_version",
            "target_topology_version",
            unique=True,
            postgresql_where=text("status IN ('PENDING', 'RUNNING')"),
        ),
        Index("idx_event_migrations_recovery", "status", "locked_until"),
    )


class DomainEventOutboxModel(Base):
    __tablename__ = "domain_event_outbox"

    event_id: Mapped[UUID] = mapped_column(
        PG_UUID(as_uuid=True),
        primary_key=True,
        server_default=text("gen_random_uuid()"),
    )
    event_type: Mapped[str] = mapped_column(String(128), nullable=False)
    event_scope: Mapped[str] = mapped_column(
        String(32), nullable=False, server_default=text("'SYSTEM_DOMAIN'")
    )
    producer: Mapped[str] = mapped_column(String(128), nullable=False)

    order_id: Mapped[str | None] = mapped_column(String(128), nullable=True)
    aggregate_sequence: Mapped[int | None] = mapped_column(BigInteger, nullable=True)
    correlation_id: Mapped[str | None] = mapped_column(String(128), nullable=True)

    schema_version: Mapped[int] = mapped_column(
        Integer, nullable=False, server_default=text("1")
    )
    payload: Mapped[dict[str, Any]] = mapped_column(JSONB, nullable=False)

    status: Mapped[str] = mapped_column(
        String(16), nullable=False, server_default=text("'PENDING'")
    )
    attempt_count: Mapped[int] = mapped_column(
        Integer, nullable=False, server_default=text("0")
    )
    available_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=text("NOW()")
    )
    locked_by: Mapped[str | None] = mapped_column(String(128), nullable=True)
    locked_until: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True
    )
    lease_token: Mapped[UUID | None] = mapped_column(
        PG_UUID(as_uuid=True), nullable=True
    )
    occurred_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=text("NOW()")
    )
    published_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True
    )
    last_error: Mapped[str | None] = mapped_column(Text, nullable=True)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=text("NOW()")
    )

    __table_args__ = (
        CheckConstraint(
            "event_scope = 'SYSTEM_DOMAIN' AND order_id IS NULL "
            "AND aggregate_sequence IS NULL",
            name="ck_domain_outbox_scope",
        ),
        CheckConstraint("length(trim(event_type)) > 0", name="ck_domain_outbox_event_type"),
        CheckConstraint("length(trim(producer)) > 0", name="ck_domain_outbox_producer"),
        CheckConstraint("schema_version >= 1", name="ck_domain_outbox_schema_version"),
        CheckConstraint(
            "jsonb_typeof(payload) = 'object'",
            name="ck_domain_outbox_payload",
        ),
        CheckConstraint(
            "status IN ('PENDING', 'PROCESSING', 'PUBLISHED', 'DEAD')",
            name="ck_domain_outbox_status",
        ),
        CheckConstraint("attempt_count >= 0", name="ck_domain_outbox_attempts"),
        CheckConstraint(
            """
            (locked_by IS NULL AND locked_until IS NULL AND lease_token IS NULL)
            OR
            (locked_by IS NOT NULL AND locked_until IS NOT NULL AND lease_token IS NOT NULL)
            """,
            name="ck_domain_outbox_lease",
        ),
        Index(
            "idx_domain_outbox_pending",
            "available_at",
            "created_at",
            postgresql_where=text("status = 'PENDING'"),
        ),
        Index(
            "idx_domain_outbox_expired",
            "locked_until",
            postgresql_where=text("status = 'PROCESSING'"),
        ),
    )



class EventPublicationModel(Base):
    __tablename__ = "event_publications"

    publication_id: Mapped[UUID] = mapped_column(
        PG_UUID(as_uuid=True),
        primary_key=True,
        server_default=text("gen_random_uuid()"),
    )
    source_type: Mapped[str] = mapped_column(String(24), nullable=False)
    source_event_id: Mapped[UUID] = mapped_column(
        PG_UUID(as_uuid=True), nullable=False
    )
    event_id: Mapped[UUID] = mapped_column(
        PG_UUID(as_uuid=True), nullable=False
    )

    # ORDER_WORKFLOW ordering metadata; NULL for SYSTEM_DOMAIN events.
    order_id: Mapped[str | None] = mapped_column(
        String(128),
        ForeignKey("orders.order_id", ondelete="RESTRICT"),
        nullable=True,
    )
    aggregate_sequence: Mapped[int | None] = mapped_column(
        BigInteger,
        nullable=True,
    )

    stream_name: Mapped[str | None] = mapped_column(String(256), nullable=True)
    broker_message_id: Mapped[str | None] = mapped_column(String(64), nullable=True)

    topology_version: Mapped[int] = mapped_column(
        Integer,
        ForeignKey("event_topologies.topology_version", ondelete="RESTRICT"),
        nullable=False,
    )
    routing_revision: Mapped[int] = mapped_column(
        BigInteger, nullable=False, server_default=text("1")
    )
    status: Mapped[str] = mapped_column(
        String(16), nullable=False, server_default=text("'PENDING'")
    )
    attempt_count: Mapped[int] = mapped_column(
        Integer, nullable=False, server_default=text("0")
    )
    available_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=text("NOW()")
    )
    locked_by: Mapped[str | None] = mapped_column(String(128), nullable=True)
    locked_until: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True
    )
    lease_token: Mapped[UUID | None] = mapped_column(
        PG_UUID(as_uuid=True), nullable=True
    )
    published_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True
    )
    last_error: Mapped[str | None] = mapped_column(Text, nullable=True)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=text("NOW()")
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=text("NOW()")
    )

    __table_args__ = (
        CheckConstraint(
            "source_type IN ('EXISTING_OUTBOX', 'DOMAIN_OUTBOX')",
            name="ck_event_publications_source",
        ),
        CheckConstraint(
            "status IN ('PENDING', 'PROCESSING', 'PUBLISHED', 'DEAD')",
            name="ck_event_publications_status",
        ),
        CheckConstraint(
            "routing_revision >= 1",
            name="ck_event_publications_revision",
        ),
        CheckConstraint(
            "attempt_count >= 0",
            name="ck_event_publications_attempts",
        ),
        CheckConstraint(
            """
            (locked_by IS NULL AND locked_until IS NULL AND lease_token IS NULL)
            OR
            (locked_by IS NOT NULL AND locked_until IS NOT NULL AND lease_token IS NOT NULL)
            """,
            name="ck_event_publications_lease",
        ),
        CheckConstraint(
            """
            (
                source_type = 'EXISTING_OUTBOX'
                AND order_id IS NOT NULL
                AND aggregate_sequence IS NOT NULL
                AND aggregate_sequence > 0
            )
            OR
            (
                source_type = 'DOMAIN_OUTBOX'
                AND order_id IS NULL
                AND aggregate_sequence IS NULL
            )
            """,
            name="ck_event_publications_order_sequence",
        ),
        UniqueConstraint(
            "source_type",
            "source_event_id",
            name="uq_event_publications_source",
        ),
        UniqueConstraint("event_id", name="uq_event_publications_event"),
        Index(
            "idx_event_publications_pending",
            "available_at",
            "created_at",
            postgresql_where=text("status = 'PENDING'"),
        ),
        Index(
            "idx_event_publications_expired",
            "locked_until",
            postgresql_where=text("status = 'PROCESSING'"),
        ),
        Index(
            "idx_event_publications_published_source",
            "source_type",
            "source_event_id",
            postgresql_where=text("status = 'PUBLISHED'"),
        ),
        Index(
            "uq_event_publications_order_sequence",
            "order_id",
            "aggregate_sequence",
            unique=True,
            postgresql_where=text("source_type = 'EXISTING_OUTBOX'"),
        ),
        Index(
            "idx_event_publications_order_pending",
            "order_id",
            "aggregate_sequence",
            "available_at",
            postgresql_where=text(
                "source_type = 'EXISTING_OUTBOX' "
                "AND status IN ('PENDING', 'PROCESSING')"
            ),
        ),
    )



class EventConsumerReceiptModel(Base):
    __tablename__ = "event_consumer_receipts"

    receipt_id: Mapped[UUID] = mapped_column(
        PG_UUID(as_uuid=True),
        primary_key=True,
        server_default=text("gen_random_uuid()"),
    )
    consumer_group: Mapped[str] = mapped_column(String(128), nullable=False)
    event_id: Mapped[UUID] = mapped_column(PG_UUID(as_uuid=True), nullable=False)
    payload_hash: Mapped[str] = mapped_column(String(64), nullable=False)

    status: Mapped[str] = mapped_column(
        String(16), nullable=False, server_default=text("'PROCESSING'")
    )
    attempt_count: Mapped[int] = mapped_column(
        Integer, nullable=False, server_default=text("1")
    )
    locked_by: Mapped[str | None] = mapped_column(String(128), nullable=True)
    locked_until: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True
    )
    lease_token: Mapped[UUID | None] = mapped_column(
        PG_UUID(as_uuid=True), nullable=True
    )
    processed_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True
    )
    last_error: Mapped[str | None] = mapped_column(Text, nullable=True)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=text("NOW()")
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=text("NOW()")
    )

    __table_args__ = (
        CheckConstraint(
            "status IN ('PROCESSING', 'PROCESSED', 'FAILED')",
            name="ck_event_receipts_status",
        ),
        CheckConstraint(
            "payload_hash ~ '^[a-f0-9]{64}$'",
            name="ck_event_receipts_hash",
        ),
        CheckConstraint("attempt_count >= 1", name="ck_event_receipts_attempts"),
        CheckConstraint(
            """
            (locked_by IS NULL AND locked_until IS NULL AND lease_token IS NULL)
            OR
            (locked_by IS NOT NULL AND locked_until IS NOT NULL AND lease_token IS NOT NULL)
            """,
            name="ck_event_receipts_lease",
        ),
        UniqueConstraint(
            "consumer_group", "event_id",
            name="uq_event_consumer_receipt",
        ),
        Index("idx_event_receipts_recovery", "status", "locked_until"),
    )



class EventDeadLetterModel(Base):
    __tablename__ = "event_dead_letters"

    dead_letter_id: Mapped[UUID] = mapped_column(
        PG_UUID(as_uuid=True),
        primary_key=True,
        server_default=text("gen_random_uuid()"),
    )
    event_id: Mapped[UUID] = mapped_column(PG_UUID(as_uuid=True), nullable=False)
    source_stream: Mapped[str] = mapped_column(String(256), nullable=False)
    source_message_id: Mapped[str] = mapped_column(String(64), nullable=False)
    consumer_group: Mapped[str] = mapped_column(String(128), nullable=False)

    failure_reason: Mapped[str] = mapped_column(Text, nullable=False)
    payload_hash: Mapped[str] = mapped_column(String(64), nullable=False)
    original_envelope: Mapped[dict[str, Any]] = mapped_column(
        JSONB,
        nullable=False,
    )

    delivery_count: Mapped[int] = mapped_column(
        Integer, nullable=False, server_default=text("1")
    )
    status: Mapped[str] = mapped_column(
        String(16), nullable=False, server_default=text("'PENDING'")
    )
    redrive_attempt_count: Mapped[int] = mapped_column(
        Integer, nullable=False, server_default=text("0")
    )

    locked_by: Mapped[str | None] = mapped_column(String(128), nullable=True)
    locked_until: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True
    )
    lease_token: Mapped[UUID | None] = mapped_column(
        PG_UUID(as_uuid=True),
        nullable=True,
    )
    redriven_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True),
        nullable=True,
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
        CheckConstraint(
            """
            status IN (
                'PENDING',
                'REDRIVING',
                'REDRIVEN',
                'DISCARDED',
                'EXHAUSTED'
            )
            """,
            name="ck_event_dlq_status",
        ),
        CheckConstraint(
            "payload_hash ~ '^[a-f0-9]{64}$'",
            name="ck_event_dlq_hash",
        ),
        CheckConstraint(
            "jsonb_typeof(original_envelope) = 'object'",
            name="ck_event_dlq_envelope",
        ),
        CheckConstraint(
            "delivery_count >= 1 AND redrive_attempt_count >= 0",
            name="ck_event_dlq_counts",
        ),
        CheckConstraint(
            """
            (locked_by IS NULL AND locked_until IS NULL AND lease_token IS NULL)
            OR
            (locked_by IS NOT NULL AND locked_until IS NOT NULL AND lease_token IS NOT NULL)
            """,
            name="ck_event_dlq_lease",
        ),
        UniqueConstraint(
            "source_stream",
            "source_message_id",
            "consumer_group",
            name="uq_event_dlq_origin",
        ),
        Index(
            "idx_event_dlq_pending",
            "created_at",
            postgresql_where=text("status = 'PENDING'"),
        ),
        Index(
            "idx_event_dlq_expired",
            "locked_until",
            postgresql_where=text("status = 'REDRIVING'"),
        ),
    )


class EventArchiveModel(Base):
    __tablename__ = "event_archive"

    archive_id: Mapped[UUID] = mapped_column(
        PG_UUID(as_uuid=True),
        primary_key=True,
        server_default=text("gen_random_uuid()"),
    )
    source_type: Mapped[str] = mapped_column(String(24), nullable=False)
    source_event_id: Mapped[UUID] = mapped_column(PG_UUID(as_uuid=True), nullable=False)
    event_id: Mapped[UUID] = mapped_column(PG_UUID(as_uuid=True), nullable=False)

    event_type: Mapped[str] = mapped_column(String(128), nullable=False)
    event_scope: Mapped[str] = mapped_column(String(32), nullable=False)
    producer: Mapped[str] = mapped_column(String(128), nullable=False)

    order_id: Mapped[str | None] = mapped_column(String(128), nullable=True)
    aggregate_sequence: Mapped[int | None] = mapped_column(BigInteger, nullable=True)

    schema_version: Mapped[int] = mapped_column(Integer, nullable=False)
    original_envelope: Mapped[dict[str, Any]] = mapped_column(JSONB, nullable=False)

    source_status: Mapped[str] = mapped_column(String(16), nullable=False)
    occurred_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False
    )
    archived_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=text("NOW()")
    )

    __table_args__ = (
        CheckConstraint(
            "source_type IN ('EXISTING_OUTBOX', 'DOMAIN_OUTBOX')",
            name="ck_event_archive_source",
        ),
        CheckConstraint(
            """
            (source_type = 'EXISTING_OUTBOX' AND source_status = 'PROCESSED')
            OR
            (source_type = 'DOMAIN_OUTBOX' AND source_status = 'PUBLISHED')
            """,
            name="ck_event_archive_source_status",
        ),
        CheckConstraint(
            "event_scope IN ('ORDER_WORKFLOW', 'SYSTEM_DOMAIN')",
            name="ck_event_archive_scope",
        ),
        CheckConstraint("schema_version >= 1", name="ck_event_archive_schema"),
        CheckConstraint(
            "jsonb_typeof(original_envelope) = 'object'",
            name="ck_event_archive_envelope",
        ),
        UniqueConstraint(
            "source_type", "source_event_id",
            name="uq_event_archive_source",
        ),
        UniqueConstraint("event_id", name="uq_event_archive_event"),
        Index(
            "idx_event_archive_order_sequence",
            "order_id",
            "aggregate_sequence",
            postgresql_where=text("order_id IS NOT NULL"),
        ),
        Index("idx_event_archive_occurred", "occurred_at"),
    )
