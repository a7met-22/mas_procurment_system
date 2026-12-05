
BEGIN;

-- 1. Versioned event topology registry.
CREATE TABLE IF NOT EXISTS event_topologies (
    topology_version INTEGER PRIMARY KEY,
    status VARCHAR(16) NOT NULL DEFAULT 'DRAFT',
    shard_count SMALLINT NOT NULL,
    hash_algorithm VARCHAR(16) NOT NULL DEFAULT 'CRC32',
    hash_version SMALLINT NOT NULL DEFAULT 1,
    stream_prefix VARCHAR(128) NOT NULL,
    config JSONB NOT NULL DEFAULT '{}'::jsonb,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    activated_at TIMESTAMPTZ NULL,
    retired_at TIMESTAMPTZ NULL,

    CONSTRAINT ck_event_topologies_status
        CHECK (status IN ('DRAFT', 'ACTIVE', 'MIGRATING', 'RETIRED')),

    CONSTRAINT ck_event_topologies_shard_count
        CHECK (shard_count BETWEEN 1 AND 256),

    CONSTRAINT ck_event_topologies_hash
        CHECK (hash_algorithm = 'CRC32'),

    CONSTRAINT ck_event_topologies_hash_version
        CHECK (hash_version >= 1),

    CONSTRAINT ck_event_topologies_stream_prefix
        CHECK (length(trim(stream_prefix)) > 0),

    CONSTRAINT ck_event_topologies_config
        CHECK (jsonb_typeof(config) = 'object')
);

CREATE UNIQUE INDEX IF NOT EXISTS uq_event_topologies_single_active
    ON event_topologies ((1))
    WHERE status = 'ACTIVE';


-- 2. Per-order authoritative routing assignments.
CREATE TABLE IF NOT EXISTS event_order_routes (
    order_id VARCHAR(128) PRIMARY KEY
        REFERENCES orders(order_id) ON DELETE RESTRICT,

    topology_version INTEGER NOT NULL
        REFERENCES event_topologies(topology_version) ON DELETE RESTRICT,

    shard_index SMALLINT NOT NULL,
    routing_revision BIGINT NOT NULL DEFAULT 1,

    migration_state VARCHAR(16) NOT NULL DEFAULT 'STABLE',
    previous_topology_version INTEGER NULL
        REFERENCES event_topologies(topology_version) ON DELETE RESTRICT,
    previous_shard_index SMALLINT NULL,
    migration_barrier_sequence BIGINT NULL,

    last_published_sequence BIGINT NOT NULL DEFAULT 0,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),

    CONSTRAINT ck_event_routes_shard
        CHECK (shard_index >= 0),

    CONSTRAINT ck_event_routes_revision
        CHECK (routing_revision >= 1),

    CONSTRAINT ck_event_routes_sequence
        CHECK (last_published_sequence >= 0),

    CONSTRAINT ck_event_routes_migration_state
        CHECK (migration_state IN ('STABLE', 'MIGRATING')),

    CONSTRAINT ck_event_routes_previous_shard
        CHECK (previous_shard_index IS NULL OR previous_shard_index >= 0),

    CONSTRAINT ck_event_routes_barrier
        CHECK (
            migration_barrier_sequence IS NULL
            OR migration_barrier_sequence >= 0
        ),

    CONSTRAINT ck_event_routes_migration_metadata
        CHECK (
            (
                migration_state = 'STABLE'
                AND previous_topology_version IS NULL
                AND previous_shard_index IS NULL
                AND migration_barrier_sequence IS NULL
            )
            OR
            (
                migration_state = 'MIGRATING'
                AND previous_topology_version IS NOT NULL
                AND previous_shard_index IS NOT NULL
                AND migration_barrier_sequence IS NOT NULL
            )
        )
);

CREATE INDEX IF NOT EXISTS idx_event_order_routes_topology_shard
    ON event_order_routes (topology_version, shard_index);


-- 3. Durable topology migration jobs.
CREATE TABLE IF NOT EXISTS event_topology_migrations (
    migration_id UUID PRIMARY KEY DEFAULT gen_random_uuid(),

    source_topology_version INTEGER NOT NULL
        REFERENCES event_topologies(topology_version) ON DELETE RESTRICT,

    target_topology_version INTEGER NOT NULL
        REFERENCES event_topologies(topology_version) ON DELETE RESTRICT,

    status VARCHAR(16) NOT NULL DEFAULT 'PENDING',

    last_order_id VARCHAR(128) NULL,
    total_orders BIGINT NOT NULL DEFAULT 0,
    migrated_orders BIGINT NOT NULL DEFAULT 0,

    locked_by VARCHAR(128) NULL,
    locked_until TIMESTAMPTZ NULL,
    lease_token UUID NULL,

    started_at TIMESTAMPTZ NULL,
    completed_at TIMESTAMPTZ NULL,
    last_error TEXT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),

    CONSTRAINT ck_event_migrations_status
        CHECK (status IN ('PENDING', 'RUNNING', 'COMPLETED', 'FAILED', 'CANCELLED')),

    CONSTRAINT ck_event_migrations_different_versions
        CHECK (source_topology_version <> target_topology_version),

    CONSTRAINT ck_event_migrations_counts
        CHECK (
            total_orders >= 0
            AND migrated_orders >= 0
            AND migrated_orders <= total_orders
        ),

    CONSTRAINT ck_event_migrations_lease
        CHECK (
            (locked_by IS NULL AND locked_until IS NULL AND lease_token IS NULL)
            OR
            (locked_by IS NOT NULL AND locked_until IS NOT NULL AND lease_token IS NOT NULL)
        )
);

CREATE UNIQUE INDEX IF NOT EXISTS uq_event_topology_active_migration
    ON event_topology_migrations (
        source_topology_version,
        target_topology_version
    )
    WHERE status IN ('PENDING', 'RUNNING');

CREATE INDEX IF NOT EXISTS idx_event_migrations_recovery
    ON event_topology_migrations (status, locked_until);


-- 4. Independent SYSTEM_DOMAIN outbox.
-- ORDER_WORKFLOW events continue through the existing outbox_events table.
CREATE TABLE IF NOT EXISTS domain_event_outbox (
    event_id UUID PRIMARY KEY DEFAULT gen_random_uuid(),

    event_type VARCHAR(128) NOT NULL,
    event_scope VARCHAR(32) NOT NULL DEFAULT 'SYSTEM_DOMAIN',
    producer VARCHAR(128) NOT NULL,

    order_id VARCHAR(128) NULL,
    aggregate_sequence BIGINT NULL,
    correlation_id VARCHAR(128) NULL,

    schema_version INTEGER NOT NULL DEFAULT 1,
    payload JSONB NOT NULL,

    status VARCHAR(16) NOT NULL DEFAULT 'PENDING',
    attempt_count INTEGER NOT NULL DEFAULT 0,
    available_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),

    locked_by VARCHAR(128) NULL,
    locked_until TIMESTAMPTZ NULL,
    lease_token UUID NULL,

    occurred_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    published_at TIMESTAMPTZ NULL,
    last_error TEXT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),

    CONSTRAINT ck_domain_outbox_scope
        CHECK (
            event_scope = 'SYSTEM_DOMAIN'
            AND order_id IS NULL
            AND aggregate_sequence IS NULL
        ),

    CONSTRAINT ck_domain_outbox_event_type
        CHECK (length(trim(event_type)) > 0),

    CONSTRAINT ck_domain_outbox_producer
        CHECK (length(trim(producer)) > 0),

    CONSTRAINT ck_domain_outbox_schema_version
        CHECK (schema_version >= 1),

    CONSTRAINT ck_domain_outbox_payload
        CHECK (jsonb_typeof(payload) = 'object'),

    CONSTRAINT ck_domain_outbox_status
        CHECK (status IN ('PENDING', 'PROCESSING', 'PUBLISHED', 'DEAD')),

    CONSTRAINT ck_domain_outbox_attempts
        CHECK (attempt_count >= 0),

    CONSTRAINT ck_domain_outbox_lease
        CHECK (
            (locked_by IS NULL AND locked_until IS NULL AND lease_token IS NULL)
            OR
            (locked_by IS NOT NULL AND locked_until IS NOT NULL AND lease_token IS NOT NULL)
        )
);

CREATE INDEX IF NOT EXISTS idx_domain_outbox_pending
    ON domain_event_outbox (available_at, created_at)
    WHERE status = 'PENDING';

CREATE INDEX IF NOT EXISTS idx_domain_outbox_expired
    ON domain_event_outbox (locked_until)
    WHERE status = 'PROCESSING';


-- 5. Durable publication state for both outbox sources.
CREATE TABLE IF NOT EXISTS event_publications (
    publication_id UUID PRIMARY KEY DEFAULT gen_random_uuid(),

    source_type VARCHAR(24) NOT NULL,
    source_event_id UUID NOT NULL,
    event_id UUID NOT NULL,

    stream_name VARCHAR(256) NULL,
    broker_message_id VARCHAR(64) NULL,

    topology_version INTEGER NOT NULL
        REFERENCES event_topologies(topology_version) ON DELETE RESTRICT,

    routing_revision BIGINT NOT NULL DEFAULT 1,

    status VARCHAR(16) NOT NULL DEFAULT 'PENDING',
    attempt_count INTEGER NOT NULL DEFAULT 0,
    available_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),

    locked_by VARCHAR(128) NULL,
    locked_until TIMESTAMPTZ NULL,
    lease_token UUID NULL,

    published_at TIMESTAMPTZ NULL,
    last_error TEXT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),

    CONSTRAINT ck_event_publications_source
        CHECK (source_type IN ('EXISTING_OUTBOX', 'DOMAIN_OUTBOX')),

    CONSTRAINT ck_event_publications_status
        CHECK (status IN ('PENDING', 'PROCESSING', 'PUBLISHED', 'DEAD')),

    CONSTRAINT ck_event_publications_revision
        CHECK (routing_revision >= 1),

    CONSTRAINT ck_event_publications_attempts
        CHECK (attempt_count >= 0),

    CONSTRAINT ck_event_publications_lease
        CHECK (
            (locked_by IS NULL AND locked_until IS NULL AND lease_token IS NULL)
            OR
            (locked_by IS NOT NULL AND locked_until IS NOT NULL AND lease_token IS NOT NULL)
        ),

    CONSTRAINT uq_event_publications_source
        UNIQUE (source_type, source_event_id),

    CONSTRAINT uq_event_publications_event
        UNIQUE (event_id)
);

CREATE INDEX IF NOT EXISTS idx_event_publications_pending
    ON event_publications (available_at, created_at)
    WHERE status = 'PENDING';

CREATE INDEX IF NOT EXISTS idx_event_publications_expired
    ON event_publications (locked_until)
    WHERE status = 'PROCESSING';

CREATE INDEX IF NOT EXISTS idx_event_publications_published_source
    ON event_publications (source_type, source_event_id)
    WHERE status = 'PUBLISHED';


-- 6. Durable consumer idempotency and processing leases.
CREATE TABLE IF NOT EXISTS event_consumer_receipts (
    receipt_id UUID PRIMARY KEY DEFAULT gen_random_uuid(),

    consumer_group VARCHAR(128) NOT NULL,
    event_id UUID NOT NULL,
    payload_hash CHAR(64) NOT NULL,

    status VARCHAR(16) NOT NULL DEFAULT 'PROCESSING',
    attempt_count INTEGER NOT NULL DEFAULT 1,

    locked_by VARCHAR(128) NULL,
    locked_until TIMESTAMPTZ NULL,
    lease_token UUID NULL,

    processed_at TIMESTAMPTZ NULL,
    last_error TEXT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),

    CONSTRAINT ck_event_receipts_status
        CHECK (status IN ('PROCESSING', 'PROCESSED', 'FAILED')),

    CONSTRAINT ck_event_receipts_hash
        CHECK (payload_hash ~ '^[a-f0-9]{64}$'),

    CONSTRAINT ck_event_receipts_attempts
        CHECK (attempt_count >= 1),

    CONSTRAINT ck_event_receipts_lease
        CHECK (
            (locked_by IS NULL AND locked_until IS NULL AND lease_token IS NULL)
            OR
            (locked_by IS NOT NULL AND locked_until IS NOT NULL AND lease_token IS NOT NULL)
        ),

    CONSTRAINT uq_event_consumer_receipt
        UNIQUE (consumer_group, event_id)
);

CREATE INDEX IF NOT EXISTS idx_event_receipts_recovery
    ON event_consumer_receipts (status, locked_until);



-- 7. Durable PostgreSQL dead-letter records.
CREATE TABLE IF NOT EXISTS event_dead_letters (
    dead_letter_id UUID PRIMARY KEY DEFAULT gen_random_uuid(),

    event_id UUID NOT NULL,
    source_stream VARCHAR(256) NOT NULL,
    source_message_id VARCHAR(64) NOT NULL,
    consumer_group VARCHAR(128) NOT NULL,

    failure_reason TEXT NOT NULL,
    payload_hash CHAR(64) NOT NULL,
    original_envelope JSONB NOT NULL,

    delivery_count INTEGER NOT NULL DEFAULT 1,

    status VARCHAR(16) NOT NULL DEFAULT 'PENDING',
    redrive_attempt_count INTEGER NOT NULL DEFAULT 0,

    locked_by VARCHAR(128) NULL,
    locked_until TIMESTAMPTZ NULL,
    lease_token UUID NULL,

    redriven_at TIMESTAMPTZ NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),

    CONSTRAINT ck_event_dlq_status
        CHECK (
            status IN (
                'PENDING',
                'REDRIVING',
                'REDRIVEN',
                'DISCARDED',
                'EXHAUSTED'
            )
        ),

    CONSTRAINT ck_event_dlq_hash
        CHECK (payload_hash ~ '^[a-f0-9]{64}$'),

    CONSTRAINT ck_event_dlq_envelope
        CHECK (jsonb_typeof(original_envelope) = 'object'),

    CONSTRAINT ck_event_dlq_counts
        CHECK (
            delivery_count >= 1
            AND redrive_attempt_count >= 0
        ),

    CONSTRAINT ck_event_dlq_lease
        CHECK (
            (locked_by IS NULL AND locked_until IS NULL AND lease_token IS NULL)
            OR
            (locked_by IS NOT NULL AND locked_until IS NOT NULL AND lease_token IS NOT NULL)
        ),

    CONSTRAINT uq_event_dlq_origin
        UNIQUE (
            source_stream,
            source_message_id,
            consumer_group
        )
);

CREATE INDEX IF NOT EXISTS idx_event_dlq_pending
    ON event_dead_letters (created_at)
    WHERE status = 'PENDING';

CREATE INDEX IF NOT EXISTS idx_event_dlq_expired
    ON event_dead_letters (locked_until)
    WHERE status = 'REDRIVING';

CREATE INDEX IF NOT EXISTS idx_event_dlq_exhausted
    ON event_dead_letters (updated_at)
    WHERE status = 'EXHAUSTED';


-- 8. Immutable archive for replay, audit, and source retention.
CREATE TABLE IF NOT EXISTS event_archive (
    archive_id UUID PRIMARY KEY DEFAULT gen_random_uuid(),

    source_type VARCHAR(24) NOT NULL,
    source_event_id UUID NOT NULL,
    event_id UUID NOT NULL,

    event_type VARCHAR(128) NOT NULL,
    event_scope VARCHAR(32) NOT NULL,
    producer VARCHAR(128) NOT NULL,

    order_id VARCHAR(128) NULL,
    aggregate_sequence BIGINT NULL,

    schema_version INTEGER NOT NULL,
    original_envelope JSONB NOT NULL,

    source_status VARCHAR(16) NOT NULL,
    occurred_at TIMESTAMPTZ NOT NULL,
    archived_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),

    CONSTRAINT ck_event_archive_source
        CHECK (source_type IN ('EXISTING_OUTBOX', 'DOMAIN_OUTBOX')),

    CONSTRAINT ck_event_archive_source_status
        CHECK (
            (source_type = 'EXISTING_OUTBOX' AND source_status = 'PROCESSED')
            OR
            (source_type = 'DOMAIN_OUTBOX' AND source_status = 'PUBLISHED')
        ),

    CONSTRAINT ck_event_archive_scope
        CHECK (event_scope IN ('ORDER_WORKFLOW', 'SYSTEM_DOMAIN')),

    CONSTRAINT ck_event_archive_schema
        CHECK (schema_version >= 1),

    CONSTRAINT ck_event_archive_envelope
        CHECK (jsonb_typeof(original_envelope) = 'object'),

    CONSTRAINT uq_event_archive_source
        UNIQUE (source_type, source_event_id),

    CONSTRAINT uq_event_archive_event
        UNIQUE (event_id)
);

CREATE INDEX IF NOT EXISTS idx_event_archive_order_sequence
    ON event_archive (order_id, aggregate_sequence)
    WHERE order_id IS NOT NULL;

CREATE INDEX IF NOT EXISTS idx_event_archive_occurred
    ON event_archive (occurred_at);

COMMIT;
