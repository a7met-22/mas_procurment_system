-- 1. جدول الطلبات (إنشاء أو تحديث الأعمدة الدائمة لنظام الإصدارات والـ Outbox)
CREATE TABLE IF NOT EXISTS orders (
    order_id VARCHAR(128) PRIMARY KEY,
    project_reference_code VARCHAR(64) NULL,
    requester_telegram_id BIGINT NOT NULL,
    raw_text TEXT NOT NULL,
    order_payload JSONB NOT NULL DEFAULT '{}'::jsonb,
    orchestrator_meta JSONB NOT NULL DEFAULT '{}'::jsonb,
    status VARCHAR(32) NOT NULL DEFAULT 'NEW',
    order_revision BIGINT NOT NULL DEFAULT 1,
    last_aggregate_sequence BIGINT NOT NULL DEFAULT 0,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- ضمان وجود الأعمدة والقيود إذا كان جدول orders موجوداً مسبقاً
ALTER TABLE orders
    ADD COLUMN IF NOT EXISTS orchestrator_meta JSONB NOT NULL DEFAULT '{}'::jsonb,
    ADD COLUMN IF NOT EXISTS order_revision BIGINT NOT NULL DEFAULT 1,
    ADD COLUMN IF NOT EXISTS last_aggregate_sequence BIGINT NOT NULL DEFAULT 0;

DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'chk_orders_revision_positive') THEN
        ALTER TABLE orders ADD CONSTRAINT chk_orders_revision_positive CHECK (order_revision >= 1);
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'chk_orders_sequence_non_negative') THEN
        ALTER TABLE orders ADD CONSTRAINT chk_orders_sequence_non_negative CHECK (last_aggregate_sequence >= 0);
    END IF;
END $$;

CREATE INDEX IF NOT EXISTS idx_orders_project_ref ON orders (project_reference_code);
CREATE INDEX IF NOT EXISTS idx_orders_status ON orders (status);


-- 2. جدول خانات الوكلاء (بدون فهرس زائد على order_id لأن PK يبدأ به)
CREATE TABLE IF NOT EXISTS order_agent_slots (
    order_id VARCHAR(128) NOT NULL REFERENCES orders(order_id) ON DELETE RESTRICT,
    board_type VARCHAR(32) NOT NULL,
    slot_name VARCHAR(64) NOT NULL,
    agent_name VARCHAR(64) NOT NULL,
    slot_payload JSONB NOT NULL,
    slot_revision BIGINT NOT NULL DEFAULT 1,
    produced_at_order_revision BIGINT NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),

    PRIMARY KEY (order_id, board_type, slot_name),
    CONSTRAINT chk_slots_board_type CHECK (board_type IN ('orchestrator', 'procurement', 'accounting')),
    CONSTRAINT chk_slots_revision_positive CHECK (slot_revision > 0),
    CONSTRAINT chk_slots_produced_rev_positive CHECK (produced_at_order_revision > 0)
);


-- 3. جدول منع التكرار الدائم (Idempotency Store)
CREATE TABLE IF NOT EXISTS processed_idempotency_records (
    idempotency_key VARCHAR(64) PRIMARY KEY,
    order_id VARCHAR(128) NOT NULL REFERENCES orders(order_id) ON DELETE RESTRICT,
    operation_type VARCHAR(32) NOT NULL,
    payload_hash VARCHAR(64) NOT NULL,
    schema_version INTEGER NOT NULL DEFAULT 1,
    result_snapshot JSONB NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),

    CONSTRAINT chk_idempotency_op_type CHECK (operation_type IN ('ORDER_UPDATE', 'AGENT_SLOT_COMMIT')),
    CONSTRAINT chk_idempotency_schema_ver CHECK (schema_version >= 1),
    CONSTRAINT chk_idempotency_key_sha256 CHECK (idempotency_key ~ '^[0-9a-f]{64}$'),
    CONSTRAINT chk_idempotency_hash_sha256 CHECK (payload_hash ~ '^[0-9a-f]{64}$')

);

CREATE INDEX IF NOT EXISTS idx_idempotency_order_id ON processed_idempotency_records (order_id);
CREATE INDEX IF NOT EXISTS idx_idempotency_created_at ON processed_idempotency_records (created_at);


-- 4. جدول صندوق الصادر (Outbox Events - الفهرس يُثبّت بعد اعتماد استعلام OutboxRelay)
CREATE TABLE IF NOT EXISTS outbox_events (
    event_id UUID PRIMARY KEY,
    order_id VARCHAR(128) NOT NULL REFERENCES orders(order_id) ON DELETE RESTRICT,
    aggregate_sequence BIGINT NOT NULL,
    order_revision BIGINT NOT NULL,
    slot_revision BIGINT NULL,
    event_type VARCHAR(32) NOT NULL,
    payload JSONB NOT NULL,
    status VARCHAR(16) NOT NULL DEFAULT 'PENDING',
    attempt_count INTEGER NOT NULL DEFAULT 0,
    available_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    locked_by VARCHAR(128) NULL,
    locked_until TIMESTAMPTZ NULL,
    processed_at TIMESTAMPTZ NULL,
    last_error TEXT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),

    CONSTRAINT uq_outbox_order_sequence UNIQUE (order_id, aggregate_sequence),
    CONSTRAINT chk_outbox_sequence_positive CHECK (aggregate_sequence >= 1),
    CONSTRAINT chk_outbox_order_rev_positive CHECK (order_revision >= 1),
    CONSTRAINT chk_outbox_slot_rev_positive CHECK (slot_revision IS NULL OR slot_revision >= 1),
    CONSTRAINT chk_outbox_event_type CHECK (event_type IN ('ORDER_UPDATED', 'AGENT_SLOT_COMMITTED')),
    CONSTRAINT chk_outbox_status CHECK (status IN ('PENDING', 'PROCESSING', 'PROCESSED', 'DEAD')),
    CONSTRAINT chk_outbox_attempt_non_negative CHECK (attempt_count >= 0)
);
