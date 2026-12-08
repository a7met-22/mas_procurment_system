



-- فهرس مركب لتسريع استعلام الجسر (existing_outbox_bridge.py) عند البحث عن أقدم الأحداث غير المنقولة
-- يمكّن PostgreSQL من القراءة المباشرة من الفهرس (Index-Only Scan) دون مسح جدول outbox_events بالكامل

-- 1. فهرس مركب لتسريع استعلام الجسر (existing_outbox_bridge.py) عند البحث عن أقدم الأحداث غير المنقولة
CREATE INDEX IF NOT EXISTS idx_outbox_events_created_at_order
    ON outbox_events (created_at ASC, order_id);

-- 2. أعمدة تتبع حالة الجسر والتأجيل الذكي (Exponential Backoff) لكل طلب
ALTER TABLE event_order_routes
    ADD COLUMN IF NOT EXISTS bridge_attempt_count INTEGER NOT NULL DEFAULT 0,
    ADD COLUMN IF NOT EXISTS bridge_available_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    ADD COLUMN IF NOT EXISTS bridge_last_error TEXT NULL;

DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM pg_constraint WHERE conname = 'ck_event_routes_bridge_attempts'
    ) THEN
        ALTER TABLE event_order_routes
            ADD CONSTRAINT ck_event_routes_bridge_attempts
            CHECK (bridge_attempt_count >= 0);
    END IF;
END $$;

-- 3. فهرس لتسريع تصفية الطلبات الجاهزة للنقل
CREATE INDEX IF NOT EXISTS idx_event_order_routes_bridge_ready
    ON event_order_routes (bridge_attempt_count, bridge_available_at);
