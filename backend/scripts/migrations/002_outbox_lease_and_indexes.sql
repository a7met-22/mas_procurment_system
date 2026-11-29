-- إضافة lease_token لحماية ملكية الاستحواذ (Fencing)
ALTER TABLE outbox_events
    ADD COLUMN IF NOT EXISTS lease_token UUID NULL;

-- فهرس جزئي للأحداث الجديدة الجاهزة للتنفيذ
CREATE INDEX IF NOT EXISTS idx_outbox_pending_ready
    ON outbox_events (available_at, order_id, aggregate_sequence)
    WHERE status = 'PENDING';

-- فهرس جزئي للأحداث التي انتهت مدة إيجارها (Lease Expired)
CREATE INDEX IF NOT EXISTS idx_outbox_processing_expired
    ON outbox_events (locked_until, order_id, aggregate_sequence)
    WHERE status = 'PROCESSING';
