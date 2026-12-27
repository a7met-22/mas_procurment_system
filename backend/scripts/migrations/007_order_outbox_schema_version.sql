BEGIN;

ALTER TABLE outbox_events
    ADD COLUMN IF NOT EXISTS schema_version INTEGER NOT NULL DEFAULT 1;

DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1
        FROM pg_constraint
        WHERE conname = 'chk_outbox_schema_version'
          AND conrelid = 'outbox_events'::regclass
    ) THEN
        ALTER TABLE outbox_events
            ADD CONSTRAINT chk_outbox_schema_version
            CHECK (schema_version >= 1);
    END IF;
END
$$;

COMMIT;