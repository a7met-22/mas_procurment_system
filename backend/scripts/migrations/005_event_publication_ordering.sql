
BEGIN;

-- 1. Add per-order ordering metadata.
ALTER TABLE event_publications
    ADD COLUMN order_id VARCHAR(128) NULL,
    ADD COLUMN aggregate_sequence BIGINT NULL;

-- 2. Backfill existing ORDER_WORKFLOW publications.
-- Prefer the live source outbox, then fall back to the immutable archive.
UPDATE event_publications AS publication
SET
    order_id = COALESCE(
        (
            SELECT source.order_id
            FROM outbox_events AS source
            WHERE source.event_id = publication.source_event_id
        ),
        (
            SELECT archive.order_id
            FROM event_archive AS archive
            WHERE archive.source_type = 'EXISTING_OUTBOX'
              AND archive.source_event_id = publication.source_event_id
        )
    ),
    aggregate_sequence = COALESCE(
        (
            SELECT source.aggregate_sequence
            FROM outbox_events AS source
            WHERE source.event_id = publication.source_event_id
        ),
        (
            SELECT archive.aggregate_sequence
            FROM event_archive AS archive
            WHERE archive.source_type = 'EXISTING_OUTBOX'
              AND archive.source_event_id = publication.source_event_id
        )
    )
WHERE publication.source_type = 'EXISTING_OUTBOX';

-- 3. Fail closed if an existing publication cannot be reconciled.
DO $$
BEGIN
    IF EXISTS (
        SELECT 1
        FROM event_publications
        WHERE source_type = 'EXISTING_OUTBOX'
          AND (order_id IS NULL OR aggregate_sequence IS NULL)
    ) THEN
        RAISE EXCEPTION
            'Migration 005 aborted: existing ORDER_WORKFLOW publications could not be reconciled';
    END IF;

    IF EXISTS (
        SELECT 1
        FROM event_publications
        WHERE source_type = 'DOMAIN_OUTBOX'
          AND (order_id IS NOT NULL OR aggregate_sequence IS NOT NULL)
    ) THEN
        RAISE EXCEPTION
            'Migration 005 aborted: DOMAIN_OUTBOX publication contains order metadata';
    END IF;
END;
$$;

-- 4. Add the order foreign key.
ALTER TABLE event_publications
    ADD CONSTRAINT fk_event_publications_order
        FOREIGN KEY (order_id)
        REFERENCES orders(order_id)
        ON DELETE RESTRICT;

-- 5. Enforce source-specific ordering metadata.
ALTER TABLE event_publications
    ADD CONSTRAINT ck_event_publications_order_sequence
        CHECK (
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
        );

-- 6. Prevent duplicate publication records for an order sequence.
CREATE UNIQUE INDEX uq_event_publications_order_sequence
    ON event_publications (order_id, aggregate_sequence)
    WHERE source_type = 'EXISTING_OUTBOX';

-- 7. Support ordered publication claims and recovery.
CREATE INDEX idx_event_publications_order_pending
    ON event_publications (
        order_id,
        aggregate_sequence,
        available_at
    )
    WHERE source_type = 'EXISTING_OUTBOX'
      AND status IN ('PENDING', 'PROCESSING');

COMMIT;
