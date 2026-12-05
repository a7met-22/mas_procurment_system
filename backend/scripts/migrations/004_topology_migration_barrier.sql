
BEGIN;

-- Fail closed if an older migration is still in progress.
DO $$
BEGIN
    IF EXISTS (
        SELECT 1
        FROM event_order_routes
        WHERE migration_state = 'MIGRATING'
    ) THEN
        RAISE EXCEPTION
            'Cannot apply migration 004: active order route migrations require reconciliation';
    END IF;
END;
$$;

ALTER TABLE event_order_routes
    DROP CONSTRAINT ck_event_routes_migration_metadata,
    DROP CONSTRAINT ck_event_routes_barrier;

ALTER TABLE event_order_routes
    DROP COLUMN previous_topology_version,
    DROP COLUMN previous_shard_index,
    DROP COLUMN migration_barrier_sequence;

ALTER TABLE event_order_routes
    ADD COLUMN target_topology_version INTEGER NULL
        REFERENCES event_topologies(topology_version) ON DELETE RESTRICT,
    ADD COLUMN target_shard_index SMALLINT NULL,
    ADD COLUMN migration_barrier_sequence BIGINT NULL,
    ADD COLUMN migration_id UUID NULL
        REFERENCES event_topology_migrations(migration_id) ON DELETE RESTRICT;

ALTER TABLE event_order_routes
    ADD CONSTRAINT ck_event_routes_target_shard
        CHECK (target_shard_index IS NULL OR target_shard_index >= 0),

    ADD CONSTRAINT ck_event_routes_barrier
        CHECK (
            migration_barrier_sequence IS NULL
            OR migration_barrier_sequence >= 0
        ),

    ADD CONSTRAINT ck_event_routes_migration_metadata
        CHECK (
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
        );

CREATE INDEX IF NOT EXISTS idx_event_order_routes_migration
    ON event_order_routes (migration_id)
    WHERE migration_state = 'MIGRATING';

COMMIT;
