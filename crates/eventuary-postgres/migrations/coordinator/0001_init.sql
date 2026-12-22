CREATE TABLE IF NOT EXISTS {consumers} (
    consumer_group_id TEXT NOT NULL,
    stream_id         TEXT NOT NULL,
    owner_id          TEXT NOT NULL,
    lease_until       TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (consumer_group_id, stream_id, owner_id)
);

-- Earlier releases gave these indexes the same names whatever the table was called.
DO $$
DECLARE
    legacy record;
BEGIN
    FOR legacy IN
        SELECT n.nspname AS schema, c.relname AS name
        FROM pg_index i
        JOIN pg_class c ON c.oid = i.indexrelid
        JOIN pg_namespace n ON n.oid = c.relnamespace
        WHERE i.indrelid = '{consumers}'::regclass
          AND c.relname IN (
              'idx_event_stream_consumers_group_stream_lease'
          )
    LOOP
        EXECUTE format(
            'ALTER INDEX %I.%I RENAME TO %I',
            legacy.schema,
            legacy.name,
            '{consumers_name}_' || substr(legacy.name, length('idx_event_stream_consumers_') + 1) || '_idx'
        );
    END LOOP;
END $$;

CREATE INDEX IF NOT EXISTS "{consumers_name}_group_stream_lease_idx"
ON {consumers} (consumer_group_id, stream_id, lease_until);

CREATE TABLE IF NOT EXISTS {partitions} (
    consumer_group_id   TEXT        NOT NULL,
    stream_id           TEXT        NOT NULL,
    partition_id        BIGINT      NOT NULL,
    partition_count     BIGINT      NULL,
    owner_id            TEXT        NULL,
    checkpoint_sequence BIGINT      NOT NULL DEFAULT 0,
    generation          BIGINT      NOT NULL DEFAULT 0,
    lease_until         TIMESTAMPTZ NULL,
    PRIMARY KEY (consumer_group_id, stream_id, partition_id)
);

-- Earlier releases gave these indexes the same names whatever the table was called.
DO $$
DECLARE
    legacy record;
BEGIN
    FOR legacy IN
        SELECT n.nspname AS schema, c.relname AS name
        FROM pg_index i
        JOIN pg_class c ON c.oid = i.indexrelid
        JOIN pg_namespace n ON n.oid = c.relnamespace
        WHERE i.indrelid = '{partitions}'::regclass
          AND c.relname IN (
              'idx_event_stream_partitions_group_stream_owner',
              'idx_event_stream_partitions_group_stream_count'
          )
    LOOP
        EXECUTE format(
            'ALTER INDEX %I.%I RENAME TO %I',
            legacy.schema,
            legacy.name,
            '{partitions_name}_' || substr(legacy.name, length('idx_event_stream_partitions_') + 1) || '_idx'
        );
    END LOOP;
END $$;

CREATE INDEX IF NOT EXISTS "{partitions_name}_group_stream_owner_idx"
ON {partitions} (consumer_group_id, stream_id, owner_id);

CREATE INDEX IF NOT EXISTS "{partitions_name}_group_stream_count_idx"
ON {partitions} (consumer_group_id, stream_id, partition_count, partition_id);
