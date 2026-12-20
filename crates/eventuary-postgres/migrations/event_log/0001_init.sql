CREATE TABLE IF NOT EXISTS {events} (
    sequence BIGSERIAL PRIMARY KEY,
    id UUID NOT NULL UNIQUE,
    organization TEXT NOT NULL,
    namespace TEXT NOT NULL,
    topic TEXT NOT NULL,
    event_key TEXT NOT NULL,
    payload JSONB NOT NULL,
    content_type TEXT NOT NULL,
    metadata JSONB NOT NULL,
    partition_key TEXT,
    partition_hash BIGINT,
    partition_id BIGINT,
    partition_count BIGINT,
    partition_strategy TEXT,
    timestamp TIMESTAMPTZ NOT NULL,
    schema_version INTEGER NOT NULL,
    spec_version INTEGER NOT NULL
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
        WHERE i.indrelid = '{events}'::regclass
          AND c.relname IN (
              'idx_events_timestamp',
              'idx_events_tx_sequence',
              'idx_events_org_tx_sequence',
              'idx_events_org_topic_tx_sequence',
              'idx_events_org_namespace_tx_sequence',
              'idx_events_org_namespace_key_tx_sequence',
              'idx_events_partition_count_id_tx_sequence',
              'idx_events_org_ns_partition_count_id_tx_sequence'
          )
    LOOP
        EXECUTE format(
            'ALTER INDEX %I.%I RENAME TO %I',
            legacy.schema,
            legacy.name,
            '{events_name}_' || substr(legacy.name, length('idx_events_') + 1) || '_idx'
        );
    END LOOP;
END $$;

CREATE INDEX IF NOT EXISTS "{events_name}_timestamp_idx" ON {events} (timestamp);
