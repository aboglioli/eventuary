CREATE TABLE IF NOT EXISTS {events} (
    sequence INTEGER PRIMARY KEY AUTOINCREMENT,
    id TEXT NOT NULL UNIQUE,
    organization TEXT NOT NULL,
    namespace TEXT NOT NULL,
    topic TEXT NOT NULL,
    event_key TEXT NOT NULL,
    payload TEXT NOT NULL,
    content_type TEXT NOT NULL,
    metadata TEXT NOT NULL,
    partition_key TEXT,
    partition_hash INTEGER,
    partition_id INTEGER,
    partition_count INTEGER,
    partition_strategy TEXT,
    timestamp TEXT NOT NULL,
    schema_version INTEGER NOT NULL,
    spec_version INTEGER NOT NULL
);

DROP INDEX IF EXISTS idx_events_org_seq;
DROP INDEX IF EXISTS idx_events_org_ns_seq;
DROP INDEX IF EXISTS idx_events_org_topic_seq;
DROP INDEX IF EXISTS idx_events_timestamp;
DROP INDEX IF EXISTS idx_events_partition_count_id_sequence;
DROP INDEX IF EXISTS idx_events_org_ns_partition_count_id_sequence;

CREATE INDEX IF NOT EXISTS "{events_name}_org_seq_idx" ON {events} (organization, sequence);
CREATE INDEX IF NOT EXISTS "{events_name}_org_ns_seq_idx" ON {events} (organization, namespace, sequence);
CREATE INDEX IF NOT EXISTS "{events_name}_org_topic_seq_idx" ON {events} (organization, topic, sequence);
CREATE INDEX IF NOT EXISTS "{events_name}_timestamp_idx" ON {events} (timestamp);

CREATE INDEX IF NOT EXISTS "{events_name}_partition_count_id_sequence_idx"
ON {events} (partition_count, partition_id, sequence)
WHERE partition_id IS NOT NULL;

CREATE INDEX IF NOT EXISTS "{events_name}_org_ns_partition_count_id_sequence_idx"
ON {events} (organization, namespace, partition_count, partition_id, sequence)
WHERE partition_id IS NOT NULL;
