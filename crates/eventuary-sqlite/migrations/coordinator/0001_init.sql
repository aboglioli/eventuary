CREATE TABLE IF NOT EXISTS {consumers} (
    consumer_group_id TEXT NOT NULL,
    stream_id         TEXT NOT NULL,
    owner_id          TEXT NOT NULL,
    lease_until       TEXT NOT NULL,
    PRIMARY KEY (consumer_group_id, stream_id, owner_id)
);

DROP INDEX IF EXISTS idx_event_stream_consumers_group_stream_lease;

CREATE INDEX IF NOT EXISTS "{consumers_name}_group_stream_lease_idx"
ON {consumers} (consumer_group_id, stream_id, lease_until);

CREATE TABLE IF NOT EXISTS {partitions} (
    consumer_group_id   TEXT    NOT NULL,
    stream_id           TEXT    NOT NULL,
    partition_id        INTEGER NOT NULL,
    partition_count     INTEGER NULL,
    owner_id            TEXT    NULL,
    checkpoint_sequence INTEGER NOT NULL DEFAULT 0,
    generation          INTEGER NOT NULL DEFAULT 0,
    lease_until         TEXT    NULL,
    PRIMARY KEY (consumer_group_id, stream_id, partition_id)
);

DROP INDEX IF EXISTS idx_event_stream_partitions_group_stream_owner;
DROP INDEX IF EXISTS idx_event_stream_partitions_group_stream_count;

CREATE INDEX IF NOT EXISTS "{partitions_name}_group_stream_owner_idx"
ON {partitions} (consumer_group_id, stream_id, owner_id);

CREATE INDEX IF NOT EXISTS "{partitions_name}_group_stream_count_idx"
ON {partitions} (consumer_group_id, stream_id, partition_count, partition_id);
