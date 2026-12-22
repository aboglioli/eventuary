CREATE INDEX IF NOT EXISTS "{events_name}_tx_sequence_idx" ON {events} (tx_id, sequence);
CREATE INDEX IF NOT EXISTS "{events_name}_org_tx_sequence_idx" ON {events} (organization, tx_id, sequence);
CREATE INDEX IF NOT EXISTS "{events_name}_org_topic_tx_sequence_idx" ON {events} (organization, topic, tx_id, sequence);
CREATE INDEX IF NOT EXISTS "{events_name}_org_namespace_tx_sequence_idx" ON {events} (organization, namespace, tx_id, sequence);
CREATE INDEX IF NOT EXISTS "{events_name}_org_namespace_key_tx_sequence_idx" ON {events} (organization, namespace, event_key, tx_id, sequence);

CREATE INDEX IF NOT EXISTS "{events_name}_partition_count_id_tx_sequence_idx"
ON {events} (partition_count, partition_id, tx_id, sequence)
WHERE partition_id IS NOT NULL;

CREATE INDEX IF NOT EXISTS "{events_name}_org_ns_partition_count_id_tx_sequence_idx"
ON {events} (organization, namespace, partition_count, partition_id, tx_id, sequence)
WHERE partition_id IS NOT NULL;
