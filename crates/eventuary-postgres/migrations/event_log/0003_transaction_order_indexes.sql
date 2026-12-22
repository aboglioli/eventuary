CREATE INDEX IF NOT EXISTS idx_events_tx_sequence ON {events} (tx_id, sequence);
CREATE INDEX IF NOT EXISTS idx_events_org_tx_sequence ON {events} (organization, tx_id, sequence);
CREATE INDEX IF NOT EXISTS idx_events_org_topic_tx_sequence ON {events} (organization, topic, tx_id, sequence);
CREATE INDEX IF NOT EXISTS idx_events_org_namespace_tx_sequence ON {events} (organization, namespace, tx_id, sequence);
CREATE INDEX IF NOT EXISTS idx_events_org_namespace_key_tx_sequence ON {events} (organization, namespace, event_key, tx_id, sequence);

CREATE INDEX IF NOT EXISTS idx_events_partition_count_id_tx_sequence
ON {events} (partition_count, partition_id, tx_id, sequence)
WHERE partition_id IS NOT NULL;

CREATE INDEX IF NOT EXISTS idx_events_org_ns_partition_count_id_tx_sequence
ON {events} (organization, namespace, partition_count, partition_id, tx_id, sequence)
WHERE partition_id IS NOT NULL;
