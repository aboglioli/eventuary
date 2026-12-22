DO $$
DECLARE
    obsolete regclass;
BEGIN
    FOR obsolete IN
        SELECT i.indexrelid::regclass
        FROM pg_index i
        JOIN pg_class c ON c.oid = i.indexrelid
        WHERE i.indrelid = '{events}'::regclass
          AND c.relname IN (
              'idx_events_org_sequence',
              'idx_events_org_topic_sequence',
              'idx_events_org_namespace_sequence',
              'idx_events_org_namespace_key_sequence',
              'idx_events_partition_count_id_sequence',
              'idx_events_org_ns_partition_count_id_sequence'
          )
    LOOP
        EXECUTE format('DROP INDEX %s', obsolete);
    END LOOP;
END $$;
