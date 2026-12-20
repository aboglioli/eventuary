CREATE TABLE IF NOT EXISTS {buffer_entries} (
    id        BIGSERIAL    PRIMARY KEY,
    event     JSONB        NOT NULL,
    cursor    JSONB        NOT NULL,
    pushed_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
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
        WHERE i.indrelid = '{buffer_entries}'::regclass
          AND c.relname IN (
              'idx_buffer_entries_pushed_at'
          )
    LOOP
        EXECUTE format(
            'ALTER INDEX %I.%I RENAME TO %I',
            legacy.schema,
            legacy.name,
            '{buffer_entries_name}_' || substr(legacy.name, length('idx_buffer_entries_') + 1) || '_idx'
        );
    END LOOP;
END $$;

CREATE INDEX IF NOT EXISTS "{buffer_entries_name}_pushed_at_idx" ON {buffer_entries} (pushed_at);
