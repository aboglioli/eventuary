CREATE TABLE IF NOT EXISTS {buffer_claims} (
    id              BIGSERIAL    PRIMARY KEY,
    event           JSONB        NOT NULL,
    claimed_by      TEXT         NULL,
    attempts        INT          NOT NULL DEFAULT 0,
    claimed_until   TIMESTAMPTZ  NULL,
    created_at      TIMESTAMPTZ  NOT NULL DEFAULT NOW()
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
        WHERE i.indrelid = '{buffer_claims}'::regclass
          AND c.relname IN (
              'idx_buffer_claims_pending',
              'idx_buffer_claims_visibility'
          )
    LOOP
        EXECUTE format(
            'ALTER INDEX %I.%I RENAME TO %I',
            legacy.schema,
            legacy.name,
            '{buffer_claims_name}_' || substr(legacy.name, length('idx_buffer_claims_') + 1) || '_idx'
        );
    END LOOP;
END $$;

CREATE INDEX IF NOT EXISTS "{buffer_claims_name}_pending_idx"
ON {buffer_claims} (claimed_until, id)
WHERE claimed_by IS NULL OR claimed_until IS NULL;

CREATE INDEX IF NOT EXISTS "{buffer_claims_name}_visibility_idx"
ON {buffer_claims} (claimed_until)
WHERE claimed_by IS NOT NULL;
