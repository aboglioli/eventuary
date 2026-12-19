ALTER TABLE {events} ADD COLUMN IF NOT EXISTS tx_id BIGINT NOT NULL DEFAULT 0;
ALTER TABLE {events} ALTER COLUMN tx_id SET DEFAULT (pg_current_xact_id()::text::bigint);
