use eventuary_core::{Error, Result};

use crate::migration::{Migration, SqliteSchema, migrations};
use crate::relation::SqliteRelationName;

pub(crate) const EVENT_LOG_MIGRATIONS: &[Migration] = migrations!("event_log": "0001_init");

pub(crate) fn schema(events_relation: &SqliteRelationName) -> SqliteSchema {
    SqliteSchema::new(EVENT_LOG_MIGRATIONS, &[("{events}", events_relation)])
}

pub(crate) fn decode_version(value: i64) -> Result<u32> {
    u32::try_from(value).map_err(|e| Error::Serialization(format!("decode version {value}: {e}")))
}

#[cfg(test)]
mod tests {
    use rusqlite::Connection;

    use super::*;

    #[test]
    fn schema_orders_required_key_after_topic() {
        let sql = schema(&SqliteRelationName::new("events").unwrap()).sql();
        let normalized = sql
            .replace(',', " ")
            .split_whitespace()
            .collect::<Vec<_>>()
            .join(" ");
        let id = normalized.find("id TEXT NOT NULL UNIQUE").unwrap();
        let organization = normalized.find("organization TEXT NOT NULL").unwrap();
        let namespace = normalized.find("namespace TEXT NOT NULL").unwrap();
        let topic = normalized.find("topic TEXT NOT NULL").unwrap();
        let key = normalized.find("event_key TEXT NOT NULL").unwrap();
        let payload = normalized.find("payload TEXT NOT NULL").unwrap();
        assert!(id < organization);
        assert!(organization < namespace);
        assert!(namespace < topic);
        assert!(topic < key);
        assert!(key < payload);
    }

    #[test]
    fn the_events_table_keeps_partitioning_before_time_and_versions() {
        let conn = Connection::open_in_memory().unwrap();
        schema(&SqliteRelationName::new("events").unwrap())
            .apply(&conn)
            .unwrap();

        let mut statement = conn.prepare("PRAGMA table_info(\"events\")").unwrap();
        let columns: Vec<String> = statement
            .query_map([], |row| row.get::<_, String>(1))
            .unwrap()
            .map(|name| name.unwrap())
            .collect();

        assert_eq!(
            columns,
            [
                "sequence",
                "id",
                "organization",
                "namespace",
                "topic",
                "event_key",
                "payload",
                "content_type",
                "metadata",
                "partition_key",
                "partition_hash",
                "partition_id",
                "partition_count",
                "partition_strategy",
                "timestamp",
                "schema_version",
                "spec_version",
            ]
        );
    }

    #[test]
    fn schema_sql_contains_events_table() {
        let sql = schema(&SqliteRelationName::new("events").unwrap()).sql();
        assert!(sql.contains("CREATE TABLE IF NOT EXISTS \"events\""));
    }
}
