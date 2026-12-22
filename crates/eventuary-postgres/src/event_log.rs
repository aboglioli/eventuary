use eventuary_core::{Error, Result};

use crate::migration::{Migration, PgSchema, migrations};
use crate::relation::PgRelationName;

pub(crate) const EVENT_LOG_MIGRATIONS: &[Migration] = migrations!("event_log": "0001_init", "0002_transaction_order", "0003_transaction_order_indexes", "0004_drop_sequence_indexes");

pub(crate) fn schema(events_relation: &PgRelationName) -> PgSchema {
    PgSchema::new(EVENT_LOG_MIGRATIONS, &[("{events}", events_relation)])
}

pub(crate) fn decode_version(value: i32) -> Result<u32> {
    u32::try_from(value).map_err(|e| Error::Serialization(format!("decode version {value}: {e}")))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn schema_orders_required_key_after_topic() {
        let sql = schema(&PgRelationName::new("events").unwrap()).sql();
        let normalized = sql
            .replace(',', " ")
            .split_whitespace()
            .collect::<Vec<_>>()
            .join(" ");
        let id = normalized.find("id UUID NOT NULL UNIQUE").unwrap();
        let organization = normalized.find("organization TEXT NOT NULL").unwrap();
        let namespace = normalized.find("namespace TEXT NOT NULL").unwrap();
        let topic = normalized.find("topic TEXT NOT NULL").unwrap();
        let key = normalized.find("event_key TEXT NOT NULL").unwrap();
        let payload = normalized.find("payload JSONB NOT NULL").unwrap();
        assert!(id < organization);
        assert!(organization < namespace);
        assert!(namespace < topic);
        assert!(topic < key);
        assert!(key < payload);
    }

    #[test]
    fn schema_sql_contains_events_table() {
        let sql = schema(&PgRelationName::new("events").unwrap()).sql();
        assert!(sql.contains("CREATE TABLE IF NOT EXISTS \"events\""));
    }

    #[test]
    fn schema_sql_creates_configured_schema() {
        let sql = schema(&PgRelationName::new("eventuary.events").unwrap()).sql();
        assert!(sql.contains("CREATE SCHEMA IF NOT EXISTS \"eventuary\""));
        assert!(sql.contains("CREATE TABLE IF NOT EXISTS \"eventuary\".\"events\""));
    }
}
