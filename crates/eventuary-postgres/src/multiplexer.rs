//! PostgreSQL [`MultiplexerStore`] implementation.
//!
//! Records `(event_id, subscriber_id)` completion rows in the
//! configured relation. `mark_completed` uses
//! `INSERT ... ON CONFLICT DO NOTHING` so concurrent or redelivered
//! calls converge without conflict.

use std::sync::Arc;

use sqlx::{AssertSqlSafe, PgPool};

use eventuary_core::Result;
use eventuary_core::io::handler::{MultiplexerKey, MultiplexerStore};

use crate::error::store;
use crate::migration::{Migration, PgSchema, migrations};
use crate::relation::PgRelationName;

pub(crate) const MULTIPLEXER_STORE_MIGRATIONS: &[Migration] =
    migrations!("multiplexer": "0001_init");

#[derive(Debug, Clone)]
pub struct PgMultiplexerStoreConfig {
    pub relation: PgRelationName,
}

impl Default for PgMultiplexerStoreConfig {
    fn default() -> Self {
        Self {
            relation: PgRelationName::new("multiplexer_completions")
                .expect("default multiplexer relation"),
        }
    }
}

#[derive(Clone)]
pub struct PgMultiplexerStore {
    pool: PgPool,
    relation: Arc<String>,
}

impl PgMultiplexerStore {
    pub fn new(pool: PgPool, config: PgMultiplexerStoreConfig) -> Self {
        Self {
            pool,
            relation: Arc::new(config.relation.render()),
        }
    }

    pub async fn connect(pool: PgPool, config: PgMultiplexerStoreConfig) -> Result<Self> {
        Self::prepare_schema(&pool, &config).await?;
        Ok(Self::new(pool, config))
    }

    /// The tables this component owns and the migrations that build them.
    pub fn schema(config: &PgMultiplexerStoreConfig) -> PgSchema {
        PgSchema::new(
            MULTIPLEXER_STORE_MIGRATIONS,
            &[("{multiplexer_completions}", &config.relation)],
        )
    }

    pub async fn prepare_schema(pool: &PgPool, config: &PgMultiplexerStoreConfig) -> Result<()> {
        Self::schema(config).apply(pool).await
    }

    pub fn schema_sql(config: &PgMultiplexerStoreConfig) -> String {
        Self::schema(config).sql()
    }
}

impl MultiplexerStore for PgMultiplexerStore {
    async fn is_completed(&self, key: &MultiplexerKey) -> Result<bool> {
        let event_id = key.event_id.to_string();
        let sql = format!(
            "SELECT 1 FROM {relation} \
             WHERE event_id = $1::uuid AND subscriber_id = $2",
            relation = self.relation
        );
        let row = sqlx::query(AssertSqlSafe(sql))
            .bind(event_id)
            .bind(key.subscriber_id.as_str())
            .fetch_optional(&self.pool)
            .await
            .map_err(store)?;
        Ok(row.is_some())
    }

    async fn mark_completed(&self, key: &MultiplexerKey) -> Result<()> {
        let event_id = key.event_id.to_string();
        let sql = format!(
            "INSERT INTO {relation} (event_id, subscriber_id) \
             VALUES ($1::uuid, $2) \
             ON CONFLICT (event_id, subscriber_id) DO NOTHING",
            relation = self.relation
        );
        sqlx::query(AssertSqlSafe(sql))
            .bind(event_id)
            .bind(key.subscriber_id.as_str())
            .execute(&self.pool)
            .await
            .map_err(store)?;
        Ok(())
    }
}

#[cfg(test)]
mod schema_tests {
    use super::*;

    #[test]
    fn schema_sql_contains_expected_table() {
        let sql = PgMultiplexerStore::schema_sql(&PgMultiplexerStoreConfig::default());
        assert!(sql.contains("CREATE TABLE IF NOT EXISTS \"multiplexer_completions\""));
    }
}
