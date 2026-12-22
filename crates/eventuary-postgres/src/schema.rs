use std::collections::HashSet;

use sqlx::{Acquire, AssertSqlSafe, PgConnection, PgPool};

use eventuary_core::{Error, Result};

use crate::error::store;
use crate::relation::PgRelationName;

const LEDGER_TABLE: &str = "eventuary_migrations";

const SCHEMA_LOCK_KEY: i64 = 0x6576_656e_7475_6172;

/// One step of a component's schema. `sql` must be idempotent: it also runs on a database
/// whose tables predate the ledger, and again after its tables were dropped.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct Migration {
    pub(crate) name: &'static str,
    pub(crate) sql: &'static str,
}

#[derive(Clone, Copy, Debug)]
pub(crate) struct RelationReplacement<'a> {
    pub(crate) token: &'static str,
    pub(crate) relation: &'a PgRelationName,
}

pub(crate) fn render_migration_sql(
    migration: &Migration,
    replacements: &[RelationReplacement<'_>],
) -> String {
    let mut sql = migration.sql.to_owned();
    for replacement in replacements {
        sql = sql.replace(replacement.token, &replacement.relation.render());
    }
    sql
}

pub(crate) fn render_schema_sql(
    migrations: &[Migration],
    replacements: &[RelationReplacement<'_>],
) -> String {
    let mut sql = render_schema_creation_sql(replacements);
    for migration in migrations {
        sql.push_str(&render_migration_sql(migration, replacements));
        if !sql.ends_with('\n') {
            sql.push('\n');
        }
    }
    sql
}

fn render_schema_creation_sql(replacements: &[RelationReplacement<'_>]) -> String {
    let mut sql = String::new();
    let mut seen = HashSet::new();
    for replacement in replacements {
        let Some(schema) = replacement.relation.schema() else {
            continue;
        };
        if seen.insert(schema) {
            sql.push_str(&format!("CREATE SCHEMA IF NOT EXISTS \"{schema}\";\n"));
        }
    }
    sql
}

/// Applies the migrations the ledger does not list yet, each in its own transaction
/// together with its ledger row. The ledger is the table `eventuary_migrations`, in the
/// schema of the component's first relation.
pub(crate) async fn apply_schema(
    pool: &PgPool,
    migrations: &[Migration],
    replacements: &[RelationReplacement<'_>],
) -> Result<()> {
    let mut conn = pool.acquire().await.map_err(store)?;
    let ledger = Ledger::new(replacements)?;
    let applied = ledger.applied(&mut conn).await?;
    if migrations.iter().all(|m| applied.contains(m.name)) {
        return Ok(());
    }
    ledger.prepare(&mut conn, replacements).await?;
    for migration in migrations {
        ledger.apply(&mut conn, migration, replacements).await?;
    }
    Ok(())
}

struct Ledger {
    table: PgRelationName,
    relations: Vec<String>,
    component: String,
}

impl Ledger {
    fn new(replacements: &[RelationReplacement<'_>]) -> Result<Self> {
        let schema = replacements.first().and_then(|r| r.relation.schema());
        let table = match schema {
            Some(schema) => PgRelationName::new(format!("{schema}.{LEDGER_TABLE}"))?,
            None => PgRelationName::new(LEDGER_TABLE)?,
        };
        let component = replacements
            .iter()
            .map(|r| match r.relation.schema() {
                Some(other) if Some(other) != schema => format!("{other}.{}", r.relation.table()),
                _ => r.relation.table().to_owned(),
            })
            .collect::<Vec<_>>()
            .join(",");
        Ok(Self {
            table,
            relations: replacements.iter().map(|r| r.relation.render()).collect(),
            component,
        })
    }

    async fn applied(&self, conn: &mut PgConnection) -> Result<HashSet<String>> {
        let mut expected = self.relations.clone();
        expected.push(self.table.render());
        if !all_exist(conn, &expected).await? {
            return Ok(HashSet::new());
        }
        let names: Vec<String> = sqlx::query_scalar(AssertSqlSafe(format!(
            "SELECT name FROM {} WHERE relations = $1",
            self.table.render()
        )))
        .bind(&self.component)
        .fetch_all(conn)
        .await
        .map_err(store)?;
        Ok(names.into_iter().collect())
    }

    async fn prepare(
        &self,
        conn: &mut PgConnection,
        replacements: &[RelationReplacement<'_>],
    ) -> Result<()> {
        let table = self.table.render();
        let mut tx = conn.begin().await.map_err(store)?;
        lock_schema(&mut tx).await?;
        sqlx::raw_sql(AssertSqlSafe(format!(
            "{}CREATE TABLE IF NOT EXISTS {table} (\
                 relations TEXT NOT NULL, \
                 name TEXT NOT NULL, \
                 applied_at TIMESTAMPTZ NOT NULL DEFAULT now(), \
                 PRIMARY KEY (relations, name)\
             )",
            render_schema_creation_sql(replacements)
        )))
        .execute(&mut *tx)
        .await
        .map_err(store)?;
        if !all_exist(&mut tx, &self.relations).await? {
            sqlx::query(AssertSqlSafe(format!(
                "DELETE FROM {table} WHERE relations = $1"
            )))
            .bind(&self.component)
            .execute(&mut *tx)
            .await
            .map_err(store)?;
        }
        tx.commit().await.map_err(store)
    }

    async fn apply(
        &self,
        conn: &mut PgConnection,
        migration: &Migration,
        replacements: &[RelationReplacement<'_>],
    ) -> Result<()> {
        let mut tx = conn.begin().await.map_err(store)?;
        lock_schema(&mut tx).await?;
        if self.applied(&mut tx).await?.contains(migration.name) {
            return Ok(());
        }
        sqlx::raw_sql(AssertSqlSafe(render_migration_sql(migration, replacements)))
            .execute(&mut *tx)
            .await
            .map_err(|e| match store(e) {
                Error::Store(message) => {
                    Error::Store(format!("apply {}: {message}", migration.name))
                }
                other => other,
            })?;
        sqlx::query(AssertSqlSafe(format!(
            "INSERT INTO {} (relations, name) VALUES ($1, $2)",
            self.table.render()
        )))
        .bind(&self.component)
        .bind(migration.name)
        .execute(&mut *tx)
        .await
        .map_err(store)?;
        tx.commit().await.map_err(store)
    }
}

async fn lock_schema(conn: &mut PgConnection) -> Result<()> {
    sqlx::query("SELECT pg_advisory_xact_lock($1)")
        .bind(SCHEMA_LOCK_KEY)
        .execute(conn)
        .await
        .map_err(store)?;
    Ok(())
}

async fn all_exist(conn: &mut PgConnection, relations: &[String]) -> Result<bool> {
    sqlx::query_scalar(
        "SELECT COALESCE(bool_and(to_regclass(relation) IS NOT NULL), true) \
         FROM unnest($1::text[]) AS relation",
    )
    .bind(relations)
    .fetch_one(conn)
    .await
    .map_err(store)
}
