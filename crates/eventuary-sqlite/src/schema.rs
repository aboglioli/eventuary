use std::collections::HashSet;

use rusqlite::{Connection, Transaction, TransactionBehavior, params};

use eventuary_core::{Error, Result};

use crate::error::store;
use crate::relation::SqliteRelationName;

const LEDGER_TABLE: &str = "eventuary_migrations";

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
    pub(crate) relation: &'a SqliteRelationName,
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
    let mut sql = String::new();
    for migration in migrations {
        sql.push_str(&render_migration_sql(migration, replacements));
        if !sql.ends_with('\n') {
            sql.push('\n');
        }
    }
    sql
}

/// Applies the migrations the ledger table `eventuary_migrations` does not list yet, all in
/// one transaction together with their ledger rows.
pub(crate) fn apply_schema(
    conn: &Connection,
    migrations: &[Migration],
    replacements: &[RelationReplacement<'_>],
) -> Result<()> {
    let relations: Vec<&str> = replacements.iter().map(|r| r.relation.table()).collect();
    let component = relations.join(",");
    let is_current =
        |applied: &HashSet<String>| migrations.iter().all(|m| applied.contains(m.name));
    if is_current(&applied_migrations(conn, &relations, &component)?) {
        return Ok(());
    }

    let tx = Transaction::new_unchecked(conn, TransactionBehavior::Immediate).map_err(store)?;
    let applied = applied_migrations(&tx, &relations, &component)?;
    if is_current(&applied) {
        return Ok(());
    }
    tx.execute_batch(&format!(
        "CREATE TABLE IF NOT EXISTS {LEDGER_TABLE} (\
             relations TEXT NOT NULL, \
             name TEXT NOT NULL, \
             applied_at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ', 'now')), \
             PRIMARY KEY (relations, name)\
         )"
    ))
    .map_err(store)?;
    for migration in migrations.iter().filter(|m| !applied.contains(m.name)) {
        tx.execute_batch(&render_migration_sql(migration, replacements))
            .map_err(|e| match store(e) {
                Error::Store(message) => {
                    Error::Store(format!("apply {}: {message}", migration.name))
                }
                other => other,
            })?;
        tx.execute(
            &format!("INSERT OR REPLACE INTO {LEDGER_TABLE} (relations, name) VALUES (?1, ?2)"),
            params![component, migration.name],
        )
        .map_err(store)?;
    }
    tx.commit().map_err(store)
}

fn applied_migrations(
    conn: &Connection,
    relations: &[&str],
    component: &str,
) -> Result<HashSet<String>> {
    for table in relations.iter().copied().chain([LEDGER_TABLE]) {
        let exists = conn
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM sqlite_master \
                 WHERE type = 'table' AND name = ?1 COLLATE NOCASE)",
                [table],
                |row| row.get::<_, bool>(0),
            )
            .map_err(store)?;
        if !exists {
            return Ok(HashSet::new());
        }
    }
    let mut statement = conn
        .prepare(&format!(
            "SELECT name FROM {LEDGER_TABLE} WHERE relations = ?1"
        ))
        .map_err(store)?;
    let names = statement
        .query_map([component], |row| row.get(0))
        .map_err(store)?;
    names
        .collect::<rusqlite::Result<HashSet<String>>>()
        .map_err(store)
}
