//! Schema migrations of the SQLite components.
//!
//! Every component owns a directory of numbered SQL files under `migrations/`. A
//! component's `schema(config)` returns its [`SqliteSchema`]: those files rendered for the
//! configured table names. `connect` and `prepare_schema` apply it; [`SqliteMigrator`]
//! does the same for several components and can report or print what is pending instead.
//!
//! Applied migrations are recorded in the table `eventuary_migrations` with a checksum of
//! the file. A recorded migration whose file changed, a gap in the recorded sequence, and
//! a migration this release does not know are all reported as [`Error::Config`] instead
//! of being applied over.

use std::sync::Arc;

use chrono::{DateTime, NaiveDateTime, Utc};
use rusqlite::{Connection, Transaction, TransactionBehavior, params};

use eventuary_core::{Error, Result};

use crate::database::SqliteConn;
use crate::error::{poisoned, store};
use crate::relation::SqliteRelationName;

const LEDGER_TABLE: &str = "eventuary_migrations";

/// One numbered SQL file of a component. The SQL must be idempotent: it also runs on a
/// database whose tables predate the ledger, and again after its tables were dropped.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct Migration {
    pub(crate) name: &'static str,
    pub(crate) sql: &'static str,
}

/// Lists a component's migrations by file name, in the order they apply, and embeds
/// `migrations/<component>/<name>.sql` for each.
macro_rules! migrations {
    ($component:literal: $($name:literal),+ $(,)?) => {
        &[$($crate::migration::Migration {
            name: $name,
            sql: include_str!(concat!(
                env!("CARGO_MANIFEST_DIR"),
                "/migrations/",
                $component,
                "/",
                $name,
                ".sql"
            )),
        }),+]
    };
}
pub(crate) use migrations;

/// One migration of a component and when the database recorded it as applied.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct MigrationStatus {
    pub name: &'static str,
    pub checksum: String,
    /// `None` while the migration is pending.
    pub applied_at: Option<DateTime<Utc>>,
}

impl MigrationStatus {
    pub fn is_applied(&self) -> bool {
        self.applied_at.is_some()
    }
}

/// The migrations of one component and which of them a database has applied.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SchemaStatus {
    /// The component's relations, as the ledger names them.
    pub relations: String,
    pub migrations: Vec<MigrationStatus>,
}

impl SchemaStatus {
    pub fn is_current(&self) -> bool {
        self.version() == self.target_version()
    }

    pub fn pending(&self) -> impl Iterator<Item = &MigrationStatus> {
        self.migrations.iter().filter(|m| !m.is_applied())
    }

    /// The schema version of the database: how many of the component's migrations it
    /// has applied. `0` is a component that was never created.
    pub fn version(&self) -> usize {
        self.migrations.iter().filter(|m| m.is_applied()).count()
    }

    /// The schema version this release works with.
    pub fn target_version(&self) -> usize {
        self.migrations.len()
    }
}

/// A component's migrations, rendered for its configured table names.
#[derive(Clone, Debug)]
pub struct SqliteSchema {
    component: String,
    tables: Vec<String>,
    migrations: Vec<RenderedMigration>,
}

#[derive(Clone, Debug)]
struct RenderedMigration {
    name: &'static str,
    checksum: String,
    sql: String,
}

struct AppliedMigration {
    name: String,
    checksum: String,
    applied_at: DateTime<Utc>,
}

impl SqliteSchema {
    pub(crate) fn new(
        migrations: &'static [Migration],
        relations: &[(&'static str, &SqliteRelationName)],
    ) -> Self {
        let tables: Vec<String> = relations
            .iter()
            .map(|(_, r)| r.table().to_owned())
            .collect();
        let migrations = migrations
            .iter()
            .map(|migration| RenderedMigration {
                name: migration.name,
                checksum: checksum(migration.sql),
                sql: relations
                    .iter()
                    .fold(migration.sql.to_owned(), |sql, (token, relation)| {
                        sql.replace(token, &relation.render())
                            .replace(&table_name_token(token), relation.table())
                    }),
            })
            .collect();
        Self {
            component: tables.join(","),
            tables,
            migrations,
        }
    }

    /// Every migration as one script, for a schema that is managed outside of Eventuary.
    /// It does not touch the ledger, so [`verify`](Self::verify) reports a database built
    /// from it at version 0 until [`apply`](Self::apply) records the migrations.
    pub fn sql(&self) -> String {
        let mut sql = String::new();
        for migration in &self.migrations {
            push_statements(&mut sql, &migration.sql);
        }
        sql
    }

    /// The schema version this release works with: the number of migrations the
    /// component has. A database is at this version once all of them are applied.
    pub fn version(&self) -> usize {
        self.migrations.len()
    }

    /// Which migrations the database has recorded as applied.
    pub fn status(&self, conn: &Connection) -> Result<SchemaStatus> {
        let applied = self.applied(conn)?;
        self.pending(&applied)?;
        Ok(self.status_of(&applied))
    }

    /// Checks that the database is at this release's schema version, without changing
    /// it. A database that is behind, ahead, or holds a changed migration is
    /// [`Error::Config`].
    pub fn verify(&self, conn: &Connection) -> Result<()> {
        let status = self.status(conn)?;
        if status.is_current() {
            return Ok(());
        }
        Err(Error::Config(format!(
            "{} is at schema version {} and this release needs {}: {} pending",
            self.component,
            status.version(),
            status.target_version(),
            status
                .pending()
                .map(|migration| migration.name)
                .collect::<Vec<_>>()
                .join(", ")
        )))
    }

    /// The script that brings the database up to date and records it in the ledger, to
    /// review or to run with another tool. Empty when nothing is pending.
    ///
    /// Like [`apply`](Self::apply), it is one transaction. A tool that keeps running
    /// after a failed statement would still reach the `COMMIT`, so run it with one that
    /// stops at the first error (`sqlite3 -bail`).
    pub fn pending_sql(&self, conn: &Connection) -> Result<String> {
        let applied = self.applied(conn)?;
        let pending = self.pending(&applied)?;
        if pending.is_empty() {
            return Ok(String::new());
        }
        let mut sql = String::new();
        push_statements(&mut sql, "BEGIN IMMEDIATE;");
        push_statements(&mut sql, &format!("{LEDGER_CREATION_SQL};"));
        for migration in pending {
            push_statements(&mut sql, &migration.sql);
            push_statements(
                &mut sql,
                &format!(
                    "INSERT OR REPLACE INTO {LEDGER_TABLE} (relations, name, checksum) \
                     VALUES ('{}', '{}', '{}');",
                    self.component, migration.name, migration.checksum
                ),
            );
        }
        push_statements(&mut sql, "COMMIT;");
        Ok(sql)
    }

    /// Applies the pending migrations in one transaction together with their ledger rows.
    /// A call with nothing to apply only reads.
    pub fn apply(&self, conn: &Connection) -> Result<()> {
        if self.pending(&self.applied(conn)?)?.is_empty() {
            return Ok(());
        }
        let tx = Transaction::new_unchecked(conn, TransactionBehavior::Immediate).map_err(store)?;
        let applied = self.applied(&tx)?;
        let pending = self.pending(&applied)?;
        if pending.is_empty() {
            return Ok(());
        }
        tx.execute_batch(LEDGER_CREATION_SQL).map_err(store)?;
        for migration in pending {
            tx.execute_batch(&migration.sql)
                .map_err(|e| match store(e) {
                    Error::Store(message) => Error::Store(format!(
                        "apply {} of {}: {message}",
                        migration.name, self.component
                    )),
                    other => other,
                })?;
            tx.execute(
                &format!(
                    "INSERT OR REPLACE INTO {LEDGER_TABLE} (relations, name, checksum) \
                     VALUES (?1, ?2, ?3)"
                ),
                params![self.component, migration.name, migration.checksum],
            )
            .map_err(store)?;
        }
        tx.commit().map_err(store)
    }

    fn applied(&self, conn: &Connection) -> Result<Vec<AppliedMigration>> {
        for table in self.tables.iter().map(String::as_str).chain([LEDGER_TABLE]) {
            let exists = conn
                .query_row(
                    "SELECT EXISTS(SELECT 1 FROM sqlite_master \
                     WHERE type = 'table' AND name = ?1 COLLATE NOCASE)",
                    [table],
                    |row| row.get::<_, bool>(0),
                )
                .map_err(store)?;
            if !exists {
                return Ok(Vec::new());
            }
        }
        let mut statement = conn
            .prepare(&format!(
                "SELECT name, checksum, applied_at FROM {LEDGER_TABLE} \
                 WHERE relations = ?1 ORDER BY name"
            ))
            .map_err(store)?;
        let rows = statement
            .query_map([&self.component], |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, String>(2)?,
                ))
            })
            .map_err(store)?
            .collect::<rusqlite::Result<Vec<_>>>()
            .map_err(store)?;
        rows.into_iter()
            .map(|(name, checksum, applied_at)| {
                let applied_at = parse_applied_at(&applied_at).ok_or_else(|| {
                    Error::Store(format!(
                        "migration {name} of {} has applied_at {applied_at}, \
                         which is not a UTC timestamp SQLite writes",
                        self.component
                    ))
                })?;
                Ok(AppliedMigration {
                    name,
                    checksum,
                    applied_at,
                })
            })
            .collect()
    }

    fn status_of(&self, applied: &[AppliedMigration]) -> SchemaStatus {
        SchemaStatus {
            relations: self.component.clone(),
            migrations: self
                .migrations
                .iter()
                .enumerate()
                .map(|(position, migration)| MigrationStatus {
                    name: migration.name,
                    checksum: migration.checksum.clone(),
                    applied_at: applied.get(position).map(|recorded| recorded.applied_at),
                })
                .collect(),
        }
    }

    /// The migrations still to apply, once the ledger is known to be a prefix of this
    /// release's list with unchanged files.
    fn pending(&self, applied: &[AppliedMigration]) -> Result<&[RenderedMigration]> {
        for (position, recorded) in applied.iter().enumerate() {
            if !self.migrations.iter().any(|m| m.name == recorded.name) {
                return Err(Error::Config(format!(
                    "{} has migration {} applied, which this release does not know: \
                     the database was migrated by a newer release",
                    self.component, recorded.name
                )));
            }
            let expected = &self.migrations[position];
            if expected.name != recorded.name {
                return Err(Error::Config(format!(
                    "{} has migration {} applied but not {}",
                    self.component, recorded.name, expected.name
                )));
            }
            if expected.checksum != recorded.checksum {
                return Err(Error::Config(format!(
                    "migration {} of {} changed after it was applied: \
                     recorded checksum {}, current {}",
                    expected.name, self.component, recorded.checksum, expected.checksum
                )));
            }
        }
        Ok(&self.migrations[applied.len()..])
    }
}

/// Runs, reports or prints the migrations of several components over one connection.
///
/// ```
/// # use eventuary_sqlite::checkpoint::{SqliteCheckpointStore, SqliteCheckpointStoreConfig};
/// # use eventuary_sqlite::database::SqliteDatabase;
/// # use eventuary_sqlite::migration::SqliteMigrator;
/// # use eventuary_sqlite::reader::SqliteCursor;
/// # use eventuary_sqlite::writer::{SqliteWriter, SqliteWriterConfig};
/// # fn main() -> eventuary_core::Result<()> {
/// let conn = SqliteDatabase::open_in_memory()?.conn();
/// let migrator = SqliteMigrator::new(conn)
///     .component(SqliteWriter::schema(&SqliteWriterConfig::default()))
///     .component(SqliteCheckpointStore::<SqliteCursor>::schema(
///         &SqliteCheckpointStoreConfig::default(),
///     ));
/// for schema in migrator.status()? {
///     for migration in schema.pending() {
///         println!("{}: {} is pending", schema.relations, migration.name);
///     }
/// }
/// migrator.run()?;
/// assert!(migrator.status()?.iter().all(|schema| schema.is_current()));
/// # Ok(())
/// # }
/// ```
#[derive(Clone, Debug)]
pub struct SqliteMigrator {
    conn: SqliteConn,
    schemas: Vec<SqliteSchema>,
}

impl SqliteMigrator {
    pub fn new(conn: SqliteConn) -> Self {
        Self {
            conn: Arc::clone(&conn),
            schemas: Vec::new(),
        }
    }

    pub fn component(mut self, schema: SqliteSchema) -> Self {
        self.schemas.push(schema);
        self
    }

    pub fn status(&self) -> Result<Vec<SchemaStatus>> {
        let conn = self.conn.lock().map_err(poisoned)?;
        self.schemas.iter().map(|s| s.status(&conn)).collect()
    }

    /// Checks that every component is at this release's schema version, without
    /// changing the database. See [`SqliteSchema::verify`].
    pub fn verify(&self) -> Result<()> {
        let conn = self.conn.lock().map_err(poisoned)?;
        self.schemas.iter().try_for_each(|s| s.verify(&conn))
    }

    /// The pending migrations of every component as one script. See
    /// [`SqliteSchema::pending_sql`].
    pub fn pending_sql(&self) -> Result<String> {
        let conn = self.conn.lock().map_err(poisoned)?;
        self.schemas.iter().map(|s| s.pending_sql(&conn)).collect()
    }

    /// Applies the pending migrations of every component, in the order they were added.
    pub fn run(&self) -> Result<()> {
        let conn = self.conn.lock().map_err(poisoned)?;
        self.schemas.iter().try_for_each(|s| s.apply(&conn))
    }
}

const LEDGER_CREATION_SQL: &str = "CREATE TABLE IF NOT EXISTS eventuary_migrations (\
     relations TEXT NOT NULL, \
     name TEXT NOT NULL, \
     checksum TEXT NOT NULL, \
     applied_at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ', 'now')), \
     PRIMARY KEY (relations, name)\
 )";

/// Reads the ledger's own format and the one `CURRENT_TIMESTAMP` and `datetime('now')`
/// write, which is what a row inserted by hand usually carries. Both are UTC.
fn parse_applied_at(text: &str) -> Option<DateTime<Utc>> {
    DateTime::parse_from_rfc3339(text)
        .map(|at| at.with_timezone(&Utc))
        .or_else(|_| {
            NaiveDateTime::parse_from_str(text, "%Y-%m-%d %H:%M:%S%.f").map(|at| at.and_utc())
        })
        .ok()
}

/// FNV-1a over the file as written, without carriage returns, so a checkout that
/// converts line endings records the same value.
fn checksum(sql: &str) -> String {
    let hash = sql
        .bytes()
        .filter(|byte| *byte != b'\r')
        .fold(0xcbf2_9ce4_8422_2325_u64, |hash, byte| {
            (hash ^ u64::from(byte)).wrapping_mul(0x0000_0100_0000_01b3)
        });
    format!("{hash:016x}")
}

/// `{events}` renders the relation; `{events_name}` renders its bare table name, which
/// index names are built from so that two tables of one component never share one.
fn table_name_token(token: &str) -> String {
    format!("{}_name}}", token.trim_end_matches('}'))
}

fn push_statements(script: &mut String, sql: &str) {
    script.push_str(sql);
    if !script.ends_with('\n') {
        script.push('\n');
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::fs;
    use std::path::Path;

    use super::*;

    const ORDERS: &[Migration] = &[
        Migration {
            name: "0001_init",
            sql: "CREATE TABLE IF NOT EXISTS {orders} (id BIGINT);\n",
        },
        Migration {
            name: "0002_total",
            sql: "ALTER TABLE {orders} ADD COLUMN IF NOT EXISTS total BIGINT;\n",
        },
    ];

    fn orders() -> SqliteSchema {
        let relation = SqliteRelationName::new("orders").unwrap();
        SqliteSchema::new(ORDERS, &[("{orders}", &relation)])
    }

    fn recorded(schema: &SqliteSchema, names: &[&str]) -> Vec<AppliedMigration> {
        names
            .iter()
            .map(|name| AppliedMigration {
                name: (*name).to_owned(),
                checksum: schema
                    .migrations
                    .iter()
                    .find(|m| m.name == *name)
                    .map_or_else(|| "unknown".to_owned(), |m| m.checksum.clone()),
                applied_at: DateTime::UNIX_EPOCH,
            })
            .collect()
    }

    fn pending_names(
        schema: &SqliteSchema,
        applied: &[AppliedMigration],
    ) -> Result<Vec<&'static str>> {
        Ok(schema.pending(applied)?.iter().map(|m| m.name).collect())
    }

    const INDEXED: &[Migration] = &[Migration {
        name: "0001_init",
        sql: "CREATE INDEX IF NOT EXISTS \"{orders_name}_total_idx\" ON {orders} (total);\n",
    }];

    #[test]
    fn index_names_follow_the_table_name() {
        let relation = SqliteRelationName::new("archived_orders").unwrap();
        let schema = SqliteSchema::new(INDEXED, &[("{orders}", &relation)]);

        assert_eq!(
            schema.sql(),
            format!(
                "CREATE INDEX IF NOT EXISTS \"archived_orders_total_idx\" ON {} (total);\n",
                relation.render()
            )
        );
    }

    #[test]
    fn sql_renders_every_migration_for_the_configured_relation() {
        assert_eq!(
            orders().sql(),
            "CREATE TABLE IF NOT EXISTS \"orders\" (id BIGINT);\n\
             ALTER TABLE \"orders\" ADD COLUMN IF NOT EXISTS total BIGINT;\n"
        );
    }

    #[test]
    fn pending_is_what_the_ledger_does_not_list() {
        let schema = orders();
        assert_eq!(
            pending_names(&schema, &[]).unwrap(),
            ["0001_init", "0002_total"]
        );
        assert_eq!(
            pending_names(&schema, &recorded(&schema, &["0001_init"])).unwrap(),
            ["0002_total"]
        );
        assert!(
            pending_names(&schema, &recorded(&schema, &["0001_init", "0002_total"]))
                .unwrap()
                .is_empty()
        );
    }

    #[test]
    fn the_version_is_the_number_of_applied_migrations() {
        let schema = orders();
        assert_eq!(schema.version(), 2);

        let behind = schema.status_of(&recorded(&schema, &["0001_init"]));
        assert_eq!((behind.version(), behind.target_version()), (1, 2));
        assert!(!behind.is_current());
        assert_eq!(behind.migrations[0].applied_at, Some(DateTime::UNIX_EPOCH));
        assert_eq!(behind.migrations[1].applied_at, None);

        let current = schema.status_of(&recorded(&schema, &["0001_init", "0002_total"]));
        assert_eq!(current.version(), 2);
        assert!(current.is_current());
        assert_eq!(schema.status_of(&[]).version(), 0);
    }

    #[test]
    fn a_migration_of_a_newer_release_is_rejected() {
        let schema = orders();
        let applied = recorded(&schema, &["0001_init", "0002_total", "0003_later"]);
        let error = pending_names(&schema, &applied).unwrap_err();
        assert!(matches!(error, Error::Config(message) if message.contains("0003_later")));
    }

    #[test]
    fn a_gap_in_the_ledger_is_rejected() {
        let schema = orders();
        let error = pending_names(&schema, &recorded(&schema, &["0002_total"])).unwrap_err();
        assert!(matches!(error, Error::Config(message) if message.contains("but not 0001_init")));
    }

    #[test]
    fn an_applied_migration_whose_file_changed_is_rejected() {
        let schema = orders();
        let mut applied = recorded(&schema, &["0001_init"]);
        applied[0].checksum = checksum("CREATE TABLE {orders} (id INT);\n");
        let error = pending_names(&schema, &applied).unwrap_err();
        assert!(matches!(error, Error::Config(message) if message.contains("changed after")));
    }

    #[test]
    fn checksum_ignores_line_ending_conversion_and_the_configured_relation() {
        assert_eq!(checksum("a;\r\nb;\r\n"), checksum("a;\nb;\n"));
        assert_ne!(checksum("a;\nb;\n"), checksum("a;\nc;\n"));
        let renamed = SqliteRelationName::new("purchases").unwrap();
        let other = SqliteSchema::new(ORDERS, &[("{orders}", &renamed)]);
        assert_eq!(
            other.migrations[0].checksum,
            orders().migrations[0].checksum
        );
    }

    #[test]
    fn every_migration_file_is_registered_and_numbered_without_gaps() {
        let registered: BTreeMap<&str, &[Migration]> = BTreeMap::from([
            ("buffer", crate::buffer::BUFFER_STORE_MIGRATIONS),
            ("checkpoint", crate::checkpoint::CHECKPOINT_STORE_MIGRATIONS),
            (
                "coordinator",
                crate::coordinator::PARTITION_COORDINATOR_MIGRATIONS,
            ),
            ("dedupe", crate::dedupe::DEDUPE_STORE_MIGRATIONS),
            ("event_log", crate::event_log::EVENT_LOG_MIGRATIONS),
            (
                "multiplexer",
                crate::multiplexer::MULTIPLEXER_STORE_MIGRATIONS,
            ),
            ("watermark", crate::watermark::WATERMARK_STORE_MIGRATIONS),
        ]);
        let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("migrations");
        let mut on_disk: BTreeMap<String, Vec<String>> = BTreeMap::new();
        for component in fs::read_dir(&root).unwrap() {
            let component = component.unwrap();
            let mut files: Vec<String> = fs::read_dir(component.path())
                .unwrap()
                .map(|file| file.unwrap().file_name().into_string().unwrap())
                .collect();
            files.sort();
            on_disk.insert(component.file_name().into_string().unwrap(), files);
        }

        assert_eq!(
            on_disk.keys().map(String::as_str).collect::<Vec<_>>(),
            registered.keys().copied().collect::<Vec<_>>()
        );
        for (component, migrations) in registered {
            let expected: Vec<String> = migrations
                .iter()
                .map(|migration| format!("{}.sql", migration.name))
                .collect();
            assert_eq!(on_disk[component], expected, "{component}");
            for (index, migration) in migrations.iter().enumerate() {
                let prefix = format!("{:04}_", index + 1);
                assert!(
                    migration.name.starts_with(&prefix),
                    "{component}/{} should start with {prefix}",
                    migration.name
                );
            }
        }
    }
}
