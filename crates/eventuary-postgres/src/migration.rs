//! Schema migrations of the PostgreSQL components.
//!
//! Every component owns a directory of numbered SQL files under `migrations/`. A
//! component's `schema(config)` returns its [`PgSchema`]: those files rendered for the
//! configured relation names. `connect` and `prepare_schema` apply it; [`PgMigrator`] does
//! the same for several components and can report or print what is pending instead.
//!
//! Applied migrations are recorded in the table `eventuary_migrations`, in the schema of
//! the component's first relation, with a checksum of the file. A recorded migration whose
//! file changed, a gap in the recorded sequence, and a migration this release does not
//! know are all reported as [`Error::Config`] instead of being applied over.

use chrono::{DateTime, Utc};
use sqlx::{Acquire, AssertSqlSafe, PgConnection, PgPool};

use eventuary_core::{Error, Result};

use crate::error::store;
use crate::relation::PgRelationName;

const LEDGER_TABLE: &str = "eventuary_migrations";

const SCHEMA_LOCK_KEY: i64 = 0x6576_656e_7475_6172;

const MAX_IDENTIFIER_BYTES: usize = 63;

const INDEX_NAME_PREFIX: &str = "INDEX IF NOT EXISTS \"";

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

/// A component's migrations, rendered for its configured relation names.
#[derive(Clone, Debug)]
pub struct PgSchema {
    ledger: PgRelationName,
    component: String,
    relations: Vec<PgRelationName>,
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

impl PgSchema {
    pub(crate) fn new(
        migrations: &'static [Migration],
        relations: &[(&'static str, &PgRelationName)],
    ) -> Self {
        let schema = relations.first().and_then(|(_, r)| r.schema());
        let ledger = match schema {
            Some(schema) => PgRelationName::new(format!("{schema}.{LEDGER_TABLE}")),
            None => PgRelationName::new(LEDGER_TABLE),
        }
        .expect("the ledger name is valid beside a valid relation");
        let component = relations
            .iter()
            .map(|(_, r)| match r.schema() {
                Some(other) if Some(other) != schema => format!("{other}.{}", r.table()),
                _ => r.table().to_owned(),
            })
            .collect::<Vec<_>>()
            .join(",");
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
            ledger,
            component,
            relations: relations.iter().map(|(_, r)| (*r).clone()).collect(),
            migrations,
        }
    }

    /// Every migration as one script, for a schema that is managed outside of Eventuary.
    /// It does not touch the ledger, so [`verify`](Self::verify) reports a database built
    /// from it at version 0 until [`apply`](Self::apply) records the migrations.
    pub fn sql(&self) -> String {
        let mut sql = self.schema_creation_sql();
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
    pub async fn status(&self, pool: &PgPool) -> Result<SchemaStatus> {
        let mut conn = pool.acquire().await.map_err(store)?;
        let applied = self.applied(&mut conn).await?;
        self.pending(&applied)?;
        Ok(self.status_of(&applied))
    }

    /// Checks that the database is at this release's schema version, without changing
    /// it. A database that is behind, ahead, or holds a changed migration is
    /// [`Error::Config`].
    pub async fn verify(&self, pool: &PgPool) -> Result<()> {
        let status = self.status(pool).await?;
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
    /// Like [`apply`](Self::apply), it runs each migration in its own transaction with
    /// its ledger row, so a script that fails leaves the migrations before the failing
    /// one applied and recorded, and nothing of the failing one.
    pub async fn pending_sql(&self, pool: &PgPool) -> Result<String> {
        let mut conn = pool.acquire().await.map_err(store)?;
        let applied = self.applied(&mut conn).await?;
        let pending = self.pending(&applied)?;
        if pending.is_empty() {
            return Ok(String::new());
        }
        let ledger = self.ledger.render();
        let lock = format!("SELECT pg_advisory_xact_lock({SCHEMA_LOCK_KEY});");
        let mut sql = String::new();
        push_statements(&mut sql, "BEGIN;");
        push_statements(&mut sql, &lock);
        sql.push_str(&self.schema_creation_sql());
        push_statements(&mut sql, &format!("{};", self.ledger_creation_sql()));
        push_statements(&mut sql, "COMMIT;");
        for migration in pending {
            push_statements(&mut sql, "BEGIN;");
            push_statements(&mut sql, &lock);
            push_statements(&mut sql, &migration.sql);
            push_statements(
                &mut sql,
                &format!(
                    "INSERT INTO {ledger} (relations, name, checksum) \
                     VALUES ('{}', '{}', '{}') \
                     ON CONFLICT (relations, name) DO UPDATE \
                     SET checksum = EXCLUDED.checksum, applied_at = now();",
                    self.component, migration.name, migration.checksum
                ),
            );
            push_statements(&mut sql, "COMMIT;");
        }
        Ok(sql)
    }

    /// Applies the pending migrations, each in its own transaction together with its
    /// ledger row. Concurrent callers wait for each other, and a call with nothing to
    /// apply only reads.
    pub async fn apply(&self, pool: &PgPool) -> Result<()> {
        let mut conn = pool.acquire().await.map_err(store)?;
        let applied = self.applied(&mut conn).await?;
        if self.pending(&applied)?.is_empty() {
            return Ok(());
        }
        self.prepare_ledger(&mut conn).await?;
        while self.apply_next(&mut conn).await? {}
        Ok(())
    }

    async fn applied(&self, conn: &mut PgConnection) -> Result<Vec<AppliedMigration>> {
        let mut expected: Vec<String> = self.relations.iter().map(|r| r.render()).collect();
        expected.push(self.ledger.render());
        if !all_exist(conn, &expected).await? {
            return Ok(Vec::new());
        }
        let rows: Vec<(String, String, i64)> = sqlx::query_as(AssertSqlSafe(format!(
            "SELECT name, checksum, (extract(epoch FROM applied_at) * 1000000)::bigint \
             FROM {} WHERE relations = $1 ORDER BY name",
            self.ledger.render()
        )))
        .bind(&self.component)
        .fetch_all(conn)
        .await
        .map_err(store)?;
        rows.into_iter()
            .map(|(name, checksum, micros)| {
                let applied_at = DateTime::from_timestamp_micros(micros).ok_or_else(|| {
                    Error::Store(format!(
                        "migration {name} of {} has an applied_at out of range",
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
        self.reject_truncated_index_names()?;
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

    /// PostgreSQL cuts an identifier at 63 bytes without an error. Two index names cut
    /// to the same bytes would leave the second index uncreated.
    fn reject_truncated_index_names(&self) -> Result<()> {
        let too_long = self
            .migrations
            .iter()
            .flat_map(|migration| migration.sql.split(INDEX_NAME_PREFIX).skip(1))
            .filter_map(|rest| rest.split('"').next())
            .find(|name| name.len() > MAX_IDENTIFIER_BYTES);
        match too_long {
            Some(name) => Err(Error::Config(format!(
                "index name {name} of {} is {} bytes and PostgreSQL keeps {MAX_IDENTIFIER_BYTES}: \
                 use a shorter table name",
                self.component,
                name.len()
            ))),
            None => Ok(()),
        }
    }

    async fn prepare_ledger(&self, conn: &mut PgConnection) -> Result<()> {
        let mut tx = conn.begin().await.map_err(store)?;
        lock_schema(&mut tx).await?;
        sqlx::raw_sql(AssertSqlSafe(format!(
            "{}{}",
            self.schema_creation_sql(),
            self.ledger_creation_sql()
        )))
        .execute(&mut *tx)
        .await
        .map_err(store)?;
        let relations: Vec<String> = self.relations.iter().map(|r| r.render()).collect();
        if !all_exist(&mut tx, &relations).await? {
            sqlx::query(AssertSqlSafe(format!(
                "DELETE FROM {} WHERE relations = $1",
                self.ledger.render()
            )))
            .bind(&self.component)
            .execute(&mut *tx)
            .await
            .map_err(store)?;
        }
        tx.commit().await.map_err(store)
    }

    async fn apply_next(&self, conn: &mut PgConnection) -> Result<bool> {
        let mut tx = conn.begin().await.map_err(store)?;
        lock_schema(&mut tx).await?;
        let applied = self.applied(&mut tx).await?;
        let Some(migration) = self.pending(&applied)?.first() else {
            return Ok(false);
        };
        sqlx::raw_sql(AssertSqlSafe(migration.sql.clone()))
            .execute(&mut *tx)
            .await
            .map_err(|e| match store(e) {
                Error::Store(message) => Error::Store(format!(
                    "apply {} of {}: {message}",
                    migration.name, self.component
                )),
                other => other,
            })?;
        sqlx::query(AssertSqlSafe(format!(
            "INSERT INTO {} (relations, name, checksum) VALUES ($1, $2, $3)",
            self.ledger.render()
        )))
        .bind(&self.component)
        .bind(migration.name)
        .bind(&migration.checksum)
        .execute(&mut *tx)
        .await
        .map_err(store)?;
        tx.commit().await.map_err(store)?;
        Ok(true)
    }

    fn schema_creation_sql(&self) -> String {
        let mut schemas: Vec<&str> = Vec::new();
        for schema in self.relations.iter().filter_map(|r| r.schema()) {
            if !schemas.contains(&schema) {
                schemas.push(schema);
            }
        }
        schemas
            .into_iter()
            .map(|schema| format!("CREATE SCHEMA IF NOT EXISTS \"{schema}\";\n"))
            .collect()
    }

    fn ledger_creation_sql(&self) -> String {
        format!(
            "CREATE TABLE IF NOT EXISTS {} (\
                 relations TEXT NOT NULL, \
                 name TEXT NOT NULL, \
                 checksum TEXT NOT NULL, \
                 applied_at TIMESTAMPTZ NOT NULL DEFAULT now(), \
                 PRIMARY KEY (relations, name)\
             )",
            self.ledger.render()
        )
    }
}

/// Runs, reports or prints the migrations of several components over one pool.
///
/// ```no_run
/// # use eventuary_postgres::checkpoint::{PgCheckpointStore, PgCheckpointStoreConfig};
/// # use eventuary_postgres::migration::PgMigrator;
/// # use eventuary_postgres::reader::PgCursor;
/// # use eventuary_postgres::writer::{PgWriter, PgWriterConfig};
/// # async fn migrate(pool: sqlx::PgPool) -> eventuary_core::Result<()> {
/// let migrator = PgMigrator::new(pool)
///     .component(PgWriter::schema(&PgWriterConfig::default()))
///     .component(PgCheckpointStore::<PgCursor>::schema(
///         &PgCheckpointStoreConfig::default(),
///     ));
/// for schema in migrator.status().await? {
///     for migration in schema.pending() {
///         println!("{}: {} is pending", schema.relations, migration.name);
///     }
/// }
/// migrator.run().await?;
/// # Ok(())
/// # }
/// ```
#[derive(Clone, Debug)]
pub struct PgMigrator {
    pool: PgPool,
    schemas: Vec<PgSchema>,
}

impl PgMigrator {
    pub fn new(pool: PgPool) -> Self {
        Self {
            pool,
            schemas: Vec::new(),
        }
    }

    pub fn component(mut self, schema: PgSchema) -> Self {
        self.schemas.push(schema);
        self
    }

    pub async fn status(&self) -> Result<Vec<SchemaStatus>> {
        let mut statuses = Vec::with_capacity(self.schemas.len());
        for schema in &self.schemas {
            statuses.push(schema.status(&self.pool).await?);
        }
        Ok(statuses)
    }

    /// Checks that every component is at this release's schema version, without
    /// changing the database. See [`PgSchema::verify`].
    pub async fn verify(&self) -> Result<()> {
        for schema in &self.schemas {
            schema.verify(&self.pool).await?;
        }
        Ok(())
    }

    /// The pending migrations of every component as one script. See
    /// [`PgSchema::pending_sql`].
    pub async fn pending_sql(&self) -> Result<String> {
        let mut sql = String::new();
        for schema in &self.schemas {
            sql.push_str(&schema.pending_sql(&self.pool).await?);
        }
        Ok(sql)
    }

    /// Applies the pending migrations of every component, in the order they were added.
    pub async fn run(&self) -> Result<()> {
        for schema in &self.schemas {
            schema.apply(&self.pool).await?;
        }
        Ok(())
    }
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

    fn orders() -> PgSchema {
        let relation = PgRelationName::new("shop.orders").unwrap();
        PgSchema::new(ORDERS, &[("{orders}", &relation)])
    }

    fn recorded(schema: &PgSchema, names: &[&str]) -> Vec<AppliedMigration> {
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

    const INDEXED: &[Migration] = &[Migration {
        name: "0001_init",
        sql: "CREATE INDEX IF NOT EXISTS \"{orders_name}_total_idx\" ON {orders} (total);\n",
    }];

    #[test]
    fn index_names_follow_the_table_name() {
        let relation = PgRelationName::new("shop.archived_orders").unwrap();
        let schema = PgSchema::new(INDEXED, &[("{orders}", &relation)]);

        assert_eq!(
            schema.sql(),
            "CREATE SCHEMA IF NOT EXISTS \"shop\";\n\
             CREATE INDEX IF NOT EXISTS \"archived_orders_total_idx\" \
             ON \"shop\".\"archived_orders\" (total);\n"
        );
    }

    #[test]
    fn an_index_name_that_postgres_would_truncate_is_rejected() {
        let relation = PgRelationName::new("o".repeat(54)).unwrap();
        let schema = PgSchema::new(INDEXED, &[("{orders}", &relation)]);

        let error = schema.pending(&[]).unwrap_err();

        assert!(matches!(error, Error::Config(message) if message.contains("64 bytes")));
    }

    #[test]
    fn the_longest_index_name_fits_beside_the_default_table_names() {
        let relation = PgRelationName::new("events").unwrap();
        let schema = crate::event_log::schema(&relation);

        assert!(schema.pending(&[]).is_ok());
        assert!(schema.sql().contains("\"events_tx_sequence_idx\""));
    }

    fn pending_names(schema: &PgSchema, applied: &[AppliedMigration]) -> Result<Vec<&'static str>> {
        Ok(schema.pending(applied)?.iter().map(|m| m.name).collect())
    }

    #[test]
    fn sql_renders_every_migration_for_the_configured_relation() {
        assert_eq!(
            orders().sql(),
            "CREATE SCHEMA IF NOT EXISTS \"shop\";\n\
             CREATE TABLE IF NOT EXISTS \"shop\".\"orders\" (id BIGINT);\n\
             ALTER TABLE \"shop\".\"orders\" ADD COLUMN IF NOT EXISTS total BIGINT;\n"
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
        let renamed = PgRelationName::new("purchases").unwrap();
        let other = PgSchema::new(ORDERS, &[("{orders}", &renamed)]);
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
                "claim_buffer",
                crate::claim_buffer::CLAIMED_BUFFER_STORE_MIGRATIONS,
            ),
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
