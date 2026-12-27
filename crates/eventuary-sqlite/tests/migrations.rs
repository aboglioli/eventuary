use std::sync::{Arc, Barrier};
use std::thread;

use chrono::{Duration, Utc};
use rusqlite::Connection;

use eventuary_core::Error;
use eventuary_sqlite::database::{SqliteConn, SqliteDatabase};
use eventuary_sqlite::dedupe::{SqliteDedupeStore, SqliteDedupeStoreConfig};
use eventuary_sqlite::migration::SqliteMigrator;
use eventuary_sqlite::relation::SqliteRelationName;
use eventuary_sqlite::writer::{SqliteWriter, SqliteWriterConfig};

fn ledger(conn: &Connection) -> Vec<(String, String, String)> {
    conn.prepare("SELECT relations, name, applied_at FROM eventuary_migrations ORDER BY 1, 2")
        .unwrap()
        .query_map([], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)))
        .unwrap()
        .map(Result::unwrap)
        .collect()
}

fn schema_version(conn: &Connection) -> i64 {
    conn.query_row("PRAGMA schema_version", [], |row| row.get(0))
        .unwrap()
}

fn connect_writer(conn: &SqliteConn) {
    SqliteWriter::connect(Arc::clone(conn), SqliteWriterConfig::default()).unwrap();
}

#[test]
fn second_connect_applies_nothing() {
    let conn = SqliteDatabase::open_in_memory().unwrap().conn();
    connect_writer(&conn);
    let before = {
        let guard = conn.lock().unwrap();
        (ledger(&guard), schema_version(&guard))
    };

    connect_writer(&conn);

    let guard = conn.lock().unwrap();
    assert_eq!((ledger(&guard), schema_version(&guard)), before);
    assert_eq!(before.0.len(), 1);
}

#[test]
fn each_component_has_its_own_ledger_rows() {
    let conn = SqliteDatabase::open_in_memory().unwrap().conn();
    connect_writer(&conn);
    SqliteDedupeStore::connect(Arc::clone(&conn), SqliteDedupeStoreConfig::default()).unwrap();

    let relations: Vec<String> = ledger(&conn.lock().unwrap())
        .into_iter()
        .map(|row| row.0)
        .collect();
    assert_eq!(relations, ["dedupe_keys", "events"]);
}

#[test]
fn connect_adopts_tables_created_without_the_ledger() {
    let conn = SqliteDatabase::open_in_memory().unwrap().conn();
    conn.lock()
        .unwrap()
        .execute_batch(&SqliteWriter::schema_sql(&SqliteWriterConfig::default()))
        .unwrap();

    connect_writer(&conn);

    assert_eq!(ledger(&conn.lock().unwrap()).len(), 1);
}

#[test]
fn connect_recreates_a_dropped_table() {
    let conn = SqliteDatabase::open_in_memory().unwrap().conn();
    connect_writer(&conn);
    conn.lock()
        .unwrap()
        .execute_batch("DROP TABLE events")
        .unwrap();

    connect_writer(&conn);

    let count: i64 = conn
        .lock()
        .unwrap()
        .query_row("SELECT count(*) FROM events", [], |row| row.get(0))
        .unwrap();
    assert_eq!(count, 0);
}

#[test]
fn concurrent_connects_apply_each_migration_once() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("events.db");
    let connections: Vec<SqliteConn> = (0..4)
        .map(|_| SqliteDatabase::open(&path).unwrap().conn())
        .collect();
    let barrier = Barrier::new(connections.len());

    thread::scope(|scope| {
        for conn in &connections {
            scope.spawn(|| {
                barrier.wait();
                connect_writer(conn);
            });
        }
    });

    assert_eq!(ledger(&connections[0].lock().unwrap()).len(), 1);
}

fn migrator(conn: &SqliteConn) -> SqliteMigrator {
    SqliteMigrator::new(Arc::clone(conn))
        .component(SqliteWriter::schema(&SqliteWriterConfig::default()))
        .component(SqliteDedupeStore::schema(
            &SqliteDedupeStoreConfig::default(),
        ))
}

fn pending(migrator: &SqliteMigrator) -> Vec<String> {
    migrator
        .status()
        .unwrap()
        .iter()
        .flat_map(|schema| {
            schema
                .pending()
                .map(|migration| format!("{}/{}", schema.relations, migration.name))
                .collect::<Vec<_>>()
        })
        .collect()
}

#[test]
fn migrator_reports_what_is_pending_and_applies_it() {
    let conn = SqliteDatabase::open_in_memory().unwrap().conn();
    let migrator = migrator(&conn);
    assert_eq!(
        pending(&migrator),
        ["events/0001_init", "dedupe_keys/0001_init"]
    );

    migrator.run().unwrap();

    assert!(pending(&migrator).is_empty());
    assert!(migrator.pending_sql().unwrap().is_empty());
    assert_eq!(ledger(&conn.lock().unwrap()).len(), 2);
}

#[test]
fn pending_sql_applied_by_hand_leaves_nothing_for_connect_to_do() {
    let conn = SqliteDatabase::open_in_memory().unwrap().conn();
    let migrator = migrator(&conn);

    let script = migrator.pending_sql().unwrap();
    conn.lock().unwrap().execute_batch(&script).unwrap();

    assert!(pending(&migrator).is_empty());
    let before = {
        let guard = conn.lock().unwrap();
        (ledger(&guard), schema_version(&guard))
    };
    connect_writer(&conn);
    let guard = conn.lock().unwrap();
    assert_eq!((ledger(&guard), schema_version(&guard)), before);
}

#[test]
fn connect_rejects_an_applied_migration_whose_file_changed() {
    let conn = SqliteDatabase::open_in_memory().unwrap().conn();
    connect_writer(&conn);
    conn.lock()
        .unwrap()
        .execute("UPDATE eventuary_migrations SET checksum = 'edited'", [])
        .unwrap();

    let error = SqliteWriter::connect(Arc::clone(&conn), SqliteWriterConfig::default())
        .err()
        .expect("a changed migration is rejected");

    assert!(
        matches!(&error, Error::Config(message) if message.contains("0001_init")),
        "{error}"
    );
}

#[test]
fn connect_rejects_a_database_migrated_by_a_newer_release() {
    let conn = SqliteDatabase::open_in_memory().unwrap().conn();
    connect_writer(&conn);
    conn.lock()
        .unwrap()
        .execute(
            "INSERT INTO eventuary_migrations (relations, name, checksum) \
             VALUES ('events', '0099_from_the_future', 'unknown')",
            [],
        )
        .unwrap();

    let error = SqliteWriter::connect(Arc::clone(&conn), SqliteWriterConfig::default())
        .err()
        .expect("an unknown migration is rejected");

    assert!(
        matches!(&error, Error::Config(message) if message.contains("0099_from_the_future")),
        "{error}"
    );
}

fn index_names(conn: &Connection, table: &str) -> Vec<String> {
    conn.prepare(
        "SELECT name FROM sqlite_master WHERE type = 'index' AND tbl_name = ?1 \
         AND name NOT LIKE 'sqlite_autoindex%' ORDER BY name",
    )
    .unwrap()
    .query_map([table], |row| row.get(0))
    .unwrap()
    .map(Result::unwrap)
    .collect()
}

#[test]
fn a_second_event_log_in_the_same_database_gets_its_own_indexes() {
    let conn = SqliteDatabase::open_in_memory().unwrap().conn();
    connect_writer(&conn);

    let config = SqliteWriterConfig {
        events_relation: SqliteRelationName::new("audit_events").unwrap(),
        ..SqliteWriterConfig::default()
    };
    SqliteWriter::connect(Arc::clone(&conn), config).unwrap();

    let conn = conn.lock().unwrap();
    let of_events: Vec<String> = index_names(&conn, "events")
        .into_iter()
        .map(|name| name.replacen("events_", "audit_events_", 1))
        .collect();
    let of_audit_events = index_names(&conn, "audit_events");
    assert!(!of_audit_events.is_empty());
    assert_eq!(of_audit_events, of_events);
}

#[test]
fn connect_replaces_the_index_names_of_an_earlier_release() {
    let conn = SqliteDatabase::open_in_memory().unwrap().conn();
    connect_writer(&conn);
    let current = index_names(&conn.lock().unwrap(), "events");
    conn.lock()
        .unwrap()
        .execute_batch(
            "DROP INDEX events_timestamp_idx; \
             CREATE INDEX idx_events_timestamp ON events (timestamp); \
             DROP TABLE eventuary_migrations;",
        )
        .unwrap();

    connect_writer(&conn);

    assert_eq!(index_names(&conn.lock().unwrap(), "events"), current);
}

#[test]
fn verify_rejects_a_database_that_is_behind_and_leaves_it_as_it_was() {
    let conn = SqliteDatabase::open_in_memory().unwrap().conn();
    let migrator = migrator(&conn);
    let before = schema_version(&conn.lock().unwrap());

    let error = migrator.verify().unwrap_err();

    assert!(
        matches!(&error, Error::Config(message)
            if message.contains("events is at schema version 0 and this release needs 1")),
        "{error}"
    );
    assert_eq!(schema_version(&conn.lock().unwrap()), before);

    migrator.run().unwrap();

    migrator.verify().unwrap();
}

#[test]
fn status_reports_the_schema_version_and_when_each_migration_was_applied() {
    let conn = SqliteDatabase::open_in_memory().unwrap().conn();
    let schema = SqliteWriter::schema(&SqliteWriterConfig::default());
    let before = schema.status(&conn.lock().unwrap()).unwrap();
    assert_eq!((before.version(), before.target_version()), (0, 1));
    assert!(before.migrations[0].applied_at.is_none());
    let started = Utc::now();

    schema.apply(&conn.lock().unwrap()).unwrap();

    let after = schema.status(&conn.lock().unwrap()).unwrap();
    assert_eq!(after.version(), schema.version());
    assert!(after.is_current());
    let applied_at = after.migrations[0].applied_at.unwrap();
    assert!(
        applied_at >= started - Duration::seconds(5)
            && applied_at <= Utc::now() + Duration::seconds(5),
        "applied at {applied_at}"
    );
}

#[test]
fn a_pending_script_that_fails_applies_nothing() {
    let conn = SqliteDatabase::open_in_memory().unwrap().conn();
    let schema = SqliteWriter::schema(&SqliteWriterConfig::default());
    let script = schema.pending_sql(&conn.lock().unwrap()).unwrap();
    let recorded = "VALUES ('events', '0001_init'";
    assert_eq!(script.matches(recorded).count(), 1);
    let failing = script.replace(recorded, "VALUES (no_such_column, '0001_init'");

    {
        let guard = conn.lock().unwrap();
        guard
            .execute_batch(&failing)
            .expect_err("the script stops at the broken ledger row");
        guard.execute_batch("ROLLBACK").unwrap();
        let tables: i64 = guard
            .query_row("SELECT count(*) FROM sqlite_master", [], |row| row.get(0))
            .unwrap();
        assert_eq!(tables, 0);
    }

    connect_writer(&conn);
    schema.verify(&conn.lock().unwrap()).unwrap();
}

#[test]
fn connect_reads_a_ledger_row_stamped_with_current_timestamp() {
    let conn = SqliteDatabase::open_in_memory().unwrap().conn();
    connect_writer(&conn);
    for stamp in [
        "CURRENT_TIMESTAMP",
        "datetime('now')",
        "datetime('now', 'subsec')",
    ] {
        conn.lock()
            .unwrap()
            .execute(
                &format!("UPDATE eventuary_migrations SET applied_at = {stamp}"),
                [],
            )
            .unwrap();

        connect_writer(&conn);

        let status = SqliteWriter::schema(&SqliteWriterConfig::default())
            .status(&conn.lock().unwrap())
            .unwrap();
        let applied_at = status.migrations[0].applied_at.expect(stamp);
        assert!(
            (Utc::now() - applied_at).abs() < Duration::seconds(5),
            "{stamp}"
        );
    }
}

#[test]
fn connect_rejects_a_ledger_row_whose_time_cannot_be_read() {
    let conn = SqliteDatabase::open_in_memory().unwrap().conn();
    connect_writer(&conn);
    conn.lock()
        .unwrap()
        .execute(
            "UPDATE eventuary_migrations SET applied_at = 'yesterday'",
            [],
        )
        .unwrap();

    let error = SqliteWriter::connect(Arc::clone(&conn), SqliteWriterConfig::default())
        .err()
        .expect("an unreadable time is reported");

    assert!(
        matches!(&error, Error::Store(message) if message.contains("applied_at yesterday")),
        "{error}"
    );
}
