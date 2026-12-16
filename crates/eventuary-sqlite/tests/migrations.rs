use std::sync::{Arc, Barrier};
use std::thread;

use rusqlite::Connection;

use eventuary_sqlite::database::{SqliteConn, SqliteDatabase};
use eventuary_sqlite::dedupe::{SqliteDedupeStore, SqliteDedupeStoreConfig};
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
