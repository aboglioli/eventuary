use std::num::NonZeroU32;
use std::time::Duration;

use futures::StreamExt;
use futures::future::join_all;
use sqlx::PgPool;
use testcontainers::core::{IntoContainerPort, WaitFor};
use testcontainers::runners::AsyncRunner;
use testcontainers::{ContainerAsync, GenericImage, ImageExt};
use tokio::time::timeout;

use eventuary_core::io::reader::{CheckpointKey, CheckpointScope, CheckpointStore};
use eventuary_core::io::{ConsumerGroupId, CursorId, Reader, StreamId, Writer};
use eventuary_core::{Event, Partition, Payload, StartFrom, StopAt};
use eventuary_postgres::checkpoint::{PgCheckpointStore, PgCheckpointStoreConfig};
use eventuary_postgres::database::PgDatabase;
use eventuary_postgres::dedupe::{PgDedupeStore, PgDedupeStoreConfig};
use eventuary_postgres::reader::{PgCursor, PgReader, PgReaderConfig, PgSubscription};
use eventuary_postgres::relation::PgRelationName;
use eventuary_postgres::writer::{PgWriter, PgWriterConfig};

const PATIENCE: Duration = Duration::from_secs(10);

const EVENT_LOG_OF_0_3_0: &str = r#"
CREATE TABLE IF NOT EXISTS events (
    sequence BIGSERIAL PRIMARY KEY,
    id UUID NOT NULL UNIQUE,
    organization TEXT NOT NULL,
    namespace TEXT NOT NULL,
    topic TEXT NOT NULL,
    event_key TEXT NOT NULL,
    payload JSONB NOT NULL,
    content_type TEXT NOT NULL,
    metadata JSONB NOT NULL,
    partition_key TEXT,
    partition_hash BIGINT,
    partition_id BIGINT,
    partition_count BIGINT,
    partition_strategy TEXT,
    timestamp TIMESTAMPTZ NOT NULL,
    schema_version INTEGER NOT NULL,
    spec_version INTEGER NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_events_org_sequence ON events (organization, sequence);
CREATE INDEX IF NOT EXISTS idx_events_org_topic_sequence ON events (organization, topic, sequence);
CREATE INDEX IF NOT EXISTS idx_events_org_namespace_sequence ON events (organization, namespace, sequence);
CREATE INDEX IF NOT EXISTS idx_events_timestamp ON events (timestamp);

CREATE INDEX IF NOT EXISTS idx_events_partition_count_id_sequence
ON events (partition_count, partition_id, sequence)
WHERE partition_id IS NOT NULL;

CREATE INDEX IF NOT EXISTS idx_events_org_ns_partition_count_id_sequence
ON events (organization, namespace, partition_count, partition_id, sequence)
WHERE partition_id IS NOT NULL;
CREATE INDEX IF NOT EXISTS idx_events_org_namespace_key_sequence ON events (organization, namespace, event_key, sequence);
"#;

async fn start_postgres() -> (ContainerAsync<GenericImage>, PgPool) {
    let container = GenericImage::new("postgres", "18-alpine")
        .with_exposed_port(5432.tcp())
        .with_wait_for(WaitFor::message_on_stderr(
            "database system is ready to accept connections",
        ))
        .with_env_var("POSTGRES_USER", "eventuary")
        .with_env_var("POSTGRES_PASSWORD", "eventuary")
        .with_env_var("POSTGRES_DB", "eventuary")
        .start()
        .await
        .expect("postgres start");
    let port = container.get_host_port_ipv4(5432).await.unwrap();
    let url = format!("postgres://eventuary:eventuary@127.0.0.1:{port}/eventuary");
    let db = PgDatabase::connect(&url).await.unwrap();
    let pool = db.pool();
    (container, pool)
}

fn event(key: &str) -> Event {
    Event::builder(
        "acme",
        "/orders",
        "order.placed",
        key,
        Payload::from_string("{}"),
    )
    .unwrap()
    .build()
    .unwrap()
}

async fn connect_writer(pool: &PgPool) -> PgWriter {
    PgWriter::connect(pool.clone(), PgWriterConfig::default())
        .await
        .unwrap()
}

async fn ledger(pool: &PgPool) -> Vec<(String, String, String)> {
    sqlx::query_as(
        "SELECT relations, name, applied_at::text FROM eventuary_migrations \
         ORDER BY relations, name",
    )
    .fetch_all(pool)
    .await
    .unwrap()
}

async fn indexes(pool: &PgPool) -> Vec<(i64, String)> {
    sqlx::query_as(
        "SELECT i.indexrelid::bigint, c.relname::text FROM pg_index i \
         JOIN pg_class c ON c.oid = i.indexrelid \
         WHERE i.indrelid = 'events'::regclass ORDER BY c.relname",
    )
    .fetch_all(pool)
    .await
    .unwrap()
}

async fn index_names(pool: &PgPool) -> Vec<String> {
    indexes(pool).await.into_iter().map(|row| row.1).collect()
}

#[tokio::test]
async fn second_connect_keeps_every_index_and_ledger_row() {
    let (_container, pool) = start_postgres().await;
    connect_writer(&pool).await;
    let before = (indexes(&pool).await, ledger(&pool).await);

    connect_writer(&pool).await;

    assert_eq!((indexes(&pool).await, ledger(&pool).await), before);
    assert_eq!(before.1.len(), 4);
}

#[tokio::test]
async fn second_connect_takes_no_lock_on_the_event_log() {
    let (_container, pool) = start_postgres().await;
    connect_writer(&pool).await;
    let mut busy = pool.begin().await.unwrap();
    sqlx::query("LOCK TABLE events IN ACCESS EXCLUSIVE MODE")
        .execute(&mut *busy)
        .await
        .unwrap();

    timeout(PATIENCE, connect_writer(&pool))
        .await
        .expect("connect must not wait for the event log");
}

#[tokio::test]
async fn connect_upgrades_a_0_3_0_event_log() {
    let (_container, pool) = start_postgres().await;
    sqlx::raw_sql(EVENT_LOG_OF_0_3_0)
        .execute(&pool)
        .await
        .unwrap();
    PgWriter::new(pool.clone())
        .write(&event("before"))
        .await
        .unwrap();

    let writer = connect_writer(&pool).await;
    writer.write(&event("after")).await.unwrap();

    let (_fresh_container, fresh) = start_postgres().await;
    connect_writer(&fresh).await;
    assert_eq!(index_names(&pool).await, index_names(&fresh).await);

    let mut stream = PgReader::new(pool.clone(), PgReaderConfig::default())
        .read(PgSubscription {
            start: StartFrom::Earliest,
            stop_at: StopAt::CurrentEnd,
            ..PgSubscription::default()
        })
        .await
        .unwrap();
    let mut delivered = Vec::new();
    while let Some(message) = timeout(PATIENCE, stream.next()).await.unwrap() {
        let message = message.unwrap();
        delivered.push((
            message.event().key().as_str().to_owned(),
            message.cursor().tx_id() == 0,
        ));
        message.ack().await.unwrap();
    }
    assert_eq!(
        delivered,
        [("before".to_owned(), true), ("after".to_owned(), false)]
    );
}

#[tokio::test]
async fn connect_recreates_a_dropped_event_log_completely() {
    let (_container, pool) = start_postgres().await;
    connect_writer(&pool).await;
    let before = index_names(&pool).await;
    sqlx::query("DROP TABLE events")
        .execute(&pool)
        .await
        .unwrap();

    let writer = connect_writer(&pool).await;

    writer.write(&event("again")).await.unwrap();
    assert_eq!(index_names(&pool).await, before);
    assert_eq!(ledger(&pool).await.len(), 4);
}

#[tokio::test]
async fn concurrent_connects_apply_each_migration_once() {
    let (_container, pool) = start_postgres().await;

    join_all((0..8).map(|_| connect_writer(&pool))).await;

    assert_eq!(ledger(&pool).await.len(), 4);
}

#[tokio::test]
async fn ledger_lives_in_the_schema_of_the_component() {
    let (_container, pool) = start_postgres().await;
    PgWriter::connect(
        pool.clone(),
        PgWriterConfig {
            events_relation: PgRelationName::new("log.events").unwrap(),
            ..PgWriterConfig::default()
        },
    )
    .await
    .unwrap();
    PgDedupeStore::connect(pool.clone(), PgDedupeStoreConfig::default())
        .await
        .unwrap();

    let in_log: Vec<String> =
        sqlx::query_scalar("SELECT DISTINCT relations FROM log.eventuary_migrations")
            .fetch_all(&pool)
            .await
            .unwrap();
    assert_eq!(in_log, ["events"]);
    let in_public: Vec<String> = ledger(&pool).await.into_iter().map(|row| row.0).collect();
    assert_eq!(in_public, ["dedupe_keys"]);
}

#[tokio::test]
async fn a_checkpoint_stored_by_0_3_0_advances_to_a_cursor_of_a_lower_transaction_id() {
    let (_container, pool) = start_postgres().await;
    let store =
        PgCheckpointStore::<PgCursor>::connect(pool.clone(), PgCheckpointStoreConfig::default())
            .await
            .unwrap();
    let partition = Partition::new(0, NonZeroU32::new(1).unwrap()).unwrap();
    let stored_sequence = 5_000_000_i64;
    let mut stored = serde_json::to_value(PgCursor::new(0, stored_sequence, partition)).unwrap();
    stored.as_object_mut().unwrap().remove("tx_id");
    sqlx::query(
        "INSERT INTO consumer_offsets \
           (consumer_group_id, stream_id, cursor_id, cursor, cursor_order) \
         VALUES ('billing', 'orders', 'global', $1, int8send($2 # (-9223372036854775807 - 1)))",
    )
    .bind(stored)
    .bind(stored_sequence)
    .execute(&pool)
    .await
    .unwrap();

    let key = CheckpointKey::new(
        CheckpointScope::new(
            ConsumerGroupId::new("billing").unwrap(),
            StreamId::new("orders").unwrap(),
        ),
        CursorId::global(),
    );
    assert_eq!(
        store.load(&key).await.unwrap(),
        Some(PgCursor::new(0, stored_sequence, partition))
    );

    let within_the_old_rows = PgCursor::new(0, stored_sequence + 1, partition);
    store.commit(&key, within_the_old_rows).await.unwrap();
    assert_eq!(store.load(&key).await.unwrap(), Some(within_the_old_rows));

    let first_new_row = PgCursor::new(900, stored_sequence + 2, partition);
    store.commit(&key, first_new_row).await.unwrap();
    assert_eq!(store.load(&key).await.unwrap(), Some(first_new_row));

    store.commit(&key, within_the_old_rows).await.unwrap();
    assert_eq!(store.load(&key).await.unwrap(), Some(first_new_row));
}
