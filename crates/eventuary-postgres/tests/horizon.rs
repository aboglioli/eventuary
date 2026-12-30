use std::time::Duration;

use chrono::{TimeDelta, Utc};
use futures::{Stream, StreamExt};
use sqlx::PgPool;
use testcontainers::core::{IntoContainerPort, WaitFor};
use testcontainers::runners::AsyncRunner;
use testcontainers::{ContainerAsync, GenericImage, ImageExt};
use tokio::time::timeout;

use eventuary_core::io::reader::{
    Stall, StallDetectorConfig, StallDetectorReader, StallHooks, StallProbe,
};
use eventuary_core::io::{Acker, Message, Reader, Writer};
use eventuary_core::{Error, Event, Payload, StartFrom, StopAt};
use eventuary_postgres::database::PgDatabase;
use eventuary_postgres::reader::{
    PgCursor, PgCursorAcker, PgReader, PgReaderConfig, PgStallProbe, PgSubscription,
};
use eventuary_postgres::writer::{PgWriter, PgWriterConfig};

const QUIET: Duration = Duration::from_millis(600);
const PATIENCE: Duration = Duration::from_secs(10);

async fn start_postgres() -> (ContainerAsync<GenericImage>, PgPool) {
    let container = GenericImage::new("postgres", "19-alpine")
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
    PgWriter::prepare_schema(&pool, &PgWriterConfig::default())
        .await
        .unwrap();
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

fn reader(pool: &PgPool) -> PgReader {
    PgReader::new(
        pool.clone(),
        PgReaderConfig {
            poll_interval: Duration::from_millis(20),
            ..PgReaderConfig::default()
        },
    )
}

fn subscription(start: StartFrom<PgCursor>, stop_at: StopAt<PgCursor>) -> PgSubscription {
    PgSubscription {
        start,
        stop_at,
        ..PgSubscription::default()
    }
}

async fn next_key<S>(stream: &mut S) -> String
where
    S: Stream<Item = eventuary_core::Result<Message<PgCursorAcker, PgCursor>>> + Unpin,
{
    let message = timeout(PATIENCE, stream.next())
        .await
        .expect("an event within the patience window")
        .expect("stream still open")
        .expect("no read error");
    message.acker().ack().await.unwrap();
    message.event().key().as_str().to_owned()
}

async fn assert_quiet<S>(stream: &mut S)
where
    S: Stream<Item = eventuary_core::Result<Message<PgCursorAcker, PgCursor>>> + Unpin,
{
    assert!(
        timeout(QUIET, stream.next()).await.is_err(),
        "no event should be delivered yet"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn reader_delivers_an_event_that_commits_after_a_later_sequence_was_read() {
    let (_c, pool) = start_postgres().await;
    let writer = PgWriter::new(pool.clone());
    let mut open = pool.begin().await.unwrap();
    writer.write_with(&mut *open, &event("late")).await.unwrap();
    writer.write(&event("early")).await.unwrap();

    let mut stream = reader(&pool)
        .read(subscription(StartFrom::Earliest, StopAt::Never))
        .await
        .unwrap();
    assert_quiet(&mut stream).await;
    open.commit().await.unwrap();

    assert_eq!(next_key(&mut stream).await, "late");
    assert_eq!(next_key(&mut stream).await, "early");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn reader_holds_back_events_while_an_older_transaction_is_open() {
    let (_c, pool) = start_postgres().await;
    let writer = PgWriter::new(pool.clone());
    let mut open = pool.begin().await.unwrap();
    writer
        .write_with(&mut *open, &event("first"))
        .await
        .unwrap();
    writer.write(&event("second")).await.unwrap();

    let mut stream = reader(&pool)
        .read(subscription(StartFrom::Earliest, StopAt::Never))
        .await
        .unwrap();
    assert_quiet(&mut stream).await;

    open.rollback().await.unwrap();
    assert_eq!(next_key(&mut stream).await, "second");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn reader_orders_events_by_transaction_then_sequence() {
    let (_c, pool) = start_postgres().await;
    let writer = PgWriter::new(pool.clone());
    let mut older = pool.begin().await.unwrap();
    sqlx::query("SELECT pg_current_xact_id()")
        .execute(&mut *older)
        .await
        .unwrap();
    writer.write(&event("newer-transaction")).await.unwrap();
    writer
        .write_with(&mut *older, &event("older-transaction"))
        .await
        .unwrap();
    older.commit().await.unwrap();

    let mut stream = reader(&pool)
        .read(subscription(StartFrom::Earliest, StopAt::Never))
        .await
        .unwrap();
    assert_eq!(next_key(&mut stream).await, "older-transaction");
    assert_eq!(next_key(&mut stream).await, "newer-transaction");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn reader_continues_after_a_transaction_rolls_back() {
    let (_c, pool) = start_postgres().await;
    let writer = PgWriter::new(pool.clone());
    let mut aborted = pool.begin().await.unwrap();
    writer
        .write_with(&mut *aborted, &event("aborted"))
        .await
        .unwrap();
    aborted.rollback().await.unwrap();
    writer.write(&event("kept")).await.unwrap();

    let mut stream = reader(&pool)
        .read(subscription(StartFrom::Earliest, StopAt::Never))
        .await
        .unwrap();
    assert_eq!(next_key(&mut stream).await, "kept");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn reader_resumes_from_a_legacy_sequence_cursor() {
    let (_c, pool) = start_postgres().await;
    let writer = PgWriter::new(pool.clone());
    for key in ["a", "b", "c"] {
        writer.write(&event(key)).await.unwrap();
    }
    sqlx::query("UPDATE events SET tx_id = 0")
        .execute(&pool)
        .await
        .unwrap();
    writer.write(&event("d")).await.unwrap();

    let mut stream = reader(&pool)
        .read(subscription(StartFrom::Earliest, StopAt::CurrentEnd))
        .await
        .unwrap();
    let first = timeout(PATIENCE, stream.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    let mut legacy = serde_json::to_value(first.cursor()).unwrap();
    legacy.as_object_mut().unwrap().remove("tx_id");
    let cursor: PgCursor = serde_json::from_value(legacy).unwrap();
    drop(stream);

    let mut resumed = reader(&pool)
        .read(subscription(StartFrom::After(cursor), StopAt::Never))
        .await
        .unwrap();
    assert_eq!(next_key(&mut resumed).await, "b");
    assert_eq!(next_key(&mut resumed).await, "c");
    assert_eq!(next_key(&mut resumed).await, "d");
    assert_quiet(&mut resumed).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn resuming_after_a_cursor_delivers_the_events_that_follow_it() {
    let (_c, pool) = start_postgres().await;
    let writer = PgWriter::new(pool.clone());
    for key in ["a", "b", "c"] {
        writer.write(&event(key)).await.unwrap();
    }

    let mut stream = reader(&pool)
        .read(subscription(StartFrom::Earliest, StopAt::Never))
        .await
        .unwrap();
    next_key(&mut stream).await;
    let second = timeout(PATIENCE, stream.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    second.acker().ack().await.unwrap();
    let cursor = *second.cursor();
    drop(stream);

    let mut resumed = reader(&pool)
        .read(subscription(StartFrom::After(cursor), StopAt::Never))
        .await
        .unwrap();
    assert_eq!(next_key(&mut resumed).await, "c");
    assert_quiet(&mut resumed).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn latest_start_delivers_events_of_transactions_open_at_start() {
    let (_c, pool) = start_postgres().await;
    let writer = PgWriter::new(pool.clone());
    let mut open = pool.begin().await.unwrap();
    writer.write_with(&mut *open, &event("open")).await.unwrap();
    writer.write(&event("committed")).await.unwrap();

    let mut stream = reader(&pool)
        .read(subscription(StartFrom::Latest, StopAt::Never))
        .await
        .unwrap();
    open.commit().await.unwrap();

    assert_eq!(next_key(&mut stream).await, "open");
    assert_eq!(next_key(&mut stream).await, "committed");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn timestamp_start_delivers_events_of_transactions_open_at_start() {
    let (_c, pool) = start_postgres().await;
    let writer = PgWriter::new(pool.clone());
    let since = Utc::now() - TimeDelta::minutes(1);
    let mut open = pool.begin().await.unwrap();
    writer.write_with(&mut *open, &event("open")).await.unwrap();
    writer.write(&event("committed")).await.unwrap();

    let mut stream = reader(&pool)
        .read(subscription(StartFrom::Timestamp(since), StopAt::Never))
        .await
        .unwrap();
    open.commit().await.unwrap();

    assert_eq!(next_key(&mut stream).await, "open");
    assert_eq!(next_key(&mut stream).await, "committed");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn stop_at_current_end_excludes_events_of_open_transactions() {
    let (_c, pool) = start_postgres().await;
    let writer = PgWriter::new(pool.clone());
    writer.write(&event("settled")).await.unwrap();
    let mut open = pool.begin().await.unwrap();
    writer.write_with(&mut *open, &event("open")).await.unwrap();

    let mut stream = reader(&pool)
        .read(subscription(StartFrom::Earliest, StopAt::CurrentEnd))
        .await
        .unwrap();
    assert_eq!(next_key(&mut stream).await, "settled");
    let end = timeout(PATIENCE, stream.next()).await.unwrap();
    assert!(end.is_none());
    open.commit().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn events_carry_the_id_of_the_transaction_that_wrote_them() {
    let (_c, pool) = start_postgres().await;
    let writer = PgWriter::new(pool.clone());
    let mut tx = pool.begin().await.unwrap();
    writer
        .write_all_with(&mut *tx, &[event("a"), event("b")])
        .await
        .unwrap();
    let expected: i64 = sqlx::query_scalar("SELECT pg_current_xact_id()::text::bigint")
        .fetch_one(&mut *tx)
        .await
        .unwrap();
    tx.commit().await.unwrap();

    let stored: Vec<i64> = sqlx::query_scalar("SELECT tx_id FROM events ORDER BY sequence")
        .fetch_all(&pool)
        .await
        .unwrap();
    assert_eq!(stored, vec![expected, expected]);
}

#[tokio::test]
async fn reader_rejects_events_copied_from_a_cluster_with_higher_transaction_ids() {
    let (_container, pool) = start_postgres().await;
    let writer = PgWriter::new(pool.clone());
    writer.write(&event("copied")).await.unwrap();
    sqlx::query("UPDATE events SET tx_id = 4000000000")
        .execute(&pool)
        .await
        .unwrap();

    let mut stream = reader(&pool)
        .read(subscription(StartFrom::Earliest, StopAt::Never))
        .await
        .unwrap();

    let outcome = timeout(PATIENCE, stream.next()).await.unwrap().unwrap();
    assert!(
        matches!(&outcome, Err(Error::Config(message)) if message.contains("4000000000")),
        "expected a configuration error"
    );
}

#[tokio::test]
async fn reader_delivers_copied_events_once_the_transaction_counter_has_passed_them() {
    let (_container, pool) = start_postgres().await;
    let writer = PgWriter::new(pool.clone());
    writer.write(&event("copied")).await.unwrap();
    sqlx::query("UPDATE events SET tx_id = pg_current_xact_id()::text::bigint + 5000")
        .execute(&pool)
        .await
        .unwrap();

    sqlx::raw_sql(
        "DO $$ \
         DECLARE target bigint := (SELECT max(tx_id) FROM events); \
         BEGIN \
             WHILE pg_current_xact_id()::text::bigint <= target LOOP \
                 COMMIT; \
             END LOOP; \
         END $$",
    )
    .execute(&pool)
    .await
    .unwrap();
    writer.write(&event("written-after")).await.unwrap();

    let mut stream = reader(&pool)
        .read(subscription(StartFrom::Earliest, StopAt::Never))
        .await
        .unwrap();

    assert_eq!(next_key(&mut stream).await, "copied");
    assert_eq!(next_key(&mut stream).await, "written-after");
}

struct StallReports(tokio::sync::mpsc::UnboundedSender<(bool, Stall)>);

impl StallHooks for StallReports {
    fn on_stall(&self, stall: &Stall) {
        let _ = self.0.send((true, stall.clone()));
    }

    fn on_recover(&self, stall: &Stall) {
        let _ = self.0.send((false, stall.clone()));
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_transaction_left_open_is_reported_as_a_stall_until_it_ends() {
    let (_c, pool) = start_postgres().await;
    let writer = PgWriter::new(pool.clone());
    let probe = PgStallProbe::new(pool.clone(), &PgReaderConfig::default());
    assert_eq!(probe.blockage().await.unwrap(), None);

    let mut open = pool.begin().await.unwrap();
    let open_id: i64 = sqlx::query_scalar("SELECT pg_current_xact_id()::text::bigint")
        .fetch_one(&mut *open)
        .await
        .unwrap();
    assert_eq!(probe.blockage().await.unwrap(), None);
    writer.write(&event("held")).await.unwrap();

    let (reports, mut reported) = tokio::sync::mpsc::unbounded_channel();
    let detector = StallDetectorReader::with_config(
        reader(&pool),
        probe,
        StallReports(reports),
        StallDetectorConfig::new(Duration::from_millis(50), Duration::from_millis(300)).unwrap(),
    );
    let mut stream = detector
        .read(subscription(StartFrom::Earliest, StopAt::Never))
        .await
        .unwrap();

    let (is_stalled, stall) = timeout(PATIENCE, reported.recv()).await.unwrap().unwrap();
    assert!(is_stalled);
    assert_eq!(
        stall.cause(),
        format!("transaction {open_id} is still running")
    );
    assert_eq!(stall.held_back(), 1);
    assert!(stall.blocked_for() >= Duration::from_millis(300));
    assert_quiet(&mut stream).await;

    open.rollback().await.unwrap();

    assert_eq!(next_key(&mut stream).await, "held");
    let recovered = timeout(PATIENCE, async {
        loop {
            match reported.recv().await {
                Some((true, _)) => continue,
                other => break other,
            }
        }
    })
    .await
    .unwrap();
    assert!(matches!(recovered, Some((false, _))));
}
