use std::num::NonZeroU32;
use std::time::Instant;

use sqlx::{PgPool, Row};
use testcontainers::core::{IntoContainerPort, WaitFor};
use testcontainers::runners::AsyncRunner;
use testcontainers::{ContainerAsync, GenericImage, ImageExt};

use eventuary_core::io::Writer;
use eventuary_core::partition::{EventKeyPartitionKeyResolver, Fnv1a64PartitionHasher};
use eventuary_core::{Event, EventId, Metadata, Payload, SchemaVersion};
use eventuary_postgres::database::PgDatabase;
use eventuary_postgres::writer::{PgPartitioningConfig, PgWriter, PgWriterConfig};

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
    PgWriter::prepare_schema(&pool, &PgWriterConfig::default())
        .await
        .unwrap();
    (container, pool)
}

fn event(key: &str, body: &str) -> Event {
    Event::builder(
        "acme",
        "/orders",
        "order.placed",
        key,
        Payload::from_string(body),
    )
    .unwrap()
    .build()
    .unwrap()
}

async fn events_count(pool: &PgPool) -> i64 {
    sqlx::query_scalar("SELECT COUNT(*) FROM events")
        .fetch_one(pool)
        .await
        .unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn write_all_assigns_sequences_in_slice_order() {
    let (_c, pool) = start_postgres().await;
    let writer = PgWriter::new(pool.clone());
    let events: Vec<Event> = (0..5000)
        .map(|n| event(&format!("key-{}", n % 17), &format!("body-{n}")))
        .collect();

    writer.write_all(&events).await.unwrap();

    let stored: Vec<String> = sqlx::query_scalar("SELECT id::text FROM events ORDER BY sequence")
        .fetch_all(&pool)
        .await
        .unwrap();
    let expected: Vec<String> = events.iter().map(|e| e.id().to_string()).collect();
    assert_eq!(stored, expected);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn write_all_is_atomic_when_one_event_is_invalid_for_the_database() {
    let (_c, pool) = start_postgres().await;
    let writer = PgWriter::new(pool.clone());
    let duplicate = event("dup", "{}");
    let events = vec![
        event("a", "{}"),
        duplicate.clone(),
        duplicate,
        event("b", "{}"),
    ];

    assert!(writer.write_all(&events).await.is_err());

    assert_eq!(events_count(&pool).await, 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn write_all_with_a_caller_transaction_rolls_back_with_the_callers_state() {
    let (_c, pool) = start_postgres().await;
    let writer = PgWriter::new(pool.clone());

    let mut tx = pool.begin().await.unwrap();
    writer
        .write_all_with(&mut *tx, &[event("a", "{}"), event("b", "{}")])
        .await
        .unwrap();
    tx.rollback().await.unwrap();

    assert_eq!(events_count(&pool).await, 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_failed_batch_leaves_the_callers_transaction_usable() {
    let (_c, pool) = start_postgres().await;
    let writer = PgWriter::new(pool.clone());
    let duplicate = event("dup", "{}");

    let mut tx = pool.begin().await.unwrap();
    writer
        .write_with(&mut *tx, &event("kept", "{}"))
        .await
        .unwrap();
    assert!(
        writer
            .write_all_with(&mut *tx, &[duplicate.clone(), duplicate])
            .await
            .is_err()
    );
    tx.commit().await.unwrap();

    assert_eq!(events_count(&pool).await, 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn write_all_splits_a_large_batch_into_chunks_and_keeps_one_transaction() {
    let (_c, pool) = start_postgres().await;
    let writer = PgWriter::new(pool.clone());
    let mut events: Vec<Event> = (0..2500)
        .map(|n| event("bulk", &format!("body-{n}")))
        .collect();
    let duplicate = events[0].clone();
    events.push(duplicate);

    assert!(writer.write_all(&events).await.is_err());
    assert_eq!(events_count(&pool).await, 0);

    events.pop();
    writer.write_all(&events).await.unwrap();
    assert_eq!(events_count(&pool).await, 2500);
    let transactions: i64 = sqlx::query_scalar("SELECT COUNT(DISTINCT xmin::text) FROM events")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(transactions, 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn write_of_one_event_round_trips_every_field() {
    let (_c, pool) = start_postgres().await;
    let config = PgWriterConfig {
        partitioning: PgPartitioningConfig::inline(
            NonZeroU32::new(4).unwrap(),
            EventKeyPartitionKeyResolver::new(),
            Fnv1a64PartitionHasher,
        ),
        ..PgWriterConfig::default()
    };
    let writer = PgWriter::new_with_config(pool.clone(), config);
    let id = EventId::new();
    let original = Event::builder(
        "acme",
        "/orders/eu",
        "order.placed",
        "order-9",
        Payload::from_json(&serde_json::json!({"total": 12})).unwrap(),
    )
    .unwrap()
    .id(id)
    .metadata(Metadata::new().with("source", "test").unwrap())
    .schema_version(SchemaVersion::new(3).unwrap())
    .build()
    .unwrap();

    writer.write(&original).await.unwrap();

    let row = sqlx::query(
        "SELECT id::text AS id, organization, namespace, topic, event_key, \
         payload::text AS payload, content_type, metadata::text AS metadata, \
         partition_key, partition_hash, partition_id, partition_count, partition_strategy, \
         schema_version, spec_version FROM events",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(row.get::<String, _>("id"), id.to_string());
    assert_eq!(row.get::<String, _>("organization"), "acme");
    assert_eq!(row.get::<String, _>("namespace"), "/orders/eu");
    assert_eq!(row.get::<String, _>("topic"), "order.placed");
    assert_eq!(row.get::<String, _>("event_key"), "order-9");
    assert!(row.get::<String, _>("payload").contains("12"));
    assert_eq!(row.get::<String, _>("metadata"), r#"{"source": "test"}"#);
    assert!(row.get::<Option<String>, _>("partition_key").is_some());
    assert!(row.get::<Option<i64>, _>("partition_hash").is_some());
    assert_eq!(row.get::<Option<i64>, _>("partition_count"), Some(4));
    assert!(row.get::<Option<i64>, _>("partition_id").unwrap() < 4);
    assert!(row.get::<Option<String>, _>("partition_strategy").is_some());
    assert_eq!(row.get::<i32, _>("schema_version"), 3);
    assert_eq!(row.get::<i32, _>("spec_version"), 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn write_all_of_an_empty_slice_does_nothing() {
    let (_c, pool) = start_postgres().await;
    let writer = PgWriter::new(pool.clone());

    writer.write_all(&[]).await.unwrap();

    assert_eq!(events_count(&pool).await, 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "benchmark"]
async fn write_all_throughput() {
    let (_c, pool) = start_postgres().await;
    let writer = std::sync::Arc::new(PgWriter::new(pool.clone()));
    let tasks = 16;
    let batches_per_task = 31;
    let batch_size = 200;
    let started = Instant::now();
    let handles: Vec<_> = (0..tasks)
        .map(|task| {
            let writer = std::sync::Arc::clone(&writer);
            tokio::spawn(async move {
                for batch in 0..batches_per_task {
                    let events: Vec<Event> = (0..batch_size)
                        .map(|n| {
                            event(
                                &format!("key-{}", (task * 31 + batch) % 500),
                                &format!(
                                    "{{\"kind\":\"stock.moved\",\"qty\":{n},\"item\":\"oak-logs-green\"}}"
                                ),
                            )
                        })
                        .collect();
                    writer.write_all(&events).await.unwrap();
                }
            })
        })
        .collect();
    for handle in handles {
        handle.await.unwrap();
    }
    let total = tasks * batches_per_task * batch_size;
    println!(
        "write_all throughput: {:.0} events/s",
        total as f64 / started.elapsed().as_secs_f64()
    );
}
