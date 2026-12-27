use std::num::NonZeroU32;
use std::time::Duration;

use futures::StreamExt;
use sqlx::PgPool;
use testcontainers::core::{IntoContainerPort, WaitFor};
use testcontainers::runners::AsyncRunner;
use testcontainers::{ContainerAsync, GenericImage, ImageExt};
use tokio::time::timeout;

use eventuary_core::io::ConsumerGroupId;
use eventuary_core::io::filter::EventFilter;
use eventuary_core::io::reader::{
    CachedStallProbe, CheckpointReader, CheckpointScope, CheckpointStore, CheckpointSubscription,
    PartitionedCursor, PartitionedReader, PartitionedReaderConfig, PartitionedSubscription, Stall,
    StallDetectorConfig, StallDetectorReader, StallHooks,
};
use eventuary_core::io::{Reader, StreamId, Writer};
use eventuary_core::partition::{EventKeyPartitionKeyResolver, Fnv1a64PartitionHasher};
use eventuary_core::{Event, OrganizationId, Payload, StartFrom, StopAt};
use eventuary_postgres::checkpoint::{PgCheckpointStore, PgCheckpointStoreConfig};
use eventuary_postgres::database::PgDatabase;
use eventuary_postgres::reader::{
    PgCursor, PgReader, PgReaderConfig, PgStallProbe, PgSubscription,
};
use eventuary_postgres::writer::{PgPartitioningConfig, PgWriter, PgWriterConfig};

fn writer_config() -> PgWriterConfig {
    PgWriterConfig {
        partitioning: PgPartitioningConfig::inline(
            NonZeroU32::new(4).unwrap(),
            EventKeyPartitionKeyResolver::new(),
            Fnv1a64PartitionHasher,
        ),
        ..PgWriterConfig::default()
    }
}

fn make_writer(pool: PgPool) -> PgWriter {
    PgWriter::new_with_config(pool, writer_config())
}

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
    prepare_test_schema(&pool).await;
    (container, pool)
}

async fn prepare_test_schema(pool: &PgPool) {
    PgWriter::prepare_schema(pool, &writer_config())
        .await
        .unwrap();
    PgCheckpointStore::<PgCursor>::prepare_schema(pool, &PgCheckpointStoreConfig::default())
        .await
        .unwrap();
}

fn ev(org: &str, ns: &str, topic: &str, key: &str) -> Event {
    Event::builder(org, ns, topic, key, Payload::from_string("p"))
        .unwrap()
        .build()
        .expect("valid event")
}

fn fast_config() -> PgReaderConfig {
    PgReaderConfig {
        poll_interval: Duration::from_millis(20),
        ..PgReaderConfig::default()
    }
}

fn sub_for(org: &str) -> PgSubscription {
    PgSubscription {
        start: StartFrom::Earliest,
        stop_at: StopAt::Never,
        filter: EventFilter::for_organization(OrganizationId::new(org).unwrap()),
        batch_size: Some(10),
        limit: None,
        ..PgSubscription::default()
    }
}

fn scope() -> CheckpointScope {
    CheckpointScope::new(
        ConsumerGroupId::new("workers").unwrap(),
        StreamId::new("billing").unwrap(),
    )
}

#[tokio::test]
async fn checkpoint_reader_over_pg_reader_resumes_after_ack() {
    let (_c, pool) = start_postgres().await;
    let writer = make_writer(pool.clone());
    for i in 0..3 {
        writer
            .write(&ev("acme", "/x", "thing.happened", &format!("k{i}")))
            .await
            .unwrap();
    }

    let store =
        PgCheckpointStore::<PgCursor>::new(pool.clone(), PgCheckpointStoreConfig::default());
    let source = PgReader::new(pool.clone(), fast_config());
    let checkpointed = CheckpointReader::new(source, store);

    let mut stream = checkpointed
        .read(CheckpointSubscription::new(sub_for("acme"), scope()))
        .await
        .unwrap();
    let m0 = timeout(Duration::from_secs(5), stream.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(m0.event().key().as_str(), "k0");
    m0.ack().await.unwrap();
    let m1 = timeout(Duration::from_secs(5), stream.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(m1.event().key().as_str(), "k1");
    m1.ack().await.unwrap();
    drop(stream);

    let source2 = PgReader::new(pool.clone(), fast_config());
    let store2 = PgCheckpointStore::<PgCursor>::new(pool, PgCheckpointStoreConfig::default());
    let checkpointed2 = CheckpointReader::new(source2, store2);
    let mut stream2 = checkpointed2
        .read(CheckpointSubscription::new(sub_for("acme"), scope()))
        .await
        .unwrap();
    let next = timeout(Duration::from_secs(5), stream2.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(next.event().key().as_str(), "k2");
}

#[tokio::test]
async fn checkpoint_reader_over_pg_reader_no_advance_on_nack() {
    let (_c, pool) = start_postgres().await;
    let writer = make_writer(pool.clone());
    writer
        .write(&ev("acme", "/x", "thing.happened", "k0"))
        .await
        .unwrap();

    let source = PgReader::new(pool.clone(), fast_config());
    let store =
        PgCheckpointStore::<PgCursor>::new(pool.clone(), PgCheckpointStoreConfig::default());
    let checkpointed = CheckpointReader::new(source, store);

    let mut stream = checkpointed
        .read(CheckpointSubscription::new(sub_for("acme"), scope()))
        .await
        .unwrap();
    let m0 = timeout(Duration::from_secs(5), stream.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    m0.nack().await.unwrap();
    drop(stream);

    let store2 = PgCheckpointStore::<PgCursor>::new(pool, PgCheckpointStoreConfig::default());
    let rows = store2.load_scope(&scope()).await.unwrap();
    assert!(rows.is_empty(), "nack must not commit checkpoint");
}

#[tokio::test]
async fn checkpoint_over_partitioned_pg_reader_stores_per_lane_offsets() {
    let (_c, pool) = start_postgres().await;
    let writer = make_writer(pool.clone());
    for i in 0..6 {
        writer
            .write(&ev("acme", "/x", "thing.happened", &format!("k{i}")))
            .await
            .unwrap();
    }

    let source = PgReader::new(pool.clone(), fast_config());
    let partitioned = PartitionedReader::source(
        source,
        PartitionedReaderConfig {
            partition_count: std::num::NonZeroU32::new(4).unwrap(),
            ..PartitionedReaderConfig::default()
        },
    );
    let store = PgCheckpointStore::<PartitionedCursor<PgCursor>>::new(
        pool.clone(),
        PgCheckpointStoreConfig::default(),
    );
    let checkpointed = CheckpointReader::new(partitioned, store);

    let inner = PartitionedSubscription::new(sub_for("acme"));
    let mut stream = checkpointed
        .read(CheckpointSubscription::new(inner, scope()))
        .await
        .unwrap();
    for _ in 0..6 {
        let msg = timeout(Duration::from_secs(5), stream.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        msg.ack().await.unwrap();
    }
    drop(stream);

    let store2 = PgCheckpointStore::<PartitionedCursor<PgCursor>>::new(
        pool,
        PgCheckpointStoreConfig::default(),
    );
    let rows = store2.load_scope(&scope()).await.unwrap();
    assert!(!rows.is_empty(), "expected per-lane checkpoints persisted");
    for (cursor_id, _cursor) in &rows {
        assert!(
            cursor_id.as_str().starts_with("partition:"),
            "partitioned cursor must be tagged with a named cursor id"
        );
    }
}

#[tokio::test]
async fn partitioned_pg_reader_continues_other_lanes_when_one_lane_unacked() {
    let (_c, pool) = start_postgres().await;
    let writer = make_writer(pool.clone());
    for i in 0..16 {
        writer
            .write(&ev("acme", "/x", "thing.happened", &format!("k{i}")))
            .await
            .unwrap();
    }

    let source = PgReader::new(pool.clone(), fast_config());
    let partitioned = PartitionedReader::source(
        source,
        PartitionedReaderConfig {
            partition_count: std::num::NonZeroU32::new(4).unwrap(),
            ..PartitionedReaderConfig::default()
        },
    );

    let mut stream = partitioned
        .read(PartitionedSubscription::new(sub_for("acme")))
        .await
        .unwrap();
    let mut held = Vec::new();
    let mut lanes_seen = std::collections::HashSet::new();
    for _ in 0..4 {
        let msg = timeout(Duration::from_secs(5), stream.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        lanes_seen.insert(msg.cursor().partition().id());
        held.push(msg);
    }
    assert!(
        lanes_seen.len() >= 2,
        "expected multiple lanes to emit without acks, got {lanes_seen:?}"
    );
    for m in held {
        m.ack().await.unwrap();
    }
}

#[tokio::test]
async fn checkpoint_over_partitioned_resumes_and_skips_acked_events() {
    let (_c, pool) = start_postgres().await;
    let writer = make_writer(pool.clone());
    let keys = ["k0", "k1", "k2", "k3", "k4", "k5", "k6", "k7"];
    for key in &keys {
        writer
            .write(&ev("acme", "/x", "thing.happened", key))
            .await
            .unwrap();
    }

    let scp = scope();
    let mut acked_keys: Vec<String> = Vec::new();

    {
        let source = PgReader::new(pool.clone(), fast_config());
        let partitioned = PartitionedReader::source(
            source,
            PartitionedReaderConfig {
                partition_count: std::num::NonZeroU32::new(4).unwrap(),
                ..PartitionedReaderConfig::default()
            },
        );
        let store = PgCheckpointStore::<PartitionedCursor<PgCursor>>::new(
            pool.clone(),
            PgCheckpointStoreConfig::default(),
        );
        let checkpointed = CheckpointReader::new(partitioned, store);

        let inner = PartitionedSubscription::new(sub_for("acme"));
        let mut stream = checkpointed
            .read(CheckpointSubscription::new(inner, scp.clone()))
            .await
            .unwrap();

        for _ in 0..4 {
            let msg = timeout(Duration::from_secs(5), stream.next())
                .await
                .unwrap()
                .unwrap()
                .unwrap();
            acked_keys.push(msg.event().key().as_str().to_owned());
            msg.ack().await.unwrap();
        }
    }

    let mut resumed_keys: Vec<String> = Vec::new();

    {
        let source2 = PgReader::new(pool.clone(), fast_config());
        let partitioned2 = PartitionedReader::source(
            source2,
            PartitionedReaderConfig {
                partition_count: std::num::NonZeroU32::new(4).unwrap(),
                ..PartitionedReaderConfig::default()
            },
        );
        let store2 = PgCheckpointStore::<PartitionedCursor<PgCursor>>::new(
            pool.clone(),
            PgCheckpointStoreConfig::default(),
        );
        let checkpointed2 = CheckpointReader::new(partitioned2, store2);

        let inner2 = PartitionedSubscription::new(sub_for("acme"));
        let mut stream2 = checkpointed2
            .read(CheckpointSubscription::new(inner2, scp))
            .await
            .unwrap();

        for _ in 0..4 {
            let msg = timeout(Duration::from_secs(5), stream2.next())
                .await
                .unwrap()
                .unwrap()
                .unwrap();
            resumed_keys.push(msg.event().key().as_str().to_owned());
            msg.ack().await.unwrap();
        }
    }

    let acked_set: std::collections::HashSet<&String> = acked_keys.iter().collect();
    let resumed_set: std::collections::HashSet<&String> = resumed_keys.iter().collect();
    let overlap: std::collections::HashSet<_> = acked_set.intersection(&resumed_set).collect();
    assert!(
        overlap.is_empty(),
        "resumed should not re-deliver acked events; overlap={overlap:?}"
    );

    let mut combined: std::collections::HashSet<String> = acked_keys.into_iter().collect();
    combined.extend(resumed_keys);
    assert_eq!(combined.len(), 8, "combined total should be 8");
}

struct StallReports(tokio::sync::mpsc::UnboundedSender<Stall>);

impl StallHooks for StallReports {
    fn on_stall(&self, stall: &Stall) {
        let _ = self.0.send(stall.clone());
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn stall_detector_under_partitioned_and_checkpoint_readers_reports_and_then_checkpoints() {
    let (_c, pool) = start_postgres().await;
    let writer = make_writer(pool.clone());
    let mut open = pool.begin().await.unwrap();
    sqlx::query("SELECT pg_current_xact_id()")
        .execute(&mut *open)
        .await
        .unwrap();
    for i in 0..6 {
        writer
            .write(&ev("acme", "/x", "thing.happened", &format!("k{i}")))
            .await
            .unwrap();
    }

    let (reports, mut reported) = tokio::sync::mpsc::unbounded_channel();
    let probe = CachedStallProbe::new(
        PgStallProbe::new(pool.clone(), &PgReaderConfig::default()),
        Duration::from_millis(50),
    );
    let watched = StallDetectorReader::with_config(
        PgReader::new(pool.clone(), fast_config()),
        probe,
        StallReports(reports),
        StallDetectorConfig::new(Duration::from_millis(50), Duration::from_millis(300)).unwrap(),
    );
    let partitioned = PartitionedReader::source(
        watched,
        PartitionedReaderConfig {
            partition_count: NonZeroU32::new(4).unwrap(),
            ..PartitionedReaderConfig::default()
        },
    );
    let store = PgCheckpointStore::<PartitionedCursor<PgCursor>>::new(
        pool.clone(),
        PgCheckpointStoreConfig::default(),
    );
    let checkpointed = CheckpointReader::new(partitioned, store.clone());
    let mut stream = checkpointed
        .read(CheckpointSubscription::new(
            PartitionedSubscription::new(sub_for("acme")),
            scope(),
        ))
        .await
        .unwrap();

    let stall = timeout(Duration::from_secs(10), reported.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(stall.held_back(), 6);

    open.rollback().await.unwrap();

    for _ in 0..6 {
        let message = timeout(Duration::from_secs(10), stream.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        message.ack().await.unwrap();
    }
    drop(stream);
    assert!(!store.load_scope(&scope()).await.unwrap().is_empty());
}
