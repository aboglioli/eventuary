use std::collections::{HashMap, VecDeque};
use std::num::NonZeroU32;
use std::sync::Arc;
use std::time::Duration;

use chrono::{DateTime, Utc};
use sqlx::{AssertSqlSafe, PgPool, Row};
use tokio::sync::Mutex;
use tokio::sync::Notify;
use tokio::sync::mpsc;

use eventuary_core::io::cursor::{CursorOrder, JsonCursorCodec};
use eventuary_core::io::filter::{EventFilter, NamespacePattern};
use eventuary_core::io::reader::{
    Blockage, CoordinatedAcker, CoordinatedCursor, CoordinatedReader, CoordinatedReaderConfig,
    CoordinatedStream, CoordinatedSubscription, PartitionAcker, PartitionedCoordAdapter,
    PartitionedCursor, StallProbe, StartResolver,
};
use eventuary_core::io::stream::SpawnedStream;
use eventuary_core::io::{Acker, Cursor, DeliveryLimit, Filter, Message, Reader};
use eventuary_core::partition::{HasPartition, Partition, PartitionGroup, PartitionSelection};
use eventuary_core::{
    Error, PartitionableSubscription, Result, SerializedEvent, SerializedPayload, StartFrom,
    StartableSubscription, StopAt,
};

use crate::coordinator::PgPartitionCoordinator;
use crate::error::store;
use crate::event_log::{self, decode_version};
use crate::migration::PgSchema;
use crate::relation::PgRelationName;

#[derive(
    Debug, Clone, Copy, Eq, PartialEq, Ord, PartialOrd, Hash, serde::Serialize, serde::Deserialize,
)]
pub struct PgCursor {
    #[serde(default)]
    pub tx_id: i64,
    pub sequence: i64,
    pub partition: Partition,
}

impl PgCursor {
    pub fn new(tx_id: i64, sequence: i64, partition: Partition) -> Self {
        Self {
            tx_id,
            sequence,
            partition,
        }
    }

    pub fn tx_id(&self) -> i64 {
        self.tx_id
    }

    pub fn sequence(&self) -> i64 {
        self.sequence
    }

    pub fn partition(&self) -> Partition {
        self.partition
    }
}

impl Cursor for PgCursor {
    fn order_key(&self) -> CursorOrder {
        StreamPosition::new(self.tx_id, self.sequence).order()
    }
}

#[derive(Debug, Clone, Copy, Eq, PartialEq, Ord, PartialOrd)]
struct StreamPosition {
    tx_id: i64,
    sequence: i64,
}

impl StreamPosition {
    const BEFORE_FIRST: Self = Self {
        tx_id: -1,
        sequence: 0,
    };

    fn new(tx_id: i64, sequence: i64) -> Self {
        Self { tx_id, sequence }
    }

    fn of(cursor: &PgCursor) -> Self {
        Self::new(cursor.tx_id, cursor.sequence)
    }

    /// A position in transaction `0` keeps the eight sequence bytes that releases without
    /// `tx_id` stored, so a checkpoint they wrote still compares below every later one. Any
    /// other transaction sorts above those through the leading marker byte.
    fn order(self) -> CursorOrder {
        if self.tx_id < 0 {
            return CursorOrder::min();
        }
        if self.tx_id == 0 {
            return CursorOrder::from_i64(self.sequence);
        }
        let mut bytes = Vec::with_capacity(17);
        bytes.push(LATER_TRANSACTION_MARKER);
        bytes.extend_from_slice(CursorOrder::from_i64(self.tx_id).as_bytes());
        bytes.extend_from_slice(CursorOrder::from_i64(self.sequence).as_bytes());
        CursorOrder::from_bytes(bytes)
    }
}

const LATER_TRANSACTION_MARKER: u8 = 0xFF;

const SAFE_TX_HORIZON_SQL: &str = "pg_snapshot_xmin(pg_current_snapshot())::text::bigint";

const MAX_COUNTED_HELD_BACK: i64 = 10_000;

impl HasPartition for PgCursor {
    fn partition(&self) -> Partition {
        self.partition
    }
}

impl PgCursor {
    pub fn codec() -> Result<JsonCursorCodec<Self>> {
        JsonCursorCodec::new("eventuary.postgres.pg_cursor.v1")
    }
}

#[derive(Debug, Clone)]
pub struct PgSubscription {
    pub start: StartFrom<PgCursor>,
    pub stop_at: StopAt<PgCursor>,
    pub filter: EventFilter,
    pub batch_size: Option<usize>,
    pub limit: Option<usize>,
    pub partitions: PartitionSelection,
}

impl Default for PgSubscription {
    fn default() -> Self {
        Self {
            start: StartFrom::Latest,
            stop_at: StopAt::Never,
            filter: EventFilter::default(),
            batch_size: None,
            limit: None,
            partitions: PartitionSelection::All,
        }
    }
}

impl StartableSubscription<PgCursor> for PgSubscription {
    fn with_start(mut self, start: StartFrom<PgCursor>) -> Self {
        self.start = start;
        self
    }
}

impl PartitionableSubscription<PgCursor> for PgSubscription {
    /// Restrict this subscription to a validated group of partitions sharing
    /// the same `partition_count`. The reader emits a single SQL query per
    /// poll using `partition_id = ANY($::bigint[])` instead of one query per
    /// partition. Single-partition uses fall through the default trait impl
    /// which wraps in a singleton group; `partition_id = ANY(ARRAY[$1])`
    /// plans identically to `partition_id = $1` on modern Postgres.
    fn with_partitions(mut self, group: PartitionGroup) -> Self {
        self.partitions = PartitionSelection::Many(group);
        self
    }
}

#[derive(Debug, Clone)]
pub struct PgReaderConfig {
    pub events_relation: PgRelationName,
    pub poll_interval: Duration,
    pub default_batch_size: usize,
}

impl Default for PgReaderConfig {
    fn default() -> Self {
        Self {
            events_relation: PgRelationName::new("events").expect("default events relation"),
            poll_interval: Duration::from_millis(100),
            default_batch_size: 100,
        }
    }
}

/// Source-side acker. Holds shared cursor state so an unacked message is
/// re-emitted on the next stream poll instead of being dropped.
#[derive(Clone)]
pub struct PgCursorAcker {
    state: Arc<Mutex<CursorState>>,
    notify: Arc<Notify>,
    position: StreamPosition,
}

struct CursorState {
    last_acked: StreamPosition,
    pending_nack: bool,
}

impl PgCursorAcker {
    #[doc(hidden)]
    pub fn dummy(tx_id: i64, sequence: i64) -> Self {
        Self {
            state: Arc::new(Mutex::new(CursorState {
                last_acked: StreamPosition::BEFORE_FIRST,
                pending_nack: false,
            })),
            notify: Arc::new(Notify::new()),
            position: StreamPosition::new(tx_id, sequence),
        }
    }
}

impl Acker for PgCursorAcker {
    async fn ack(&self) -> Result<()> {
        let mut state = self.state.lock().await;
        if self.position <= state.last_acked {
            return Ok(());
        }
        state.last_acked = self.position;
        state.pending_nack = false;
        self.notify.notify_waiters();
        Ok(())
    }

    async fn nack(&self) -> Result<()> {
        let mut state = self.state.lock().await;
        if self.position <= state.last_acked {
            return Ok(());
        }
        state.pending_nack = true;
        self.notify.notify_waiters();
        Ok(())
    }
}

#[derive(Clone)]
pub struct PgReader {
    pool: PgPool,
    config: PgReaderConfig,
}

impl PgReader {
    pub fn new(pool: PgPool, config: PgReaderConfig) -> Self {
        Self { pool, config }
    }

    pub async fn connect(pool: PgPool, config: PgReaderConfig) -> Result<Self> {
        Self::prepare_schema(&pool, &config).await?;
        Ok(Self::new(pool, config))
    }

    /// The event log table and the migrations that build it.
    pub fn schema(config: &PgReaderConfig) -> PgSchema {
        event_log::schema(&config.events_relation)
    }

    pub async fn prepare_schema(pool: &PgPool, config: &PgReaderConfig) -> Result<()> {
        Self::schema(config).apply(pool).await
    }

    pub fn schema_sql(config: &PgReaderConfig) -> String {
        Self::schema(config).sql()
    }
}

impl Reader for PgReader {
    type Subscription = PgSubscription;
    type Acker = PgCursorAcker;
    type Cursor = PgCursor;
    type Stream = SpawnedStream<PgCursorAcker, PgCursor>;

    async fn read(&self, subscription: Self::Subscription) -> Result<Self::Stream> {
        let pool = self.pool.clone();
        let config = self.config.clone();
        let (tx, rx) = mpsc::channel(64);
        let events_relation = config.events_relation.render();
        let poll_interval = config.poll_interval;
        let batch_size = subscription
            .batch_size
            .unwrap_or(config.default_batch_size)
            .clamp(1, 1000);
        let filter = subscription.filter.clone();
        let mut limit = DeliveryLimit::new(subscription.limit);
        let partitions = subscription.partitions.clone();

        let (mut after, lower_bound_ts) =
            match resolve_initial_position(&pool, &events_relation, &subscription).await {
                Ok(pos) => pos,
                Err(e) => {
                    let _ = tx.send(Err(e)).await;
                    return Ok(SpawnedStream::from_receiver(rx));
                }
            };

        let stop = match resolve_stop_position(&pool, &events_relation, &subscription).await {
            Ok(pos) => pos,
            Err(e) => {
                let _ = tx.send(Err(e)).await;
                return Ok(SpawnedStream::from_receiver(rx));
            }
        };

        let state = Arc::new(Mutex::new(CursorState {
            last_acked: after,
            pending_nack: false,
        }));
        let notify = Arc::new(Notify::new());

        let handle = tokio::spawn(async move {
            if limit.is_reached() {
                return;
            }
            let mut buffer: VecDeque<(SerializedEvent, StreamPosition, Partition)> =
                VecDeque::new();
            loop {
                if buffer.is_empty() {
                    let fetched = match fetch_batch(
                        &pool,
                        FetchBatchParams {
                            events_relation: &events_relation,
                            after,
                            stop,
                            take: batch_size,
                            lower_bound_ts,
                            filter: &filter,
                            partitions: &partitions,
                        },
                    )
                    .await
                    {
                        Ok(b) => b,
                        Err(e) => {
                            let _ = tx.send(Err(e)).await;
                            return;
                        }
                    };
                    if fetched.is_empty() {
                        if stop.is_some() {
                            return;
                        }
                        tokio::time::sleep(poll_interval).await;
                        continue;
                    }
                    buffer.extend(fetched);
                }

                while let Some((serialized, position, partition)) = buffer.front() {
                    let position = *position;
                    let sequence = position.sequence;
                    let partition = *partition;
                    let event = match serialized.to_event() {
                        Ok(e) => e,
                        Err(e) => {
                            let _ = tx
                                .send(Err(Error::Serialization(format!(
                                    "decode event at sequence {sequence}: {e}"
                                ))))
                                .await;
                            return;
                        }
                    };
                    if !filter.matches(&event) {
                        buffer.pop_front();
                        after = position;
                        continue;
                    }
                    let acker = PgCursorAcker {
                        state: Arc::clone(&state),
                        notify: Arc::clone(&notify),
                        position,
                    };
                    let cursor = PgCursor {
                        tx_id: position.tx_id,
                        sequence,
                        partition,
                    };
                    if tx
                        .send(Ok(Message::new(event, acker, cursor)))
                        .await
                        .is_err()
                    {
                        return;
                    }

                    loop {
                        let settled = notify.notified();
                        tokio::pin!(settled);
                        settled.as_mut().enable();
                        {
                            let mut guard = state.lock().await;
                            if guard.last_acked >= position {
                                after = position;
                                buffer.pop_front();
                                if limit.acknowledge() {
                                    return;
                                }
                                break;
                            }
                            if guard.pending_nack {
                                guard.pending_nack = false;
                                break;
                            }
                            if tx.is_closed() {
                                return;
                            }
                        }
                        settled.await;
                    }
                }
            }
        });

        Ok(SpawnedStream::new(rx, handle))
    }
}

#[derive(Clone)]
pub struct PgStartResolver {
    pool: PgPool,
    events_relation: Arc<String>,
}

impl PgStartResolver {
    pub fn new(pool: PgPool, config: &PgReaderConfig) -> Self {
        Self {
            pool,
            events_relation: Arc::new(config.events_relation.render()),
        }
    }
}

impl StartResolver<PgSubscription, PgCursor> for PgStartResolver {
    async fn resolve(&self, subscription: &PgSubscription) -> Result<PgCursor> {
        let (position, _) =
            resolve_initial_position(&self.pool, &self.events_relation, subscription).await?;
        let partition = Partition::new(0, NonZeroU32::new(1).expect("one is non-zero"))
            .map_err(|e| Error::Store(format!("invalid partition: {e}")))?;
        Ok(PgCursor::new(position.tx_id, position.sequence, partition))
    }
}

/// Reports the events that are committed but that no [`PgReader`] can deliver yet,
/// because a transaction older than the one that wrote them is still running.
///
/// The cause names that transaction. While a stall lasts, this finds its session:
/// `SELECT pid, usename, xact_start, state, query FROM pg_stat_activity WHERE backend_xid::text::bigint = <id> % 4294967296`
/// (`backend_xid` holds the low 32 bits of the id).
/// The probe looks at the whole event log, not at one subscription, and counts at most
/// 10,000 held events.
#[derive(Clone)]
pub struct PgStallProbe {
    pool: PgPool,
    events_relation: Arc<String>,
}

impl PgStallProbe {
    pub fn new(pool: PgPool, config: &PgReaderConfig) -> Self {
        Self {
            pool,
            events_relation: Arc::new(config.events_relation.render()),
        }
    }
}

impl StallProbe for PgStallProbe {
    async fn blockage(&self) -> Result<Option<Blockage>> {
        let (horizon, held_back): (i64, i64) = sqlx::query_as(AssertSqlSafe(format!(
            "SELECT horizon, (SELECT count(*) FROM (\
                 SELECT 1 FROM {} WHERE tx_id >= horizon LIMIT {MAX_COUNTED_HELD_BACK}\
             ) held) \
             FROM (SELECT {SAFE_TX_HORIZON_SQL} AS horizon) snapshot",
            self.events_relation
        )))
        .fetch_one(&self.pool)
        .await
        .map_err(store)?;
        if held_back == 0 {
            return Ok(None);
        }
        Ok(Some(Blockage::new(
            format!("transaction {horizon} is still running"),
            held_back.unsigned_abs(),
        )))
    }
}

pub type PgPartitionedCursor = PartitionedCursor<PgCursor>;
pub type PgCoordinatedReaderConfig = CoordinatedReaderConfig;
pub type PgCoordinatedSubscription = CoordinatedSubscription<PgSubscription, PgCursor>;
pub type PgCoordinatedReader = CoordinatedReader<PgReader, PgPartitionCoordinator>;
/// Standalone `PartitionLease`-fenced acker over the raw `PgCursor`. This
/// alias matches the simple shape used by code paths that wire a coordinator
/// outside of `CoordinatedReader::read`. The stream-emitted acker after the
/// shared-fetch rewrite is [`PgCoordinatedStreamAcker`].
pub type PgCoordinatedAcker = CoordinatedAcker<PgCursorAcker, PgCursor, PgPartitionCoordinator>;
/// Acker carried on every message emitted by [`PgCoordinatedReader`].
pub type PgCoordinatedStreamAcker = CoordinatedAcker<
    PartitionAcker<PgCursorAcker, PgCursor>,
    PartitionedCursor<PgCursor>,
    PartitionedCoordAdapter<PgPartitionCoordinator, PgCursor>,
>;
pub type PgCoordinatedCursor = CoordinatedCursor<PartitionedCursor<PgCursor>>;
pub type PgCoordinatedStream = CoordinatedStream<
    PartitionAcker<PgCursorAcker, PgCursor>,
    PartitionedCursor<PgCursor>,
    PartitionedCoordAdapter<PgPartitionCoordinator, PgCursor>,
>;

async fn largest_safe_position(
    pool: &PgPool,
    events_relation: &str,
    organization: Option<&str>,
) -> Result<StreamPosition> {
    let organization_filter = match organization {
        Some(_) => " AND organization = $1",
        None => "",
    };
    let sql = format!(
        "SELECT tx_id, sequence FROM {events_relation} \
         WHERE tx_id < {SAFE_TX_HORIZON_SQL}{organization_filter} \
         ORDER BY tx_id DESC, sequence DESC LIMIT 1",
    );
    let mut query = sqlx::query(AssertSqlSafe(sql));
    if let Some(organization) = organization {
        query = query.bind(organization.to_owned());
    }
    let row = query.fetch_optional(pool).await.map_err(store)?;
    Ok(row.map_or(StreamPosition::BEFORE_FIRST, |row| {
        StreamPosition::new(row.get("tx_id"), row.get("sequence"))
    }))
}

/// A visible row always has a `tx_id` the server has already handed out, unless the rows
/// were copied from another cluster. Those would stay above the horizon, unread, until this
/// cluster's counter caught up with them.
async fn reject_foreign_transaction_ids(pool: &PgPool, events_relation: &str) -> Result<()> {
    let sql = format!(
        "SELECT tx_id, next_tx_id FROM (\
             SELECT max(tx_id) AS tx_id, \
                    pg_snapshot_xmax(pg_current_snapshot())::text::bigint AS next_tx_id \
             FROM {events_relation}\
         ) AS newest WHERE tx_id >= next_tx_id",
    );
    let row = sqlx::query(AssertSqlSafe(sql))
        .fetch_optional(pool)
        .await
        .map_err(store)?;
    let Some(row) = row else {
        return Ok(());
    };
    Err(Error::Config(format!(
        "{events_relation} holds events of transaction {}, but this cluster has only reached {}: \
         the rows come from another cluster; move this cluster's transaction counter past \
         them before reading",
        row.get::<i64, _>("tx_id"),
        row.get::<i64, _>("next_tx_id"),
    )))
}

async fn resolve_initial_position(
    pool: &PgPool,
    events_relation: &str,
    subscription: &PgSubscription,
) -> Result<(StreamPosition, Option<DateTime<Utc>>)> {
    reject_foreign_transaction_ids(pool, events_relation).await?;
    let organization = subscription
        .filter
        .organization
        .as_ref()
        .map(|org| org.as_str());
    match subscription.start.clone() {
        StartFrom::After(cursor) => Ok((StreamPosition::of(&cursor), None)),
        StartFrom::Earliest => Ok((StreamPosition::BEFORE_FIRST, None)),
        StartFrom::Latest => Ok((
            largest_safe_position(pool, events_relation, organization).await?,
            None,
        )),
        StartFrom::Timestamp(ts) => {
            let organization_filter = match organization {
                Some(_) => "organization = $1 AND timestamp >= $2::timestamptz",
                None => "timestamp >= $1::timestamptz",
            };
            let sql = format!(
                "SELECT snapshot.horizon, earliest.tx_id, earliest.sequence \
                 FROM (SELECT {SAFE_TX_HORIZON_SQL} AS horizon) snapshot \
                 LEFT JOIN LATERAL (\
                     SELECT tx_id, sequence FROM {events_relation} \
                     WHERE {organization_filter} \
                     ORDER BY tx_id, sequence LIMIT 1\
                 ) earliest ON true",
            );
            let mut q = sqlx::query(AssertSqlSafe(sql));
            if let Some(organization) = organization {
                q = q.bind(organization.to_owned());
            }
            q = q.bind(ts.to_rfc3339());
            let row = q.fetch_one(pool).await.map_err(store)?;
            let horizon: i64 = row.get("horizon");
            let position = match row.get::<Option<i64>, _>("tx_id") {
                None => StreamPosition::BEFORE_FIRST,
                Some(tx_id) if tx_id >= horizon => StreamPosition::new(horizon - 1, i64::MAX),
                Some(tx_id) => StreamPosition::new(tx_id, row.get::<i64, _>("sequence") - 1),
            };
            Ok((position, Some(ts)))
        }
    }
}

async fn resolve_stop_position(
    pool: &PgPool,
    events_relation: &str,
    subscription: &PgSubscription,
) -> Result<Option<StreamPosition>> {
    match subscription.stop_at {
        StopAt::Never => Ok(None),
        StopAt::Cursor(cursor) => Ok(Some(StreamPosition::of(&cursor))),
        StopAt::CurrentEnd => {
            let organization = subscription
                .filter
                .organization
                .as_ref()
                .map(|org| org.as_str());
            Ok(Some(
                largest_safe_position(pool, events_relation, organization).await?,
            ))
        }
    }
}

struct FetchBatchParams<'a> {
    events_relation: &'a str,
    after: StreamPosition,
    stop: Option<StreamPosition>,
    take: usize,
    lower_bound_ts: Option<DateTime<Utc>>,
    filter: &'a EventFilter,
    partitions: &'a PartitionSelection,
}

async fn fetch_batch(
    pool: &PgPool,
    p: FetchBatchParams<'_>,
) -> Result<Vec<(SerializedEvent, StreamPosition, Partition)>> {
    let FetchBatchParams {
        events_relation,
        after,
        stop,
        take,
        lower_bound_ts,
        filter,
        partitions,
    } = p;
    let mut sql = format!(
        "SELECT tx_id, sequence, id::text AS id_text, organization, namespace, topic, event_key, \
         payload::text AS payload_text, content_type, metadata::text AS metadata_text, \
         timestamp::text AS timestamp_text, schema_version, spec_version, partition_id, partition_count \
         FROM {events_relation} WHERE (tx_id, sequence) > ($1, $2) \
         AND tx_id < {SAFE_TX_HORIZON_SQL}",
    );
    let mut bind_index = 3usize;

    if stop.is_some() {
        sql.push_str(&format!(
            " AND (tx_id, sequence) <= (${bind_index}, ${})",
            bind_index + 1
        ));
        bind_index += 2;
    }

    if filter.organization.is_some() {
        sql.push_str(&format!(" AND organization = ${bind_index}"));
        bind_index += 1;
    }

    let topics: Option<Vec<String>> = filter.topic.as_ref().map(|p| {
        p.topics()
            .iter()
            .map(|topic| topic.as_str().to_owned())
            .collect()
    });
    if topics.is_some() {
        sql.push_str(&format!(" AND topic = ANY(${bind_index}::text[])"));
        bind_index += 1;
    }
    let ns_filter = filter.namespace.as_ref().and_then(|p| match p {
        NamespacePattern::Prefix(ns) if !ns.is_root() => Some(ns.as_str().to_owned()),
        _ => None,
    });
    if ns_filter.is_some() {
        sql.push_str(&format!(
            " AND (namespace = ${bind_index} OR namespace LIKE ${bind_index} || '/%')"
        ));
        bind_index += 1;
    }
    let keys: Option<Vec<String>> = filter
        .keys
        .as_ref()
        .map(|keys| keys.iter().map(|key| key.as_str().to_owned()).collect());
    if keys.is_some() {
        sql.push_str(&format!(" AND event_key = ANY(${bind_index}::text[])"));
        bind_index += 1;
    }
    let metadata = filter
        .metadata
        .as_ref()
        .filter(|metadata| !metadata.is_empty())
        .map(|metadata| serde_json::json!(metadata.as_map()));
    if metadata.is_some() {
        sql.push_str(&format!(" AND metadata @> ${bind_index}::jsonb"));
        bind_index += 1;
    }
    if lower_bound_ts.is_some() {
        sql.push_str(&format!(" AND timestamp >= ${bind_index}::timestamptz"));
        bind_index += 1;
    }
    match partitions {
        PartitionSelection::All => {}
        PartitionSelection::One(_) => {
            sql.push_str(&format!(
                " AND partition_count = ${bind_index} AND partition_id = ${}",
                bind_index + 1
            ));
            bind_index += 2;
        }
        PartitionSelection::Many(_) => {
            sql.push_str(&format!(
                " AND partition_count = ${bind_index} AND partition_id = ANY(${}::bigint[])",
                bind_index + 1
            ));
            bind_index += 2;
        }
    }
    sql.push_str(&format!(
        " ORDER BY tx_id ASC, sequence ASC LIMIT ${bind_index}"
    ));

    let mut q = sqlx::query(AssertSqlSafe(sql))
        .bind(after.tx_id)
        .bind(after.sequence);

    if let Some(stop) = stop {
        q = q.bind(stop.tx_id).bind(stop.sequence);
    }

    if let Some(org) = &filter.organization {
        q = q.bind(org.as_str());
    }
    if let Some(topics) = topics {
        q = q.bind(topics);
    }
    if let Some(prefix) = ns_filter {
        q = q.bind(prefix);
    }
    if let Some(keys) = keys {
        q = q.bind(keys);
    }
    if let Some(metadata) = metadata {
        q = q.bind(metadata);
    }
    if let Some(ts) = lower_bound_ts {
        q = q.bind(ts.to_rfc3339());
    }
    match partitions {
        PartitionSelection::All => {}
        PartitionSelection::One(partition) => {
            q = q.bind(partition.count() as i64);
            q = q.bind(partition.id() as i64);
        }
        PartitionSelection::Many(group) => {
            q = q.bind(group.count() as i64);
            let ids: Vec<i64> = group.partitions().iter().map(|p| p.id() as i64).collect();
            q = q.bind(ids);
        }
    }
    q = q.bind(take as i64);

    let rows = q.fetch_all(pool).await.map_err(store)?;

    rows.into_iter()
        .map(|row| {
            let sequence: i64 = row.get("sequence");
            let position = StreamPosition::new(row.get("tx_id"), sequence);
            let id_text: String = row.get("id_text");
            let id = uuid::Uuid::parse_str(&id_text)
                .map_err(|e| Error::Serialization(format!("decode id: {e}")))?;
            let payload_str: String = row.get("payload_text");
            let payload: SerializedPayload = serde_json::from_str(&payload_str)
                .map_err(|e| Error::Serialization(format!("decode payload: {e}")))?;
            let metadata_str: String = row.get("metadata_text");
            let metadata: HashMap<String, String> = serde_json::from_str(&metadata_str)
                .map_err(|e| Error::Serialization(format!("decode metadata: {e}")))?;
            let timestamp_str: String = row.get("timestamp_text");
            let timestamp = parse_pg_timestamp(&timestamp_str).map_err(|e| {
                Error::Serialization(format!("decode timestamp at sequence {sequence}: {e}"))
            })?;
            let serialized = SerializedEvent {
                id,
                organization: row.get("organization"),
                namespace: row.get("namespace"),
                topic: row.get("topic"),
                payload,
                metadata,
                timestamp,
                schema_version: decode_version(row.get::<i32, _>("schema_version"))?,
                spec_version: decode_version(row.get::<i32, _>("spec_version"))?,
                key: row.get("event_key"),
            };
            let partition_id: Option<i64> = row.get("partition_id");
            let partition_count: Option<i64> = row.get("partition_count");
            let partition = decode_partition(partition_id, partition_count)?;
            Ok((serialized, position, partition))
        })
        .collect()
}

fn decode_partition(partition_id: Option<i64>, partition_count: Option<i64>) -> Result<Partition> {
    match (partition_id, partition_count) {
        (Some(id), Some(count)) => {
            let id = u32::try_from(id)
                .map_err(|_| Error::Store(format!("partition_id {id} exceeds u32::MAX")))?;
            let count = u32::try_from(count)
                .map_err(|_| Error::Store(format!("partition_count {count} exceeds u32::MAX")))?;
            let count = NonZeroU32::new(count)
                .ok_or_else(|| Error::Store("partition_count must be positive".to_owned()))?;
            Partition::new(id, count).map_err(|e| Error::Store(format!("invalid partition: {e}")))
        }
        (None, None) => Ok(Partition::new(0, NonZeroU32::new(1).unwrap())
            .expect("synthetic single partition is valid")),
        _ => Err(Error::Store(
            "event has incomplete partition columns — run partition backfill first".to_owned(),
        )),
    }
}

fn parse_pg_timestamp(s: &str) -> std::result::Result<DateTime<Utc>, chrono::ParseError> {
    if let Ok(dt) = DateTime::parse_from_rfc3339(s) {
        return Ok(dt.with_timezone(&Utc));
    }
    DateTime::parse_from_str(s, "%Y-%m-%d %H:%M:%S%.f%#z").map(|dt| dt.with_timezone(&Utc))
}

#[cfg(test)]
mod tests {
    use super::*;
    use eventuary_core::io::cursor::CursorCodec;
    use eventuary_core::io::{Cursor, CursorId};

    fn test_partition() -> Partition {
        Partition::new(0, NonZeroU32::new(1).unwrap()).unwrap()
    }

    #[test]
    fn pg_subscription_with_partition_wraps_in_singleton_partition_group() {
        use eventuary_core::PartitionableSubscription;
        let count = NonZeroU32::new(8).unwrap();
        let partition = Partition::new(3, count).unwrap();
        let sub = PgSubscription::default().with_partition(partition);
        match sub.partitions {
            PartitionSelection::Many(g) => {
                assert_eq!(g.len(), 1);
                assert_eq!(g.partitions()[0].id(), 3);
                assert_eq!(g.count(), 8);
            }
            _ => panic!("expected PartitionSelection::Many(singleton)"),
        }
    }

    #[test]
    fn pg_subscription_with_partitions_sets_partition_selection_many() {
        let count = NonZeroU32::new(8).unwrap();
        let group = PartitionGroup::new(vec![
            Partition::new(1, count).unwrap(),
            Partition::new(4, count).unwrap(),
            Partition::new(7, count).unwrap(),
        ])
        .unwrap();
        let sub = PgSubscription::default().with_partitions(group);
        match sub.partitions {
            PartitionSelection::Many(g) => {
                assert_eq!(g.len(), 3);
                assert_eq!(g.count(), 8);
                let ids: Vec<u32> = g.partitions().iter().map(|p| p.id()).collect();
                assert_eq!(ids, vec![1, 4, 7]);
            }
            _ => panic!("expected PartitionSelection::Many"),
        }
    }

    #[test]
    fn pg_cursor_id_is_global() {
        assert_eq!(
            PgCursor::new(0, 42, test_partition()).id(),
            CursorId::global()
        );
    }

    #[test]
    fn pg_cursor_order_key_orders_by_transaction_then_sequence() {
        let lower_sequence_later_transaction = PgCursor::new(8, 1, test_partition());
        let higher_sequence_earlier_transaction = PgCursor::new(7, 99, test_partition());
        assert!(
            higher_sequence_earlier_transaction.order_key()
                < lower_sequence_later_transaction.order_key()
        );
        assert!(
            PgCursor::new(7, 9, test_partition()).order_key()
                < PgCursor::new(7, 10, test_partition()).order_key()
        );
    }

    #[test]
    fn pg_cursor_of_transaction_zero_keeps_the_sequence_only_order_key() {
        assert_eq!(
            PgCursor::new(0, 42, test_partition()).order_key(),
            CursorOrder::from_i64(42)
        );
    }

    #[test]
    fn pg_cursor_of_a_later_transaction_orders_above_any_transaction_zero_cursor() {
        let last_old_row = PgCursor::new(0, i64::MAX >> 1, test_partition());
        let first_new_row = PgCursor::new(1, 1, test_partition());
        assert!(last_old_row.order_key() < first_new_row.order_key());
    }

    #[test]
    fn pg_cursor_without_transaction_id_deserializes_as_transaction_zero() {
        let mut legacy = serde_json::to_value(PgCursor::new(5, 42, test_partition())).unwrap();
        legacy.as_object_mut().unwrap().remove("tx_id");
        let cursor: PgCursor = serde_json::from_value(legacy).unwrap();
        assert_eq!(cursor.tx_id(), 0);
        assert_eq!(cursor.sequence(), 42);
    }

    #[test]
    fn pg_cursor_codec_roundtrips() {
        let codec = PgCursor::codec().unwrap();
        let cursor = PgCursor::new(7, 42, test_partition());
        let encoded = codec.encode(&cursor).unwrap();
        assert_eq!(encoded.kind().as_str(), "eventuary.postgres.pg_cursor.v1");
        assert_eq!(encoded.order(), &cursor.order_key());
        assert_eq!(codec.decode(&encoded).unwrap(), cursor);
    }

    #[test]
    fn pg_cursor_codec_preserves_typed_ord() {
        let codec = PgCursor::codec().unwrap();
        let lo = codec
            .encode(&PgCursor::new(0, 9, test_partition()))
            .unwrap();
        let hi = codec
            .encode(&PgCursor::new(0, 10, test_partition()))
            .unwrap();
        assert!(lo < hi);
    }
}
