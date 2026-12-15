use std::fmt;
use std::num::NonZeroU32;
use std::sync::Arc;

use sqlx::{Acquire, AssertSqlSafe, PgConnection, PgPool, Postgres};

use eventuary_core::io::Writer;
use eventuary_core::partition::{
    PartitionHash, PartitionHasher, PartitionKey, PartitionKeyResolver, PartitionStrategy,
};
use eventuary_core::{Error, Event, Result, SerializedEvent};

use crate::error::store;
use crate::event_log::{PgEventLogSchema, PgEventLogSchemaConfig};
use crate::relation::PgRelationName;

const MAX_EVENTS_PER_STATEMENT: usize = 1000;

#[derive(Clone, Default)]
pub enum PgPartitioningConfig {
    #[default]
    Off,
    Inline {
        partition_count: NonZeroU32,
        key_resolver: Arc<dyn PartitionKeyResolver>,
        hasher: Arc<dyn PartitionHasher>,
    },
}

impl PgPartitioningConfig {
    pub fn inline(
        count: NonZeroU32,
        resolver: impl PartitionKeyResolver + 'static,
        hasher: impl PartitionHasher + 'static,
    ) -> Self {
        Self::Inline {
            partition_count: count,
            key_resolver: Arc::new(resolver),
            hasher: Arc::new(hasher),
        }
    }
}

impl fmt::Debug for PgPartitioningConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Off => write!(f, "PgPartitioningConfig::Off"),
            Self::Inline {
                partition_count, ..
            } => f
                .debug_struct("PgPartitioningConfig::Inline")
                .field("partition_count", partition_count)
                .finish(),
        }
    }
}

#[derive(Debug, Clone)]
pub struct PgWriterConfig {
    pub events_relation: PgRelationName,
    pub partitioning: PgPartitioningConfig,
}

impl Default for PgWriterConfig {
    fn default() -> Self {
        Self {
            events_relation: PgRelationName::new("events").expect("default events relation"),
            partitioning: PgPartitioningConfig::Off,
        }
    }
}

pub struct PgWriter {
    pool: PgPool,
    insert_sql: Arc<str>,
    partitioning: PgPartitioningConfig,
}

impl PgWriter {
    pub fn new(pool: PgPool) -> Self {
        Self::new_with_config(pool, PgWriterConfig::default())
    }

    pub async fn connect(pool: PgPool, config: PgWriterConfig) -> Result<Self> {
        Self::prepare_schema(&pool, &config).await?;
        Ok(Self::new_with_config(pool, config))
    }

    pub async fn prepare_schema(pool: &PgPool, config: &PgWriterConfig) -> Result<()> {
        PgEventLogSchema::prepare(
            pool,
            &PgEventLogSchemaConfig {
                events_relation: config.events_relation.clone(),
            },
        )
        .await
    }

    pub fn schema_sql(config: &PgWriterConfig) -> String {
        PgEventLogSchema::schema_sql(&PgEventLogSchemaConfig {
            events_relation: config.events_relation.clone(),
        })
    }

    pub fn new_with_config(pool: PgPool, config: PgWriterConfig) -> Self {
        let insert_sql = format!(
            "INSERT INTO {events} \
             (id, organization, namespace, topic, event_key, payload, content_type, metadata, \
             partition_key, partition_hash, partition_id, partition_count, partition_strategy, \
             timestamp, schema_version, spec_version) \
             SELECT id, organization, namespace, topic, event_key, payload, content_type, metadata, \
             partition_key, partition_hash, partition_id, partition_count, partition_strategy, \
             timestamp, schema_version, spec_version \
             FROM unnest( \
             $1::text[]::uuid[], $2::text[], $3::text[], $4::text[], $5::text[], \
             $6::text[]::jsonb[], $7::text[], $8::text[]::jsonb[], \
             $9::text[], $10::bigint[], $11::bigint[], $12::bigint[], $13::text[], \
             $14::text[]::timestamptz[], $15::int[], $16::int[]) \
             WITH ORDINALITY AS batch( \
             id, organization, namespace, topic, event_key, payload, content_type, metadata, \
             partition_key, partition_hash, partition_id, partition_count, partition_strategy, \
             timestamp, schema_version, spec_version, position) \
             ORDER BY position",
            events = config.events_relation.render(),
        );
        Self {
            pool,
            insert_sql: insert_sql.into(),
            partitioning: config.partitioning,
        }
    }

    pub async fn write_with<'c, A>(&self, connection: A, event: &Event) -> Result<()>
    where
        A: Acquire<'c, Database = Postgres>,
    {
        let mut conn = connection.acquire().await.map_err(store)?;
        self.insert_chunk(&mut conn, std::slice::from_ref(event))
            .await
    }

    /// Writes `events` in slice order, all or nothing. Pass `&mut *tx` to
    /// commit them together with the caller's own changes; the batch then runs
    /// in a savepoint, so a failure leaves the caller's transaction usable.
    pub async fn write_all_with<'c, A>(&self, connection: A, events: &[Event]) -> Result<()>
    where
        A: Acquire<'c, Database = Postgres>,
    {
        if events.is_empty() {
            return Ok(());
        }
        let mut tx = connection.begin().await.map_err(store)?;
        for chunk in events.chunks(MAX_EVENTS_PER_STATEMENT) {
            self.insert_chunk(&mut tx, chunk).await?;
        }
        tx.commit().await.map_err(store)
    }

    async fn insert_chunk(&self, conn: &mut PgConnection, events: &[Event]) -> Result<()> {
        let mut columns = EventColumns::with_capacity(events.len());
        for event in events {
            columns.push(EventRow::from_event(event)?, self.partition_data(event)?);
        }

        sqlx::query(AssertSqlSafe(Arc::clone(&self.insert_sql)))
            .bind(&columns.ids)
            .bind(&columns.organizations)
            .bind(&columns.namespaces)
            .bind(&columns.topics)
            .bind(&columns.keys)
            .bind(&columns.payloads)
            .bind(&columns.content_types)
            .bind(&columns.metadata)
            .bind(&columns.partition_keys)
            .bind(&columns.partition_hashes)
            .bind(&columns.partition_ids)
            .bind(&columns.partition_counts)
            .bind(&columns.partition_strategies)
            .bind(&columns.timestamps)
            .bind(&columns.schema_versions)
            .bind(&columns.spec_versions)
            .execute(conn)
            .await
            .map_err(store)?;

        Ok(())
    }

    fn partition_data(&self, event: &Event) -> Result<PartitionData> {
        match &self.partitioning {
            PgPartitioningConfig::Off => Ok(PartitionData::default()),
            PgPartitioningConfig::Inline {
                partition_count,
                key_resolver,
                hasher,
            } => {
                let partition_key = key_resolver.partition_key(event)?;
                let partition_hash = hasher.hash(&partition_key);
                let partition = hasher.partition_for(&partition_key, *partition_count);
                let partition_strategy = PartitionStrategy::new(hasher.strategy())?;
                Ok(PartitionData {
                    partition_key: Some(partition_key),
                    partition_hash: Some(partition_hash),
                    partition_id: Some(partition.id() as i64),
                    partition_count: Some(partition.count() as i64),
                    partition_strategy: Some(partition_strategy),
                })
            }
        }
    }
}

impl Writer for PgWriter {
    async fn write(&self, event: &Event) -> Result<()> {
        self.write_with(&self.pool, event).await
    }

    async fn write_all(&self, events: &[Event]) -> Result<()> {
        self.write_all_with(&self.pool, events).await
    }
}

#[derive(Default)]
struct PartitionData {
    partition_key: Option<PartitionKey>,
    partition_hash: Option<PartitionHash>,
    partition_id: Option<i64>,
    partition_count: Option<i64>,
    partition_strategy: Option<PartitionStrategy>,
}

struct EventColumns {
    ids: Vec<String>,
    organizations: Vec<String>,
    namespaces: Vec<String>,
    topics: Vec<String>,
    keys: Vec<String>,
    payloads: Vec<String>,
    content_types: Vec<String>,
    metadata: Vec<String>,
    partition_keys: Vec<Option<String>>,
    partition_hashes: Vec<Option<i64>>,
    partition_ids: Vec<Option<i64>>,
    partition_counts: Vec<Option<i64>>,
    partition_strategies: Vec<Option<String>>,
    timestamps: Vec<String>,
    schema_versions: Vec<i32>,
    spec_versions: Vec<i32>,
}

impl EventColumns {
    fn with_capacity(capacity: usize) -> Self {
        Self {
            ids: Vec::with_capacity(capacity),
            organizations: Vec::with_capacity(capacity),
            namespaces: Vec::with_capacity(capacity),
            topics: Vec::with_capacity(capacity),
            keys: Vec::with_capacity(capacity),
            payloads: Vec::with_capacity(capacity),
            content_types: Vec::with_capacity(capacity),
            metadata: Vec::with_capacity(capacity),
            partition_keys: Vec::with_capacity(capacity),
            partition_hashes: Vec::with_capacity(capacity),
            partition_ids: Vec::with_capacity(capacity),
            partition_counts: Vec::with_capacity(capacity),
            partition_strategies: Vec::with_capacity(capacity),
            timestamps: Vec::with_capacity(capacity),
            schema_versions: Vec::with_capacity(capacity),
            spec_versions: Vec::with_capacity(capacity),
        }
    }

    fn push(&mut self, row: EventRow, partition: PartitionData) {
        self.ids.push(row.id);
        self.organizations.push(row.organization);
        self.namespaces.push(row.namespace);
        self.topics.push(row.topic);
        self.keys.push(row.key);
        self.payloads.push(row.payload);
        self.content_types.push(row.content_type);
        self.metadata.push(row.metadata);
        self.partition_keys
            .push(partition.partition_key.map(|key| key.as_str().to_owned()));
        self.partition_hashes
            .push(partition.partition_hash.map(|hash| hash.to_sql_i64()));
        self.partition_ids.push(partition.partition_id);
        self.partition_counts.push(partition.partition_count);
        self.partition_strategies.push(
            partition
                .partition_strategy
                .map(|strategy| strategy.as_str().to_owned()),
        );
        self.timestamps.push(row.timestamp);
        self.schema_versions.push(row.schema_version);
        self.spec_versions.push(row.spec_version);
    }
}

struct EventRow {
    id: String,
    organization: String,
    namespace: String,
    topic: String,
    key: String,
    payload: String,
    content_type: String,
    metadata: String,
    timestamp: String,
    schema_version: i32,
    spec_version: i32,
}

impl EventRow {
    fn from_event(event: &Event) -> Result<Self> {
        let serialized = SerializedEvent::from_event(event)?;
        let content_type = serialized.payload.content_type().to_string();
        let payload = serde_json::to_string(&serialized.payload)
            .map_err(|e| Error::Store(format!("encode payload: {e}")))?;
        let metadata = serde_json::to_string(&serialized.metadata)
            .map_err(|e| Error::Store(format!("encode metadata: {e}")))?;
        Ok(Self {
            id: serialized.id.to_string(),
            organization: serialized.organization,
            namespace: serialized.namespace,
            topic: serialized.topic,
            key: serialized.key,
            payload,
            content_type,
            metadata,
            timestamp: serialized.timestamp.to_rfc3339(),
            schema_version: encode_version(serialized.schema_version)?,
            spec_version: encode_version(serialized.spec_version)?,
        })
    }
}

fn encode_version(version: u32) -> Result<i32> {
    i32::try_from(version).map_err(|e| Error::Store(format!("encode version {version}: {e}")))
}
