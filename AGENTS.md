# eventuary

Rust event toolkit: a typed event model and async IO traits with backend
implementations for in-memory, SQLite, PostgreSQL, AWS (SQS, SNS), and Apache Kafka.

Eventuary started life as `orchy-events` inside the [orchy](https://github.com/aboglioli/orchy)
project and was extracted as a standalone library so other Rust projects can
reuse the same event-sourcing primitives and reader/writer abstractions.

> **Status:** `0.4.0` stable.

## What Eventuary Provides

Three layers, organized as a multi-crate workspace with a **single umbrella
crate** that re-exports everything user-facing:

1. A **core event model** (`Event`, `Payload`, `Topic`, `Namespace`,
   `OrganizationId`, `EventKey`, `Metadata`) with validation and a wire
   format (`SerializedEvent`). Lives in `eventuary-core`.
2. **Async IO traits** (`Writer`, `Reader`, `Handler`, `Acker`, `Filter`,
   `Message<A, C>`) using native AFIT plus a dyn bridge (`BoxWriter`,
   `BoxReader<S, C>`, `BoxHandler`, …) for runtime composition. Also in
   `eventuary-core`. Readers expose a `Cursor` associated type and deliver
   `Message<Acker, Cursor>`; consumers resume by cursor or persist progress
   through a `CheckpointStore`. Lane fanout is provided by
   `PartitionedReader`.
3. **Backend crates** that implement those traits over real systems —
   `eventuary-memory`, `eventuary-fs`, `eventuary-sqlite`,
   `eventuary-postgres`, `eventuary-aws`, `eventuary-kafka` — plus an
   `eventuary-conformance`
   crate for shared backend conformance types and reusable cases as they
   are rebuilt for cursor readers.

The top-level `eventuary` crate is an **umbrella facade**: it re-exports
`eventuary-core` at its root and exposes each backend behind a Cargo
feature flag. Typical consumers add a single line to their `Cargo.toml`:

```toml
eventuary = { version = "0.4.0", features = ["postgres"] }
```

The workspace sets `rust-version = "1.101"`, the stable release it is built and
tested with. The AWS SDK alone needs 1.94.1 and `eventuary-fs` needs 1.89 for
`std::fs::File::lock`; the workspace follows the latest stable instead of the
lowest release that compiles.

…and import `eventuary::Event`, `eventuary::postgres::reader::PgReader`, etc.
without ever depending on the sub-crates directly.

There is **no opinionated server, no broker, no transport**. Eventuary is
a library you embed.

## Workspace Layout

```
crates/
├── eventuary/              # umbrella facade — the published consumer-facing crate
│   ├── Cargo.toml          # features: memory, sqlite, postgres, aws, kafka
│   └── src/lib.rs          # pub use eventuary_core::*; feature-gated `pub use <backend>` re-exports
│
├── eventuary-core/         # core: model, traits, serialization, retry/DLQ, consumer driver
│   └── src/
│       ├── event.rs        # Event<P = Payload> aggregate, EventId
│       ├── event_key.rs    # EventKey (routing/stream key)
│       ├── topic.rs        # Topic (dot-separated, lowercase/digits/_/-)
│       ├── namespace.rs    # Namespace (slash-rooted hierarchy)
│       ├── organization.rs # OrganizationId (tenant; "_platform" sentinel)
│       ├── payload.rs      # Payload (backed by bytes::Bytes) + ContentType
│       ├── metadata.rs     # Metadata key/value pairs (FieldMap<String>)
│       ├── field_map.rs    # FieldMap<V> validated key/value storage
│       ├── context.rs      # Context + ContextValue + ContextError
│       ├── collector.rs    # EventCollector (aggregate -> drain -> persist)
│       ├── snapshot.rs     # Snapshot + SnapshotEventId
│       ├── serialization.rs # SerializedEvent wire format
│       ├── payload_codec.rs # PayloadCodec + EventCodec + Json/Passthrough codecs
│       ├── partition.rs    # Partition, PartitionGroup, PartitionHasher, PartitionSelection, HasPartition
│       ├── partition/      # per-resolver modules (event_key, organization, topic, namespace, metadata, composite)
│       ├── error.rs        # Error enum, Result alias
│       └── io/
│           ├── writer.rs   # Writer trait + Dyn/Box/Arc + WriterExt + submod owner
│           ├── writer/
│           │   ├── map.rs       # MapWriter + TryMapWriter
│           │   ├── flat_map.rs  # FlatMapWriter + TryFlatMapWriter
│           │   ├── filtered.rs  # FilteredWriter
│           │   ├── fanout.rs    # FanoutWriter
│           │   ├── retry.rs     # RetryWriter + RetryWriterConfig
│           │   ├── timeout.rs   # TimeoutWriter
│           │   ├── inspect.rs   # InspectWriter + InspectWriterHooks
│           │   ├── encode.rs    # EncodeWriter + WriterTypedExt
│           │   └── batch.rs     # BatchWriter + BatchWriterConfig
│           ├── reader.rs   # Reader trait + Dyn/Box/Arc + ReaderExt + BoxStream + submod owner
│           ├── reader/
│           │   ├── filtered.rs        # FilteredReader + FilteredStream
│           │   ├── map.rs             # MapReader + TryMapReader
│           │   ├── decode.rs          # DecodeReader + ReaderTypedExt + DecodeErrorDisposition
│           │   ├── encoded_cursor.rs  # EncodedCursorReader + EncodedCursorSubscription
│           │   ├── claim_buffer.rs    # ClaimedBufferStore + ClaimedBufferEntry
│           │   ├── inspect.rs         # InspectReader + InspectHooks trait + InspectAcker
│           │   ├── timeout.rs         # TimeoutReader (shared DelayQueue) + TimeoutAcker
│           │   ├── rate_limit.rs      # RateLimitReader + RateLimit (MessagesPerSec)
│           │   ├── concurrency_limit.rs # ConcurrencyLimitReader + LimitAcker
│           │   ├── recover.rs         # RecoverReader + RecoverConfig (validated)
│           │   ├── batch.rs           # BatchReader + BatchAcker + BatchCursor (Arc-backed)
│           │   ├── window.rs          # WindowReader (size + time-based flush; reuses BatchAcker)
│           │   ├── dedupe.rs          # DedupeReader + DedupeStore trait + DedupeAcker
│           │   ├── watermark.rs       # WatermarkReader (static or per-entity key fn) + WatermarkStore trait + WatermarkAcker
│           │   ├── merge.rs           # MergeReader + MergeAcker + MergeCursor + MergeStrategy
│           │   ├── outcome_router.rs  # OutcomeRouterReader + OutcomeRouterAcker + NackDisposition + DeliveryDisposition
│           │   ├── replay_then_live.rs # ReplayThenLiveReader + ReplayThenLiveConfig (overlap dedupe) + ReplayLiveAcker + ReplayLiveCursor
│           │   ├── buffer.rs           # BufferedReader + BufferStore trait + BufferAcker + BufferEntry
│           │   ├── partitioned.rs     # PartitionedReader (source/delivery constructors) + PartitionedCursor + LaneScheduling
│           │   ├── coordinated.rs     # CoordinatedReader + PartitionCoordinator + PartitionLease + Generation
│           │   ├── seeding.rs         # SeedingCheckpointReader + StartResolver (opt-in: persist the initial position of a group with no checkpoint)
│           │   ├── supervised.rs      # SupervisedReader + SupervisedConfig + SupervisedAcker (capped-backoff reopen, resume after the last acked cursor)
│           │   ├── stall.rs           # StallDetectorReader + StallProbe + CachedStallProbe + Blockage + Stall + StallHooks + LogStallHooks + StallDetectorConfig (reports stored events that stay undeliverable)
│           │   └── checkpoint.rs      # CheckpointReader + CheckpointAcker + CheckpointStore trait + CheckpointKey/Scope + MissingCheckpointPolicy / InvalidCursorPolicy
│           ├── acker.rs    # Acker trait + Dyn/Box/Arc + AckerExt + submod owner
│           ├── acker/
│           │   ├── noop.rs         # NoopAcker
│           │   ├── once.rs         # OnceAcker (single-shot wrapper)
│           │   ├── batched.rs      # BatchedAcker + AckBuffer + BatchFlusher
│           │   ├── nack_context.rs # NackContext + NackReason
│           │   └── either.rs       # Re-exports Either for variant ackers
│           ├── handler.rs  # Handler trait + Dyn/Box/Arc + HandlerExt + submod owner
│           ├── handler/
│           │   ├── filtered.rs   # FilteredHandler
│           │   ├── timeout.rs    # TimeoutHandler
│           │   ├── catch_panic.rs # CatchPanicHandler (a panic becomes Error::HandlerPanicked)
│           │   ├── dead_letter_replay.rs # PendingDeadLetter + DeadLetterReplayed + REPLAYED_TOPIC (handle a dead letter again, build its marker)
│           │   ├── inspect.rs    # InspectHandler + InspectHandlerHooks
│           │   ├── rate_limit.rs # RateLimitHandler + HandlerRateLimit
│           │   ├── multiplexer.rs # Multiplexer + SubscriberId + MultiplexerStore
│           │   ├── subscriber_work.rs # SubscriberWorkRouter
│           │   └── retry.rs      # RetryHandler + RetryPolicy + DefaultRetryPolicy + RetryConfig + RetryAction + backoff_delay + DeadLetter + DeadLetterWriter (opt-in with_write_retry)
│           ├── consumer.rs # BackgroundConsumer + ConsumerHandle re-exports (submod owner)
│           ├── consumer/
│           │   └── background.rs # BackgroundConsumer (nacks a panicking handler) + ConsumerHandle (stop / is_finished / wait / shutdown)
│           ├── stream.rs   # BatchedStream + SpawnedStream re-exports (submod owner)
│           ├── stream/
│           │   ├── batched.rs # BatchedStream
│           │   └── spawned.rs # SpawnedStream
│           ├── duplex.rs   # Duplex<W, R> delegating Reader + Writer pair
│           ├── position.rs # StartFrom<C> + StopAt<C> + StartableSubscription
│           ├── filter.rs   # Filter trait + TopicPattern (Exact / AnyOf(TopicSet))/NamespacePattern + EventFilter + All/And/Or/Not filters
│           ├── cursor.rs   # Cursor trait + CursorId value-object newtype + NoCursor
│           ├── message.rs  # Message<A, C> (event + acker + cursor; Event by value)
│           ├── stream_id.rs       # StreamId
│           ├── subscriber.rs      # Subscriber (a handler bound to its consumer group, organization and topics)
│           ├── owner_id.rs        # OwnerId (coordinated-reader instance identity)
│           └── consumer_group_id.rs # ConsumerGroupId (1..=64 chars of a-z 0-9 - _ ., letter or digit at both ends, no `..`)
│
├── eventuary-memory/       # in-memory tokio::mpsc backend; NoopAcker + NoCursor + memory store implementations
├── eventuary-fs/           # segmented append-only log on plain files; FsCursor + FsCheckpointStore + FsPartitionCoordinator
├── eventuary-sqlite/       # rusqlite source reader/writer + SqliteCheckpointStore
├── eventuary-postgres/     # sqlx Postgres source reader/writer + PgCheckpointStore
├── eventuary-aws/          # AWS backends, nested by service:
│   ├── sqs/                # aws-sdk-sqs, BatchedAcker via SqsFlusher + NoCursor
│   └── sns/                # aws-sdk-sns, publish-only writer (no reader)
├── eventuary-kafka/        # rdkafka StreamConsumer, BatchedAcker via KafkaFlusher + KafkaCursor
└── eventuary-conformance/  # internal workspace scaffold for backend conformance checks
```

### Layer Rules

| Layer | Can Import | Cannot Import |
|-------|-----------|---------------|
| `eventuary-core` | stdlib, serde, uuid, chrono, futures, tokio, tokio-util (`rt` + `time`), either, base64, bytes | any other eventuary crate |
| `eventuary-conformance` | `eventuary-core` + tokio + tracing + uuid | any backend crate |
| `eventuary-<backend>` | `eventuary-core` + its native driver (rusqlite / sqlx / aws-sdk-sqs / aws-sdk-sns / rdkafka; `eventuary-fs` needs none) | any other backend crate |
| `eventuary` (umbrella) | `eventuary-core` + every backend crate (optional, feature-gated) | nothing else; the umbrella owns no code beyond re-exports |

Key invariants:

- **The umbrella has zero original code.** Its `lib.rs` is `pub use
  eventuary_core::*;` plus feature-gated `pub use eventuary_<backend> as
  <backend>;`. Any new type must land in `eventuary-core` or a backend
  crate, never in the umbrella.
- **Backends depend only on `eventuary-core`**, not on the umbrella.
  Otherwise a backend would pull in every sibling backend through the
  umbrella's optional deps.
- **The umbrella's features map 1:1 to backend crates.** Adding a backend
  means adding both a `eventuary-<x>` crate and a matching feature in the
  umbrella's `Cargo.toml`.

The conformance crate is an **internal workspace scaffold**, not re-exported
through the umbrella and not published to crates.io. It currently exposes
capability flags while the reusable case suite is being rebuilt for the
cursor-reader API; keep backend-specific integration coverage in place while
doing that work.

## Key Patterns

### Event Aggregate + Collector

Every domain aggregate owns an `EventCollector`. Every state mutation
records a semantic event. The repository takes the collector's changes and
persists the state and the events together:

```
Aggregate.mutate() -> EventCollector.record(typed_event, timestamp)
                    -> save() -> take_changes() -> Changes { expected, version, events }
                    -> UPDATE ... WHERE version = expected; PgWriter::write_all_with(tx, events)
```

- A typed fact implements `DomainEvent` (`NAMESPACE`, `TOPIC`,
  `SCHEMA_VERSION`, `key()`), declared in one line with the `domain_event!` macro
  (`domain_event!(Placed, "/orders", "order.placed", key = order_id)`, a dotted path
  such as `key = header.order_id`, and `schema = 2` before `key` when the version is not 1); `record` turns it into an `Event` with a JSON
  payload, the collector's organization and the given timestamp. A failed
  `record` leaves the collector unchanged. `collect(Event)` takes an event built
  by hand.
- `EventCollector::new(organization)` is for an aggregate that was never saved;
  `EventCollector::restored(organization, AggregateVersion)` for one loaded
  from storage, and it fails if that version cannot advance.
- **One load, one version.** The collector fixes the version a load writes when
  it is built: `FIRST` for a new aggregate, the loaded version plus one for a
  restored one. However many mutations or saves happen before the aggregate is
  loaded again, it is never bumped twice.
- Every event recorded or collected carries that version in its metadata under
  `AGGREGATE_VERSION_KEY` (`aggregate_version`); `AggregateVersion::of(&event)`
  reads it back.
- `take_changes()` is the only way to remove pending events, so the events can
  never be persisted without the version check they belong to. It returns
  `None` when nothing is pending (the aggregate did not change).
  `Changes::expected()` is the version the store must hold (`None` for a
  creation); `Changes::version()` is the one to store. The first take of a load
  expects the loaded version; a later take of the same load expects, and
  stores, the version the first one wrote.

`Event` is immutable, validated at construction (`Event::create`), and
reconstructed via `Event::new(...)`.
`EventBuilder` stamps a fresh UUID v7 and `Utc::now()` unless the caller sets
`.id(..)` / `.timestamp(..)`, which applications with their own clock and id
generator use for deterministic events.
UUID v7 is used for `EventId` so events are time-ordered.

Every event has two identities:

- `id`: unique occurrence id, generated as UUID v7.
- `key`: required routing/stream identity, shared by related events such as all events for `order-123`.

`key` is not unique. Use it for partitioning, Kafka record keys, aggregate/entity routing, and deterministic lane assignment. Use `id` for dedupe and event occurrence identity.

Every event carries two versions:

- `schema_version` (`SchemaVersion`, from 1): the version of the payload's
  schema, owned by the application. Bump it when a payload changes shape;
  consumers upcast older payloads by it. Set with `EventBuilder::schema_version`.
- `spec_version` (`SpecVersion`, from 1): the version of the envelope format
  itself. `build()` stamps `SpecVersion::CURRENT`; a restored event keeps the
  stored value, and a value newer than `CURRENT` is rejected as
  `Error::InvalidVersion`. Bump `CURRENT` only when the envelope changes.


Those two are the only identities the envelope carries. Correlation, causation
and parent pointers are **application context and live in `Metadata`**, not in
`Event` fields — see the decisions log entry on lineage. When a wrapper derives
an event from another (`DeadLetterWriter`), it copies the source event's
metadata forward so a metadata-carried correlation id survives the derivation.

### Constructor Convention

| Pattern | Purpose | Validates? |
|---------|---------|------------|
| `T::new(...)` | First-time construction (value objects, aggregates) | Yes |
| `Event::create(...)` | Domain creation that may emit events | Yes |
| `Event::new(...)` | Restoration from persisted state | Yes (prepares for future validation) |

`Event::new(...)` uses positional params matching the struct field layout. Never
direct-cast strings into value objects: use the constructor (`Topic::new`,
`Namespace::new`, etc.) so validation runs.

### Misuse-Resistant Contracts

A helper whose invariant holds only because the caller performs steps in the
right order has no invariant, it has a comment. Push the rule into the type so
the wrong sequence either does not compile or cannot produce a wrong value.

This applies to every shared implementation, not only to domain aggregates:

- **No sequence coupling.** If two calls must happen in a particular order,
  expose one call that does both. `would_exceed` + `push` + `take` lets a caller
  skip the check and assemble an over-limit batch; a single `push` that returns
  the batch it sealed cannot.
- **Validate on construction.** Bounds belong in a value object built once
  (`BatchLimits`, `Partition`, `Topic`), not re-checked at each call site where
  one site can forget.
- **Only the owner mints the proof.** A type that certifies an invariant
  (`Batch`, `PartitionLease`) has private fields and no public constructor, so
  holding one is evidence the invariant held.
- **Make an obligation impossible to ignore.** Mark such a type `#[must_use]`
  with a message naming what is lost by dropping it.
- **Consume `self` to end a lifecycle.** `finish(self)`, `into_items(self)`: a
  terminal step that takes ownership cannot run twice, and cannot race further
  writes to the thing it just closed.
- **Keep values that must agree in one place.** Two parallel `Vec`s a caller
  passes separately can be misaligned; one `Vec` of pairs cannot.
- **Reject impossible input at the boundary**, naming the limit crossed and by
  how much, rather than letting the remote service reject it later.
- **Leave failed calls inert.** A fallible step runs before any mutation, so an
  error leaves the value exactly as it was.

The review question is: can a caller hold these pieces and still reach a state
the module forbids? If yes, tighten the type rather than documenting the rule.

### Native Async Traits + Dyn Bridge

Core IO traits use AFIT (Arbitrary Function In Traits):

```rust
pub trait Writer: Send + Sync {
    fn write<'a>(&'a self, event: &'a Event) -> impl Future<Output = Result<()>> + Send + 'a;
}

pub trait Reader: Send + Sync {
    type Subscription: Send;
    type Acker: Acker;
    type Cursor: Send;
    type Stream: Stream<Item = Result<Message<Self::Acker, Self::Cursor>>> + Send;
    fn read(&self, subscription: Self::Subscription) -> impl Future<Output = Result<Self::Stream>> + Send;
}
```

For runtime composition / DI, every trait has a `Dyn*` sibling and
`Box*` / `Arc*` aliases:

| Static trait | Dyn trait | Boxed alias | Arc alias |
|--------------|-----------|-------------|-----------|
| `Writer` | `DynWriter` | `BoxWriter` | `ArcWriter` |
| `Reader` | `DynReader<S, C>` | `BoxReader<S, C>` | `ArcReader<S, C>` |
| `Handler` | `DynHandler` | `BoxHandler` | `ArcHandler` |
| `Acker` | `DynAcker` | `BoxAcker` | `ArcAcker` |
| `Filter` | — | `BoxFilter` | `ArcFilter` |

Use `WriterExt::into_boxed()` / `into_arced()`, `ReaderExt::into_boxed()` /
`into_arced()`, etc. to erase. `Box<dyn DynWriter>` still implements
`Writer`, so erased values can pass back through generic APIs.

`Acker::nack_with(NackContext)` is the additive contextual nack path; its
default impl delegates to `Acker::nack()` so existing ackers keep working
unchanged. `DynAcker::nack_with_dyn(NackContext)` is the concrete dyn variant
that carries the context across the trait object boundary — no generic dyn
method — which keeps `BoxAcker`/`ArcAcker` (and by extension `BoxReader` /
`ArcReader`) object-safe.

`Reader::Subscription` is an associated type so each backend can specialize
(Kafka has a richer config than memory). `Reader::Cursor` is the matching
delivery-cursor type. SQL source readers expose `PgCursor` / `SqliteCursor`;
memory and SQS deliver `NoCursor`; Kafka delivers `KafkaCursor` while its
native consumer-group commits still own durable progress semantics.

### Subscription Model

Each backend defines its own subscription type. The shared filter shape
lives in `EventFilter` (organization, topic patterns, namespace pattern,
key set, metadata subset, `end_at`); positional/cursor concerns live on
the subscription itself.

- `MemorySubscription { limit }`
- `SqliteSubscription { start: StartFrom<SqliteCursor>, stop_at: StopAt<SqliteCursor>, filter, partitions: PartitionSelection, batch_size, limit }`
- `PgSubscription { start: StartFrom<PgCursor>, stop_at: StopAt<PgCursor>, filter, partitions: PartitionSelection, batch_size, limit }`
- `KafkaSubscription { topics, consumer_group_id, start_from, limit }`
- `SqsSubscription { queue_url, wait_time, visibility_timeout, max_messages, limit }`

SQL backends push the org / topic / namespace / start-from filters into the
SQL query to prune at the DB. `TopicPattern::any_of` (a non-empty, deduplicated
`TopicSet`) becomes `topic = ANY($n::text[])` on Postgres and `topic IN (...)` on
SQLite, so a consumer of several topics reads only those rows. Memory, Kafka, and SQS readers do not carry
`EventFilter` in their subscription shape; compose them with `FilteredReader`
when predicate filtering should happen after delivery.

`PartitionSelection` controls which partitions a SQL subscription fetches:

- `All` (default) — no `partition_id` filter.
- `One(Partition)` — single partition; set via `PartitionableSubscription::with_partition(p)`.
- `Many(PartitionGroup)` — set of partitions sharing the same `partition_count`;
  set via `PartitionableSubscription::with_partitions(group)`.
  `PartitionGroup::new_from_iter` (and `PartitionGroup::singleton` for
  the trivial case) validates non-empty + uniform count.
  Postgres emits `partition_id = ANY($::int[])`; SQLite emits
  `partition_id IN (?, ?, ...)`. Single round-trip per poll vs N for
  single-partition fan-out.

`CoordinatedReader` uses `Many` internally: per owner, it spawns a single
inner reader with `PartitionSelection::Many(owned)` and pipes the
resulting global-sequence stream through `PartitionedReader::source_from_cursor`
so each event is routed onto the lane matching its persisted
`partition_id`. The same composition is available to callers that wire a
partition-aware reader outside `CoordinatedReader`, and it is the
natural fit for future backends where multi-partition fetch maps to the
protocol (e.g., Kafka consumer assignments).

The `StartableSubscription<C>` trait abstracts `start: StartFrom<C>` so
`CheckpointReader` can call `subscription.with_start(StartFrom::After(cursor))`
when it resumes from a persisted checkpoint. SQL subscriptions also expose
`StopAt<C>` for finite replay: `Never` live-tails, `CurrentEnd` snapshots the
current end at read start, and `Cursor(c)` stops at an inclusive cursor.

`limit` on the Postgres, SQLite and fs subscriptions counts acknowledged events
through `DeliveryLimit` (`io/position.rs`): a nacked event that is delivered
again is one event, and the stream ends when the last one is acked. A new reader
that redelivers inside its stream uses the same type instead of its own counter.

### Message + Acker

`Message<A: Acker, C>` pairs an `Event` with an `Acker` and a
`Cursor`. The event is stored **by value**, not behind an `Arc` — every
wrapper pays only for what it uses. Wrappers that need acker-side
access to the event (currently `InspectAcker`, `DedupeAcker`,
`WatermarkAcker`) wrap their own `Arc<Event>` locally instead of forcing
an allocation on every Message. The handler receives the **borrowed
event** (`Handler::handle(&self, event: &Event)`); the ack/nack envelope
and the cursor stay with the consumer driver, not the handler.

Ack semantics are backend-specific:

| Backend | ack | nack |
|---------|-----|------|
| memory | no-op (`NoopAcker`) | no-op |
| sqlite/postgres source | advance the in-memory cursor of the active stream | re-send the same row at once, then wait for it to be settled |
| aws (sqs) | `BatchedAcker` -> `SqsFlusher` -> `DeleteMessageBatch` | no-op; visibility timeout redelivers |
| kafka | `BatchedAcker` -> `KafkaFlusher` -> `consumer.commit` with highest contiguous offset per partition | no-op; offset left uncommitted, redelivered after rebalance/restart |

Durable consumer progress for SQL backends lives in
`PgCheckpointStore` / `SqliteCheckpointStore`, not in the reader. Compose
the source reader with `CheckpointReader` to commit progress on ack and
resume from the persisted cursor on next read.

### Batched Ack

`BatchedAcker<T>` + `BatchFlusher<Token = T>` + `AckBuffer<F>` implement
the standard "buffer up to N tokens or M seconds, then flush" pattern
used by SQS and Kafka. Spawned with `AckBuffer::spawn(flusher, config)`;
each `BatchedAcker` carries a token (receipt handle for SQS,
`(topic, partition, offset)` for Kafka) and a `Sender` into the buffer.

### Consumer Driver

`BackgroundConsumer<R, H>` ties a `Reader`, optional `Filter`, and
`Handler` together:

- Acks on `Handler::handle` success.
- Nacks on `Err(_)` or per-call timeout (`with_handler_timeout`).
- Bounded concurrency (`for_each_concurrent`).
- A handler panic is caught and reported as `Error::Handler`, then nacked.
- Cancellation via `CancellationToken`; in-flight handlers tracked by
  `TaskTracker` for graceful shutdown.
- `ConsumerHandle::is_finished` and `wait(&mut self)` observe the consumer
  ending without consuming the handle; `shutdown` is built on `wait`, and a
  second `wait` or `shutdown` returns `Error::Store`.

Long-running consumers wrap their reader in `SupervisedReader` (capped
exponential backoff, failure count reset after `healthy_after`, resume through
`StartableSubscription` from the last acknowledged cursor). A first checkpoint
for a `StartFrom::Latest` group is seeded by `SeedingCheckpointReader` with a
`StartResolver` (`PgStartResolver`), assuming one instance per group.

For retries, wrap the handler with `RetryHandler<H, P, W>` and provide a
`RetryPolicy` (default: exponential backoff, then dead-letter). Failed
events are written to a `*.dead_letter` topic via `DeadLetterWriter`,
preserving the original event plus failure metadata. Generic event-flow routing
should prefer composable reader/writer wrappers (`OutcomeRouterReader`,
`TryMapWriter`, `FanoutWriter`, `RetryWriter`, `TimeoutWriter`) so dead-letter,
audit, and side-channel flows are not hardcoded into handlers.

### Snapshots + Partitioning

- `Snapshot` / `SnapshotEventId` traits with a blanket impl over any
  `Serialize + DeserializeOwned + SnapshotEventId`. Use to persist
  aggregate state alongside the event log and resume rebuild from the
  snapshot's `EventId`.
- Deterministic partition routing goes through the resolver/hasher
  pipeline: `PartitionKeyResolver<P>::partition_key(&Event<P>) -> PartitionKey`
  then `PartitionHasher::partition_for(&PartitionKey, count) -> Partition`
  (FNV-1a u64 by default via `Fnv1a64PartitionHasher`). Built-in
  resolvers (`EventKeyPartitionKeyResolver`, `Organization`, `Topic`,
  `Namespace`, `Metadata`, `Composite<P>`) impl `PartitionKeyResolver<P>`
  for any `P`. `Partition` and `fnv1a_u64` live in `partition.rs`, which
  also owns the full resolver/hasher API. The Kafka
  writer reuses the same FNV-1a hash for record-key partition selection,
  and `PartitionedReader` routes lanes via the resolver/hasher pipeline
  carried by `PartitionedReaderConfig<P>` (defaults:
  `EventKeyPartitionKeyResolver` + `Fnv1a64PartitionHasher`).

  Default partitioning hashes `Event::key()` with FNV-1a. Because `key` is required, all default reader and writer partitioning paths are deterministic by stream/entity identity. Use custom `PartitionKeyResolver` implementations when partitioning by organization, topic, namespace, metadata, or a composite key.

### Reader Composition (Wrappers)

Backend readers (`PgReader`, `SqliteReader`, etc.) deliver events from a
single source. Cross-cutting concerns live in generic core wrappers in
`eventuary-core/src/io/reader/`. Every wrapper is generic over
`R: Reader`; most preserve or transparently wrap the inner `Acker` and
`Cursor`.

**Core composition wrappers:**

- `PartitionedReader<R, P>` is an in-process lane scheduler. It routes
  inner messages into `Partition`s using the resolver/hasher pair carried
  by `PartitionedReaderConfig<P>` (the default pair routes by FNV-1a over
  `event.key()` bytes; customize via
  `PartitionedReaderConfig::with_router(resolver, hasher)`),
  buffers each lane up to `lane_capacity`,
  and exposes one merged stream. Two constructors pick the inner-ack
  semantics:
  - `PartitionedReader::source(inner, config)` — acks inner on lane
    accept. For source-cursor readers (Postgres, SQLite) where the
    cursor advances independently of consumer progress.
  - `PartitionedReader::delivery(inner, config)` — defers inner ack to
    downstream ack. For destructive-ack brokers (SQS, Kafka).
  Downstream `ack` clears that lane's in-flight slot; downstream `nack`
  requeues the same event at the front of that lane. Scheduling
  supports `RoundRobin` and `QueueDepthWeighted` modes. `PartitionedAckMode`
  is private; the constructors are the only way to pick a mode.
- `CheckpointReader<R, S>` composes a source reader with a
  `CheckpointStore`. On `read` it loads persisted cursors by
  `CheckpointScope`, starts the inner reader from the minimum stored
  cursor with `StartFrom::After(cursor)`, drops already-checkpointed
  messages per partition, and commits checkpoints only in **contiguous
  delivered order** per progress point. `ack` calls the inner acker
  first and then commits synchronously so store errors propagate;
  `nack` leaves the checkpoint untouched. Empty `PendingState` entries
  are evicted on completion so per-key state is bounded.

  Resume policies (separate enums replace the old single
  `CheckpointResumePolicy`):
  - `MissingCheckpointPolicy::{UseInitialStart, Error}` — applied when
    no checkpoint exists for the scope.
  - `InvalidCursorPolicy::{UseInitialStart, Error}` — applied when the
    inner reader returns `Error::InvalidCursor` for the stored cursor.

  Cursor bound contract: `R::Cursor: Cursor + Clone + Ord + Send + Sync
  + 'static`.

- `SeedingCheckpointReader<R, X, S>` holds a `CheckpointReader<R, S>` and a
  `StartResolver<S, C>`. When `load_scope` finds nothing it resolves the
  subscription's initial cursor, commits it, then delegates; otherwise it
  delegates directly. `CheckpointReader` is not changed.

- `Cursor` is the cursor-introspection trait. Every reader's cursor type
  implements it. `Cursor::id() -> CursorId` returns `CursorId::Global`
  by default; cursors that mark independent progress points (e.g.,
  `PartitionedCursor<C>`) return a named id. `CheckpointReader` uses
  `cursor.id()` to build the `CheckpointKey` and to track
  per-progress-point pending state. The checkpoint store persists the
  full cursor value.

  `CursorId` is a **value-object newtype** wrapping `Arc<str>`. The
  global sentinel is `"global"`; named cursors use any non-empty
  string (e.g., `"partition:{count}:{id}"`). Serialization is the bare
  string value.

- `CheckpointStore<C>` is the persistence trait. SQL implementations
  (`PgCheckpointStore`, `SqliteCheckpointStore`) own the
  `consumer_offsets` table and persist the full inner cursor as JSON
  (`PgCursor`, `SqliteCursor`, or `PartitionedCursor<...>` when composed
  under a `PartitionedReader`), keyed by `(consumer_group_id, stream_id,
  cursor_id)`.

- `CoordinatedReader<R, Coord>` is the multi-instance distributed reader.
  It wraps a partition-aware source reader (any `R` whose `Subscription`
  implements `PartitionableSubscription<C>` and whose `Cursor` implements
  `HasPartition`) with a `PartitionCoordinator<C>` to provide Kafka-like
  consumer-group semantics over SQL. It heartbeats the local owner into
  `event_stream_consumers`, claims partitions in
  `event_stream_partitions`, runs a single inner reader scoped to its
  owned set via `PartitionSelection::Many(owned)`, and pipes that stream
  through `PartitionedReader::source_from_cursor` so each event lands on
  the lane matching its persisted `partition_id`. Lanes are merged into
  one outer stream. Leases are renewed in a shared background loop with
  bounded jitter; fenced checkpoints are written via
  `Coord::checkpoint(&lease, cursor)` under the policy in
  `CheckpointFlushPolicy`. Rebalances rebuild the inner reader with the
  new owned set when consumers join or owners disappear. A stale
  `(owner_id, generation)` surfaces `Error::OwnershipLost` and ownership
  is released. Type aliases: `PgCoordinatedReader`,
  `SqliteCoordinatedReader`. Companion types: `CoordinatedAcker<A, C, Coord>`,
  `CoordinatedCursor<C>`, `CoordinatedSubscription<S, C>`,
  `CoordinatedReaderConfig`, `CheckpointFlushPolicy`,
  `PartitionedCoordAdapter`.

- `PartitionCoordinator<C>` is the membership + lease + checkpoint trait.
  `heartbeat`, `live_consumers`, `claim`, `renew`, `release`, `checkpoint`
  are the surface. Backends (`PgPartitionCoordinator`,
  `SqlitePartitionCoordinator`, `MemoryPartitionCoordinator<C>`) own the
  storage. `PartitionLease<C>` carries `(scope, owner_id, partition,
  generation, checkpoint_cursor, lease_until)` and is the fencing token.

**Cross-cutting wrappers:**

| Wrapper | Acker / Cursor | Purpose |
|---|---|---|
| `FilteredReader<R, F>` | passthrough | Drop messages that fail `Filter::matches`; skip-ack the inner so source progress advances. |
| `MapReader<R, F>` | passthrough | Transform `Fn(Event) -> Event`. |
| `TryMapReader<R, F>` | passthrough | Fallible mapper `Fn(Event) -> Result<Event>`. Errors surface to consumer. |
| `InspectReader<R, H>` | `InspectAcker<R::Acker, H>` / passthrough | Observability hooks via `InspectHooks { on_deliver(&Event), on_ack(&Event), on_nack(&Event), on_error(&Error) }`. Acker holds `Arc<Event>` to keep ack/nack hooks rich. |
| `TimeoutReader<R>` | `TimeoutAcker<R::Acker>` / passthrough | Per-message expiry that nacks the inner if downstream doesn't ack/nack in time. Backed by a single `tokio_util::time::DelayQueue` task (one task for all messages, not per-message), with an `AtomicBool` ensuring the inner Acker is called at most once. |
| `RateLimitReader<R>` | passthrough | Throttle delivery to `RateLimit::MessagesPerSec`. Sleeps between successful emissions, not between polls. |
| `ConcurrencyLimitReader<R>` | `LimitAcker<R::Acker>` / passthrough | Cap in-flight count via `tokio::sync::Semaphore`. Permit released on ack or nack. Limit is `NonZeroUsize`. |
| `RecoverReader<R>` | passthrough | Retry the inner `read(subscription)` on stream error with exponential backoff. `RecoverConfig::new(retries, backoff, multiplier) -> Result<Self>` validates multiplier ≥ 1.0. |
| `BatchReader<R>` | `BatchAcker<R::Acker>` / `BatchCursor<R::Cursor>` | Group up to `max_batch: NonZeroUsize` events into a shared `Arc`-backed acker/cursor. `BatchAcker::{ack, nack, ack_subset(&[usize]), nack_subset(&[usize])}` give all-or-subset acknowledgement. |
| `WindowReader<R>` | `BatchAcker` / `BatchCursor` | Same shape as `BatchReader` but flushes on `max_size: NonZeroUsize` **or** `max_wait: Duration`. Reuses `flush_batch` helper from `batch.rs`. |
| `DedupeReader<R, S>` | `DedupeAcker<R::Acker, S>` / passthrough | Skip already-seen events via a `DedupeStore`. `exists` check on intake; `mark_processed` deferred until downstream ack so nack/crash before processing does not silently drop the event. Trait offers `mark_if_new(&Event) -> Result<bool>` (atomic; default impl built on `exists`+`mark`, override for native atomicity). Memory, PostgreSQL, and SQLite store implementations live in their backend crates. |
| `WatermarkReader<R, S>` | `WatermarkAcker<R::Acker, S>` / passthrough | Drop events older than the stored watermark. `with_static_key(reader, store, key)` or `with_key_fn(reader, store, |event| ...)` for per-entity watermarks (e.g., `"orders:customer-N"`). Save deferred to ack; in-memory cache shared between intake and acker so nack leaves both the store and the in-memory cursor untouched. |
| `MergeReader<R1, R2>` | `MergeAcker<R1::Acker, R2::Acker>` / `MergeCursor<R1::Cursor, R2::Cursor>` | Combine two readers into one stream. `MergeStrategy::Fair` (default; `futures::stream::select`), `LeftPriority`, or `Weighted { left, right }` for biased polling when both sides are ready. `MergeCursor` impls `Cursor` so the merged stream composes under `CheckpointReader`. |
| `OutcomeRouterReader<R>` | `OutcomeRouterAcker<R::Acker>` / passthrough | Route original delivered events to optional delivery / ack / nack writers. Constructors: `on_ack`, `on_nack`, `on_ack_and_nack`, `on_delivery`; builders: `with_ack_writer`, `with_nack_writer`, `with_delivery_writer`, `with_nack_disposition`, `with_delivery_disposition`. `NackDisposition::NackInner` preserves redelivery; `AckInnerAfterRoute` moves nacked events to the side flow after a successful route write. `DeliveryDisposition::RequireRoute` (default) nacks the inner with `NackReason::RouteFailed` and surfaces the error when the delivery route fails; `BestEffort` swallows the route error and still delivers the original message. Mapping belongs in `MapWriter` / `TryMapWriter` / `FlatMapWriter`, not in this reader. |
| `ReplayThenLiveReader<R, L>` | `ReplayLiveAcker<R::Acker, L::Acker>` / `ReplayLiveCursor<R::Cursor, L::Cursor>` | Historical-then-live phase switch (e.g., Postgres replay → Kafka live). `ReplayThenLiveConfig::overlap_dedupe_capacity: Option<NonZeroUsize>` records the last N replay event ids and silently acks any live event whose id matches. |
| `StallDetectorReader<R, B, H>` | passthrough | Observe only. A background task per open stream asks a `StallProbe` every `check_every` whether the source holds events back; a `Blockage` with the same cause that lasts `threshold` while the stream delivers nothing is a `Stall`, reported through `StallHooks` (`on_stall` at every check, `on_recover` once, `on_probe_error`). `LogStallHooks` logs through `tracing`. The task is aborted when the stream ends or is dropped. `CachedStallProbe` is a probe decorator that several readers over one source clone, to share one answer per `max_age`. |

Identity for the checkpoint store is `CheckpointKey { scope: { group,
stream_id }, cursor_id: CursorId }`. Unpartitioned consumers use
`CursorId::Global`; partitioned consumers use the lane-named id so
each lane checkpoints independently.


### Adding a Capability to the Reader Stack

A capability is something a wrapper needs from the outside: a start position,
a place to keep progress, a lease. Before writing code, decide which of these
shapes it is. The repository already has one for each, and a new capability
copies the closest one instead of inventing another.

| The capability is... | Shape | Existing examples |
|----------------------|-------|-------------------|
| Data the subscription carries and a wrapper rewrites (where to start, which partitions) | A trait on the **subscription**, a `Self -> Self` builder generic over the cursor. Wrappers bound it as `R::Subscription: X<R::Cursor>`; each backend's subscription type implements it. | `StartableSubscription<C>`, `PartitionableSubscription<C>` |
| Something with I/O or durable state that a wrapper calls (a store, a coordinator, a resolver) | A standalone **collaborator** trait: `Clone + Send + Sync + 'static`, generic over the cursor or subscription it works on, not over the payload unless it handles events. The backend implements it as a `Pg*` / `Sqlite*` type built from its pool and config. The wrapper takes it as a constructor argument. | `CheckpointStore<C>`, `PartitionCoordinator<C>`, `WatermarkStore`, `DedupeStore`, `BufferStore`, `StallProbe` |
| Cross-cutting behaviour around a reader | A **wrapper** `XReader<R, ...>` in `eventuary-core/src/io/reader/`, with `new` and `with_config`, bounds on the inner reader's associated types, and its own `Subscription`, `Acker` and `Stream` when it changes them. | `CheckpointReader`, `PartitionedReader`, `RecoverReader`, `SupervisedReader` |
| Builder sugar on an existing type | An **extension trait** with a blanket impl. Only for adapters such as boxing, never for a capability a backend opts into. | `ReaderExt`, `WriterExt`, `ReaderTypedExt` |

Rules that follow from this:

- **Do not widen `Reader`, `Writer`, `Handler` or `Acker` for something one
  backend can do.** A new method on a core trait needs a forwarding impl on
  `Arc<T>` and `Box<T>`, a dyn-bridge counterpart and a decision in every
  wrapper. A default that returns "unsupported" also turns a missing
  capability into a runtime error. An additive default method is fine only
  when the default is a real, correct behaviour (`Acker::nack_with` falls back
  to `nack`).
- **Do not make a capability a supertrait of `Reader`.** Supertraits of
  `Reader` are extension traits. A capability that needs I/O is a collaborator
  passed to the wrapper, so the type system rejects a mismatched resolver,
  store or coordinator at compile time.
- **Let the types prove compatibility.** The collaborator is generic over the
  same `Subscription` and `Cursor` as the reader it serves, so a combination
  that cannot work does not compile. Do not add a runtime "this reader does not
  support it" error.
- **A wrapper that composes another wrapper holds it.** Build the inner wrapper
  in the constructor and delegate `read` to it (`CheckpointReader` inside a
  seeding or supervising reader) instead of copying its logic or reaching into
  its fields.
- **Backends stay opt-in.** Only the backends that can implement a collaborator
  ship one. The others are not touched, and nothing breaks for them.

Checklist for a new capability:

1. Pick the shape from the table. If none fits, say why in the PR before
   adding a fifth.
2. Put the trait and the wrapper in `eventuary-core/src/io/reader/<name>.rs`,
   register the module and re-export from `reader.rs`.
3. Implement the collaborator in the backend crate next to its sibling
   (`checkpoint.rs`, `coordinator.rs`, `reader.rs`), built from the pool and
   config the way `PgCheckpointStore` is. Route driver errors through the
   backend's error module.
4. Test in core with in-file fakes (no shared helper files), in
   `eventuary-memory` against a real in-memory log where it applies, and in each
   backend that implements it against its real database. Remove the fix once and
   confirm the test fails.
5. Add a `CHANGELOG.md` entry under `[Unreleased]` and a Decisions Log entry when
   the choice between shapes was not obvious.
6. Keep the change in one PR on its own `feat/` or `fix/` branch from `main`.
   Branches that touch `CHANGELOG.md`, `reader.rs` or `background.rs` conflict
   when merged out of order; merge them one at a time and rebase the rest.

### Writer and Handler Composition Wrappers

Writer wrappers live in `eventuary-core/src/io/writer/` and compose around any
`Writer`. They keep event transformation, routing, fanout, retry, timeout,
inspection, and batching as separate responsibilities.

| Wrapper | Purpose |
|---|---|
| `MapWriter<W, F>` | Transform `&Event -> Event` before writing. The mapper decides whether to clone the input or build a new event. |
| `TryMapWriter<W, F>` | Fallibly transform `&Event -> Result<Event>` before writing. |
| `FlatMapWriter<W, F>` | One-to-many event derivation `&Event -> Vec<Event>`; both `write` and `write_all` forward the mapped events through the inner `write_all`. |
| `TryFlatMapWriter<W, F>` | Fallible one-to-many derivation `&Event -> Result<Vec<Event>>`; forwards through the inner `write_all`. |
| `FilteredWriter<W, F>` | Skip writes when `Filter::matches` is false. |
| `FanoutWriter` | Write the same event or batch to multiple `ArcWriter` destinations concurrently; all destinations are awaited and the first error is returned. |
| `RetryWriter<W>` | Retry `write` and `write_all` failures with validated exponential backoff. |
| `TimeoutWriter<W>` | Bound write and batch-write latency with `Error::Timeout`. |
| `InspectWriter<W, H>` | Observability hooks for write attempts, successes, and errors. |
| `BatchWriter` | Background flusher that batches concurrent write requests by `max_events` or `max_wait` and answers each caller after the backend `write_all` completes. |

Handler wrappers live in `eventuary-core/src/io/handler/` and compose around any
`Handler`.

| Wrapper | Purpose |
|---|---|
| `FilteredHandler<H, F>` | Skip handler execution when the filter does not match. |
| `TimeoutHandler<H>` | Bound handler execution with `Error::Timeout`. |
| `CatchPanicHandler<H>` | Turn a panic in the inner handler into `Error::HandlerPanicked`; `DefaultRetryPolicy` dead-letters it at once, because the same event would panic again. |
| `InspectHandler<H, Hooks>` | Observability hooks for handler start, success, error, and elapsed duration. |
| `RateLimitHandler<H>` | Serialize handler calls through a calls-per-second rate limit. |
| `RetryHandler<H, P, W>` | Retry handler failures and optionally write a dead-letter event after policy exhaustion. |

Dead-letter-style flows should be assembled from generic wrappers where
possible: route failed messages with `OutcomeRouterReader`, map the event with
`TryMapWriter`, fan out with `FanoutWriter`, and protect side writes with
`RetryWriter` / `TimeoutWriter`.

**Backend capability matrix.**

| Backend | delivery cursor | `CheckpointStore` | `PartitionCoordinator` | Notes |
|---|---|---|---|---|
| `eventuary-postgres` | `PgCursor` | ✅ `PgCheckpointStore<C>` (JSON cursor column) | ✅ `PgPartitionCoordinator` (`event_stream_consumers` + `event_stream_partitions`) | composes with `PartitionedReader` + `CheckpointReader`; `PgCoordinatedReader` for multi-instance ownership |
| `eventuary-sqlite` | `SqliteCursor` | ✅ `SqliteCheckpointStore<C>` (JSON cursor column) | ✅ `SqlitePartitionCoordinator` | composes with `PartitionedReader` + `CheckpointReader`; `SqliteCoordinatedReader` for multi-instance ownership |
| `eventuary-fs` | `FsCursor` | ✅ `FsCheckpointStore<C>` (one JSON file per cursor id) | ✅ `FsPartitionCoordinator` (`coordinator/<group>/<stream>/{consumers,partitions}`) | dense per-partition offsets; `FsCoordinatedReader` for multi-instance ownership; many producer processes per partition (`WriterAccess::Shared`) |
| `eventuary-memory` | `NoCursor` | — | ✅ `MemoryPartitionCoordinator<C>` (testing) | mpsc source; no replay/checkpoint semantics |
| `eventuary-aws` (sqs) | `NoCursor` | — | — | queue visibility/delete is the native progress model |
| `eventuary-aws` (sns) | — | — | — | publish-only; SNS has no receive API, so no reader |
| `eventuary-kafka` | `KafkaCursor` | — | — | consumer group commits are the native progress model |

Checkpoint compatibility is validated by the reader or wrapper that interprets
the cursor, not by a global topology fingerprint. `CheckpointReader` seeds the
inner subscription with `StartableSubscription::with_start(StartFrom::After(
min(stored_cursors)))`. `PartitionedReader` inspects the resume
`PartitionedCursor`'s embedded `Partition` and returns
`Error::InvalidCursor` when the stored partition count does not match its
configured count. `CheckpointReader` then applies `InvalidCursorPolicy`
(fall back to the subscription's original start, or fail). When no
checkpoint exists at all, `MissingCheckpointPolicy` decides the same
fallback / fail behaviour.

### Error Model

A single `Error` enum in `eventuary::error`:

```
InvalidTopic / InvalidNamespace / InvalidOrganization /
InvalidMetadataKey / InvalidPayload / InvalidEventKey /
InvalidConsumerGroupId / InvalidStartFrom — validation
Serialization                                — encode/decode
Store                                        — backend-side
Timeout                                      — handler timeout, etc.
Handler / HandlerPanicked                    — a handler's failure; a handler's panic
                                               (CatchPanicHandler)
Config                                       — invalid backend config or
                                               contradictory subscription
```

`Result<T> = std::result::Result<T, Error>`. Backend crates produce
`Error::Store(...)` from their native error types via `map_err`. Keep
domain errors in the `Invalid*` family; do not promote backend failures
to domain errors.

## Conformance Suite

`eventuary-conformance` is an internal workspace scaffold. The capability
flag enum (`Capabilities`) still lives there; the reusable case suite is
being rebuilt to compose `PartitionedReader` and `CheckpointReader` over
each backend's source-cursor reader through a per-backend subscription
factory. Until that lands, per-backend integration tests
(`crates/eventuary-sqlite/tests`, etc.) cover the new behavior directly.

## Backend Notes

### memory

- `mpsc::channel` per writer/reader pair. Test/dev — no durable event-log persistence.
- `NoopAcker`; subscription filter applied in `poll_next`.
- Store implementations: `MemoryMultiplexerStore`, `MemoryBufferStore`, `MemoryDedupeStore`, `MemoryWatermarkStore`, and `MemoryCheckpointStore`.

PostgreSQL and SQLite schemas are component-owned. Each implementation exposes a `connect` constructor that prepares only its required tables before returning the component. Existing `new` / `new_with_config` constructors assume schema already exists and are for externally managed schemas. `PgDatabase` and `SqliteDatabase` are connection-only wrappers; they do not create Eventuary tables and do not know component schemas.

Migration SQL lives in files: `crates/eventuary-<backend>/migrations/<component>/<NNNN>_<name>.sql`, one directory per component module (`event_log`, `checkpoint`, `coordinator`, …), numbered from `0001` without gaps. The component lists them by name with `migrations!("<component>": "0001_init", …)`, which embeds each file with `include_str!`; a unit test in `migration.rs` fails when a file is not listed, a listed file is missing or the numbering has a gap. Relation names are placeholders (`{events}`, `{offsets}`) that the component's `schema(config)` replaces with the configured names. `{events_name}` is the bare table name of `{events}`, and every index is named `"{<relation>_name}_<columns>_idx"`: a fixed index name is shared by every table of that component in the schema, and `CREATE INDEX IF NOT EXISTS` then silently skips the second one. `PgSchema` rejects an index name over 63 bytes, where PostgreSQL would truncate it. The `0001_init` files still rename (PostgreSQL) or drop (SQLite) the fixed `idx_<default table>_...` names of 0.3.0; a new index never had such a name and needs no entry there.

To change a schema, add the next numbered file and append its name to the component's list. Never edit a file that shipped in a stable release: the ledger stores a checksum of every applied file (FNV-1a of the unrendered text, carriage returns ignored) and `connect` fails with `Error::Config` on a mismatch. A new backend component adds its directory, its `migrations!` list, a `schema(config)` function, and an entry in that unit test.

`migration.rs` in each SQL backend is the one runner. `PgSchema` / `SqliteSchema` is a component's rendered migrations; `apply` runs the pending ones, `status` reports them with the time each was applied and the schema version (the number of applied migrations), `verify` returns `Error::Config` unless the database is at the release's version and never writes, `pending_sql` prints them with their ledger rows inside the same transactions `apply` uses, and `PgMigrator` / `SqliteMigrator` does the same over several components. The ledger is `eventuary_migrations` (`relations`, `name`, `checksum`, `applied_at`), next to the component's tables. The applied rows must be a prefix of the component's list: a gap, or a name the release does not know, is `Error::Config`. Migrations stay idempotent, because they also run on a database that predates the ledger, through `schema_sql`, and again after a component's table was dropped. Never create something in one migration that a later one drops: a `schema_sql` user who runs the script again would rebuild it. On Postgres each migration is its own transaction, so keep a statement that takes an exclusive lock out of the migration that builds indexes.

Columns follow one order in every table: identity and keys first, then the content, then partitioning or ownership columns, and timestamps and versions last (the event log ends with `timestamp`, `schema_version`, `spec_version`). A column gets a `DEFAULT` only when a write may legitimately omit it, never to backfill older rows. Applications that use multiple components compose them explicitly by calling each component's `connect` or `prepare_schema`, or by listing each component's `schema(config)` in a `PgMigrator` / `SqliteMigrator`. Eventuary does not provide a production `prepare_all` helper because that would couple the database wrapper to component implementations.

### sqlite

- Bundled rusqlite (`features = ["bundled-full"]`). No external runtime.
- All DB ops wrapped in `tokio::task::spawn_blocking`.
- `SqliteReader` is a source reader over the configured events relation.
  It returns `Message<SqliteCursorAcker, SqliteCursor>` and only tracks
  cursor progress in memory for the active stream.
- `SqliteCheckpointStore<C>` owns the configured offsets relation and
  persists the full inner cursor as JSON (typically `SqliteCursor` for a
  raw source reader, or `PartitionedCursor<SqliteCursor>` when composed
  under a `PartitionedReader`), keyed by `(consumer_group_id, stream_id,
  cursor_id)` where `cursor_id` is `TEXT` (the serialized `CursorId`:
  `"global"` or `"partition:{count}:{id}"`).
- `SqliteReaderConfig`, `SqliteWriterConfig`, and
  `SqliteCheckpointStoreConfig` all support validated relation names.
- `SqliteDatabaseConfig` is a unit struct. `SqliteDatabase` only opens a
  connection; it does not create Eventuary tables.
- Each component exposes a `connect` constructor (e.g.
  `SqliteWriter::connect(conn, config)`) that prepares only its required
  table before returning. Use `new` / `new_with_config` when schema is
  managed externally.
- Store implementations: `SqliteMultiplexerStore`, `SqliteBufferStore`,
  `SqliteDedupeStore`, `SqliteWatermarkStore`, and `SqliteCheckpointStore`.
- Polling reader: `batch_size` + `poll_interval`.
- Default SQL writers leave partition columns `NULL`; raw readers with
  `PartitionSelection::All` tolerate those rows with a synthetic `(0, 1)`
  cursor partition. Partition-filtered reads (`One` / `Many`),
  `PartitionedReader::source_from_cursor`, and `CoordinatedReader` require
  inline partitioning or backfilled rows. Do not enable inline partitioning
  over a non-empty default-writer log without running
  `SqlitePartitionBackfill` first — mixed `NULL`/real rows split
  `CheckpointReader` progress between the synthetic `(0, 1)` cursor and the
  real partition cursors.

### postgres

- PostgreSQL 13 or newer: `pg_current_xact_id` and `pg_snapshot_xmin` (reader,
  `0002_transaction_order`) first appeared in 13.
- `sqlx` with `runtime-tokio`. `pgvector` not required (that's an orchy concern).
- `PgWriter::write_all_with` inserts a chunk of up to 1,000 events with one
  `unnest` statement (one array per column, so the parameter count is constant
  and the plan is cached), ordered by array position so `sequence` follows the
  slice. All chunks run in the transaction or savepoint `Acquire::begin` opens,
  so a batch is all or nothing. `COPY` was not used: it reports no per-row error
  and does not compose with a caller's savepoint through `sqlx::Acquire`.
- `PgReader` is a source reader over the configured events relation. It
  returns `Message<PgCursorAcker, PgCursor>` and only tracks cursor
  progress in memory for the active stream. `fetch_batch` pushes the
  organization, namespace, topic, `EventFilter::keys` (`event_key = ANY`) and
  `EventFilter::metadata` (`metadata @> jsonb`, subset containment) into SQL
  and the reader still runs `EventFilter::matches` on what it gets, so SQL and
  Rust semantics cannot drift apart silently. Migration `0002_transaction_order`
  adds `tx_id`, `0003` builds the `(tx_id, sequence)` indexes and `0004` drops the
  sequence-ordered ones of 0.3.0.
- `resolve_initial_position` returns `Error::Config` when a visible row has a
  `tx_id` the cluster has not handed out: the rows were copied from another
  cluster and would stay above the horizon. The recovery moves the cluster's counter past
  those ids (`pg_resetwal --epoch`, or a `DO` loop that commits once per id where
  the server cannot be stopped), because that keeps rows and stored cursors
  comparable; resetting `tx_id` to `0`
  would put late commits behind existing cursors.
- `PgReader` orders and resumes by `(tx_id, sequence)` and only returns rows
  with `tx_id` below `pg_snapshot_xmin(pg_current_snapshot())`. `tx_id` is
  `pg_current_xact_id()` of the writing top-level transaction, stamped by a
  column default, so `PgWriter` and a caller's own `INSERT` get it alike. A
  `PgCursor` is `{ tx_id, sequence, partition }`; a stored cursor without
  `tx_id` deserializes as transaction `0`. Delivery order is commit-compatible,
  not sequence order, and the horizon is cluster-wide: a long transaction
  anywhere delays every reader.
- `PgStallProbe` is the `StallProbe` for `StallDetectorReader`: it returns the
  reader's horizon and the number of committed rows at or above it (counted up to
  10,000). The cause is the id of the oldest running transaction, so a horizon
  that moves is a new cause and never becomes a stall. It is log-wide, not per
  subscription. SQLite and fs have nothing that holds stored events back and ship
  no probe.
- `PgStartResolver` reuses the reader's `resolve_initial_position` for
  `SeedingCheckpointReader`.
- `PgCheckpointStore<C>` owns the configured offsets relation and
  persists the full inner cursor as JSON (typically `PgCursor` for a raw
  source reader, or `PartitionedCursor<PgCursor>` when composed under a
  `PartitionedReader`), keyed by `(consumer_group_id, stream_id,
  cursor_id)` where `cursor_id` is `TEXT` (the serialized `CursorId`:
  `"global"` or `"partition:{count}:{id}"`).
- `PgReaderConfig`, `PgWriterConfig`, and `PgCheckpointStoreConfig` all
  support validated simple or schema-qualified relation names.
- `PgDatabaseConfig` is `{ max_connections: u32 }` only. `PgDatabase`
  only opens a pool; it does not create Eventuary tables.
- Each component exposes a `connect` constructor (e.g.
  `PgWriter::connect(pool, config).await`) that prepares only its
  required table before returning. Use `new` / `new_with_config` when
  schema is managed externally.
- `PgWriter::write_with` / `write_all_with` take anything implementing
  `sqlx::Acquire<Database = Postgres>`: `&mut *tx` for a caller's transaction,
  `&mut PgConnection`, or `&PgPool`. Through the caller's transaction, events
  commit or roll back with its state change. `write_all_with` calls
  `Acquire::begin`, which is a transaction on a pool or connection and a
  savepoint inside a transaction, so a batch is all-or-nothing and a failed one
  leaves the caller's transaction usable. The `Writer` impl is the same two
  methods called with the writer's pool.
- Store implementations: `PgMultiplexerStore`, `PgBufferStore`,
  `PgDedupeStore`, `PgWatermarkStore`, and `PgCheckpointStore`.
- Integration tests use `testcontainers` with `postgres:19-alpine`.
- Default SQL writers leave partition columns `NULL`; raw readers with
  `PartitionSelection::All` tolerate those rows with a synthetic `(0, 1)`
  cursor partition. Partition-filtered reads (`One` / `Many`),
  `PartitionedReader::source_from_cursor`, and `CoordinatedReader` require
  inline partitioning or backfilled rows. Do not enable inline partitioning
  over a non-empty default-writer log without running `PgPartitionBackfill`
  first — mixed `NULL`/real rows split `CheckpointReader` progress between
  the synthetic `(0, 1)` cursor and the real partition cursors.

### aws

`eventuary-aws` is the only backend crate hosting more than one service, so its
modules nest **service first, role second**: `sqs::reader`, `sqs::writer`,
`sqs::flusher`, `sns::writer`. Adding another AWS service means adding a
sibling service module, not a new crate.

**sqs**

- `aws-sdk-sqs` long-polling (`wait_time_seconds`). Max 10 messages per
  receive (SQS limit, enforced in `validate()`).
- `SqsSubscription` carries queue URL, wait time, visibility timeout, max
  message count, and optional limit. Compose with `FilteredReader` if
  predicate filtering is needed after delivery.
- `BatchedAcker<String>` token = receipt handle. `SqsFlusher` -> batch
  `DeleteMessageBatch` (10 per call).
- Queue semantics: no seek/replay cursor; delivered cursor is `NoCursor`.
- Floci (`floci/floci`) via `testcontainers`.

**sns**

- `aws-sdk-sns` `Publish` / `PublishBatch`. `write_all` chunks to the
  10-entry / 256 KB batch limits, same shape as `SqsWriter::write_all`.
- **No reader, by protocol.** SNS is push-based and has no receive API. Do not
  add an `SnsReader`; the consumption path is an SQS queue subscribed to the
  topic, read with `sqs::reader::SqsReader`.
- `SqsQueueType` (`sqs::queue`) and `SnsTopicType` (`sns::topic`) are the
  symmetric standard/FIFO selectors, carried by `SqsWriterConfig`,
  `SqsReaderConfig`, and `SnsWriterConfig`. On a FIFO queue the reader attaches
  a `ReceiveRequestAttemptId` per poll and reuses it across a failed receive.
- `SnsTopicType` derives FIFO attributes from event identity:
  `MessageGroupId` = `event.key()` (required, so always present) and
  `MessageDeduplicationId` = `event.id()` (UUID v7, unique per occurrence).
  `FifoContentBasedDeduplication` omits the dedup id for topics that derive it.
- Subscriptions must set `RawMessageDelivery=true`. Without it the queue body
  is an SNS notification envelope that `SqsReader` decodes as a poison record
  and ack-skips — silently draining the queue. The integration suite locks this
  behaviour in `without_raw_message_delivery_the_body_is_an_undecodable_envelope`.
- Floci (`floci/floci`) via `testcontainers`; SNS tests observe the writer through a
  subscribed SQS queue since there is nothing else to read from.

### kafka

- `rdkafka` with `cmake-build` + `tokio` features. Build requires
  `cmake`, `libssl-dev`, `libcurl4-openssl-dev`, `libsasl2-dev`,
  `zlib1g-dev`, `pkg-config`.
- `enable.auto.commit = false`; commits driven by `BatchedAcker` ->
  `KafkaFlusher::flush` (highest contiguous offset per partition, then
  `consumer.commit(CommitMode::Sync)`).
- `auto.offset.reset` and timestamp seek bound at construction. The
  consumer group is bound at construction too — a subscription that
  contradicts these is rejected with `Error::Config`.
- Confluent `cp-kafka` (KRaft mode) via `testcontainers`.

## Development

All commands run via `cargo` directly (no `just` recipe yet in this repo).
Iterate per sub-crate during development; rely on the umbrella for
consumer-facing verification.

```bash
cargo fmt --all
cargo clippy --workspace --all-targets --all-features -- -D warnings
cargo test --workspace --lib       # unit tests, no containers
cargo test -p eventuary-memory     # memory tests
cargo test -p eventuary-fs         # filesystem tests, no containers
cargo test -p eventuary-sqlite     # sqlite tests, no containers

# Verify the umbrella for each feature combination consumers might use:
cargo check -p eventuary --no-default-features
cargo check -p eventuary --no-default-features --features "memory"
cargo check -p eventuary --no-default-features --features "fs"
cargo check -p eventuary --no-default-features --features "postgres,kafka"
cargo test  -p eventuary --doc --all-features

# Container-based integration tests (rootless podman example):
export DOCKER_HOST=unix:///run/user/$(id -u)/podman/podman.sock
export TESTCONTAINERS_RYUK_DISABLED=true

cargo test -p eventuary-postgres -- --test-threads=1
cargo test -p eventuary-aws      -- --test-threads=1
cargo test -p eventuary-kafka    -- --test-threads=1
```

CI (`.github/workflows/ci.yml`):

- `lint` — fmt + `clippy --workspace --all-targets --all-features`.
- `umbrella-feature-matrix` — `cargo check -p eventuary` against each
  feature combination consumers might pick (`""`, `memory`, `sqlite`,
  `postgres`, `aws`, `kafka`).
- `test` — workspace unit tests + memory/sqlite integration + umbrella
  doctest with `--all-features`.
- `integration-postgres`, `integration-aws`, `integration-kafka` — per-backend
  testcontainers runs.

When adding a new backend, update both the umbrella feature matrix and
add a per-backend integration job.

### Workspace Lints

Configured in the root `Cargo.toml` under `[workspace.lints]`:

- `unsafe_code = deny`
- `unreachable_pub = warn`
- `clippy::all = warn` (priority -1)
- explicitly elevated: `collapsible_if`, `clone_on_ref_ptr`,
  `needless_collect`, `redundant_closure`, `str_to_string`

Use `Arc::clone(&x)` instead of `x.clone()` for ref-counted pointers (the
`clone_on_ref_ptr` lint enforces this).

## Code Style

- **Rust edition 2024.** Use modern idioms: `let-else`, `if let && ...`
  chains, `LazyLock`, `slice::concat`, etc.
- **No comments** unless they are rustdoc (`///` or `//!`) targeted at
  docs.rs / library consumers. Inline `//` comments are a code smell —
  self-documenting names instead.
- **Trait first** in each file: trait definitions, then types,
  constructors, methods, getters. Helper functions at the bottom.
- **Return early / guard clauses.** No `else` after `return`.
- **No helper / utils files.** Cohesive module names that describe what
  they contain (`subscription.rs`, not `helpers.rs`).
- **Conventional commits.** `type(scope): description`. Common scopes:
  `core`, `memory`, `sqlite`, `postgres`, `aws`, `kafka`, `conformance`,
  `ci`, `workflows`. Types: `feat`, `fix`, `refactor`, `test`, `docs`,
  `chore`, `perf`, `style`.
- **One coherent unit per commit.** Don't bundle unrelated fixes.
- **No `Co-Authored-By`.** No agent metadata in commits.
- **Never push.** Agents commit; the maintainer pushes.
- **Never stage** without explicit permission.
- **Never commit or stage `docs/`.** The `docs/` tree is reserved for
  durable, human-authored documentation and agent-only artifacts that the
  maintainer keeps untracked on disk. Do not add it to `.gitignore`
  either — it must remain visible in `git status` so the maintainer can
  curate it. If agent work produces a writeup worth keeping, propose
  rewriting it into a concise human-facing doc and ask before committing.
- **Do not change repo or global commit signing settings.** Agent-run
  signed commits often fail because GPG prompts. Use a one-off
  `git -c commit.gpgsign=false commit ...` only when the agent is
  executing the commit and interactive signing would block.

### Lineage in Metadata

`Event` has no `correlation_id`, `causation_id` or `parent_id`. Applications
that need lineage put it in `metadata`:

```rust
let event = Event::builder(org, ns, topic, key, payload)?
    .metadata(
        Metadata::new()
            .with("correlation_id", correlation)?
            .with("causation_id", parent.id().to_string())?,
    )
    .build()?;
```

Eventuary reserves no metadata keys and populates no lineage. `EventFilter`
already matches metadata subsets, so a metadata-carried correlation id is
filterable through the public API; the removed fields never were. Both SQL
backends can index the key when it becomes a query path — Postgres with an
expression index over `metadata->>'...'` or a `jsonb_path_ops` GIN index,
SQLite with an index over `json_extract(metadata, '$....')`. Those indexes
serve the application's own SQL. `PgReader` also pushes metadata containment down
(`metadata @> jsonb`), which the GIN index can serve; `SqliteReader` applies the
metadata filter after the fetch.

### Import Style

Import types, use short names everywhere except where module qualification
adds clarity.

- Types (structs, enums, traits): always import. Never write
  `std::sync::Arc`, `chrono::DateTime`, `sqlx::PgPool`, `uuid::Uuid`,
  or `serde_json::Value` inline.
- Stdlib: import and use short. `Arc::new()`, `HashMap::new()`,
  `Duration::from_secs()`.
- External crate functions: prefer short when readable. Keep
  `sqlx::query(...)` qualified; shorten `Utc::now()`, `Value::String(...)`.
- Internal `crate::` paths: import. Never write `crate::a::b::C` in a type
  position or expression.

### Re-export Layering

Each crate exposes its base abstractions and cross-cutting value types at the top-level public path. Implementations, wrappers, and auxiliary types keep canonical module paths that identify their role; backend crates may add explicit convenience re-exports from `lib.rs` for frequently used stores or in-memory types.

**`eventuary-core`:**

| Layer | Path | Examples |
|---|---|---|
| Base trait + companions (`Dyn`/`Box`/`Arc`/`Ext`) | `eventuary_core::*` or `eventuary_core::io::*` | `Acker`, `Reader`, `Writer`, `Handler`, `Filter`, `Cursor` |
| Cross-cutting value type | `eventuary_core::*` or `eventuary_core::io::*` | `Message`, `NoCursor`, `CursorId`, `StreamId`, `ConsumerGroupId`, `BoxFuture` |
| Trait implementation / wrapper | `eventuary_core::io::<module>::*` | `io::reader::CheckpointReader`, `io::writer::FanoutWriter`, `io::handler::RetryHandler`, `io::consumer::BackgroundConsumer`, `io::stream::BatchedStream`, `io::acker::OnceAcker`, `io::filter::EventFilter` |
| Auxiliary type of an implementation | same submodule as the implementation | `io::reader::CheckpointKey`, `io::reader::PartitionedCursor`, `io::handler::RetryPolicy` |

**Backend crates** (`eventuary-memory`, `eventuary-sqlite`, `eventuary-postgres`, `eventuary-aws`, `eventuary-kafka`):

| Layer | Path | Examples |
|---|---|---|
| All implementation and auxiliary types | submodule path | `eventuary_postgres::reader::PgReader`, `eventuary_postgres::reader::PgCursor`, `eventuary_kafka::flusher::KafkaOffsetToken`, `eventuary_sqlite::writer::SqliteWriterConfig` |

Backend `lib.rs` files declare role modules (`reader`, `writer`, `checkpoint`, `coordinator`, `database`, `relation`, `flusher`, `buffer`, `claim_buffer`, `dedupe`, `multiplexer`, `watermark`, `subscriber_work`, `partitioning`, `migration`). Module paths are the only public surface — backend crate roots expose no convenience re-exports of implementation types. `eventuary-core` keeps flat re-exports for domain values (`eventuary_core::Event`, `eventuary_core::Topic`, …) and IO base abstractions (`eventuary_core::io::Reader`, `eventuary_core::io::Acker`, …).

### Import Paths Mental Model

Each path segment in eventuary tells you what layer the type belongs to. Users learn the structure once, then read imports as a map.

**Through the umbrella crate (recommended for end users):**

```rust
// Domain values — crate root
use eventuary::{Event, EventId, Topic, Namespace, OrganizationId, Payload};

// IO base abstractions (traits + companions)
use eventuary::io::{Reader, Writer, Handler, Acker, Filter, Message};

// IO wrappers / implementations (auxiliaries colocated with their wrapper)
use eventuary::io::reader::{CheckpointReader, OutcomeRouterReader, PartitionedReader};
use eventuary::io::writer::{FanoutWriter, FilteredWriter, TryMapWriter};
use eventuary::io::handler::{RetryHandler, FilteredHandler, TimeoutHandler, DeadLetterWriter};
use eventuary::io::consumer::BackgroundConsumer;
use eventuary::io::stream::{BatchedStream, SpawnedStream};
use eventuary::io::acker::{OnceAcker, NoopAcker, BatchedAcker};
use eventuary::io::filter::{EventFilter, AllFilter, AndFilter};

// Backend types — feature-gated, canonical module paths
use eventuary::postgres::reader::{PgReader, PgCursor, PgSubscription, PgReaderConfig};
use eventuary::postgres::writer::{PgWriter, PgWriterConfig};
use eventuary::postgres::checkpoint::{PgCheckpointStore, PgCheckpointStoreConfig};
use eventuary::postgres::database::{PgDatabase, PgDatabaseConfig};
use eventuary::postgres::relation::PgRelationName;
use eventuary::postgres::multiplexer::PgMultiplexerStore;
use eventuary::memory::multiplexer::MemoryMultiplexerStore;
```

**Through sub-crates (backend authoring or alternative facades):**

```rust
use eventuary_core::{Event, Payload};                   // domain
use eventuary_core::io::Reader;                         // IO base
use eventuary_core::io::reader::CheckpointReader;       // IO wrapper
use eventuary_postgres::reader::PgReader;               // backend implementation
use eventuary_postgres::reader::PgCursor;               // backend auxiliary
```

The two routes are interchangeable — the umbrella does `pub use eventuary_core::*;` and `pub use eventuary_postgres as postgres;` (feature-gated), so the module tree is identical, just under a different prefix.

**Layer cheatsheet:**

| Path shape | Layer | Examples |
|---|---|---|
| `<crate>::Type` | Domain value | `Event`, `Topic`, `Payload` |
| `<crate>::io::Type` | IO base abstraction | `Reader`, `Acker`, `Message` |
| `<crate>::io::<module>::Type` | IO wrapper or its aux | `io::reader::CheckpointReader`, `io::writer::FanoutWriter`, `io::handler::RetryPolicy` |
| `<crate>::<backend>::<module>::Type` | Backend implementation or auxiliary | `postgres::reader::PgReader`, `postgres::reader::PgCursor`, `memory::multiplexer::MemoryMultiplexerStore` |

No `prelude` module is provided by design — importing through these paths is the learning surface for the structure. Once the layering is understood, users may write personal preludes in their own crates.

## Decisions Log

Worth knowing when changing the codebase:

- **Dead letters have a replay protocol, not a replay runner.** `PendingDeadLetter` reads a
  dead-letter event back, handles its original event with the handler that failed, and builds
  the `dead_letter.replayed` marker (key: the dead letter's id). Finding the dead letters that
  have no marker yet is the backend's query, and excluding two concurrent replays is the
  caller's lock; a generic runner would have to invent both.
- **A panic is its own error.** `Error::HandlerPanicked` lets a retry policy tell a deterministic
  failure from a transient one. `BackgroundConsumer` still turns an unguarded panic into a plain
  `Error::Handler` nack, so existing consumers behave as before.
- **`Subscriber` is a description, not a runtime.** It bundles what a consumer needs to be
  started (group, handler, filter, start-at-latest) and knows no backend.
- **No lineage helper.** The context-propagation pattern (a task-local correlation and causation
  stamped into metadata) stays in applications: eventuary reserves no metadata keys (see Lineage
  in Metadata).
- **AFIT over `async-trait`.** Native `impl Future` return types for all
  IO traits; `async-trait` is intentionally absent. The dyn bridge
  (`DynWriter`, `DynReader`, …) provides type-erased variants that still
  implement the static trait.
- **Reader::Subscription + Reader::Cursor are associated types.** Each
  backend defines its own subscription struct and delivery cursor type;
  the dyn bridge is generic in both (`BoxReader<S, C>`).
- **Skip-ack on every filtered/poison path.** Otherwise the queue/stream
  offset never advances past unhandled records. SQL source readers
  advance their in-memory buffered-batch cursor on ack; Kafka/SQS
  skip-ack explicitly.
- **`AckBuffer + BatchFlusher`** pattern for Kafka/SQS, parameterized on a
  token type per backend. Background flusher task batches by count and
  interval, drives the protocol-specific commit.
- **FNV-1a partition hash on `EventKey`.** Deterministic and stable
  across machines and language ports; same key always routes to the
  same partition.
- **A capability is its own trait, not a method on `Reader`.** Seeding a
  checkpoint, supervising a stream or resolving a start position all need
  something the core `Reader` cannot give. Putting that on `Reader` would force a
  forwarding impl on `Arc` and `Box`, a dyn-bridge counterpart and a runtime
  "unsupported" answer for every backend that cannot do it. Capabilities follow
  the shapes in "Adding a Capability to the Reader Stack": a trait on the
  subscription for data a wrapper rewrites, a collaborator trait for I/O and
  durable state, a wrapper for behaviour. Unsupported combinations then fail to
  compile.
- **Reader composition over universal subscription.** Source readers do
  one job (deliver from the log with their native cursor). Lane fanout
  is `PartitionedReader<R>` in core; durable consumer progress is
  `CheckpointReader<R, S>` over a `CheckpointStore<C>` in core. SQL
  backends own only their `consumer_offsets` table via
  `PgCheckpointStore` / `SqliteCheckpointStore`; the checkpoint key is
  `{ scope: { group, stream_id }, cursor_id: CursorId }`.
- **`Cursor` trait with `id() -> CursorId`** is the cursor-introspection
  contract. `CursorId::Global` for readers with one progress point;
  `CursorId::Named(Arc<str>)` for readers with multiple independent
  progress points (partitions, lanes, named streams). `StartableSubscription`
  is the only seed mechanism — `CheckpointReader` and `PartitionedReader`
  both call `inner.with_start(StartFrom::After(cursor))` to resume.
  `CheckpointReader` persists the full cursor; the checkpoint key
  identifies progress points by `CursorId`.
- **Validated SQL relation names.** PostgreSQL and SQLite configs accept
  simple names (`events`) or schema-qualified names (`eventuary.events`)
  where supported. Always render through `PgRelationName` /
  `SqliteRelationName`; never interpolate unchecked relation strings.
- **`Snapshot` blanket impl** over `Serialize + DeserializeOwned +
  SnapshotEventId`. Aggregates only need to implement the marker
  `SnapshotEventId` to get JSON snapshotting for free.
- **`RetryHandler` + `DeadLetterWriter`** ship in core, not in a backend
  crate. Failed events become a new event on topic `<original>.dead_letter`,
  carrying the original payload + failure metadata. The payload is the public
  `DeadLetter` struct, serialized by the writer and deserialized by consumers,
  so reader and writer share one definition; rc.5's JSON output must keep
  deserializing (a literal fixture test guards it). `DeadLetterWriter` does not
  retry a failed write by default (the error becomes a nack);
  `with_write_retry(RetryConfig, CancellationToken)` opts in to a bounded,
  cancellable retry of the write.
- **UUID v7 everywhere** for time-ordered identifiers.
- **Core has zero backend feature flags.** `eventuary-core` deliberately
  knows nothing about backends. Feature flags live on the `eventuary`
  umbrella crate, where they map 1:1 to optional sub-crate dependencies.
  This keeps the core dep graph minimal for crates that only need the
  model (custom backends, in-process testing helpers, etc.).
- **Core root vs `io` module boundary.** Keep root/core modules for
  concepts that define durable event identity, routing, storage, wire
  format, or backend-interoperable semantics. Keep `io` modules for
  concepts that define how readers, writers, handlers, and consumers
  process events: consumption position, filters, wrappers, acks, and
  runtime flow composition. `partition` stays at the core root because
  partition ids, keys, hashes, strategies, resolver/hasher routing,
  writer-persisted partition columns, backfills, coordinated ownership,
  and Kafka-compatible routing are durable cross-backend semantics.
  `io::filter` owns `Filter`, `EventFilter`, `TopicPattern`, and
  `NamespacePattern` because those are consumption predicates over core
  values (`Topic`, `Namespace`), not standalone event identity or storage
  concepts. `io::position` owns `StartFrom`, `StopAt`, and subscription
  capability traits because they describe consumption start/stop/resume
  behavior.
- **Umbrella facade over flat single crate.** Eventuary uses the
  bevy/wgpu pattern: a thin top-level `eventuary` crate re-exports
  `eventuary-core` and feature-gated `eventuary-<backend>` crates.
  Trade-offs: more crate names visible on crates.io (one main + several
  sub-crates), but real multi-crate workspace for dev (per-crate test
  boundaries, smaller incremental builds, isolated dep graphs) plus a
  single import path for typical users.
- **Conformance scaffold is internal and not under the umbrella.**
  `eventuary-conformance` depends only on `eventuary-core`, is not
  published to crates.io, and currently carries shared capability flags
  while reusable cases are rebuilt. Keeping it out of the umbrella avoids
  dragging test-suite types into every consumer's dep graph.
- **`Payload` is backed by `bytes::Bytes` internally.** Public API is
  unchanged in shape (`from_json`, `from_string`, `data() -> &[u8]`,
  `size()`); the raw-bytes constructors accept `impl Into<Bytes>` so
  callers pass `Vec<u8>`, `Bytes`, or `&'static [u8]` without leaking
  the storage type. `Bytes::from(Vec<u8>)` is O(1) move, so existing
  call sites that build a `Vec` via `serde_json::to_vec` /
  `String::into_bytes` / `base64::decode` flow into the new
  constructors without an extra copy. Cloning a `Payload` (and so
  cloning an `Event`) is now a refcount bump.
- **`Message` stores `Event` by value, not `Arc<Event>`.** A previous
  experiment wrapping every `Message` in `Arc<Event>` penalised all 14
  reader wrappers (a hidden Arc allocation per `Message::new` plus a
  silent `try_unwrap`/clone on `into_parts`) so that only `InspectAcker`
  and `DedupeAcker` could share the `Event` with the delivered Message.
  Those two wrappers now wrap their own local `Arc<Event>` instead; the
  other wrappers pay nothing.
- **`CursorId` is a value-object newtype**, not an enum. Backed by
  `Arc<str>`; constructors validate non-empty; the global sentinel is
  `"global"`. Cursors that mark independent progress points use any
  caller-supplied name. Serialization is the bare string value.
- **Reader-wrapper API conventions:**
  - Capacity / limit configuration uses `NonZeroUsize` so zero is
    impossible at the type level (e.g., `BatchReader::new`,
    `WindowReader::new`, `ConcurrencyLimitReader::new`).
  - Configurations with floating-point invariants (e.g., `RecoverConfig`
    backoff multiplier) use a validated `Config::new(...) -> Result<Self>`
    constructor and private fields with getters.
  - Constructors that pick distinct delivery semantics use named
    functions instead of an enum field (`PartitionedReader::source` vs
    `PartitionedReader::delivery`; `MergeReader::new` vs
    `MergeReader::with_left_priority` vs `MergeReader::with_weighted`).
  - Observability hooks receive `&Event` (e.g., `InspectHooks::on_ack`)
    so consumers can tag metrics/logs without maintaining a parallel
    id→event map.
  - Stores that mediate between the reader and downstream ack (e.g.,
    `DedupeStore`, `WatermarkStore`) defer their mutating call
    (`mark_processed` / `save_watermark`) until downstream `ack` via a
    wrapper Acker. Nack leaves the store untouched so the event can be
    redelivered.
  - `DedupeStore::mark_if_new(&Event) -> Result<bool>` is the atomic
    canonical operation; the default impl is built on `exists` +
    `mark_processed` (racy across concurrent callers). Backends with
    native atomicity (Postgres `INSERT ON CONFLICT DO NOTHING`) override
    it.
- **`TimeoutReader` uses a single `tokio_util::time::DelayQueue`** owned
  by the intake task, not one `tokio::spawn` per delivered message. At
  high throughput this keeps the timer wheel cost flat. The pattern is
  the template for any future "per-message timer" wrapper.
- **One-to-many event derivation is writer-side.** `FlatMapWriter` and
  `TryFlatMapWriter` derive `Vec<Event>` from a single `&Event` and forward
  through `write_all`. Reader-side flat-map is intentionally deferred because
  source-message ack semantics become ambiguous when one inner message expands
  into many delivered messages (whose ack/nack drives the source cursor, and
  when). Keep fanout on the writer side until a clear semantic story exists.
- **`Acker::nack_with(NackContext)` is additive.** `Acker::nack()` is preserved
  and `nack_with` has a default impl that delegates to it, so existing ackers
  keep compiling. The dyn bridge exposes `DynAcker::nack_with_dyn(NackContext)`
  as a concrete method (no generic dyn methods) so `BoxAcker`, `ArcAcker`,
  `BoxReader`, and `ArcReader` stay object-safe.
- **Handler-level multiplexing, not reader-level fanout.** `Multiplexer`
  is a `Handler` that routes one delivered event to multiple filtered
  subscribers. The original backend message keeps one ack/nack
  lifecycle. `SubscriberId` is the durable storage identity (distinct
  from `Handler::id`), and `MultiplexerStore` skips subscribers that
  already completed on redelivery. The store follows the
  `CheckpointStore` shape: a single AFIT trait, `Clone + Send + Sync +
  'static`, no Dyn bridge or `*Ext` helper, no `Box<T>`/`Arc<T>`
  blanket impls. `Multiplexer<S>` is generic over the store; the
  zero-sized `NoMultiplexerStore` is the default so callers can opt
  into completion tracking explicitly via `.store(...)`. There is no
  multiplexer-id scope in the store key: subscriber ids are globally
  unique within the store's namespace, and callers prefix them when
  they need isolation between multiplexers sharing a store. For fully
  independent progress, use backend-native isolation
  (`CheckpointScope`, Kafka consumer group, SQS queue).
- **Distributed consumption is core-generic, backend-storage-only.**
  `CoordinatedReader<R, Coord>` and `CoordinatedAcker<A, C, Coord>` live
  in `eventuary-core`; backend crates ship only `pub type` aliases plus a
  `PartitionCoordinator<C>` implementation. The trait surface is
  intentionally small: `heartbeat`, `live_consumers`, `claim`, `renew`,
  `release`, `checkpoint`. The reader owns the rebalance loop, jittered
  renewal, lease handoff to per-partition workers, and graceful release
  on shutdown. `event_stream_consumers` (ephemeral membership) and
  `event_stream_partitions` (durable ownership + checkpoint, fenced by
  `generation`) are separate tables because they have different
  lifecycles. `CoordinatedReader` is not stacked with `CheckpointReader`:
  it owns its own fenced, owner-aware checkpoint path; `CheckpointStore`
  remains for single-active-reader flows.
- **Coordinator trait is per-partition `claim`, not bulk
  `claim_assignments`.** The reader loops over partition ids and calls
  `claim(partition) -> Option<PartitionLease<C>>`. This keeps the trait
  small, lets the reader decide rebalance policy (target count, slack,
  release ordering), and makes `MemoryPartitionCoordinator` trivial to
  implement for tests.
- **`CoordinatedReader` runs a single shared inner reader scoped to its
  owned set.** It calls `inner_subscription.with_partitions(owned)` to
  set `PartitionSelection::Many(owned)`, opens one stream, and routes
  events onto per-partition lanes via
  `PartitionedReader::source_from_cursor` — the cursor's `HasPartition`
  bound guarantees lane index equals the persisted `partition_id`. One
  SQL query per poll regardless of owned-partition count; one in-flight
  per lane. Fencing stays per-partition because the per-lane acker
  resolves the matching `PartitionLease<C>` from the cursor's `Partition`
  before calling `coordinator.checkpoint(&lease, cursor)`. The shared-fetch
  shape replaces the earlier one-worker-per-lease design.
- **`PartitionSelection::Many(PartitionGroup)` is both the
  subscription-layer capability and the SQL filter used by
  `CoordinatedReader`.** `PartitionGroup::new_from_iter` validates that
  the set is non-empty and uniform-count; `PartitionGroup::singleton`
  builds the trivial one-partition case. SQL emits a single
  `partition_count = $ AND partition_id = ANY(...)` predicate. The
  `PartitionableSubscription` trait exposes both
  `with_partition(p)` (singleton) and `with_partitions(group)`; the
  default impl of one composes the other so backends ship one method.
- **`PartitionCoordinator` lives with `CoordinatedReader`, not in its own
  module.** Same pattern as `CheckpointStore` in `io/reader/checkpoint.rs`,
  `BufferStore` in `io/reader/buffer.rs`, `DedupeStore` in
  `io/reader/dedupe.rs`, and `WatermarkStore` in `io/reader/watermark.rs`:
  the persistence/protocol trait a wrapper consumes ships in the same file as
  the wrapper. `Generation`, `PartitionLease<C>`, and `PartitionCoordinator<C>`
  therefore live in `io/reader/coordinated.rs` and are imported by backends
  via the canonical `io::reader::*` path (`use eventuary_core::io::reader::
  {Generation, PartitionLease, PartitionCoordinator}`), matching how
  backends import every other wrapper-companion trait. Coordinator
  companions (`PartitionCoordinator`, `PartitionLease`, `Generation`,
  and coordinated aliases) live under `eventuary_core::io::reader::*` and
  are not re-exported from `eventuary_core::io::*`. Existing
  compatibility re-exports for common handler, writer, and typed bridge
  wrappers remain available at `io::*`.
- **`PartitionableSubscription` lives with `StartableSubscription` in
  `io/position.rs`.** Sibling subscription-capability traits: both have the
  same `Self -> Self` builder shape and exist so wrappers can compose
  subscriptions generically (`CheckpointReader` calls `with_start`;
  `CoordinatedReader` calls `with_partitions`). Colocating them keeps the
  capability surface in one file and lets readers learn the available
  contracts at a glance.
- **`CoordinatedReader` aliases live in the `reader` role module by design.**
  `CoordinatedReader<R, Coord>` carries zero backend-specific code, so
  each backend ships type aliases with `pub type PgCoordinatedReader =
  CoordinatedReader<PgReader, PgPartitionCoordinator>` (and siblings)
  in its `reader` module. This gives shorter call-site names than the full
  generic and keeps all reader-facing types under
  `eventuary::postgres::reader::*`, matching every other role-named module
  (`writer`, `checkpoint`, `coordinator`, …). Future generic-only types
  will follow the same shape so the per-backend layout stays predictable.
- **Checkpoint flush is configurable via `CheckpointFlushPolicy`.**
  `max_pending_acks: NonZeroUsize` and `max_pending_interval: Duration`
  bound the per-partition pending-ack buffer; the flush fires when either
  threshold is reached. The default
  (`max_pending_acks = 1`, `max_pending_interval = ZERO`) preserves the
  earlier commit-on-ack semantics. Raising either threshold reduces write
  amplification but widens the redelivery window on owner crash; handlers
  must already be idempotent for redelivery.
- **Typed payloads are core-generic, durable boundary stays `Payload`.**
  `Event<P = Payload>`, `Reader<P = Payload>`, `Writer<P = Payload>`,
  `Handler<P = Payload>`, `Filter<P = Payload>`, and `Message<A, C, P =
  Payload>` all default to `Payload` so existing call sites compile
  unchanged. Every cross-cutting reader/writer/handler wrapper
  (`MapReader`, `BatchWriter`, `FanoutWriter`, `OutcomeRouterReader`,
  `PartitionedReader`, `CoordinatedReader` via composition, `Multiplexer`,
  `FilteredHandler`, …) is generic over `P`. Filter combinators
  (`AllFilter`, `AndFilter`, `OrFilter`, `NotFilter`, `EventFilter`,
  `TopicPattern`, `NamespacePattern`) impl `Filter<P>` for any `P`. The
  in-memory backend (`MemoryReader<P>`, `MemoryWriter<P>`) carries `P`
  end-to-end without serialization. Durable surfaces — `SerializedEvent`,
  `PgWriter`, `SqliteWriter`, `SqsWriter`, `KafkaWriter`, SQL buffer /
  dedupe / multiplexer stores, `SubscriberWorkRouter` — stay bound to
  `Payload` because they own the wire boundary.
- **Codec bridge sits at the boundary, not inside wrappers.**
  `DecodeReader<R, C, P>` and `EncodeWriter<W, C, P>` adapt
  `Reader<Payload>` ↔ `Reader<P>` and `Writer<P>` → `Writer<Payload>` at
  durable boundaries. Use `ReaderTypedExt::decode` and
  `WriterTypedExt::encode` with `PayloadCodec<P>` implementations when only
  the payload is transformed. Use `ReaderTypedExt::decode_event` and
  `WriterTypedExt::encode_event` with `EventCodec<P>` implementations when
  the codec needs full event-envelope context. Built-in codecs:
  `JsonPayloadCodec` (serde-based), `PayloadPassthroughCodec` (identity),
  and `PayloadEventCodec<C>` (lifts a payload codec to a full event
  codec). `DecodeErrorDisposition::{AckInner, NackInner, Surface}`
  governs poison-event behaviour; the default is `AckInner` so a single
  bad row does not stall the source cursor.
- **`PartitionKeyResolver<P = Payload>` is generic.** Built-in resolvers
  (`EventKeyPartitionKeyResolver`, `OrganizationPartitionKeyResolver`,
  `TopicPartitionKeyResolver`, `NamespacePartitionKeyResolver`,
  `MetadataPartitionKeyResolver`, `CompositePartitionKeyResolver<P>`) work
  for any `P` because they only read identity / topic / namespace /
  metadata, never the payload. `PartitionedReaderConfig<P>` carries the
  resolver/hasher pipeline directly:
  `key_resolver: Arc<dyn PartitionKeyResolver<P>>` and
  `hasher: Arc<dyn PartitionHasher>`. Defaults are
  `EventKeyPartitionKeyResolver` and `Fnv1a64PartitionHasher`, which route
  by `event.key()`. Use `PartitionedReaderConfig::with_router(resolver, hasher)`
  for custom routing. The legacy inherent partitioning helpers on `Event`
  and `EventKey` were intentionally removed during the typed-payload
  follow-ups; callers go through the resolver/hasher pipeline.
- **`MultiplexerStore` is intentionally NOT generic over `P`.** The
  store keys on `(event_id, subscriber_id)` only — the value stored is
  completion state, never the payload. Keeping the trait monomorphic
  lets a single store back multiplexers over multiple payload types
  with isolated subscriber-id namespaces.
- **`PartitionedReader` + `CheckpointReader` + `BackgroundConsumer` is the
  single-instance parallelism stack.** 1 SQL query per poll, N in-memory
  lanes, per-lane checkpointing, concurrent handler execution. One in-flight
  per lane — ack releases the lane slot; nack requeues at lane head.
  `PartitionedReader::source` (key-hash routing) or
  `PartitionedReader::source_from_cursor` (cursor-partition routing —
  preferred when the inner source already carries a `Partition`) acks the
  inner source's cursor acker on lane accept so the source cursor advances
  immediately and the lane scheduler controls delivery.
- **`CoordinatedReader` + `BackgroundConsumer` is the multi-instance
  equivalent.** Replaces `CheckpointReader` for the distributed case.
  Internally composes `PartitionedReader::source_from_cursor` over a
  single shared inner reader with `PartitionSelection::Many(owned)` —
  one SQL query per poll regardless of owned-partition count, one
  in-memory lane per owned partition, one in-flight per lane. Owns lease
  coordination, ownership-driven SQL filtering, and fenced durable
  checkpointing via the `PartitionCoordinator` trait under the configured
  `CheckpointFlushPolicy`. Requires partition columns in the DB.
- **Both stacks share the same concurrency model and the same scheduler
  implementation:** per-partition ordering, cross-partition parallelism,
  one in-flight per lane. The differences are the data source (a
  non-partition-aware reader routed by `event.key()` hash vs a
  partition-aware reader routed by the persisted `partition_id`) and
  where durable progress is persisted (`consumer_offsets` vs
  `event_stream_partitions`). `CoordinatedReader` is not a complement to
  `PartitionedReader` — it is the multi-instance replacement at the
  application level. Internally `CoordinatedReader` **uses**
  `PartitionedReader::source_from_cursor` as its data plane, so the two
  readers are composed inside the library, not by the application.
  Applications pick one or the other at the top level.
- **`PartitionSelection::Many` is the SQL-level filter that
  `CoordinatedReader` uses to fetch only its owned partitions in one
  query (`partition_id = ANY($1::int[])`).** Paired with
  `PartitionedReader::source_from_cursor`, it turns the resulting
  global-sequence stream into concurrent per-partition lanes — the lane
  scheduler converts the bare reader's blocking-per-event delivery into
  true per-partition concurrency. Applications composing partition-aware
  readers outside the coordinator path can use the same pairing
  directly; the type system enforces this via the `HasPartition` bound
  on the cursor.
- **`HasPartition` is the capability trait that lets a lane scheduler
  trust the persisted partition** instead of re-deriving it from
  `event.key()`. Implemented on `PgCursor`, `SqliteCursor`, and
  `PartitionedCursor<C>` (blanket); bounds the
  `PartitionedReader::source_from_cursor` constructor. Use it whenever
  you compose a lane scheduler over a partition-aware source — the
  writer's `PartitionKeyResolver` + `PartitionHasher` is honored by
  construction with zero reader-side configuration.

- **AWS backends live in one vendor crate, nested by service.**
  `eventuary-aws` (formerly `eventuary-sqs`) hosts SQS and SNS. It is the one
  exception to "backend crate roots expose role modules only": because a single
  vendor crate covers several services that each have their own reader/writer
  roles, the path gains one segment —
  `<crate>::<service>::<role>::Type` (`eventuary_aws::sqs::reader::SqsReader`,
  `eventuary_aws::sns::writer::SnsWriter`). Flat role modules were rejected
  because `writer::{SqsWriter, SnsWriter}` conflates two unrelated services and
  degrades further as AWS services are added. Single-service backend crates
  (`eventuary-postgres`, `eventuary-sqlite`, …) keep role modules at their root
  unchanged.
- **SNS ships a writer and no reader.** This is a protocol fact, not an
  omission: SNS is push-based with no receive API. Nothing in the trait model
  requires a backend to implement both roles. The consumption story is SNS →
  SQS fanout, which is also why both services belong in the same crate.
- **`CheckpointAcker` settles once by itself, rather than relying on
  `OnceAcker`.** Most ackers tolerate a repeat settle: `PartitionAcker` checks
  the in-flight id before releasing a lane, `CoordinatedAcker` only inflates a
  flush counter over monotonic fenced cursors, and `BatchedAcker`'s delete or
  commit is idempotent at the broker. `CheckpointAcker` cannot, because it
  identifies a message by its position in a per-cursor queue and that queue is
  dropped once it drains, so positions are reused. A stale ack would have
  completed whichever message inherited its slot and moved the durable
  checkpoint past an unhandled event, which is why the guard belongs in the type
  and not in a wrapper a caller has to remember. See **Misuse-Resistant
  Contracts**.
- **A core config that bounds something owns that bound.** Where a field feeds
  something that cannot take every value — a `tokio::time::interval` period, a
  `Semaphore` permit count, an exponent in a `Duration::from_secs_f64` — the
  field is private behind a constructor and counts are `NonZeroUsize`, as
  `BatchWriterConfig`, `RetryWriterConfig` and `RecoverConfig` already were and
  `AckBufferConfig`, `BufferedReaderConfig` and `RetryConfig` now are. A zero
  that has a meaning keeps it and is documented: `AckBufferConfig::flush_interval`
  and `CheckpointFlushPolicy::max_pending_interval` both read zero as "run no
  timer". The configs left with public numeric fields are the ones where every
  value is legal or fails loudly: `CoordinatedReaderConfig`'s durations spin
  visibly, and `CheckpointReaderConfig::max_pending_per_key` errors on the first
  ack. See **Misuse-Resistant Contracts**.
- **Batch assembly is a sealing batcher, not a check-then-push helper.**
  `push` is the only mutator on `Batcher<T>`: it seals and returns the full batch
  when the incoming item does not fit, so there is no check a caller can skip and
  no over-limit batch to assemble. `Batch<T>` is `#[must_use]` with private
  fields, so it can only come from a batcher and cannot be dropped unnoticed;
  `finish` consumes the batcher so a tail cannot be sent twice. Entry ids stay
  request-scoped because `push` hands the builder the index inside the batch the
  item actually lands in. See **Misuse-Resistant Contracts**.
- **`eventuary-aws::batch` knows nothing about events or AWS.** It is
  `BatchLimits` plus `Batch<T>` and `Batcher<T>` over a weighted `T`, so it fits
  any API that caps a request by count and size. Everything vendor-specific
  lives in `eventuary-aws::request`: the 10-entry / 256 KB ceiling,
  `serialize_body`, the `Entry<R>` that keeps a request beside the `EventId` it
  came from so a failed entry cannot resolve to the wrong event, and the failed
  entry report. Promote `batch` to `eventuary-core` only when a second backend
  needs it; until then it stays private rather than committing the umbrella to a
  public API with one consumer.
- **Lineage is metadata, not envelope fields.** `parent_id`,
  `correlation_id` and `causation_id` were removed from `Event`,
  `SerializedEvent`, and both SQL event-log schemas. Nothing in the library
  read `causation_id`; only `DeadLetterWriter` read the other two. They were
  unqueryable — `EventFilter` has no lineage field, so neither SQL reader could
  filter on them and neither schema indexed them — while `metadata` is both
  persisted by every backend and already matched by `EventFilter`. Typing
  `correlation_id` and `causation_id` as `EventKey` also made them
  indistinguishable from `Event::key`, so nothing separated "the entity this
  event is about" from "the message that caused it". A fixed trio cannot hold
  what applications actually carry (a W3C `traceparent`, a request id, a saga
  id, often several at once); an open map can. The counter-case — a typed field
  is a firmer cross-language contract than a reserved map key — was weighed and
  deferred: there is no port and no envelope spec yet, and promoting a proven
  metadata key to a typed field later is a cheaper migration than deprecating a
  field nobody populated consistently. CloudEvents keeps correlation and
  causation out of its core attributes for the same reason.
- **An fs partition's lock belongs to the write, not the writer.** `WriterAccess`
  picks which: `Shared`, the default, takes a partition's `flock` around each write
  and releases it, so any number of processes append to one partition; `Exclusive`
  holds it until the writer drops, which is faster for a single long-lived writer.
  Holding for the writer's lifetime cannot support an unknown number of short-lived
  producers — the case eventuary-fs is most often reached for — and only moves the
  failure later: a writer that claims partitions as its data happens to need them
  fails midway through a run rather than at startup. `Shared` re-reads the tail on
  every acquisition, which `Segment::open` already did via the offset index, so the
  revalidation costs one index read and a scan bounded by `index_interval_bytes`
  rather than a full segment.
- **A high-water mark is raised in one place, not stored in three.** `WatermarkAcker`
  already had to know whether an ack advanced the mark, to update its cache; it now skips
  the store write when it does not. Pushing the comparison into each `WatermarkStore`
  would have been the same rule written three times, each paying a read and a lock for
  something the caller already knew. The cache is raised only after the store accepts the
  write, so a failed save cannot leave the reader dropping the redelivery of an event it
  never recorded.
- **A stall is detected beside the reader, not inside it.** `PgReader` cannot tell
  an empty log from one whose rows are held behind an open transaction: both are
  an empty poll. Counting empty polls in the reader would warn on every idle log,
  and a count of held rows alone would warn on every busy one, where some row is
  always above the horizon for an instant. `StallDetectorReader` keeps the reader
  unchanged and asks a `StallProbe` collaborator, which reports what holds events
  back as well as how many. Only the same cause, seen for the whole threshold with
  nothing delivered, is a stall. The detector observes and reports; ending or
  reopening a stream stays with `SupervisedReader`, and what to do with the
  report stays with `StallHooks`.
- **A Postgres reader's cursor is `(tx_id, sequence)`, not `sequence`.** A sequence
  value is taken when a row is inserted but the row is visible only when its
  transaction commits, so a reader that trusts `sequence > cursor` steps over a
  row that commits late, and a checkpoint stores the position past it. Rolled
  back transactions leave permanent holes, so waiting for a missing number cannot
  decide; an advisory lock around each write serializes every writer and does
  not cover an `INSERT` made outside the writer. A row whose `tx_id` is below the
  oldest running transaction can no longer change visibility, and any row that
  appears later has a higher id, so ordering by `(tx_id, sequence)` and reading
  only below that horizon leaves no unseen row behind the cursor. Rows written
  before the migration have `tx_id = 0` and keep their sequence order, which is
  also why a cursor without `tx_id` can be read as transaction `0`. The partition
  coordinator stores `checkpoint_tx_id` beside `checkpoint_sequence` for the same
  reason. SQLite is unaffected: it has one writer, so rowid order is commit order.
- **A checkpoint only moves forward, in every backend.** Postgres and SQLite enforce it
  in the upsert (`WHERE cursor_order < EXCLUDED.cursor_order`); `FsCheckpointStore`
  compares `Cursor::order_key` under the key's `FileLock` before writing. A store that
  accepts a lower cursor rewinds durable progress on a late commit, which replays events
  the consumer already handled — the same invariant needs the same answer whichever
  backend holds it.
- **A sealed segment is not a finished segment.** `PartitionLog::refresh` re-reads any
  segment whose file has changed, including ones that are no longer active. Skipping
  non-active segments looks safe — a rolled segment never grows again — but the reader
  may have cached one *while* it was growing, and its stale length then hid every event
  appended between the last refresh and the roll. The reader also checks that a batch
  runs contiguously from its cursor: offsets are dense per partition, so a gap is either
  a stale view (refresh) or a lost event (an error). A log that silently skips an offset
  is worse than one that stops, which is the same reason a poison record ends a
  partition's stream rather than being passed over.
- **File locking is `std::fs`, not a crate.** `File::lock`, `try_lock` and `unlock`
  have been stable since Rust 1.89 and are `flock(2)` on Unix and `LockFileEx` on
  Windows — the same syscalls `fs4` wrapped, and `std::fs::TryLockError`'s
  `WouldBlock`/`Error` split is the contention/failure distinction we need. That
  left `eventuary-fs` with a dependency it used for nothing else, so the crate now
  has no dependency beyond `eventuary-core`. The workspace's `rust-version` has since
  risen to 1.101 for the AWS SDK; fs alone would still build on 1.89.
- **Every lock acquisition has a deadline, which is what rules out deadlock.**
  `FileLock::acquire` polls `try_lock` until its deadline and then reports
  `Error::Contended`; nothing ever blocks on a lock indefinitely. One type serves
  both places the crate locks — the writer's partition and the coordinator's
  partition record — so neither can grow an unbounded wait on its own.
  Two further rules keep it that way: a `Shared` writer holds one partition at a
  time, and `FsWriter::group` orders a batch by partition id so writers that do
  accumulate locks take them in the same order. The wait's default follows the mode
  (`WriterAccess::default_lock_wait`) because waiting out a `Shared` holder succeeds
  in microseconds while waiting out an `Exclusive` one is futile.
- **Contention is `Error::Contended` in every backend, not `Error::Store`.** A
  caller needs to tell "busy, retry" from "the disk failed", and matching on a
  message string is not an API. The variant is core, and the classification is the
  one thing each backend must do for itself because only it knows its driver's
  vocabulary: `eventuary-fs` reports it when `lock_wait` expires on a partition
  `flock`, `eventuary-sqlite` when rusqlite returns `DatabaseBusy` or
  `DatabaseLocked`, `eventuary-postgres` on SQLSTATE `40001`, `40P01` or `55P03`.
  The shape is the same across all three — a bounded wait (`lock_wait`, SQLite's
  `busy_timeout`, Postgres' `lock_timeout`) and then `Error::Contended` — so retry
  logic written against it is backend-independent.
- **Each backend owns one error module, and every driver error goes through it.**
  `eventuary-fs` had `error.rs` from the start; `eventuary-sqlite` and
  `eventuary-postgres` repeated `Error::Store(e.to_string())` inline 121 and 51
  times, which is why a busy database looked exactly like a failed one and why
  fs's `join` helper existed 27 more times in sqlite under another name. A driver
  error now converts in exactly one place per backend, which is what makes adding
  a classification like `Contended` a one-function change rather than a sweep.
  `kafka`, `aws` and `memory` still map inline; they have 12, 3 and 2 sites and no
  contention condition worth classifying yet, so they get a module when they do.
- **`atomic::write` names its temporary uniquely.** Deriving the name from the
  target alone gave two processes writing one file the same temporary path, where
  `File::create` truncates what the other is still writing and the rename then
  publishes a torn file. This is reachable for every fs store the moment more than
  one process shares a log, which `WriterAccess::Shared` makes the normal case.
- **`eventuary-sqs` is retired, not yanked.** Published versions keep resolving
  for existing dependents; the crate simply stops receiving new versions.
  Yanking is reserved for broken or insecure releases, not renames.

## Releasing

Publishing is gated on a published GitHub Release. The
`.github/workflows/publish.yml` workflow runs only when:

1. A GitHub Release is published, or
2. A maintainer triggers `workflow_dispatch`.

Tag pushes do not publish; this avoids duplicate publish runs when GitHub
creates a tag as part of publishing a release.

The workflow verifies the tag matches `workspace.package.version`, runs
fmt + clippy + unit tests, then publishes in three tiers:

1. `eventuary-core` (waits 60s for crates.io index to settle).
2. `eventuary-memory`, `eventuary-fs`, `eventuary-sqlite`, `eventuary-postgres`,
   `eventuary-aws`, `eventuary-kafka` — all depend on `eventuary-core` only.
3. `eventuary` umbrella — depends on `eventuary-core` plus every backend
   crate via optional features.

Only the `eventuary-core` step gets a `cargo publish --dry-run` check;
the downstream crates can't dry-run from a clean machine because their
`eventuary-core = "..."` dep doesn't exist on crates.io yet. The real
publish steps run `cargo publish` which verifies the package each time.

A `CARGO_REGISTRY_TOKEN` repository secret must be configured. Migration
to [trusted publishing] is a future improvement.

### Release procedure

```bash
# 1. Bump the version in the root Cargo.toml. Both places must match:
#    - workspace.package.version
#    - every workspace.dependencies pin for an eventuary crate
#    A pin left behind fails the publish partway through, after the earlier
#    crates are already on crates.io and immutable.
# 2. Run `cargo check` so Cargo.lock records the new version.
# 3. Commit + push (maintainer)
# 4. Create and publish a GitHub Release targeting main.
#    Use tag v0.4.0 and title v0.4.0.
#    For a pre-release, tick "Set as a pre-release"; the workflow listens on
#    `published`, which fires for pre-releases too.
# 5. Publish workflow runs automatically from the release event.
```

Pre-release versions (`-alpha.N`, `-beta.N`, `-rc.N`) follow SemVer: dot-separated
identifiers of `[0-9A-Za-z-]`, no leading zeros on numeric parts. Cargo will not
resolve a pre-release from a plain requirement, so `eventuary = "0.3.0"` never
selects `0.3.0-rc.7` — testers must ask for the exact version, and the
workspace pins above must carry the same suffix.

[trusted publishing]: https://crates.io/docs/trusted-publishing

## License

MIT.
