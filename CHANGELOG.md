# Changelog

All notable changes to this project are documented in this file. The format is
loosely based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/) and
this project follows [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [0.4.0] - 2026-12-29

**PostgreSQL 13 or newer is required.** The reader and the migration
`0002_transaction_order` use `pg_current_xact_id` and `pg_snapshot_xmin`, which
PostgreSQL 12 does not have: there, the first `connect` fails at that migration.

**Upgrading a PostgreSQL event log from 0.3.0:** stop every reader of the earlier
release first. It stores cursors without `tx_id`, and a new reader that resumes
from one replays everything written since the upgrade.

**Rolling deploys, from this release on:** an instance fails in `connect` with
`Error::Config` when a later release has already migrated the database, because
the ledger lists a migration it does not know. Once a rollout has started, an
instance of the previous release cannot restart, and there are no down
migrations, so the rollout has to finish. 0.3.0 has no ledger and does not make
this check.

### Added

- `PgMigrator` and `SqliteMigrator` (`eventuary::postgres::migration`,
  `eventuary::sqlite::migration`) report which migrations are pending for the
  components you list, print them as a script together with their ledger rows,
  or apply them. Every SQL component has a `schema(config)` function that
  returns its migrations for the configured relation names.
- `StallDetectorReader` (`eventuary::io::reader`) reports a reader that cannot
  deliver events its source already stores. It asks a `StallProbe` at an interval
  and calls `StallHooks` when the same cause holds events back for longer than a
  threshold while the stream delivers nothing. `PgStallProbe` reports the
  transaction that holds a `PgReader` back and how many events wait behind it;
  `LogStallHooks` logs the stall through `tracing`. The interval and threshold
  are set with `StallDetectorConfig`. `CachedStallProbe` shares one probe
  between the streams that watch the same source, so they cost one query per
  interval instead of one each.
- `PgMigrator::verify` and `SqliteMigrator::verify` (and `verify` on a single
  component's schema) check that the database is at the schema version the
  release works with and change nothing. They return `Error::Config` when a
  migration is pending. `SchemaStatus::version` and `target_version` report the
  two versions, and `MigrationStatus::applied_at` reports when a migration was
  applied.
- The ledger keeps a checksum of each applied migration. `connect` returns
  `Error::Config` when an applied migration's file has changed, when the ledger
  skips a migration, or when it lists one the running release does not know.
- PostgreSQL and SQLite record applied migrations in a table named
  `eventuary_migrations`, in the schema of the component's tables. Each migration
  runs once, in a transaction with its ledger row, and concurrent `connect` calls
  wait for each other. A `connect` with nothing to apply only reads. A database
  created by an earlier release is adopted, and a component whose table was
  dropped is created again.

### Fixed

- A second event log, buffer, claim buffer or partition coordinator in the same
  PostgreSQL schema or SQLite file now gets its indexes. Index names were fixed
  (`idx_events_...`), so `CREATE INDEX IF NOT EXISTS` skipped them for every
  table after the first. They now start with the table's name
  (`events_tx_sequence_idx`). On the first `connect`, PostgreSQL renames the
  existing indexes without rebuilding them; SQLite drops the old names and
  builds the indexes again, which takes time on a large file. A PostgreSQL index
  name over 63 bytes is rejected with `Error::Config`.

- `limit` on a `PgSubscription`, `SqliteSubscription` or `FsSubscription` counts
  each event once. A nacked event used up one more of the limit every time it
  was delivered again, so the stream delivered fewer events than asked for, and
  it ended without redelivering an event that was nacked when the limit was
  already used up. The stream now also ends when the last event is acked; it used
  to end only when one more event arrived. The rule lives in
  `eventuary::io::DeliveryLimit`.

- The script `pending_sql` returns now runs in transactions, like `run` does: one
  per migration on PostgreSQL, one for the whole script on SQLite. Applied by
  hand, a script that failed part of the way could leave half a migration behind
  with no ledger row.

- `PgReader` returns `Error::Config` when the event log holds transaction ids the
  cluster has not reached, which happens after a dump is restored into another
  cluster. Those rows would otherwise stay undelivered without an error. The
  README describes how to move the cluster's counter past them, with
  `pg_resetwal` or with plain SQL on a managed service.

- `PgReader` and `SqliteReader` redeliver a nacked event once and then wait for
  it to be settled. They used to send it again without waiting, until one of the
  copies was acked. They also no longer miss an ack or nack that arrives between
  two checks of the cursor state, which left the stream waiting forever.
  `PgReader`, `SqliteReader` and `FsReader` ignore an ack or nack for an event
  that is already acked, which used to resend the next event while it was still
  being handled.

- `PgReader` no longer skips an event whose transaction commits after a
  transaction with a higher `sequence`. Rows record the id of the transaction
  that wrote them (`tx_id`, migration `0002_transaction_order`); the reader
  orders by `(tx_id, sequence)` and only returns rows whose transaction has
  finished. A long-running transaction in the cluster delays delivery until it
  ends. A `StartFrom::Timestamp` start, and the first checkpoint
  `PgStartResolver` seeds from it, stays below the transactions still running.

### Changed

- **Breaking:** `PgCursor` has a `tx_id` field and `PgCursor::new` takes it as
  its first argument; `PgCursorAcker::dummy` takes it too. A cursor stored
  without `tx_id` reads back as transaction `0`.
- The sequence-only event log indexes are replaced by `(tx_id, sequence)`
  indexes, and the partition coordinator gains `checkpoint_tx_id`
  (`0002_checkpoint_tx_id`). The first `connect` after the upgrade adds the
  columns under a brief exclusive lock, then builds the indexes, which blocks
  writes but not reads while it runs on a large existing table.
- **Breaking:** the minimum Rust version is 1.101 (`rust-version`), up from
  1.89. The AWS SDK releases this one depends on need 1.94.1.
- Dependencies are upgraded: `rusqlite` 0.43, `rdkafka` 0.40, `sqlx` 0.9.1,
  `aws-sdk-sqs` 1.127, `aws-sdk-sns` 1.129 and `aws-config` 1.15.
  `rusqlite` 0.44 is not used yet because `sqlx` 0.9.1 cannot share its
  `libsqlite3-sys`.
- **Breaking:** the `integration-tests` feature of `eventuary-postgres`,
  `eventuary-aws` and `eventuary-kafka` is removed. It enabled `testcontainers`
  and nothing used it. `eventuary-aws` no longer depends on `aws-config`; build
  the SDK clients with your own copy.
- `PgWriter::write_all_with` sends one `INSERT ... SELECT FROM unnest(...)` per
  chunk of up to 1,000 events instead of one statement per event, so a batch
  costs a round trip per chunk. Sequences are assigned in slice order, and the
  batch is still all or nothing. Writing 200 events per transaction from 16
  concurrent tasks went from about 15,400 to about 47,600 events per second.

## [0.3.0] - 2026-12-02

First stable release of the 0.3 line. It is `0.3.0-rc.7` promoted without code
changes; the entries of the release candidates below describe what 0.3.0 adds
over 0.2.0.

## [0.3.0-rc.7] - 2026-11-17

### Added

- `domain_event!` implements `DomainEvent` for a payload struct from its
  namespace, topic and key field (`key = order_id` or `key = header.order_id`),
  with an optional `schema = N` for a `SCHEMA_VERSION` other than 1.
- `Subscriber` (`eventuary::io::Subscriber`) binds a handler to its consumer
  group, the filter of one organization and a set of topics, and whether a new
  group starts at the latest event. `Subscriber::platform` is the
  `_platform` organization.
- `CatchPanicHandler` turns a panic in the inner handler into the new
  `Error::HandlerPanicked`. `DefaultRetryPolicy` dead-letters that error on the
  first attempt instead of spending the retry budget on a deterministic failure.
- `PendingDeadLetter`, `DeadLetterReplayed`, `REPLAYED_TOPIC` and
  `DEAD_LETTER_TOPIC_SUFFIX`: read a dead-letter event back, handle its original
  event with the handler that failed (`replay`) and build the
  `dead_letter.replayed` marker. Finding the pending dead letters stays with the
  backend.

### Changed

- `Error` has a new variant, `HandlerPanicked`, and `ContextError` maps it to
  the kind `handler_panicked`. Code that matches `Error` exhaustively adds an
  arm.

## [0.3.0-rc.6] - 2026-11-13

Documentation for the features below is in `README.md` and `AGENTS.md`,
including the filter semantics of `EventFilter::keys` and
`EventFilter::metadata`.

### Added

- `DeadLetter`, the typed payload of a dead-letter event, serialized by
  `DeadLetterWriter` and readable by consumers; the JSON shape is unchanged.
- `DeadLetterWriter::with_write_retry` opts in to a bounded, cancellable retry
  of a failed dead-letter write instead of nacking at once. The default is
  unchanged.
- `ConsumerHandle::is_finished` and `ConsumerHandle::wait(&mut self)` let a
  supervisor observe a consumer ending, by reader failure or by `stop`,
  without consuming the handle. `shutdown` is built on `wait`; a second
  `wait` or `shutdown` returns `Error::Store`.
- `SupervisedReader` with `SupervisedConfig`: reopens a failed or refused
  stream with capped exponential backoff, resets the failure count after a
  stream stayed healthy for `healthy_after`, resumes from the cursor of the
  last acknowledged message through `StartableSubscription`, optionally
  gives up after `max_consecutive_failures`, optionally reopens a stream
  that ended (`with_restart_on_end`), and stops on a `CancellationToken`.
- `SeedingCheckpointReader` wraps a reader with a `StartResolver` (`PgStartResolver`
  for Postgres) and a checkpoint store. On the first read of a group with no
  checkpoint it resolves the subscription's initial position and persists it
  before reading, so a group started with `StartFrom::Latest` that is stopped
  before its first ack no longer skips the events appended while it was down.
  `Reader` and `CheckpointReader` are unchanged.

### Fixed

- `BackgroundConsumer` no longer leaves a message unacknowledged when its
  handler panics: the panic is reported as a handler error and the message is
  nacked, so readers that wait for the acknowledgement keep delivering.

### Changed

- `PgReader` pushes `EventFilter::keys` and `EventFilter::metadata` into the
  SQL `WHERE` clause, so a keyed read no longer transfers and decodes every
  row of the namespace above the position. The event log schema gains the
  `idx_events_org_namespace_key_sequence` index, created idempotently by
  `prepare_schema` on existing databases.

## [0.3.0-rc.5] - 2026-10-26

### Added

- Every event carries two versions instead of one: `schema_version`, the
  version of its payload's schema, which the application sets with
  `EventBuilder::schema_version` and bumps when a payload changes shape; and
  `spec_version`, the version of eventuary's envelope format, which eventuary
  stamps. Both are validated value objects (`SchemaVersion`, `SpecVersion`)
  starting at 1, and an event whose `spec_version` is newer than this build
  understands is rejected with `Error::InvalidVersion`.
- `EventBuilder::id` and `EventBuilder::timestamp` let the caller choose an
  event's id and timestamp, so an application with its own clock and id
  generator creates events deterministically. Both default to a fresh UUID v7
  and the current time.
- `DomainEvent` describes a typed fact (`NAMESPACE`, `TOPIC`, `SCHEMA_VERSION`,
  `key()`), and `EventCollector::record` turns one into an `Event` with a JSON
  payload, so an aggregate records `OrderPlaced { .. }` instead of assembling an
  envelope by hand.
- `AggregateVersion` and `Changes`: `EventCollector::take_changes` hands a
  repository the pending events together with the version it loaded and the
  version to store, for optimistic concurrency. A load advances the version
  once, however many times it is mutated or saved, and every event it records
  carries that version in its `aggregate_version` metadata
  (`AggregateVersion::of`).
- `TopicPattern::any_of` matches any topic in a non-empty `TopicSet`. The
  PostgreSQL and SQLite readers filter it in SQL, so a consumer of several topics
  no longer reads every event and filters them in memory.
- `ConsumerGroupId` accepts `.`, so a group can be named after what it handles
  (`identity.send_email_verification`).

- `PgWriter::write_with` and `PgWriter::write_all_with` write events through
  whatever the caller passes — an open `sqlx::Transaction`, a connection or a
  pool — instead of the writer's own pool. An application can now persist an
  aggregate's state and the events it produced in one transaction, so a rollback
  discards both and a commit can never leave state without its events or events
  without their state. `write_all_with` is all-or-nothing by itself: inside a
  transaction it uses a savepoint, so a failed batch leaves the caller's
  transaction usable.

### Changed

- **Breaking:** a `ConsumerGroupId` must start and end with a lowercase letter or
  digit and must not contain `..`. Ids such as `-group` or `group_` are now
  rejected, and no id can be `.` or `..`, which the filesystem backend would
  otherwise resolve as a relative path.

- **Breaking:** `EventCollector` is built for an organization
  (`EventCollector::new(organization)`, or `EventCollector::restored` with the
  aggregate's stored version, which fails if it cannot advance) and its pending
  events leave only through `take_changes`. `collect` returns a `Result`.
  `drain`, `list`, `iter`, `len`, `is_empty`, `with` and `Default` are removed;
  use `pending()`, `has_pending()`, `stored_version()` and `next_version()` to
  inspect.

- **Breaking:** `Event::version()` is replaced by `Event::schema_version()` and
  `Event::spec_version()`, `Event::new` takes both, and `SerializedEvent` has
  `schema_version` and `spec_version` fields instead of `version`.
- **Breaking:** every SQL table is created by a single initial migration with
  its final shape; there is no upgrade path from 0.3.0 release candidates, so
  recreate their tables. The event log orders its columns as the event's
  identity and content, then the partition columns, then `timestamp`,
  `schema_version` and `spec_version`. Coordinator partitions and claimed buffer
  entries also keep their timestamps last, and the checkpoint tables no longer
  default `stream_id` or `cursor_order`, which every write sets.

- Dependencies are on their latest releases, including `sqlx` 0.9, `rand` 0.10,
  `rdkafka` 0.39, `testcontainers` 0.28, `base64` 0.23 and the AWS SDKs.
  Applications sharing a `PgPool` with `eventuary-postgres` must use `sqlx` 0.9.
- `rusqlite` moves to 0.39, not 0.40: 0.40 links `libsqlite3-sys` 0.38, which
  `sqlx` 0.9 excludes, and Cargo allows one `sqlite3` link per build even when
  `sqlx`'s SQLite driver is not enabled.

## [0.3.0-rc.4] - 2026-09-24

### Added

- `eventuary-fs` supports **many producer processes on one log**, including on the
  same partition. `WriterAccess::Shared`, the new default, takes a partition's
  exclusive lock around each write and releases it again, re-reading the partition
  tail while holding it so two writers cannot assign the same offset.
  `WriterAccess::Exclusive` keeps the previous behaviour — the lock is taken on
  first write and held until the writer is dropped, which is faster for a single
  long-lived writer.
- `Error::Contended` reports a busy resource distinctly from a backend failure, so
  a caller can retry contention without matching on message text, in the same way
  whichever backend raised it. `eventuary-fs` returns it when a partition lock
  cannot be taken within `lock_wait`, `eventuary-sqlite` when SQLite reports
  `DatabaseBusy` or `DatabaseLocked`, and `eventuary-postgres` on SQLSTATE `40001`
  (serialization failure), `40P01` (deadlock detected) or `55P03` (lock not
  available). Previously every one of these was an opaque `Error::Store`.

### Fixed

- A reader tailing an `eventuary-fs` log no longer misses events. `PartitionLog::refresh`
  skipped any segment that was not the last one without re-checking it, so a segment the
  reader had cached while it was still being written kept a stale length, and
  `Segment::read_from` bounds reads by that length. Every event appended to a segment
  after the reader's last refresh but before that segment rolled was invisible for the
  life of the reader. A sealed segment is now re-read when its file has changed, like any
  other. The bug needed only one writer — a reader that polled between an append and a
  roll lost the events in between — but concurrent writers made it likely, reproducing in
  about one run in four.
- The `eventuary-fs` reader reports a missing offset instead of skipping it. Offsets are
  dense within a partition, so a batch that is not contiguous from the cursor means the
  reader's view is stale — answered by a refresh — or, if the gap survives one, that the
  log lost an event it once held, which is now an error naming the partition and offset.
  This is what turned the `refresh` defect above into silent data loss rather than a
  visible failure.
- `WatermarkReader` no longer stores a watermark that would lower it. The acker wrote
  every acked event's timestamp while keeping only the highest in memory, so the two
  disagreed as soon as acks arrived out of order — which they do whenever more than one
  event is in flight — and the next run loaded the lower value and replayed the events
  between them. The check lives in the acker, which already computed it for its cache, so
  every `WatermarkStore` gets it without a per-backend read-modify-write, and a redundant
  write now becomes no write at all.
- `FsCheckpointStore::commit` only ever moves a checkpoint forward, and does its read
  and write under the key's lock. It overwrote blindly, so a late commit from a slower
  process silently rewound durable progress and the events in between were replayed.
  The SQL stores already refused a regression through their upsert
  (`WHERE cursor_order < EXCLUDED.cursor_order`); the filesystem store now matches them.
- `atomic::write` gives each write its own temporary file. The name was derived from
  the target alone, so two processes writing the same file shared one temporary path
  where `File::create` truncated what the other was still writing, and the rename
  could then publish a torn file. This affected every `eventuary-fs` store that
  publishes a whole file — checkpoints, watermarks, buffers and log metadata — and
  became reachable as soon as more than one process shared a log. A failed rename
  now also cleans up its temporary instead of leaving it behind.
- `PartitionLog::append_all` no longer flushes when `SyncPolicy::Never` is
  configured. It flushed unconditionally at the end of a batch, which is the one
  thing that policy asks it not to do.
- `FsPartitionCoordinator` waits for a held partition record with a deadline instead
  of blocking indefinitely, and reports `Error::Contended` when it expires. Both
  places `eventuary-fs` locks now share one `FileLock`, so neither can acquire
  without a bound. `FsPartitionCoordinatorConfig` gains `lock_wait`. Callers are
  unaffected: `CoordinatedReader` already treats a failed claim or renew that is not
  `OwnershipLost` as transient and retries on the next tick.
- An `FsWriter` waiting for one partition's lock no longer stalls writes to every
  other partition in the same process. The acquisition ran while holding the map of
  open partitions, so a wait of up to `lock_wait` blocked unrelated partitions.
- `FsWriter::next_offset` no longer takes a partition's lock. Observing a partition
  claimed it for the writer's lifetime, so asking where a log ended could deny it
  to the process that was about to write.
- `FsWriter::write_all` checks ownership for the whole batch before taking any lock,
  so a batch naming an unowned partition fails having written nothing.

### Changed

- `eventuary-fs` drops its `fs4` dependency and uses `std::fs` file locking, stable
  since Rust 1.89 and the same `flock(2)` / `LockFileEx` underneath. The crate now
  depends on nothing but `eventuary-core`. The workspace declares
  `rust-version = "1.89"`.

- `eventuary-sqlite` and `eventuary-postgres` convert driver errors through a single
  per-crate error module, as `eventuary-fs` already did, instead of mapping them
  inline at 121 and 51 call sites. This is what lets a classification such as
  `Error::Contended` be added in one place per backend rather than swept across
  every query.

### Breaking changes

- `LogConfig` gains `access: WriterAccess` and its `lock_wait` becomes
  `Option<Duration>`, where `None` takes the mode's default. Construct it with
  `..LogConfig::default()` rather than exhaustively.
- `eventuary-fs` writers no longer take any lock when opened. A partition is claimed
  by the first write that needs it, so two writers over disjoint partitions coexist,
  and under the default `WriterAccess::Shared` two writers over the *same* partition
  also coexist. Code that relied on `FsWriter::open` failing to detect a second
  producer should select `WriterAccess::Exclusive` and handle `Error::Contended` on
  write.
- `Error` gains a variant. Exhaustive matches over it need a new arm.

## [0.3.0-rc.3] - 2026-09-21

### Fixed

- Acking a message twice through `CheckpointReader` no longer panics.
  `CheckpointAcker` identifies a message by its position in a per-cursor queue,
  and `Message::ack` takes `&self`, so a second call indexed a slot that had
  already been popped: `idx.wrapping_sub(offset)` wrapped and the index went out
  of bounds. Guarding the index alone would have been worse than the panic —
  the per-cursor state is dropped once its queue drains, so positions are reused
  and a stale ack could have marked a later, unhandled message complete and
  advanced the durable checkpoint past it. `CheckpointAcker` now settles once:
  the first `ack`, `nack` or `nack_with` wins and later calls are no-ops.

### Breaking changes

- `Event` drops `parent_id`, `correlation_id` and `causation_id`, along with
  their builder setters and getters, their three `SerializedEvent` wire fields,
  and their columns in the PostgreSQL and SQLite event-log schemas. Nothing in
  the library read `causation_id`, and only `DeadLetterWriter` read the other
  two, so the trio was a wire and schema cost that bought no behaviour. They
  were also unqueryable: `EventFilter` carries no lineage field, so neither SQL
  reader could filter on them, and neither schema indexed them. `causation_id`
  and `correlation_id` were typed as `EventKey` — the same value object as
  `Event::key` — so nothing distinguished "the entity this event is about" from
  "the message that caused it". Carry lineage in `metadata` instead, which every
  backend already persists and which `EventFilter` already matches on; see
  *Correlation and causation* in the README for the indexing recipes.
  On an existing database the three columns are left in place: the event-log
  migration is an idempotent `CREATE TABLE IF NOT EXISTS`, so upgrading neither
  drops nor rewrites them, and new inserts simply stop naming them. Copy any
  values you still need into `metadata` before dropping the columns yourself.
- `Event::new` takes 9 arguments instead of 12. Callers reconstructing an event
  from persisted state drop the three trailing `Option` arguments.
- `DeadLetterWriter` copies the original event's `metadata` onto the dead-letter
  event. It previously propagated only `correlation_id` and set `parent_id`;
  copying metadata is how a metadata-carried correlation id now survives into
  the dead-letter topic.
- `SqsReaderConfig` drops `start_from` and `consumer_group_id`. Neither could
  hold a value SQS could honour, so both existed only to be rejected by
  `validate` at runtime; removing them turns that into a compile error. SQS
  still has no replay cursor, and the queue URL remains the consumer identity.
- `SqsReaderConfig::limit` is now honoured instead of rejected. The reader
  already stopped the stream after `limit` deliveries when a `SqsSubscription`
  carried one; only the config validator disagreed.
- `AckBufferConfig` takes its values through `AckBufferConfig::new(max_pending,
  flush_interval)` instead of public fields, and `max_pending` is a
  `NonZeroUsize`. A zero `flush_interval` is now a supported setting meaning
  "run no timer", matching what `CheckpointFlushPolicy` already means by it:
  the buffer then flushes when `max_pending` tokens are held, and when it
  closes. `SqsReaderConfig` and `KafkaReaderConfig` no longer reject a zero
  `ack_buffer.max_pending`, because the type no longer permits one.
- `BufferedReaderConfig` takes its value through
  `BufferedReaderConfig::new(max_pending)` instead of a public field, and
  `max_pending` is a `NonZeroUsize`. A zero there built a `Semaphore` with no
  permits, and every delivery acquires one first, so the reader silently
  delivered nothing for the life of the stream.

- `RetryConfig` takes its values through `RetryConfig::new(max_attempts,
  base_delay, max_delay, multiplier)` instead of public fields, rejecting a zero
  `max_attempts` and any `multiplier` that is not finite and at least `1.0` —
  the same contract `RetryWriterConfig` already enforced for the same numbers.

### Performance

- `FsReader` no longer re-reads a partition's active segment on every idle poll.
  `PartitionLog::refresh` reopened it unconditionally, reading the whole sparse
  index and rescanning the tail, so the cost of tailing a quiet log grew with
  segment size. It now stats the segment first and reopens only when the file
  changed. Measured per idle poll per partition: 0.022 ms to 0.0046 ms at 10k
  records, and 0.040 ms to 0.0044 ms at 100k, where the old cost scaled with the
  log and the new one does not.

### Fixed

- A negative `RetryConfig::multiplier` no longer panics the consumer.
  `backoff_delay` multiplied it into a negative number of seconds and handed
  that to `Duration::from_secs_f64`, which panics rather than saturating, inside
  the handler retry path.
- A zero `AckBufferConfig::flush_interval` no longer kills acking. It reached
  `tokio::time::interval`, which panics on a zero period, and the panic stayed
  inside the spawned flusher task: the handle survived, acks kept queueing, and
  nothing ever flushed them. On SQS that meant `DeleteMessageBatch` never ran
  and every message redelivered forever; on Kafka, offsets never committed.

- `SqsReader` and `KafkaReader` log a message or record they cannot decode into
  an `Event`, at warn with its identity and the decode cause, before discarding
  it. Both previously discarded the error and wrote nothing, which made the
  documented `RawMessageDelivery` failure — a queue draining while the handler
  stays idle — impossible to diagnose from the outside.
- `SqsReader::read` validates the `SqsSubscription` it is given. Validation
  previously ran only in `SqsReader::new`, so a caller using the `Reader` trait
  with its own subscription got an opaque AWS error instead of `Error::Config`.

## [0.3.0-rc.1] - 2026-09-16

### Breaking changes

- `eventuary-sqs` is renamed to `eventuary-aws` and now hosts every AWS
  backend. The umbrella feature `sqs` is renamed to `aws`, and the umbrella
  module moves from `eventuary::sqs` to `eventuary::aws`.
- Because the crate covers more than one AWS service, its modules nest by
  service first and role second. Update imports:
  - `eventuary::sqs::reader::{SqsReader, SqsSubscription, SqsReaderConfig}` →
    `eventuary::aws::sqs::reader::{...}`
  - `eventuary::sqs::writer::SqsWriter` → `eventuary::aws::sqs::writer::SqsWriter`
  - `eventuary::sqs::flusher::SqsFlusher` → `eventuary::aws::sqs::flusher::SqsFlusher`
- The `eventuary-sqs` crate is retired. Existing published versions keep
  working and are not yanked, but no new versions will be published; depend on
  `eventuary-aws` instead.

### Added

- `eventuary-fs`, a filesystem event log backend behind the umbrella `fs`
  feature (`eventuary::fs`). It stores a partitioned, segmented, append-only
  log on ordinary files with sparse offset and time indexes, and needs no
  server, driver, or C dependency. Records are JSON lines carrying a flat
  `offset` field, so a log stays readable with `cat`, `grep` and `jq`.
  - `fs::writer::FsWriter` and `fs::reader::FsReader` implement `Writer` and
    `Reader`. `FsSubscription` supports start and stop positions, filters,
    partition selection, and per-partition resume.
  - `FsCursor { partition, offset }` implements `Cursor` and `HasPartition`, so
    offsets compose with `PartitionedReader::source_from_cursor` and
    `CheckpointReader` the way the SQL cursors do.
  - `fs::checkpoint::FsCheckpointStore` and `fs::coordinator::FsPartitionCoordinator`
    give the backend durable consumer progress and multi-instance partition
    ownership under `(owner_id, generation)` fenced leases, with
    `fs::reader::FsCoordinatedReader` composing the two.
  - `fs::buffer`, `fs::dedupe`, `fs::multiplexer` and `fs::watermark` implement
    the remaining reader and handler store traits, and `fs::log::PartitionLog`
    exposes the storage engine directly.
  - `SyncPolicy` defaults to one fsync per megabyte appended. `RetentionPolicy`
    selects whole segments to drop by age or total size, reclaimed when the
    application calls `FsWriter::enforce_retention`.
- `eventuary::aws::sns::writer::SnsWriter`: a `Writer` that publishes events to
  an SNS topic via `Publish` / `PublishBatch`, using the same `SerializedEvent`
  JSON wire format as every other durable backend. Batches are chunked to the
  10-entry / 256 KB `PublishBatch` limits.
- `SqsWriterConfig { queue_type: SqsQueueType }` and `SqsReaderConfig.queue_type`
  let the SQS writer and reader target standard or FIFO queues. `SqsWriter`
  previously set no `MessageGroupId`, so it could not write to a FIFO queue at
  all. FIFO reads attach a `ReceiveRequestAttemptId` so a retried receive
  returns the same messages instead of stalling the message group.
- `SnsWriterConfig { topic_type: SnsTopicType }` selects the topic the writer
  addresses. `Standard` (the default) sets no FIFO attributes; `Fifo` maps
  `MessageGroupId` from `Event::key()` and `MessageDeduplicationId` from
  `Event::id()`; `FifoContentBasedDeduplication` omits the deduplication id for
  topics that derive it themselves.
- Floci integration coverage for the SNS writer (single publish, batch
  chunking, multi-queue fanout, FIFO, oversized-payload rejection, end-to-end
  SNS → SQS delivery through `SqsReader`) and for previously untested SQS
  paths (`SqsFlusher` ack/nack, poison-record skipping, batch writes).

### Notes

- An `eventuary-fs` log has one producer process: `FsWriter::open` takes an
  exclusive advisory lock on every partition, which is what keeps offsets dense
  enough to use as cursors. Consumers are unrestricted and share a log through
  `FsPartitionCoordinator`. Because coordination uses advisory file locks, it is
  single-node; a shared network filesystem does not make it multi-host.
- A consumer whose `eventuary-fs` checkpoint falls behind the retained range
  fails with `Error::InvalidCursor` naming the partition and the number of
  events removed, rather than silently resuming at the new log start.
- SNS is publish-only and ships no reader: SNS has no receive API. Consume
  published events by subscribing SQS queues to the topic and reading each with
  `SqsReader`.
- Queues subscribed to an SNS topic **must** have `RawMessageDelivery` enabled.
  Without it SNS wraps the body in a notification envelope that `SqsReader`
  cannot decode as a `SerializedEvent`, so every event is treated as a poison
  record and silently ack-skipped.

## [0.2.0] - 2026-05-29

### Breaking changes

- Backend crates now expose concrete implementations through role modules only.
  Root convenience reexports such as `eventuary::postgres::PgWriter` were
  removed. Use module paths such as `eventuary::postgres::writer::PgWriter`,
  `eventuary::postgres::reader::PgReader`,
  `eventuary::postgres::checkpoint::PgCheckpointStore`, and
  `eventuary::postgres::coordinator::PgPartitionCoordinator`.
- Backend store modules were renamed to role modules without the `_store`
  suffix: `checkpoint_store` → `checkpoint`, `partition_coordinator` →
  `coordinator`, `buffer_store` → `buffer`, `claim_buffer_store` →
  `claim_buffer`, `dedupe_store` → `dedupe`, `multiplexer_store` →
  `multiplexer`, `watermark_store` → `watermark`, `subscriber_work_store` →
  `subscriber_work`, and `partition_backfill` → `partitioning`.
- SQL coordinated-reader aliases moved from `backend::coordinated_reader::*`
  into `backend::reader::*` (`PgCoordinatedReader`, `PgCoordinatedSubscription`,
  `PgCoordinatedReaderConfig`, `PgCoordinatedAcker`, `PgCoordinatedStreamAcker`,
  `PgCoordinatedCursor`, `PgCoordinatedStream`, `PgPartitionedCursor`, and the
  matching `Sqlite*` aliases).
- SQS and Kafka reader configs moved from `backend::reader_config::*` into
  `backend::reader::*`: `eventuary::sqs::reader::SqsReaderConfig` and
  `eventuary::kafka::reader::KafkaReaderConfig`.
- `PgEventLogSchema`, `PgEventLogSchemaConfig`, `SqliteEventLogSchema`, and
  `SqliteEventLogSchemaConfig` are now private (`pub(crate)`). Render the
  event-log DDL through the component that owns it:
  `PgWriter::schema_sql(&PgWriterConfig)`,
  `PgReader::schema_sql(&PgReaderConfig)`,
  `SqliteWriter::schema_sql(&SqliteWriterConfig)`,
  `SqliteReader::schema_sql(&SqliteReaderConfig)`, etc.
- Low-level migration helpers (`Migration`, `RelationReplacement`,
  `render_migration_sql`, `render_schema_sql`, `apply_schema`) are no longer
  part of the public API. Each backend component owns its own schema lifecycle.

### Fixed

- Raw `PgReader` and `SqliteReader` with `PartitionSelection::All` now decode
  rows whose `partition_id` / `partition_count` columns are `NULL` to a
  synthetic cursor partition `(id = 0, count = 1)` instead of erroring with
  `event has NULL partition columns`. This lets default-writer rows be read
  back without enabling inline partitioning.
- Partition-filtered reads (`PartitionSelection::One` / `Many`),
  `PartitionedReader::source_from_cursor`, and `CoordinatedReader` still
  require real partition columns: use inline writer partitioning or run
  `PgPartitionBackfill` / `SqlitePartitionBackfill` before relying on those
  flows. Mixed `NULL` / real partition rows on the same log split
  `CheckpointReader` state between the synthetic and real cursors; always
  backfill before enabling inline partitioning on a non-empty log.

### Documentation

- README and AGENTS updated to describe the current `PartitionedReaderConfig<P>`
  resolver/hasher pipeline and the SQL null-partition semantics.

## [0.1.0] - 2026-02-12

Initial public release.
