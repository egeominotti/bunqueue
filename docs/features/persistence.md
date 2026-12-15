# Persistence (SQLite, WriteBuffer, ReadThrough)

> **Category:** Infrastructure · **Source:** `src/infrastructure/persistence/sqlite.ts`, `src/infrastructure/persistence/sqlite/` (`jobLifecycle.ts`, `admission.ts`, `completed.ts`, `removeUnprocessedSql.ts`, `telemetryStore.ts`, `telemetryWrites.ts`, `queueDeletionSql.ts`, `relay.ts`), `src/infrastructure/persistence/types/`, `src/infrastructure/persistence/sqliteBatch.ts`, `src/infrastructure/persistence/batchInsert.ts`, `src/infrastructure/persistence/writeBuffer.ts`, `src/infrastructure/persistence/writeBufferPending.ts`, `src/infrastructure/persistence/schema.ts`, `src/infrastructure/persistence/migrations.ts`, `src/infrastructure/persistence/sqliteMigration.ts`, `src/infrastructure/persistence/statements.ts`, `src/infrastructure/persistence/sqliteSerializer.ts`

## Purpose

Default persistence engine for embedded and single-broker server modes. The thin
`SqliteStorage` facade composes focused lifecycle, admission, mutation, query, flow,
control, state, telemetry, and record modules under `persistence/sqlite/` with typed
contracts under `persistence/types/`. It wraps Bun's native `bun:sqlite` in WAL mode,
batches buffered inserts through `WriteBuffer`, encodes payloads with the zero-dependency
native MessagePack codec (`src/shared/msgpack.ts`), and serves deterministic recovery
queries. The optional server-only multi-broker backend lives separately in
[PostgreSQL 17-19 Multi-Broker Persistence](./postgres-multibroker.md).

## Responsibilities & Scope

Owns:

- SQLite `Database` handle, PRAGMA tuning, base schema, and incremental resumable
  migrations (`SCHEMA_VERSION = 41`).
- Buffered and immediate durable inserts (`insertJob`, `insertJobImmediate`,
  `insertJobsBatch`) plus two-phase admission metadata (`retireGenerationId`,
  `completionPins`) for fail-closed publication.
- Scalar and transactional batch state writes (`markActive`/`markActiveBatch`,
  `markCompleted`/`markCompletedBatch`, `commitCompletionWrites`, `markReleased`,
  `markWaitingChildren`, `markFailed`, `updateForRetry`, `updateJobData`,
  `updateJobCheckpointResult`, `updateRunAt`/`updateRunAtBatch`,
  `updateJobChildrenIds`, `clearJobUniqueKey`, `deleteJob`).
- Results, DLQ rows, cron schedules, queue/group control state, the durable
  `flow_failures` outbox, payload-free `dependency_completions` proofs, and trigger-maintained
  `completed_job_counts`.
- Bounded per-queue lifecycle event counts (`queue_event_counts`) and one-minute
  terminal metric buckets (`queue_metrics_meta`, `queue_metric_buckets`).
- Paginated recovery reads, disk-full detection, write-retry backoff, and critical-loss
  accounting.
- MessagePack serialization and DB-row <-> `Job` conversion.

Does NOT own:

- PostgreSQL storage or coordination ([PostgreSQL Multi-Broker](./postgres-multibroker.md)).
- Recovery orchestration (`application/background/recovery/index.ts`, [Background Tasks](./background-tasks.md)).
- In-memory shard heaps, dedup maps, and counters ([Core Queue Engine](./core-queue-engine.md)), which act as the read-through hydration layer.
- DLQ retry/expiry policy ([Dead Letter Queue](./dead-letter-queue.md)), data-path env resolution ([Configuration](./configuration.md)), or S3 snapshots ([S3 Backup](./backup-s3.md)).

## Public Interface

`SqliteStorage` is constructed with `SqliteConfig` (`QueueManager` passes `{ path }`,
leaving `writeBufferSize = 100` and `writeBufferFlushMs = 10`):

```ts
interface SqliteConfig {
  path: string;
  walMode?: boolean;
  synchronous?: 'OFF' | 'NORMAL' | 'FULL';
  cacheSize?: number;
  writeBufferSize?: number; // default: 100
  writeBufferFlushMs?: number; // default: 10
  onCriticalLoss?: SqliteCriticalLossCallback;
}
type SqliteCriticalLossCallback = (jobs: Job[], lastError: Error, attempts: number) => void;

interface DurableAdmissionMetadata {
  readonly retireGenerationId?: JobId;
  readonly completionPins?: readonly JobId[];
}
```

Key `SqliteStorage` method groups:

- **Inserts & admission:** `insertJob(job, durable?, admission?)`,
  `insertJobImmediate(job, admission?)`, `insertJobsBatch(jobs, durable?)`,
  `replaceJob(oldJobId, newJob, durable?, admission?)`,
  `transferActiveDedupJob(oldJobId, newJob, durable?, admission?)` (both always commit
  in one immediate transaction; `durable` is ignored), `commitFlowLink(child, parent, parentState, mode, admission?)`,
  `commitBufferedAdmissionMetadata(admission)`.
- **State transitions:** `markActive`, `markActiveBatch`, `markReleased`,
  `markWaitingChildren`, `markCompleted`, `markCompletedBatch`, `commitCompletionWrites`,
  `settleCompletionWrite`, `markFailed`, `updateForRetry`, `updateJobData`,
  `updateJobCheckpointResult`, `updateJobPriority`, `updateJobProgress`, `updateRunAt`,
  `updateRunAtBatch`, `updateJobChildrenIds`, `clearJobUniqueKey`, `deleteJob`,
  `deleteGroupStateForGroup`, `removeOrphanedJobResults`.
- **Queue destruction & flow:** `deleteJobsForQueue(queue, postDeleteReferences, limit)`,
  `commitFailedJob(jobId, dlqEntry, flowFailure)`, `insertFlowJobsBatch(jobs)`,
  `commitRemoveUnprocessedChildren(input)`, `pinDependencyCompletionsBatch(ids)`,
  `updateFlowLink`, `removeFlowLink`, `updateFlowParentResolution`, `saveFlowFailure`,
  `loadFlowFailures`, `deleteFlowFailure`.
- **Removed-completion proofs:** `commitRemovedCompletion(job, retentionLimit, pinned, completedAt?)`,
  `commitRemovedCompletionsBatch(records, retentionLimit)`,
  `loadDependencyCompletions()`, `unpinDependencyCompletions(jobIds, retentionLimit)`,
  `reconcileDependencyCompletionPins(referenced, retentionLimit)`,
  `deleteDependencyCompletion(jobId)`, `deleteDependencyCompletionsForQueue(queue)`.
- **Results, DLQ & queries:** `storeResult`, `getResult`, `hasResult`; `saveDlqEntry`,
  `requeueDlqJob`, `requeueDlqJobs`, `deleteDlqEntry`, `clearDlqQueue`, `purgeDlqEntries`,
  `loadDlq`, `getDlqEntry`, `hasDlqEntry`, `loadDlqJobIds`; `getJob`, `getJobStateRaw`,
  `queryJobs`.
- **Recovery & completed maintenance:** `loadPendingJobs(limit=10000, offset=0)`,
  `loadActiveJobs(limit=10000, offset=0)`, `loadCompletedJobs(limit=10000, offset=0)`,
  `loadCompletedJobIds(requested)`, `loadCompletedQueueNames()`, `countPendingJobs()`,
  `countActiveJobs()`, `cleanCompletedJobs(queue, completedBefore, limit, isProtected?)`,
  `loadCompletedJobsForRetry(...)`, `countCompletedJobs()`, `countCompletedJobsByQueue(queueNames)`.
- **Cron, control & telemetry:** `saveCron`/`loadCronJobs`/`deleteCron`/`updateCron`;
  `saveQueueState`/`loadQueueState`/`deleteQueueState`; `saveGroupRateLimit`/
  `removeGroupRateLimit`/`saveGroupConcurrency`/`removeGroupConcurrency`/
  `saveGroupPaused`/`loadGroupState`/`deleteGroupState`; `recordQueueEvent`/
  `recordQueueEventsBatch`/`getQueueMetrics`/`trimQueueEvents`/`countQueueEvents`/
  `clearQueueTelemetry`.
- **Health & flush:** `flushWriteBuffer()` (throws if any row remains pending; fail-closed
  boundary for S3 backup), `flushPendingWrites()` (non-throwing, backoff-aware; used by
  embedded `Queue.close()`), `diskFull`, `getDiskFullStatus()`, `getCriticalLosses()`,
  `clearCriticalLosses()`, `getSize()`, `close()`.

Supporting modules:

- `sqliteBatch.ts` re-exports `BatchInsertManager` (`insertJobsBatch` -> `{ transient, conflicts, error? }`, never throws) and `WriteBuffer` (`add`, `addBatch`, `flush`, `flushIfReady`, `hasPending`, `getPendingJob(s)`, `setPendingState`, `updatePending`, `removePending`, `pendingCount`, `stop`, `stopGracefully(timeoutMs=5000)`, `getRetryState`, `onFlushSuccess`).
- `sqliteSerializer.ts`: `pack`, `unpack`, `rowToJob`, `reconstructDlqEntry`, `persistedJobStateForWrite`, `CORRUPT_DEPENDS_ON`, `isCorruptDependsOn`.
- `schema.ts`: `PRAGMA_SETTINGS`, `RELAY_SCHEMA`, `SCHEMA`, `MIGRATION_TABLE`, `SCHEMA_VERSION = 41`.
- `statements.ts`: `SQL_STATEMENTS`, `prepareStatements(db)`, `StatementName`, `DbJob`, `DbCron`, `DbQueueState`.

## Schema & Serialization

All BLOB columns use the canonical zero-dependency MessagePack codec (`src/shared/msgpack.ts`):
single-pass frame validation, `Object.defineProperty` for `__proto__` keys (zero
prototype pollution), and exact byte-slice encoding for `ArrayBuffer`/`ArrayBufferView`
(round-tripping as owned `Uint8Array`). See [Data Model](../data-model.md#sqlite-schema)
for full DDL.

| Table | Primary Key & Purpose |
| --- | --- |
| `jobs` | `id TEXT PK`. Full job columns plus `timeline`, `stacktrace`, `dlq_retry_state`, `extended_options` BLOB (`backoffConfig`, `repeat`, `stackTraceLimit`, `keepLogs`, `sizeLimit`, dedup/debounce, `weight`, `processedBy`, `telemetry` zero-migration carry-through, `durable`, hidden grouped FIFO ordinal), and `checkpoint_result` BLOB (v40 incremental Observable checkpoint, cleared on completion). Omitted `stall_count` normalizes to `0`. |
| `flow_failures` | `(parent_id, child_id)`. Durable propagation outbox and live store for `ignore`/`continue` child errors. |
| `dependency_completions` | `sequence` / unique `job_id`. Payload-free proof for removed completed jobs; unpinned rows are FIFO-bounded, pinned rows are held by live `waitingDeps` edges. |
| `completed_job_counts` | `queue TEXT PK`. Exact retained-completed count per queue maintained by `jobs` triggers; empty rows are deleted. |
| `job_results` | `job_id TEXT PK`. Persisted MessagePack return values. |
| `dlq` | `id INTEGER PK AUTOINCREMENT`. Append-only DLQ history (`entry` BLOB); one `job_id` may have multiple rows. |
| `cron_jobs` | `name TEXT PK`. Recurring schedules including `dedup`, `skip_missed_on_restart`, `skip_if_no_worker`, `prevent_overlap`, and `job_options` (also carrying optional `__bqCronMeta` for `startDate`/`endDate`/`schedulerKey`). |
| `queue_state` | `name TEXT PK`. Persisted pause, rate/concurrency limits (including v40 `concurrency_expires_at`), stall config, and `dlq_config` BLOB. |
| `group_state` | `(queue, group_id)`. Per-group rate, duration, concurrency overrides (including v40 `concurrency_expires_at`), and durable pause state (rows deleted when last override clears). |
| `queue_event_counts` | `queue TEXT PK`. Exact bounded event count per queue without storing per-event payload rows. |
| `queue_metrics_meta` / `queue_metric_buckets` | `(queue, type)` cumulative totals and `(queue, type, minute)` pruned minute buckets. |
| `relay_nodes` / `relay_subscriptions` / `relay_retained` / `relay_inbox` | Schema v41 namespace-partitioned Relay pub/sub state + 4 secondary indexes (`sqlite/relay.ts`), hydrated on boot via `loadRelaySnapshot()`. |
| `migrations` / `migration_progress` | Applied `version` history and `(version, phase)` resumable keyset backfill checkpoints. |

## Write, Admission & Lifecycle Invariants

### Buffered vs durable writes & two-phase admission

1. **Buffered default (`insertJob`):** appends to `WriteBuffer`, which auto-flushes every
   `writeBufferFlushMs` (10 ms) or when `activeBuffer.length >= writeBufferSize` (100).
   Synchronous `pushBatch` defers threshold flushes across the admission loop (supporting
   nesting) and performs at most one flush on outer exit. `flush()` atomically swaps
   `activeBuffer <-> flushBuffer` under a reentrancy guard; `BatchInsertManager` executes
   a cached transaction of multi-row upserts decomposed into fixed permanently-cached chunk
   sizes `{128, 100, 64, 32, 1..31}` (`<= 35` prepared statements total, directly covering
   `DEFAULT_WRITE_BUFFER_CHUNK = 100` and `MAX_ROWS_PER_INSERT = 128`).
2. **Immediate durable (`durable: true`, `PUSHF`, or retiring admission):** bypasses
   `WriteBuffer`, commits under `safeWrite` (single transaction for batches/flows), then
   calls `writeBuffer.removePending(id)` so stale buffered inserts cannot overwrite the
   committed row.
3. **Two-phase admission (`pushAdmission.ts` + `sqlite/admission.ts`):** application layer
   inspects custom-ID, dedup, dependency, and parent state before mutating RAM. SQLite
   commits terminal retirement (deleting old `jobs`, `job_results`, `dlq`,
   `dependency_completions`, and both sides of `flow_failures`) and coalesced
   `completionPins` in the same immediate transaction as the successor insert
   (`insertJob` routes any `retireGenerationId` admission to `insertJobImmediate`;
   `replaceJob`, `transferActiveDedupJob`, and `commitFlowLink` are always immediate).
   `commitBufferedAdmissionMetadata` rejects retirements and only pre-commits completion
   pins (orphaned pins are reconciled on startup). RAM heaps/indexes publish only after
   commit succeeds.

### Buffered-lifecycle invariant & batch writes

- Lifecycle updates (`markActive`, `markWaitingChildren`, `markCompleted`, `markFailed`,
  `updateForRetry`, `updateJobData`, `updateJobPriority`, `updateJobProgress`,
  `updateRunAt`, `markReleased`) first stamp the explicit state and mutated fields onto
  any pending `WriteBuffer` entry (`updatePending`), then call backoff-aware
  `flushIfReady` (never bypassing retry backoff). If a SQL `UPDATE` matches 0 rows while
  still buffered, `_diskFull` is NOT cleared until a real commit or `onFlushSuccess`
  succeeds. `removePending` clears buffered state overrides.
- `markReleased(job)` persists `queuedJobState(job)` (`delayed`/`prioritized`/`waiting`)
  with `started_at = NULL`, leaving `attempts` and `stall_count` untouched so disconnect
  release or pull-handoff requeue is not charged as a crash.
- `promoteJob`/`promoteJobs` and `changeDelay` persist `updateRunAt`/`updateRunAtBatch`
  inside `shardLocks` to prevent RAM/SQLite divergence.
- `markActiveBatch` and `markCompletedBatch` stamp pending entries, run at most one
  backoff-aware materialization, and execute one pre-compiled `db.transaction()` wrapper
  (reusing a cached `UPDATE_JOB_STATE_WITH_OPTIONS_SQL` prepared statement and encoding
  timelines/options inline without intermediate row-clone arrays or per-batch wrapper
  allocations). On error, the transaction aborts and callers fall back to scalar writes.
- `commitCompletionWrites` batches result-bearing `ACKB` writes (`insertResult` +
  `completeJob`) into one deferred transaction, returning `{ failedAt, error } | null`
  or `undefined` (triggering scalar fallback) if any job is still buffered, closed, or
  already in a transaction. `settleCompletionWrite` preserves identical `safeWrite` and
  disk-full reporting.
- Static SQL statements outside `prepareStatements` across `mutations.ts`, `flows.ts`,
  `control.ts`, `jobs.ts`, and `removeUnprocessedSql.ts` use Bun's cached `db.query(sql)`
  instead of per-call `db.prepare`, avoiding repeated statement compilation on hot paths.

### Telemetry, destruction, flow failures & removed completions

- **Telemetry (`telemetryStore.ts` + `telemetryWrites.ts`):** `EventsManager.broadcastBatch`
  routes telemetry to `recordBatch`. Uses bounded `LRUMap` caches (`eventCounts` capped at
  50,000 queues, `metricHeads` at 100,000) without upfront full-table `GROUP BY` scans;
  skips transactions for non-terminal batches when every queue is cached at `maxEvents`,
  aggregates terminal buckets in order before emitting one increment/trim per group, and
  falls back to per-event writes on SQL error.
- **Deletion & destruction:** `deleteJob` deletes job + result atomically then removes
  pending buffer entries (never cascading DLQ rows). `deleteJobsForQueue` runs before any
  RAM mutation: clears results, `flow_failures`, jobs, DLQ, completion proofs, telemetry,
  and queue/group state with cross-queue same-ID guards, reconciles surviving completion
  pins, and removes only that queue's pending buffer entries without materializing
  unbounded historical ID lists. `purgeDlqEntries` transactionally removes selected DLQ
  rows and generation-guarded terminal rows/results/outbox entries.
- **Flow & removed-completion transactions:** `commitFailedJob` atomically commits job
  removal, optional DLQ row, and `flow_failures` entry. `commitRemovedCompletion` /
  `commitRemovedCompletionsBatch` (used by single ACK, `ACKB`, late stall-ACK, and `Cancel`
  of completed jobs) execute pre-compiled `db.transaction()` wrappers in
  `DependencyCompletionStore` that atomically write payload-free proofs, delete job, result,
  and parent-side `flow_failures` rows, and prune unpinned rows past `maxCompletedJobs` once
  per batch before dropping pending buffer entries; RAM publishes only after commit.

### Recovery & migrations

- **Startup recovery (`application/background/recovery/index.ts`):**
  1. Loads `dependency_completions` without pruning, restores stall/DLQ policies and
     `dlqJobIds`, and deletes any stale pending `jobs` row whose ID is already in `dlq`
     (without touching DLQ-owned results or `flow_failures`).
  2. Drains `loadActiveJobs` repeatedly from `offset = 0` (`started_at ASC, id ASC`),
     incrementing `attempts` and `stall_count` (terminal when either bound is reached).
  3. Pages pending jobs deterministically, resolving `loadCompletedJobIds` per page
     (500-ID chunks), restoring parked `waiting-children` rows without promoting them,
     treating persisted ready states as authoritative dependency checkpoints, then
     reconciling `pinned` proofs and hydrating the hot caches.
  4. Replays `loadFlowFailures()` (`fail`/`remove` deleted after application; `ignore`/
     `continue` retained until parent termination).
  5. Listeners bind only after migration and recovery finish; any post-storage init error
     runs reverse cleanup so startup fails cleanly.
- **Schema migrations (`sqliteMigration.ts`):** rejects databases newer than
  `SCHEMA_VERSION = 41` (v40 added `queue_state.concurrency_expires_at`,
  `group_state.concurrency_expires_at`, and `jobs.checkpoint_result`; v41 adds the 4
  namespace-partitioned `relay_*` tables and 4 indexes; PostgreSQL advances
  to `POSTGRES_SCHEMA_VERSION = 31`, adding v31 `bunqueue_relay_*` tables +
  `bunqueue_relay_mid_seq` on top of v30 `last_heartbeat`/`state_meta` overlay
  columns, lock-free O(1) completion retention tables/triggers, and 1-RTT PL/pgSQL log
  helpers, while `opts.telemetry`, `deferredFailure`, and `keepLastIfActive` persist without new
  DDL in SQLite `jobs.extended_options` and PostgreSQL `bunqueue_jobs.payload`, `attemptsStarted`
  persists in SQLite `jobs.extended_options` and in PostgreSQL `bunqueue_jobs.state_meta` on claim
  (preserving HOT updates with zero `payload` rewrite), and `CronJob` window fields (`startDate`,
  `endDate`, `schedulerKey`) persist in SQLite `cron_jobs.job_options` (`__bqCronMeta`) and in
  PostgreSQL `bunqueue_crons.payload`), ensures base schema idempotently, and commits each version
  sequentially (ignoring only exact duplicate object/column errors; I/O or corruption
  aborts without marking complete). Resumable data backfills commit keyset cursors in
  `migration_progress` (500 rows or 8 MiB per transaction, stderr progress logs).
  Downgrading after a payload rewrite is unsupported.
- **Close (`sqlite/lifecycle.ts`):** stops the buffer timer, runs a final flush, executes
  `PRAGMA wal_checkpoint(TRUNCATE)`, and closes SQLite.

## Concurrency, Locking & Failure Modes

- **Single-threaded event loop + SQLite locking:** `PRAGMA busy_timeout = 5000` is
  applied before schema validation; remaining PRAGMAs apply individually (transient PRAGMA
  failures are logged, not fatal).
- **Double-buffered `PendingSegment` (`writeBufferPending.ts`):** stores pending jobs in
  insertion order with a `Map<JobId, slot | slot[]>` index for O(occurrences) lookup,
  state stamping, and hole-marking removal (compacted at `>= 64` holes exceeding live
  count). `WriteBuffer.flushing` prevents reentrant flushes; timer and backoff-aware
  callers skip during retry backoff, while explicit administrative flushes bypass backoff
  and cancel obsolete retry timers on success.
- **Per-row constraint isolation & critical loss:** on batch failure, `BatchInsertManager`
  retries rows individually, splitting permanent constraint conflicts from transient
  failures. `WriteBuffer` retries transient rows with exponential backoff (100 ms -> 30 s,
  max 10 attempts); on exhaustion, `handleCriticalLoss` retains up to 100 records, writes
  failed jobs to DLQ, and invokes `onCriticalLoss`.
- **Disk full:** immediate durable admission is fail-closed (no RAM mutation on error).
  `flushWriteBuffer()` throws if `pendingCount > 0` (aborting S3 `VACUUM INTO`). Embedded
  `Queue.close()` calls non-throwing `flushPendingWrites()` (`flushIfReady`) so closing
  queues never consumes retry backoff attempts.
- **Corrupt blobs & IDs:** failed/non-array `depends_on` decodes stamp
  `CORRUPT_DEPENDS_ON` so recovery routes the job to DLQ instead of treating it as
  dependency-free. Other corrupt blobs fall back safely via `unpack`. `brandId` preserves
  `BigInt` IDs across MessagePack round-trips. Isolated UTF-16 surrogates are rejected at
  admission.
- **Hot-cache eviction vs durable deletion:** `maxCompletedJobs` (default 50,000) bounds
  only the hot cache; evicted completed jobs/results still resolve through SQLite (and
  in-memory fallback compares ties in SQLite `BINARY` UTF-8 order). Explicit deletion runs
  via `clean('completed')` or `completedRetentionMs` (oldest-first keyset, protecting
  live dependency results and cross-queue/DLQ same-ID generations). Cold completed retry
  pages up to 500 rows per batch and treats trigger-inflated `changes === 0` as not found.
- **Buffered reads:** `getBufferedJobs(queue)` merges pending buffer rows into SQLite
  queries non-destructively (never flushing the buffer).

## Configuration

- **Data path precedence:** `fileConfig.storage.dataPath` -> `BUNQUEUE_DATA_PATH` ->
  `BQ_DATA_PATH` -> `DATA_PATH` -> `SQLITE_PATH` (unset -> pure in-memory `storage = null`).
- **Startup PRAGMAs:** `journal_mode=WAL`, `synchronous=NORMAL`,
  `wal_autocheckpoint=8000` (32 MB), `journal_size_limit=67108864` (64 MB),
  `cache_size=-64000` (~64 MB), `temp_store=MEMORY`, `mmap_size=268435456` (256 MB),
  `page_size=4096`, `busy_timeout=5000`.
- **Completed retention:** `completedRetentionMs` (default `null`; when set, deletes at
  most 1,000 rows per 10 s tick). Deleted pages return to SQLite's freelist; reclaiming
  filesystem space requires an offline `VACUUM`.
- **Active v41 indexes:** `idx_jobs_queue_created`, `idx_jobs_queue_state_created`,
  partial `idx_jobs_run_at WHERE state IN ('waiting','prioritized','waiting-children','delayed')`,
  `idx_jobs_state_started`, `idx_jobs_completed_retention`,
  `idx_jobs_completed_retention_global`, `idx_flow_failures_child`,
  `idx_dependency_completions_queue`, `dlq` indexes on `queue`, `job_id`, and
  `entered_at`, plus v41 Relay indexes (`idx_relay_nodes_lease`, `idx_relay_nodes_registered`,
  `idx_relay_subscriptions_pattern`, `idx_relay_retained_expires`). `SqliteCompleted` caches its cleanup statements, single-queue count
  statement, candidate page statements, and transaction wrapper lazily per connection.

## Related Docs

- [PostgreSQL 17-19 Multi-Broker Persistence](./postgres-multibroker.md)
- [Architecture](../architecture.md), [Data Model](../data-model.md)
- [Core Queue Engine](./core-queue-engine.md), [Background Tasks](./background-tasks.md),
  [Job Lifecycle](./job-lifecycle.md), [FlowProducer](./flow-producer.md),
  [Dead Letter Queue](./dead-letter-queue.md), [S3 Backup](./backup-s3.md),
  [Configuration](./configuration.md)
