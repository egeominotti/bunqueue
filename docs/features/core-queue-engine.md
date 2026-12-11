# Core Queue Engine (QueueManager & Shards)

> **Category:** Engine · **Source:** `src/application/queueManager.ts`, `src/application/queue-manager/`, `src/application/{contextFactory,contextBuilders,removedResults}.ts`, `src/application/types/`, `src/domain/queue/{shard.ts,shard/,shardCounters.ts}`, `src/shared/hash.ts`

## Purpose & Scope

`QueueManager` is a thin public façade over focused capability classes under `src/application/queue-manager/` that partition queues across a fixed array of `Shard` instances (`shards[]`, `shardLocks[]`, `processingShards[]`, `processingLocks[]`), maintain global lookup/retention indexes, recover state on startup, and delegate lifecycle algorithms to stateless operation modules via `ContextFactory`.

- **Global indexes (`queue-manager/state.ts`):** `jobIndex` (`Map<JobId, JobLocation>`), `completedJobs` (`BoundedSet`), `completedJobsData` (`BoundedMap`), `depCompletions` (`DependencyCompletionTracker`: recent FIFO + live dependency pins), `timedOutJobs` / `retiredTimeoutLeaseTokens` / `retiredCronLeaseTokens` (`BoundedMap`), `jobResults` / `customIdMap` / `jobLogs` / `perQueueMetrics` (`LRUMap`, paired with `jobResultQueues` / `jobLogQueues` ownership maps), and `removedResults` ([Removed-result retention](#removed-result-retention)).
- **Per-shard state (`src/domain/queue/shard/`):** per-queue `IndexedPriorityQueue`, `LimiterManager`, `GroupLimiterManager`, `GroupScheduler`, `UniqueKeyManager`, `DependencyTracker`, `TemporalManager`, `WaiterManager`, DLQ store, and O(1) `ShardCounters`.

Delegated: push/pull/ack/fail ([Job Lifecycle](./job-lifecycle.md)), queries/control ([Job Queries & Control](./job-queries-and-control.md)), lock token mechanics ([Concurrency & Locking](./concurrency-and-locking.md)), persistence ([Persistence](./persistence.md)), DLQ ([Dead Letter Queue](./dead-letter-queue.md)), cron ([Scheduler & Cron](./scheduler-and-cron.md)), background sweeps ([Background Tasks](./background-tasks.md)), stats ([Stats & Monitoring](./stats-and-monitoring.md)), and data structures ([Data Structures](./data-structures.md)).

## Public Interface & Sharding

`QueueManager` exposes:
- **Core:** `push`, `pushBatch`, `pushFlow`, `pull`, `pullBatch`, `pullWithLock`, `pullBatchWithLock`, `ack`, `ackBatch`, `ackBatchWithResults`, `fail`, `jobHeartbeat`, `jobHeartbeatBatch`
- **Locks:** `createLock`, `verifyLock`, `renewJobLock`, `renewJobLockBatch`, `releaseLock`, `getLockInfo`, `removeLock`, `extendLock`
- **Queries & control:** `getJob`, `getJobState`, `getResult`, `getCompletionAsync`, `getResultAsync`, `getChildrenValues`, `getJobByCustomId`, `getProgress`, `count`, `getJobs`, `getCountsPerPriority`, `pause`, `resume`, `isPaused`, `drain`, `obliterate`, `clean`, `listQueues`, `cancel`, `updateProgress`, `updateJobData`, `changePriority`, `promote`, `moveToDelayed`, `changeDelay`, `moveActiveToWait`, `moveToWaitingChildren`, `discard`
- **Limits, dedup, DLQ, flows, stats:** `setRateLimit`, `clearRateLimit`, `setConcurrency`, `clearConcurrency`, `getQueueLimits`, `getQueueLimitStatus`, `getDeduplicationJobId`, `removeDeduplicationKey`, `removeJobDeduplicationKey`, `getDlq*`, `retryDlq`, `purgeDlq`, `retryCompleted`, `updateJobParent`, `removeChildDependency`, `removeUnprocessedChildren`, `getFailedChildrenValues`, `getIgnoredChildrenFailures`, `getStats`, `getQueuesSummary`, `getQueueJobCounts`, `getMemoryStats`, `getStorageStatus`, `compactMemory`, `getPrometheusMetrics`, `flushPersistence`, `flushPendingWrites`, `shutdown`

**Sharding (`src/shared/hash.ts`):** `SHARD_COUNT` is computed once at load as the next power of two `>= navigator.hardwareConcurrency` (fallback `4`, cap `64`), with `SHARD_MASK = SHARD_COUNT - 1`. `shardIndex(queue)` and `processingShardIndex(jobId)` use `fnv1a(key) & SHARD_MASK`. `processingShards` lookups use `loc.shardIdx` captured at pull time. `uuid()` uses `Bun.randomUUIDv7()`; `constantTimeEqual` compares secrets safely.

## Runtime Flows & Invariants

- **Construction & startup (`queue-manager/state.ts`):** validates `QueueManagerConfig` and runtime env vars (`LOCK_TIMEOUT_MS`, `WORKER_TIMEOUT_MS`, `WORKER_CLEANUP_INTERVAL_MS`) before opening `SqliteStorage` (optional, only when `dataPath` is set); allocates shards and managers; runs `recover()`, `recoverFlowFailures()`, cron load, and `startBackgroundTasks()`. Any startup error unwinds in reverse order, closing storage/timers/services before rethrowing.
- **Admission ownership:** `push`, `pushBatch`, and `pushFlow` increment `pendingQueueAdmissions` for every unique target queue before callbacks or lock waits and decrement in `finally`, preventing empty-queue cleanup from dropping an admitting queue. Buffered `pushBatch` defers threshold auto-flush across the synchronous admission loop and coalesces once on exit.
- **Lock hierarchy & lease enforcement:** strict order `jobIndex -> completedJobs -> shards[N] -> processingShards[N]`. Flow paths re-check `jobIndex` inside shard write locks. `assertLeaseToken` requires an exact token whenever a lease exists, permits expired leases of the current generation (`job.startedAt <= lock.createdAt`), and rejects earlier generations. Retired timeout and `cron:` leases return `{ applied: false, reason: 'already-finalized' }` (batch `ignoredIndices`). `completeStallRetriedJob` removes a stall-retried queued job without releasing concurrency/group slots (already freed on retry; unique key released owner-checked).
- **Dependency flush (`queue-manager/dependency-runtime.ts`):** coalesces `pendingDepChecks` via `queueMicrotask` under a `depFlushRunning` reentrancy guard; errors record via `handleTaskError('dependency')` and defer to the next completion or fallback interval.
- **Obliterate (`queue-manager/control.ts`):** commits queue-wide SQLite deletion (`deleteJobsForQueue`) before clearing shard structures, global indexes, `removedResults`, per-queue metrics, and processing entries. Storage failure leaves RAM intact for idempotent retry; same-ID generations in other queues survive. Reentrant obliteration during admission leaves a tombstone reconciled on final admission exit.
- **Incremental snapshots & zero-allocation reads:** `IndexedPriorityQueue.countStatesAt` classifies `waiting`/`prioritized`/`delayed` incrementally at `now` without heap scans; `queueStatsAggregator` batches queue counts in one pass; WS/SSE count updates coalesce via `QueueCountsScheduler`. Read-only queries, empty pulls, and unregistered `Shard.resume` avoid allocating phantom `IndexedPriorityQueue`, `QueueState`, or `WaiterManager` entries.
- **Leak guards:** `repeatChain` caps at 10,000 entries (FIFO eviction); `clearFlowFailures` cleans flow-failure maps and SQLite rows across all terminal/cleanup exits (O(1) `hasFlowFailures` fast path for non-flow batches); `WaiterManager` clears dead waiter references and compacts dead tombstones past `max(32, active * 2)`.
- **Cold completion lookups:** `getCompletionAsync` and `getResultAsync` check `jobIndex` -> completed cache -> SQLite buffered/persisted state (with DLQ precedence) synchronously so reused IDs cannot change generation mid-read without repopulating bounded caches.
- **`shutdown()` (`queue-manager/lifecycle.ts`):** sets `closed = true` (waking pull waiters immediately to return `null`/`[]`), stops cron/workers/background tasks, clears events/telemetry, closes storage, and clears all runtime maps, `processingShards`, and every shard via `shard.clear()`.

### Removed-result retention

`removedResults` (`src/application/removedResults.ts`) retains the return value of each `removeOnComplete` job briefly in memory so `WaitJob`, embedded `waitUntilFinished`, and embedded MCP waits arriving after completion still receive the result instead of `Job <id> not found`.

- **Writers & reader:** every `removeOnComplete` completion (`ackJob`, `finalizeBatchAck`, `completeStallRetriedJob`) records `(queue, result, expiry)` immediately after `commitRemovedCompletion` and before `jobIndex.delete` (including `undefined` results). `getCompletionAsync` checks unexpired `removedResults` when neither memory nor SQLite holds a current generation; `getJobState` stays `unknown`, `getJob` stays `null`, and `GetResult` stays empty.
- **Ring storage & bounds:** dynamic parallel-array ring capped at `maxRemovedResults` (default `1,000`) with monotonic `performance.now()` TTL `removedResultRetentionMs` (default `60,000` ms; either `0` disables). Starts empty, doubles from 16 up to cap on fill, halves down to 16 when `<= 25%` full after eviction, builds the `jobId -> slot` index lazily on first read, and frees expired head entries or 10% oldest slots at cap. Footprint scales with live records (`<= maxRemovedResults * resultSize`, ~40–50 bytes/slot overhead).
- **Invalidation:** dropped on new custom-ID admission, `obliterate`, `cancel` (both before removal and via `forgetRemovedResult` when `cancelWithOutcome` observes `unknown`), `shutdown()`, restart (never persisted), and periodic `cleanupIntervalMs` expiry purges.
- **Configuration:** CLI `--removed-result-retention-ms` / `--max-removed-results` > config `storage.removedResultRetentionMs` / `maxRemovedResults` > env `BUNQUEUE_REMOVED_RESULT_RETENTION_MS` / `BUNQUEUE_MAX_REMOVED_RESULTS` (shared with embedded `getSharedManager` via `readRemovedResultRetention()`). PostgreSQL ignores these settings and retains its own `bunqueue_completions` record bounded by `maxCompletedJobs`.

## Configuration

`QueueManagerConfig` / `DEFAULT_CONFIG` (`src/application/types/config.ts`):

| Option | Default | Effect |
| --- | --- | --- |
| `dataPath` | unset | Enables `SqliteStorage` (unset = in-memory) |
| `maxCompletedJobs` | `50_000` | Hot cache & recent `depCompletions` / retired-token cap (`BoundedSet` evicts 10% batch; pinned proofs exempt) |
| `completedRetentionMs` | `null` | Optional completed-job age cleanup (max 1,000/tick; protects live dependency consumers) |
| `removedResultRetentionMs` / `maxRemovedResults` | `60_000` / `1_000` | Memory-only `removeOnComplete` wait-result TTL and cap (`0` disables) |
| `maxJobResults` / `maxJobLogs` | `10_000` / `10_000` | LRU sizes (paired with queue-ownership maps) |
| `maxCustomIds` | `50_000` | LRU size for `customIdMap`, `perQueueMetrics`, and in-memory telemetry journal |
| `maxWaitingDeps` | `10_000` | Compatibility option (not enforced as admission cap) |
| `maxPrometheusQueues` | `100` | Max labeled queue series per Prometheus scrape (`0` disables) |
| `maxQueueEvents` / `maxMetricDataPoints` | `10_000` / `20_160` | Per-queue event journal cap and 1-minute metric buckets |
| `cleanupIntervalMs` / `jobTimeoutCheckMs` | `10_000` / `5_000` | Maintenance cadence / timeout-retry backoff |
| `dependencyCheckMs` / `stallCheckMs` / `dlqMaintenanceMs` | `30_000` / `5_000` / `60_000` | Dependency fallback / stall+lock sweep / DLQ maintenance |

## Related Docs

- [Job Lifecycle](./job-lifecycle.md) · [Job Queries & Control](./job-queries-and-control.md) · [Concurrency & Locking](./concurrency-and-locking.md)
- [Data Structures](./data-structures.md) · [Persistence](./persistence.md) · [Background Tasks](./background-tasks.md)
- [Rate Limiting & Concurrency](./rate-limiting-and-concurrency.md) · [Stats & Monitoring](./stats-and-monitoring.md) · [Configuration](./configuration.md)
- [Architecture](../architecture.md) · [Data Model](../data-model.md)
