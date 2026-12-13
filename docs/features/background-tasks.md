# Background Tasks

> **Category:** Scheduling · **Source:** `src/application/{backgroundTasks,cleanupTasks,completedCleanup,emptyQueueCleanup,orphanRecovery,clientOwnership,dependencyProcessor,flowFailureRecovery,flowFailureRepair,monitoringChecks,taskErrorTracking}.ts`, `src/application/background/`, `src/domain/job/timeoutRule.ts`

## Purpose & Scope

Orchestrates server-side maintenance for `QueueManager`: a next-deadline processing timeout scheduler, five `safeInterval` periodic tasks (cleanup/monitoring, dependency fallback, stall detection, lock expiration, DLQ maintenance), startup `recover()` from SQLite, and log-only task error tracking.

Delegated: stall classification (`stallDetection.ts`, [Concurrency & Locking](./concurrency-and-locking.md)), expired-lock recovery (`lockManager.ts`), DLQ re-queue/purge (`dlqManager.ts`, [Dead Letter Queue](./dead-letter-queue.md)), cron scheduling (`CronScheduler`, [Scheduler & Cron](./scheduler-and-cron.md)), S3 backups ([S3 Backup](./backup-s3.md)), and SQLite I/O ([Persistence](./persistence.md)).

## Public Interface & Events

- **`backgroundTasks.ts`:** `startBackgroundTasks(ctx, cronScheduler)` -> `BackgroundTaskHandles` (`cleanupInterval`, `timeoutScheduler`, `depCheckInterval`, `stallCheckInterval`, `dlqMaintenanceInterval`, `lockCheckInterval`, `cronScheduler`), `stopBackgroundTasks`, `checkJobTimeouts`, `recover`, plus re-exports `getTaskErrorStats` and `processPendingDependencies`.
- **`cleanupTasks.ts` / `orphanRecovery.ts`:** `cleanup(ctx)`, `ORPHAN_INDEX_CONFIRM_MS = 60_000`, `ORPHAN_WINDOW_FLOOR_MS = 30 * 60 * 1000`, `recoverOrphanedProcessingEntries(ctx, now)`.
- **`monitoringChecks.ts`:** `createMonitoringState(thresholds?)`, `clearQueueMonitoringState`, `clearWorkerMonitoringState`, `runMonitoringChecks`.
- **`taskErrorTracking.ts`:** `handleTaskError`, `handleTaskSuccess`, `getTaskErrorStats` (tracks `consecutiveFailures`, `lastError`, `lastFailureAt` for `cleanup`, `dependency`, `lockExpiration`).

Dashboard events emitted via `ctx.dashboardEmit`: `job:timeout`, `dlq:auto-retried`, `dlq:expired`, `cleanup:completed-removed`, `cleanup:orphans-removed`, `cleanup:stale-deps-removed`, `queue:removed`, `job:dependencies-resolved`, `queue:idle`, `queue:threshold`, `worker:overloaded`, `server:memory-warning`, `storage:size-warning`. Stall/lock sweeps additionally emit `job:stalled`, `job:lock-expired`, `EventType.Stalled`/`Failed`, and `stalled` webhooks (terminal lock expiry broadcasts `Stalled` before `Failed`).

`LockContext` (`background/lifecycle.ts` `getLockContext`) MUST pass `storage`, `dependencyResults`, and `clearFlowFailures` into `checkExpiredLocks` so terminal lock expiry persists DLQ/delete writes and releases protected dependency results and flow-failure state.

## Startup Recovery (`recover(ctx)`)

Runs once synchronously in `QueueManagerState` construction before intervals start (no-op when `storage` is null). Loads dependency proofs, DLQ IDs, queue/group state, and cold completed queue names up front:

1. **Active jobs (`background/recovery/active.ts`):** restores persisted `StallConfig`/`DlqConfig` from `queue_state` first, then drains `active` rows in `RECOVERY_BATCH_SIZE = 10_000` batches from offset 0 (since each handled row leaves the active set). Drops orphan rows already in DLQ; deletes cron `preventOverlap` jobs for the scheduler to recreate; charges every other interrupted active job one attempt and one stall, requeueing or moving to DLQ (committing any `flow_failures` outbox record atomically with the DLQ move). Jobs returned cleanly while running (disconnect release, `MoveToWait`, `MoveToDelayed`, graceful drain) are already persisted as queued and do not hit Phase 1.
2. **Pending jobs (`background/recovery/pending.ts`):** paginates by `(priority DESC, run_at ASC, id ASC)`, probing SQLite only for referenced dependency IDs on each page. Single authoritative enqueue path for original pending rows and Phase 1 retries. Quarantines corrupt `depends_on` to DLQ; restores dedup mappings; parks unsatisfied dependencies in `waitingDeps` and explicit `waiting-children` rows without promoting them; checkpoints parents newly resolved during recovery while leaving already-checkpointed `waiting`/`prioritized`/`delayed` rows untouched.
3. **DLQ & queue state (`background/recovery/restore.ts`):** loads DLQ entries once; applies persisted `paused`, concurrency, and non-expired rate-limit policies directly to shards (deleting stale empty `queue_state` rows).
4. **Completed hot cache (`restore.ts`):** loads up to `maxCompletedJobs` rows into `completedJobs`/`completedJobsData` without populating `customIdMap`.
5. **Flow-failure repair & replay (`flowFailureRepair.ts`, `flowFailureRecovery.ts`):** repairs any stranded `waiting-children` parents whose DLQ child lacks an outbox row ([FlowProducer](./flow-producer.md#startup-repair-of-parents-stuck-by-older-versions)), then runs the worklist replay.

If any recovery, replay, or cron-restore step throws, constructor unwinding stops the write-buffer timer and partial services before rethrowing so the server fails fast before binding sockets.

## Periodic Tasks & Schedulers

| Handle | Default | Behavior |
| --- | --- | --- |
| `cleanupInterval` | `10 s` | Runs `cleanup(ctx)`, then `handleTaskSuccess('cleanup')`, then `runMonitoringChecks` |
| `timeoutScheduler` | exact deadline | Single min-heap `setTimeout` tracking earliest active `processingDeadline` |
| `depCheckInterval` | `30 s` | Safety fallback; skips if `pendingDepChecks.size === 0`, else `processPendingDependencies` |
| `stallCheckInterval` | `5 s` | Two-phase `checkStalledJobs(ctx)` (two consecutive cycles via `stalledCandidates`) |
| `dlqMaintenanceInterval` | `60 s` | Per-queue `processAutoRetry` + `purgeExpiredDlq` (isolated `try/catch` per queue) |
| `lockCheckInterval` | `5 s` | `checkExpiredLocks(getLockContext(ctx))` (shares `stallCheckMs`) |

All periodic timers use `safeInterval` ([Shared Timers & Durations](./shared-timers.md)) so periods above `2^31 - 1` ms re-arm instead of spinning.

### `JobTimeoutScheduler` (`background/timeouts.ts`)

Registers active jobs with a timeout in a min-heap keyed by `processingDeadline(job) = Math.ceil(startedAt + timeout)` (`src/domain/job/timeoutRule.ts`, shared with `Worker`; `0`/`NaN`/unset = none; non-safe-integer = `NEVER_DEADLINE`). Chunks delays above `2_147_483_647` ms without shifting the deadline; validates entry identity + `startedAt` so recycled IDs never inherit old timers. On expiry, fails the job with `FailureReason.Timeout`, recording `{ jobId, startedAt, token? }` synchronously inside the processing lock (`onClaim`) so late ACK/FAIL outcomes are classified cleanly as `already-finalized`. Failed transitions retry after `jobTimeoutCheckMs`.

### `cleanup(ctx)` (`cleanupTasks.ts`)

Runs sequentially on each tick:
1. Purge expired `removedResults` ([Core Queue Engine](./core-queue-engine.md#removed-result-retention)).
2. If `completedRetentionMs` is set, delete up to `1,000` oldest eligible completed jobs (`completedCleanup.ts`, SQLite or memory; memory scans `completedJobs` instead of full `jobIndex` and skips sorting when already ordered by `(completedAt, jobId)`) and emit `cleanup:completed-removed`.
3. Refresh per-shard delayed counters; compact primary priority queues and `GroupScheduler` secondary heaps (`compactSecondaryQueues(0.2)`) at `> 20%` tombstones.
4. Run maintenance sweeps:
   - **`recoverOrphanedProcessingEntries` (`orphanRecovery.ts`):** backstop for stall recovery. Recovers an active entry only when `startedAt !== null` (`0` eligible), queue stall detection is `enabled`, past `gracePeriod`, `now - max(startedAt, lastHeartbeat) > max(30 min, job.stallTimeout ?? stallInterval)`, and the job holds no unexpired lock of its current generation (`!(job.startedAt > lock.createdAt)`). Uses two-phase lock-free scan -> `handleStalledJob` under `shardLocks` then `processingLocks` with full recheck; `maxStalls: 0` is unlimited, positive `maxStalls` moves to DLQ at `stallCount + 1 >= maxStalls`, cron `preventOverlap` jobs are discarded.
   - **`cleanStaleWaitingDependencies`:** removes dependency-gated jobs older than 1 hour under the shard write lock (SQLite/buffer delete first, then reverse index, `jobIndex`, unique/custom ID, and `dependencyResults`).
   - **`cleanUniqueKeysAndGroups`:** trims `uniqueKeys` by half when a queue exceeds 1,000 entries (live `activeGroups` ownership is never trimmed).
   - **`cleanStalledCandidates` & `cleanOrphanedJobLocks`:** lock-free pruning of stale candidates and dead locks.
   - **`cleanOrphanedJobIndex`:** runs only when `jobIndex.size > 100_000`. Verifies queued entries under the shard write lock against `shard.queues`, `waitingDeps`, and `waitingChildren`; deletes missing `processing` entries only after confirming the identical location object twice across `ORPHAN_INDEX_CONFIRM_MS` (60 s) so in-flight ACK/FAIL transitions are never deleted mid-lock.
   - **`pruneEndedClientDeliveries`:** drops client ownership entries whose `jobIndex` no longer matches the active processing record (bounds `clientJobs`/`clientJobOwners` when ACK/FAIL arrives on a different pooled connection).
   - **`cleanEmptyQueues` (`emptyQueueCleanup.ts`):** preserves queues with queued, active, DLQ, waiting-deps, `waiting-children`, completed-only, non-default policy, or in-flight admission refcount (`pendingAdmissions > 0`). Reclaims empty heaps/group structures for completed/policy-only queues, and deletes durable state before unregistering fully unowned queues (emitting `queue:removed` after reconciliation; never prunes cumulative `perQueueMetrics`).

### `processPendingDependencies` & `runMonitoringChecks`

- **`processPendingDependencies` (`dependencyProcessor.ts`):** drains `pendingDepChecks`, checks shards in parallel under `shardLocks[i]` via reverse indexes, probes cold SQLite prerequisite IDs in 500-ID batches, checkpoints ready parents before removing edges, and notifies already-promoted parents even if a later storage call fails.
- **`runMonitoringChecks` (`monitoringChecks.ts`):** no-op without `dashboardEmit`. Checks `queue:idle` (lazy active-count snapshot invalidated after synchronous callbacks) and `worker:overloaded` using "since" duration timers; `server:memory-warning` and `storage:size-warning` use 90% re-arm hysteresis; `queue:threshold` re-arms immediately when `waiting < threshold`.

## Concurrency & Failure Invariants

- **Lock hierarchy:** `jobIndex -> completedJobs -> shards[N] -> processingShards[N]`. Stall, orphan, and lock-expiry sweeps all take `shardLocks` before `processingLocks` and re-validate job identity, lease identity/generation, and timestamps under both locks so overlapping sweeps transition a delivery at most once.
- **Lock retention difference:** lock expiry (`lockManager.ts`) and disconnect release (`clientTracking.ts`) delete `jobLocks`; stall detection and orphan recovery retain `jobLocks` as a stale-outcome guard (replaced on re-pull or pruned later).
- **Circuit breaker (log-only):** `taskErrorTracking` logs `CRITICAL` at `MAX_CONSECUTIVE_FAILURES = 5` without stopping the interval; the next clean run resets the counter.

## Configuration

`resolveQueueManagerConfig` validates the five interval periods at construction (finite ms `>= 1`, throwing `RangeError`/`TypeError` on `0`, negative, `NaN`, `Infinity`, `null`, or non-numbers):

| Option | Default | Effect |
| --- | --- | --- |
| `cleanupIntervalMs` | `10_000` | Cleanup + monitoring tick |
| `jobTimeoutCheckMs` | `5_000` | Retry delay after a failed timeout transition |
| `dependencyCheckMs` | `30_000` | Dependency-resolution safety fallback |
| `stallCheckMs` | `5_000` | Stall detection and lock-expiry sweep cadence |
| `dlqMaintenanceMs` | `60_000` | DLQ auto-retry and expiry cadence |
| `maxCompletedJobs` | `50_000` | Hot completed cache and Phase 3 recovery cap |
| `completedRetentionMs` | `null` | Optional completed-row age cleanup (max 1,000 rows/tick) |

Monitoring thresholds are read once per `QueueManager` via `readMonitoringThresholds()` (`0`, negative, or unreadable values warn and resolve to `0` = disabled; misread forms like `1e12`/`30s` throw `ConfigError`):

| Env var | Default | Effect |
| --- | --- | --- |
| `QUEUE_IDLE_THRESHOLD_MS` | `30000` | Emit `queue:idle` after idle duration (`0` disables) |
| `QUEUE_SIZE_THRESHOLD` | `0` | Emit `queue:threshold` at waiting count (re-arms `< threshold`) |
| `WORKER_OVERLOAD_THRESHOLD_MS` | `30000` | Emit `worker:overloaded` after sustained saturation |
| `MEMORY_WARNING_MB` | `0` | Emit `server:memory-warning` at heap MB (90% hysteresis) |
| `STORAGE_WARNING_MB` | `0` | Emit `storage:size-warning` at SQLite MB (90% hysteresis) |

Per-queue DLQ and stall settings live in [Dead Letter Queue](./dead-letter-queue.md) and [Concurrency & Locking](./concurrency-and-locking.md).

## Related Docs

- [Core Queue Engine](./core-queue-engine.md) · [Concurrency & Locking](./concurrency-and-locking.md) · [Persistence](./persistence.md)
- [FlowProducer](./flow-producer.md) · [Scheduler & Cron](./scheduler-and-cron.md) · [Dead Letter Queue](./dead-letter-queue.md)
- [Shared Timers & Durations](./shared-timers.md) · [Stats & Monitoring](./stats-and-monitoring.md) · [Configuration](./configuration.md)
