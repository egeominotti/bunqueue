# Job Lifecycle (push / pull / ack / fail)

> **Category:** Jobs · **Source:** `src/application/operations/push.ts`, `src/application/operations/pushBatch.ts`, `src/application/operations/pushAdmission.ts`, `src/application/operations/pull.ts`, `src/application/operations/pullStateTransition.ts`, `src/application/operations/pullFinalization.ts`, `src/application/operations/ack.ts`, `src/application/operations/ack/`, `src/application/operations/ackHelpers.ts`, `src/application/operations/ackResultWrites.ts`, `src/application/operations/jobStateTransitions.ts`, `src/application/dependencyCompletions.ts`, `src/domain/types/jobs/model.ts`, `src/domain/job/`, `src/domain/queue/waiterManager.ts`

## Purpose

This module implements the four primitive operations that move a job through its life: **push** (enqueue), **pull** (dequeue into processing), **ack** (complete), and **fail** (retry / DLQ) for the memory/SQLite engine. It is the lowest pure-logic layer beneath the TCP/HTTP servers and embedded SDK. The optional PostgreSQL server manager exposes the same transport contract through separate async, database-authoritative transaction modules; it does not insert `await` into these synchronous shard critical sections. See [PostgreSQL 17–19 Multi-Broker Persistence](./postgres-multibroker.md).

## Responsibilities & Scope

Owns:

- The state machine for a single job: `waiting`/`prioritized`/`delayed` → `active` → `completed` | `failed` (retry back to queue or `waiting-children`/DLQ). Timeline entries are appended at each transition (`Job.timeline`, capped at `MAX_TIMELINE_ENTRIES`).
- customId idempotency and uniqueKey deduplication at push time (`handleCustomId`, `handleDeduplication`).
- Routing a pushed job to either the shard's priority queue or `waitingDeps` (dependency gate).
- Retry decision (`canRetry`), backoff computation (`calculateBackoff`), and the terminal failure → DLQ handoff.
- `removeOnComplete` / `removeOnFail` cleanup and the `depCompletions` bookkeeping that keeps dependents unblockable after the parent job is dropped.
- Manual BullMQ-style transitions: `moveActiveToWait`, `changeWaitingDelay`, `moveToWaitingChildren`.
- The removal contract of `Cancel` (`job.remove()`): pending and completed jobs are removed, active and failed ones never (see "Removing a job" below).
- Long-poll worker waiting (`WaiterManager`).

Does NOT own:

- The priority-queue / heap data structures themselves: see [Data Structures](./data-structures.md).
- Shard ownership, locking primitives, and `releaseJobResources` mechanics: see [Core Queue Engine](./core-queue-engine.md) and [Concurrency & Locking](./concurrency-and-locking.md).
- Lock token creation/verification, stall sweeps, and timeout deadline scheduling: see [Worker Registry & Management](./workers-management.md) and [Background Tasks](./background-tasks.md). The `QueueManager` wraps these operations with lock verification and stall-retry recovery; the raw functions here are lock-agnostic.
- DLQ storage and retry policy: see [Dead Letter Queue](./dead-letter-queue.md).
- Dependency-graph processing after completion: see [FlowProducer & Job Dependencies](./flow-producer.md).
- Persistence batching / WAL: see [Persistence](./persistence.md).

## Dependencies

Internal:

- `src/domain/types/job.ts` is the stable facade: model types live in `src/domain/types/jobs/model.ts`, while creation, ids, locks, payload normalization, state predicates/backoff, and constants are split under `src/domain/job/`. The processing-timeout rule (`src/domain/job/timeoutRule.ts`: `processingDeadline`, `processingTimeoutDelay`) is imported directly, not through the facade, by the broker's timeout scheduler and the Worker ([Background Tasks](./background-tasks.md)).
- `src/domain/queue/shard.ts`: per-shard `getQueue`, `incrementQueued`/`decrementQueued`, `tryAcquireConcurrency`/`tryAcquireRateLimit`, `releaseJobResources`, `addToDlq`, `waitingDeps`/`waitingChildren`, `notify`/`notifyBatch`/`waitForJob` (delegated to `WaiterManager`). See [Core Queue Engine](./core-queue-engine.md).
- `src/domain/queue/waiterManager.ts`: long-poll notification fan-out.
- `src/shared/lock.ts`: `withWriteLock`, `RWLock`. See [Concurrency & Locking](./concurrency-and-locking.md).
- `src/shared/hash.ts`: `shardIndex`, `processingShardIndex`.
- `src/shared/lru.ts`: `SetLike` / `MapLike` (bounded `completedJobs`, `jobResults`, `customIdMap`).
- `src/application/dependencyCompletions.ts`: two-tier removed-completion
  tracker plus pin, unpin, and recovery reconciliation helpers.
- `src/infrastructure/persistence/sqlite.ts`: `insertJob`, `insertJobsBatch`, `markActive`, `markActiveBatch`, `markCompleted`, `markCompletedBatch`, `updateForRetry`, `storeResult`, `saveDlqEntry`, `deleteJob`. See [Persistence](./persistence.md).
- `src/application/latencyTracker.ts`, `src/application/throughputTracker.ts`: observability counters.

External / runtime: Bun APIs (`Bun.nanoseconds()` for latency, `Bun.randomUUIDv7()` for `generateJobId` and `generateLockToken`), plus `safeTimeout` for waiter timeouts and SQLite via the storage layer.

## Public Interface

Exported operation functions (real signatures):

```ts
// push.ts
export async function pushJob(queue: string, input: JobInput, ctx: PushContext): Promise<Job>;

// pushBatch.ts (re-exported by push.ts)
export async function pushJobBatch(
  queue: string,
  inputs: JobInput[],
  ctx: PushContext
): Promise<JobId[]>;

// pull.ts
export async function pullJob(
  queue: string,
  timeoutMs: number,
  ctx: PullContext,
  signal?: AbortSignal,
  groupOptions?: GroupPullOptions,
  pullFilter?: PullFilterOptions,
  processedBy?: string
): Promise<Job | null>;
export async function pullJobBatch(
  queue: string,
  count: number,
  timeoutMs: number,
  ctx: PullContext,
  options?: PullRequestOptions // { signal?, group?, pullFilter?, processedBy? }
): Promise<Job[]>;

// ack/completion.ts, ack/failure.ts, ack/batch.ts
export async function ackJob(
  jobId: JobId,
  result: unknown,
  ctx: AckContext,
  options?: CompletionOptions
): Promise<boolean>;
export async function failJob(
  jobId: JobId,
  error: string | undefined,
  ctx: AckContext,
  options?: FailJobOptions
): Promise<void>;
export async function ackJobBatch(
  jobIds: JobId[],
  ctx: AckContext,
  leaseTokens?: Array<string | undefined>
): Promise<boolean[]>;
export async function ackJobBatchWithResults(
  items: Array<{ id: JobId; result: unknown; token?: string } & CompletionOptions>,
  ctx: AckContext
): Promise<boolean[]>;

// jobStateTransitions.ts
export async function moveActiveToWait(jobId: JobId, ctx: JobManagementContext): Promise<boolean>;
export async function changeWaitingDelay(
  jobId: JobId,
  delay: number,
  ctx: JobManagementContext
): Promise<boolean>;
export async function moveToWaitingChildren(
  jobId: JobId,
  ctx: JobManagementContext
): Promise<boolean>;
```

Exported context interfaces: `PushContext` (`pushContext.ts`, re-exported by `push.ts`), `PullContext`
(`pullStateTransition.ts`, re-exported by `pull.ts`), `AckContext` (`src/application/types/ack.ts:13-54`, re-exported by the `ack.ts` facade),
plus the batch helpers `ExtractedJob`/`BatchContext`/`FinalizeContext` and
`groupByProcShard`/`extractJobs`/`groupByQueueShard`/`releaseResources`/
`finalizeBatchAck` in `ackHelpers.ts`.

`isTimedOut(job, now)` follows `processingDeadline` (`src/domain/job/timeoutRule.ts`): an absent, `0` or NaN `timeout` never times out, a fractional deadline rounds up, and the deadline itself is due, exactly as the timeout scheduler fails jobs. Direct `QueueManager.pull`/`pullWithLock`/`pullBatch`/`pullBatchWithLock` use `pullTimeoutArgument`: numeric strings are converted; negative, NaN and non-number values mean no wait. Positive waits above 60,000 ms are honored, and Infinity waits until delivery or signal abort. TCP/HTTP `PULL`/`PULLB` instead require a finite timeout in 0..60,000 ms before claiming anything.

Job-type helpers re-exported from the `src/domain/types/job.ts` facade: `createJob`, `generateJobId`, `jobId`, `calculateBackoff`, `canRetry`, `isReady`, `isDelayed`, `isExpired`, `isTimedOut`, `normalizeStacktrace`, `createJobLock`, `renewLock`, `isLockExpired`, and the `JobState` const enum.

TCP commands handled (routed in `src/infrastructure/server/handler-routes/jobs.ts:51-76`): **`PUSH`**, **`PUSHB`**, **`PUSHF`**, **`PULL`**, **`PULLB`**, **`ACK`**, **`ACKB`**, **`FAIL`**. The batch commands (`PUSHB`/`PULLB`/`ACKB`) map to `pushJobBatch`/`pullJobBatch`/`ackJobBatch`(`WithResults`).

Events broadcast (`EventType` values): `pushed`, `pulled`, `completed`, `failed`, `retried`, `duplicated`, `waiting` (from `moveActiveToWait`), `waiting-children` (from `moveToWaitingChildren`), `removed` (from `cancelJob`/`removeCompletedJob`). Dashboard-only events: `job:waiting-children`, `job:expired`, `job:deduplicated`, `batch:pushed`, `batch:pulled`, `dlq:added`, `flow:failed`, `flow:completed`, `ratelimit:rejected`, `concurrency:rejected`.

## Data Models

See [data-model](../data-model.md) for full definitions. The central shape is `Job` (`src/domain/types/jobs/model.ts:43-99`). Most relevant fields for the lifecycle:

- Scheduling: `runAt` (createdAt + delay; also the next-retry timestamp), `startedAt`, `completedAt`.
- Attribution: `processedBy?: string`, stamped at the `active` transition (omitted when never claimed, zero RAM overhead on `CompactJob.prototype`, persisted in SQLite `extended_options` and PostgreSQL `payload` with zero schema migration).
- Retry: `attempts`, `maxAttempts` (default `3`), `backoff` (default `1000` ms), `backoffConfig` (`{ type; delay; maxDelay? }`: `'fixed'` is fixed, any other type, such as `'exponential'`, `'linear'` or BullMQ's `'custom'`, runs as exponential, as on 2.9.10).
- Lifetime: `ttl`, `timeout`, `removeOnComplete`, `removeOnFail`.
- Dedup / identity: `uniqueKey`, `customId`.
- Dependencies / flow: `dependsOn`, `parentId`, `failParentOnFailure`, `removeDependencyOnFailure`, `ignoreDependencyOnFailure`, `continueParentOnFailure`.
- Failure: `stacktrace` (capped at `stackTraceLimit`, default `10`).
- `timeline: JobTimelineEntry[]`: capped at `MAX_TIMELINE_ENTRIES = 20` and persisted as a MessagePack BLOB on lifecycle transitions, so it survives SQLite recovery.

`JobInput` (`src/domain/types/jobs/model.ts:97-144`) is the wire/SDK input; `createJob` (`src/domain/job/create.ts:112-158`) fills defaults from `JOB_DEFAULTS` (`src/domain/job/constants.ts:5-13`). Note `removeOnComplete`/`removeOnFail` are coerced via `toBoolean` because the wire boundary is not runtime-type-safe (#90, `src/domain/job/create.ts`). Every public admission path (TCP/HTTP, flows, embedded `Queue.add`/`addBulk`, cron templates) first runs the shared `validateJobOptions` ([Job Options Validation](./job-options-validation.md)), which refuses only what cannot run, so every option value 2.9.10 ran is admitted. `createJob` first applies `normalizeJobInput` (`src/domain/job/optionNormalize.ts`, also applied by `QueueManager.push/pushBatch` and the PostgreSQL engine): a numeric string is its number, `maxAttempts` 0 is stored as 1 (it runs once, as on 2.9.10) and a fraction rounds up (so the attempts made never exceed `maxAttempts`), `maxAttempts` above 2,147,483,647 or Infinity is that maximum, and `delay`/`timeout`/`ttl`/`dedup.ttl`/`debounceTtl`/`repeat.every` beyond `MAX_JOB_DURATION_MS` (4.32e15 ms) are clamped. `createJob` still defends internal callers and stored rows: `parseBackoff` turns the object form of `backoff` into `backoffConfig` and keeps `maxDelay` only when it is a finite number in `0..MAX_BACKOFF_DELAY` (24 h), and a NaN or non-number `timestamp`, `delay`, `backoff`/`backoff.delay`, `priority` or `maxAttempts` falls back to now, no delay or the default, so no NaN reaches a `NOT NULL` SQLite column (the write buffer would drop the row). A `null` backoff is treated as absent. A negative `delay` is accepted by the validator and kept as on 2.9.10: `runAt = createdAt + jobRunDelay(delay)` (`src/domain/job/options.ts`, bounded to ±`MAX_JOB_DURATION_MS`), a run time in the past, so the job is created `waiting` (never `delayed`) and stays out of the delayed index. Among equal-priority FIFO jobs, earlier `runAt` values go first; priority and LIFO ordering still apply. `ChangeDelay`/`MoveToDelayed` keep a negative delay the same way (`runAt = now + delay`).

`JobState` enum values: `waiting`, `prioritized`, `delayed`, `active`, `completed`, `failed` (`src/domain/types/jobs/model.ts:6-13`). The additional logical states `waiting-children` (dependency gate) and `paused` (queue-level) are represented via shard membership (`waitingDeps`/`waitingChildren`) and `QueueState.paused`, not the enum.

## Business Logic / Control Flow

### PUSH (`pushJob`, `src/application/operations/push.ts`)

Before single or batch admission begins, the manager reference-counts the
target queue as pending and registers its name. The count is installed before
registration callbacks and remains nonzero across asynchronous lock waits;
`finally` releases it on every success or error path. This transient ownership
prevents the periodic empty-queue sweep from unregistering a queue between its
name becoming visible and its first job being published. If `obliterate`
linearizes while the count is nonzero, it records a queue tombstone. The final
release keeps a post-obliterate admission that really published state, or
unregisters the name immediately when obliteration removed the complete
admission.

1. Compute `idx = shardIndex(queue)` and acquire every target, custom-ID owner,
   and parent shard write lock required by the request in ascending order.
2. **Inspect custom-ID idempotency** (`handleCustomId`, `customId.ts`). Checks
   `customIdMap` and falls back to authoritative `jobIndex` lookup when an entry
   was evicted from the bounded `customIdMap` LRU (50,000 default), returning
   any live queued, `waiting-children`, or active generation idempotently.
   The lookup includes jobs manually parked in `waiting-children`. A retry
   returns the original generation with its original payload and queue position.
   SQLite records an explicit manual park alongside the job options. Linking
   a completed child preserves that park across restart. Linking an unfinished
   child transfers the parent to dependency tracking. A parent already blocked
   on a different prerequisite keeps every link, including the wake-up edge
   for a newly attached child that may subsequently be retried.
   PostgreSQL uses separate locked database checks;
   see [Deduplication & Unique Jobs](./deduplication-and-unique.md). Reusing a completed, DLQ, or
   payload-free dependency-completion generation produces a retirement plan;
   it does not delete the old generation yet. When a completed generation has
   left the bounded hot cache, the lookup consults SQLite so its row and stale
   result are still retired atomically.
3. Create the candidate job, then inspect unique-key deduplication
   (`pushDeduplication.ts`). Default/extend suppression returns the existing id.
   Replace records the exact pending or active owner without changing heap,
   index, counter, or key ownership.
4. Prepare the candidate's initial state and any removed-completion pins without
   publishing them (`pushInsert.ts`). A normal candidate is
   `waiting`/`prioritized`/`delayed`, while an unresolved dependency candidate
   is `waiting-children`. A `parentId` also prepares the child/parent topology.
5. **Commit persistence or buffer ownership before visibility.** Every
   storage-backed candidate enters either the immediate durable transaction or
   the `WriteBuffer` before RAM publication. Terminal-ID retirement, completion
   pin, dedup replacement, active-key transfer, and parent links use the
   matching SQLite admission transaction. Terminal cleanup (`jobs`, result, DLQ,
   dependency-completion and flow-failure rows), completion pins, the candidate
   insert, and parent updates commit together where applicable. If SQLite
   rejects the transaction, including `SQLITE_FULL`, the old generation and all
   RAM structures remain unchanged and the candidate is neither queryable nor
   executable.
6. Publish the committed plan to RAM: retire the old custom-ID generation and
   its result/log ownership, transfer dedup ownership, install dependency
   pins/edges, insert into the heap or wait set, update `jobIndex` and counters,
   then notify the queue. This
   publication contains no expected throwing persistence operation. The
   dashboard `job:waiting-children` callback runs only after the complete
   single, accepted batch prefix, or flow graph is persisted and published; a
   reentrant `obliterate` therefore cannot be followed by a buffered or RAM-only
   tail. Dashboard errors remain guarded from the client result.
7. Plain non-durable inserts keep the throughput path by entering the normal
   10 ms `WriteBuffer` before publication; durable inserts bypass that buffer.
   Only accepted jobs increment push telemetry and emit `pushed`.

`pushJobBatch` lives in `src/application/operations/pushBatch.ts` and preserves
ordered accepted-prefix semantics. Each item completes the same admission
sequence before the next item begins. If item N is rejected, items before N
remain accepted and recoverable according to their durability mode; item N and
all later items remain absent. A rejection of the first durable item therefore
leaves no phantom batch in either Embedded or TCP mode.

Pending batch persistence keeps the append-only array fast path for ordinary
jobs. The first in-batch deduplication replacement lazily builds a job-ID index;
later replacements tombstone and remove their superseded pending rows from that
index in O(1), while the surviving rows retain accepted order. Building the
index once plus the final tombstone filter makes this bookkeeping O(n) instead
of repeatedly scanning and splicing the pending array. The persisted and
notified counts exclude tombstones. `test/push-batch-dedup-index.test.ts` covers
reverse-order replacements and verifies the surviving generations after an
SQLite restart.

### PULL (`pullJob`, `pull.ts`)

1. `deadline = timeoutMs > 0 ? now + timeoutMs : 0`. Loop:
2. `tryPullFromShard` under `shardLocks[idx]` returns `null` if the queue is
   paused, then delegates selection to `tryDequeueNextJob`
   (`pullStateTransition.ts`).
3. `tryDequeueNextJob` inspects jobs in priority order. Expired entries are
   discarded exactly once from persistence, the heap, counters, and `jobIndex`.
   On non-grouped queues, delayed jobs (`!isReady(job, now)`) are moved into
   `scan.parked` (`pullStateTransition.ts:125-130`) while the scan looks for
   eligible work; grouped queues instead delegate candidate selection and
   group eligibility to `shard.peekGroupCandidate` (`GroupScheduler.peek`,
   `pullStateTransition.ts:91-96`) without parking into `scan.parked`.
   Capacity is consumed only after an eligible job is found, under that
   candidate's id. The queue
   pop, processing insert, and `jobIndex` flip remain in the same synchronous
   shard critical section. A guard checks that the popped job is the candidate
   that took the slots: should they ever differ (peek and pop agree under the
   lock), the candidate's slots are released, the popped job, never checked for
   expiry, readiness or limits, goes back to the queue with its counters
   untouched, the pull stops and the mismatch is logged
   (`test/pull-dequeue-candidate-guard.test.ts`).
4. A single pull creates one scratch and restores its parked jobs in `finally`.
   A batch shares one scratch across all requested jobs and restores it once
   after the entire batch. Readiness cannot change inside that synchronous
   critical section: `now` is fixed and the active-group set only grows.
   Consequently the batch cost is `O((k + b) log n)`, rather than repeatedly
   paying `O(k log n)` for each of the `b` delivered jobs. `nextRunAt` retains
   the minimum deadline across every parked delayed job so long-poll wake-up
   semantics remain unchanged.
   Idle shortcut: when a non-grouped scan visits every job and finds none due
   (`Shard.markExhausted`), the next `tryDequeueNextJob` first asks
   `Shard.idleRunAt(queue, now)`. If no job can be ready or expired at `now`, it
   stops with the earliest `runAt` as `nextRunAt`, which is what parking every job
   would have produced, without touching the heap; otherwise the scan runs as
   above. A queue holding only future jobs therefore costs `O(1)` amortized per
   idle poll instead of `O(n log n)` (`DueTracker`, see
   [Data Structures](./data-structures.md)). Filtered pulls (`minWaitMs > 0`,
   `minWaiting > 0`, or non-empty `tags`, validated by
   `src/domain/types/pullFilter.ts` and checked via
   `src/application/operations/pullFilter.ts`) never call `Shard.markExhausted`
   and skip non-empty `idleRunAt` when `tags` is active, so skipping young,
   below-threshold, or capability-mismatched jobs never hides ready work from
   other workers. In grouped queues, `GroupScheduler.peek`
   (`groupSchedulerPeek.ts`, `peekPlainCandidate` / `peekFilteredPlain`) scans
   plain jobs without demoting ready-but-ineligible entries and checks each
   group lane head so a young or tag-mismatched head blocks later jobs in the
   same group while allowing matching groups to run.
5. Worker attribution (`job.processedBy`): before calling `pullJob`/`pullJobBatch`,
   `QueueManagerDelivery` resolves `processedBy` with precedence: explicit trimmed
   `workerName` -> else on locked pulls `workerManager.get(owner)?.name ?? owner`
   -> else `undefined` on anonymous lockless pulls. Inside `tryDequeueNextJob`,
   `recordPreviousProcessedBy(dequeued)` snapshots any prior attribution, stamps
   `dequeued.processedBy` when defined, and attaches `worker` to the new `active`
   `JobTimelineEntry`. `finalizeProcessing` in `pullFinalization.ts` uses
   `storage.markActive(job.id, startedAt, timeline, job)` (updating `extended_options`
   when `processedBy` is defined; non-fatal on error because in-memory is source of
   truth), bumps counters, broadcasts `pulled`, and clears the rollback snapshot. It
   returns `false` when a management operation claimed the job before handoff.
   `processedBy` is preserved across `completed` and `failed`/DLQ and overwritten
   when a subsequent worker claims a retried or requeued job.
6. If no job and deadline not reached, `await shard.waitForJob(queue, wait)`
   and loop; otherwise return `null`. `wait` is `remaining`, shortened to
   `max(1, nextRunAt - now)` only when that run time matures before the deadline:
   a NaN, infinite or far `nextRunAt` (a corrupt or legacy row) waits for a
   notification or the deadline instead of re-polling every ~1 ms. Readiness is
   `isReady(job) = !(runAt > now)`, the complement of `isDelayed`, so a NaN run
   time is due rather than reported `waiting` and never pulled; in a
   group-scheduled queue it used to loop forever inside one synchronous pull.

`pullJobBatch` pulls up to `count` jobs in one shard lock, acquiring exactly one
rate-limit and concurrency slot per selected job. A blocked or delayed entry
consumes neither. If a limiter stops a partially filled batch, every parked job
is still restored by the outer `finally`; `finalizeProcessingBatch` returns only
the jobs actually delivered. Those survivors are packed before the SQLite
critical section and persisted by one `markActiveBatch` transaction. On a batch
failure SQLite rolls back every row, then the application retries each scalar
`markActive`; scalar errors remain non-fatal, preserving the historical
in-memory-authoritative delivery contract.

**Safety net:** if `finalizeProcessing` throws, `requeueJob`
(`pullStateTransition.ts`) restores the job with the same observer-atomicity
rule in reverse, including restoring the pre-claim `processedBy` via
`restorePreviousProcessedBy(job)` and persisting it through `markReleased(job)`.
It skips entirely if a management operation already claimed
the job. Lock order shard → processing matches the documented hierarchy.

### ACK (`ackJob`, `src/application/operations/ack/completion.ts:11-95`)

1. Under `processingLocks[procIdx]`, remove the job from `processingShards`; if absent, return `false` (`ack/completion.ts:26`). `ackJob` never throws for missing jobs: `QueueManagerAck.ack` (`queue-manager/ack.ts:31-46,218-220`) inspects `false`, checks retired-generation and stall-retried recovery, and only then throws `Job not found or not in processing state: <id>`.
2. Under `shardLocks[idx]`, verify `jobIndex` still records `{ type: 'processing', queueName: job.queue }`, then call `releaseJobResources(queue, uniqueKey, groupId, job.id)` to free the concurrency slot/group and release the unique key only if this job generation still owns it (if ownership was lost to obliterate, return `false` at `:40`).
3. Release `customId` from `customIdMap` so it can be reused.
4. If `!(job.removeOnComplete || options.removeOnComplete === true)` (`ack/completion.ts:46`): set `completedAt`, append `completed` timeline, add
   to `completedJobs` + `completedJobsData`, store a defined result together
   with its queue in the paired bounded `jobResultQueues` ownership index, set
   `jobIndex` to completed, and persist the completed row. If
   `job.removeOnComplete || options.removeOnComplete === true`: `commitRemovedCompletion` atomically deletes the
   jobs/result rows and inserts a payload-free `dependency_completions` record.
   It is marked `pinned` when a reverse waiter exists; otherwise it enters the
   bounded recent FIFO. Only after commit does the matching in-memory marker
   become visible. The job remains absent from Job/state/result/completed
   queries. Its result is then recorded in memory only (`removedResults`, 60 s
   and 1,000 records by default), where the completion lookup (WaitJob, the
   wait readers) finds it until the record expires or is dropped (see
   [Core Queue Engine](./core-queue-engine.md#removed-result-retention)); the
   batch ACK and the stall-retried late ACK record it the same way.
5. Bump counters, broadcast `completed`, call `onJobCompleted` (dependency processing), and re-schedule repeatable jobs via `onRepeat` if under `repeat.limit`. `onJobCompleted` also deletes the job's parent-side `flow_failures` rows and checks whether a flow parent now has every child completed (the dashboard `flow:completed` event); that check reads the job just retained in `completedJobsData` and reloads it through `getJob` only when it is not there.

### FAIL (`failJob`, `src/application/operations/ack/failure.ts:44-153`)

1. Extract from `processingShards` (throws `Job not found or not in processing state: <id>` if absent at `:61` or if `jobIndex` ownership is lost before the shard lock at `:86`).
2. `attempts++`; if a `stack` is supplied, store `normalizeStacktrace(stack, stackTraceLimit)` BEFORE branching so both a retry and a DLQ entry carry it (#74, `ack/failure.ts:64`). Append `failed` timeline entry.
3. Under `shardLocks[idx]`, `releaseJobResources`, then branch:
   - **Retry** (`!unrecoverable && canRetry(job)`, i.e. `attempts < maxAttempts`): `runAt = computeRetryRunAt(job, now)` (`now + calculateBackoff(job)` when positive, or `Math.min(job.runAt, now)` when zero so zero-backoff retries preserve FIFO head order ahead of newer waiting siblings on both SQLite and PostgreSQL), push back to queue, `incrementQueued(..., job.runAt > now, ...)` (so zero-backoff retries are counted as immediately waiting rather than delayed), `storage.updateForRetry`, set `wasRetried`. Appends a `waiting` timeline entry for the next attempt.
   - **removeOnFail** (`job.removeOnFail || options.removeOnFail === true`, `ack/failure.ts:103-113`): delete from index, call `storage.commitFailedJob(jobId, null, flowFailure)` (`:105`), bump `totalFailed`, release `customId`.
   - **Terminal → DLQ** (`moveFailedJobToDlq`, `ack/failure.ts:16-42`): `addToDlq(job, failureReason ?? FailureReason.MaxAttemptsExceeded, error ?? null)` (`:122`; timeouts pass `FailureReason.Timeout`), set `jobIndex` to `dlq`, atomically commit the DLQ row plus job-row removal (and any flow-failure outbox record) via `commitFailedJob(jobId, entry, flowFailure)`, bump `totalFailed`, emit `dlq:added` (+ `flow:failed` if `parentId`).
4. Broadcast `failed`; if retried, also broadcast `retried` (`EventType.Retried`, `prev: 'failed'`).
5. Flow propagation when NOT retried (`applyChildFailurePolicy`, `flowChildFailure.ts`): `failParentOnFailure` → `onChildTerminalFailure`; `removeDependencyOnFailure`/`ignoreDependencyOnFailure`/`continueParentOnFailure` → `onChildDependencyOption`. Lock expiry, stall detection and startup recovery reuse the same record and callbacks when they exhaust a flow child ([Flow Producer](./flow-producer.md#failure-policies-and-recovery)).

`Discard` reaches the same terminal state from waiting or active work. Its
DLQ insert and live-row deletion remain synchronous while the destination shard
lock is held, so a concurrent `RemoveDlqJob` cannot delete the visible entry
before a late SQLite insert. Selective permanent removal then transitions
`failed` to absent without retrying and releases terminal indexes, custom-ID,
dependency-result, result/log, and parent flow-failure ownership.

`calculateBackoff`, `preserveReadyRunAt`, and `computeRetryRunAt` (`src/domain/job/state.ts`): fixed = `delay * (0.8 + rand*0.4)` (±20% jitter); exponential / default = `base * 2^attempts * (0.5 + rand)` (±50% jitter), capped at `backoffConfig.maxDelay ?? DEFAULT_MAX_BACKOFF` (1 h). It always returns a finite delay >= 0: a zero base is `0` for any attempt count (no `0 * 2^1024 = NaN`), the exponent is capped at 1023, a NaN, negative or missing base uses the 1000 ms default, and an invalid stored `maxDelay` falls back to the 1-hour cap. `preserveReadyRunAt(runAt, now)` keeps `Math.min(runAt, now)` for finite timestamps (falling back to `now` otherwise) so returning an active job to ready waiting never pushes it behind newer waiting siblings. `computeRetryRunAt(job, now)` applies `now + delay` when `delay > 0` and delegates to `preserveReadyRunAt(job.runAt, now)` when `delay === 0` across retry, stall detection, SQLite startup recovery, and PostgreSQL retry/expired-lease recovery (`test/repro-zero-backoff-fifo-recovery.test.ts`, `test/repro-postgres-zero-backoff-fifo-recovery.test.ts`). The same cap governs stall retries. The processor `DelayedError` re-delay (`calculateDelayedErrorDelay`, same file) uses the base delay without growth or jitter (a non-positive or `NaN` base falls back to `1000`), capped at a positive finite `maxDelay`, else `DEFAULT_MAX_BACKOFF`: a `maxDelay` of `0` does not apply there, so a job that keeps throwing `DelayedError` never re-runs without a wait. `maxDelay` is carried into repeat successors (`buildRepeatSuccessor` copies `backoffConfig`) and cron-spawned jobs (`CronJobOptions.backoff`).

### Batch ack (`ackHelpers.ts`, `ackResultWrites.ts`)

`ackJobBatch`/`ackJobBatchWithResults` short-circuit to parallel per-job
`ackJob` for ≤4 ids. Larger batches: `groupByProcShard` → `extractJobs` (one
lock per processing shard, parallel) → `groupByQueueShard` →
`releaseResources` (one lock per queue shard) → `finalizeBatchAck`.
Both paths return one extraction boolean per input position. `QueueManagerAck`
classifies every `false` only after the processing lock: an exact retired
timeout/cron generation becomes `ignored`, while an arbitrary missing job or
wrong token remains an error. Positional evidence prevents duplicate job IDs
from hiding which generation was retired.
`removeOnComplete` entries use the same delete-plus-proof transaction in both
optimized variants, including result-bearing ACKB. For retained jobs,
`jobResults.set` and its queue owner happen before `completedJobs.add`, so a
live dependent never observes completion before its in-memory result. When every extracted job is
retained and no defined result must be stored, `finalizeBatchAck` precomputes
the capped completion timelines and commits all rows through one
`markCompletedBatch` transaction. A failed batch rolls back before the original
scalar loop runs. A retained batch with a defined result keeps the per-job write
order but not the per-job commits: `batchedCompletionWriter`
(`src/application/operations/ackResultWrites.ts`) first runs, through
`SqliteStorage.commitCompletionWrites`, the same `insertResult` and `completeJob`
statements with the same arguments and in the same order inside one transaction,
stops at the first throw as the scalar loop would and commits the writes that
succeeded (what their autocommits kept). The unchanged loop then settles each
`storeResult`/`markCompleted` call through `settleCompletionWrite`, the scalar
`safeWrite` with the recorded success or error, so the job index, memory sets,
disk-full state, and storage logs stay identical to scalar execution. Single-job
`ackJob` (`src/application/operations/ack/completion.ts`) uses the same
`commitCompletionWrites` + `settleCompletionWrite` path when a defined result is
present (falling back to scalar writes for buffered jobs or closed/in-transaction
databases), and `onJobCompleted`/`onJobFailed` route through `clearFlowFailures`
so open-database jobs without flow failures skip unnecessary `DELETE FROM
flow_failures` writes.
disk-full state and logs end exactly as with scalar writes (pinned by
`test/repro-write-path-faults.test.ts` and its 2.9.11 fixture). A job still in the
write buffer, a closed database, an open transaction, a failed `BEGIN`/`COMMIT` or a transaction
SQLite rolled back itself makes it write nothing and run the scalar writes.
Batches with any removal keep the existing per-job ordering and transaction
boundaries.

### Manual transitions (`jobStateTransitions.ts`)

`moveActiveToWait` (`:17`): processing → queue (`runAt = preserveReadyRunAt(job.runAt, now)` so aborted mid-pull returns, unstarted worker-close releases, and manual active-to-wait transitions keep FIFO head order ahead of newer waiting siblings without ever turning the job delayed, `startedAt = null`, release resources, push, persist via `updateRunAt`, broadcast `waiting` prev `active`). Persisting the transition prevents restart recovery from misclassifying the manually requeued job as an interrupted active attempt.
`changeWaitingDelay` (`:69`) updates `runAt` in place.
`moveToWaitingChildren` (`:99`) parks processing work in
`shard.waitingChildren`. Every management claim of active work also releases
the lease and client ownership through `releaseClaimedJobOwnership`.

### Removing a job (`Cancel`)

`Cancel` (embedded `QueueManager.cancel`, TCP `Cancel`, HTTP `DELETE /jobs/:id`,
`job.remove()`, `queue.removeAsync()`, MCP `cancel_job`, cloud `job:cancel`)
removes a pending job (`waiting`, `prioritized`, `delayed`, `waiting-children`)
and, since issue #155, a completed one. An active or a failed job is never removed
by it: a running processor owns the active lease, and a failed job leaves through
the DLQ commands.

Removing a completed job produces exactly the state `removeOnComplete` would have
produced when it completed: the `jobs` row, its `job_results` row and every
in-memory projection are deleted in one SQLite transaction that also writes the
payload-free `dependency_completions` proof with the original completion time
(pinned while a dependent waits), so a crash can neither resurrect the job nor
lose the proof, and dependents keep resolving. Live dependency consumers keep the
result through `dependencyResults`, as for a removeOnComplete dependency. A
`removed` event with `prev: 'completed'` is broadcast. The control flow is in
[Job Queries & Queue Control](./job-queries-and-control.md#canceljob-jobcancelts-completedremovalts).

Cancel also drops the memory-only retained result of a job removed on completion
under that ID (`removedResults`), so `job.remove()` makes such a result gone too;
the job itself does not exist, so the reply stays the not-found one below and
clients resolve. The drop happens twice: before the removal (`QueueManager.cancel`)
and again whenever the outcome reports the job missing (`cancelWithOutcome` calls
the port's optional `forgetRemovedResult` right after the state read reads
`unknown`). The second drop covers an active job whose own ACK
(`removeOnComplete`) lands between the refused Cancel and the state read: that ACK
records the result again, and a Cancel that answers "not found" must not leave it
behind (`test/repro-cancel-ack-race-removed-result.test.ts`). A Cancel that names a
state (active, failed) keeps the result of a later completion.

When nothing was removed, the reply names why (`domain/job/cancellation.ts`): a
missing job keeps the legacy `Job not found or cannot be cancelled` (external SDKs
match its "not found"), an existing one answers `Job cannot be cancelled: not in
queue (current state: <state>)`: never "not found", so external SDKs keep raising,
and "not in queue" keeps bunqueue-mcp 2.9.13 reporting `success: false` instead of
a tool error. Awaited client removals resolve for a missing job (idempotent
cleanup, as in BullMQ) and reject for a refused one; see
[Client SDK: Queue](./client-queue-sdk.md). `cancelWithOutcome` reads
`getJobState` after a refusal and retries Cancel only when that state is one Cancel
removes and differs from the state read after the previous refusal: a job that
moved between the refusal and the read (an active job that completed) is removed by
the retry, a non-removable refusal (active, failed) stops after the first attempt,
a stable refusal of a removable state stops after the second, and no Cancel makes
more than `MAX_CANCEL_ATTEMPTS` (3) attempts. Every attempt targets the job ID, not
a generation: if the job leaves (completed with `removeOnComplete`, for instance)
and a new job is added under the same custom ID while a Cancel is in flight, the
retry can remove the new job, exactly as a Cancel sent a moment later would.

Removing a job deletes its row, its result and its in-memory projections, not the
events already recorded about it. PostgreSQL's bounded per-queue event journal
(`bunqueue_events`) keeps those entries, for example the `completed` event with
the return value, until retention (`maxQueueEvents`, `trimEvents`, `obliterate`)
trims them, while SQLite persists only the bounded per-queue count in
`queue_event_counts`, exactly as for a `removeOnComplete` job.

On PostgreSQL, `cancelPostgresJob` removes a completed row the same way, except
that the result does not survive either: the row, its logs and its dependency
edges are deleted, and the `bunqueue_completions` tombstone stays with the
original completion time and a `NULL` result (read back as `undefined`), as
payload-free dependency evidence. The `removed` event it records carries no job
(only ID, queue, `state: 'completed'` and the removal flag), so the removal writes no
new copy of the payload. PostgreSQL also refuses a pending job that a live job
depends on (a protected producer, see
[PostgreSQL multi-broker](./postgres-multibroker.md)): memory and SQLite remove it.
The state read after that refusal is the pending state itself, so the reply is, for
example, `Job cannot be cancelled: not in queue (current state: waiting)` after
two attempts, and an awaited removal rejects with it.

## Concurrency & Locking

Locks are per-shard `RWLock`s acquired via `withWriteLock` (or `withPushWriteLocks` for push):

- `pushJob` / `pushJobBatch`: uses `withPushWriteLocks` (`pushLocks.ts:41-69`), which acquires `customIdLock` (when any input has `customId` or a parent link) and nests ascending `shardLocks` (target shard plus any terminal custom-ID or parent shard). SQLite persistence or `WriteBuffer` enqueueing runs inside those locks before RAM publication (`pushAdmission.ts:66-144`, `push.ts:104-138`, `pushBatch.ts`); for standard durable batches (`durable: true`, no customId/uniqueKey/dedup/dependsOn/group/parent), `tryAdmitStandardDurableBatch` commits the entire batch in one atomic `insertJobsBatch(jobs, true)` transaction before publishing to RAM so a persistence failure leaves zero RAM state. Dependency-pin release, counters, and broadcasts run after release (`push.ts:140-168`).
- `pullJob`: `shardLocks[idx]` owns the synchronous queue → processing
  transition; persistence and delivery bookkeeping run after release.
- `ackJob` / `failJob`: sequential, non-nested locks: `processingLocks[procIdx]` (extract) released, then `shardLocks[idx]` (release resources / requeue / DLQ).

Batch ack acquires each processing-shard lock and each queue-shard lock at most once, in parallel across distinct shards (`O(shards)` not `O(n)`, `src/application/operations/ack/batch.ts:41-100`).

Lock-token verification and stall-retry recovery live in
`queue-manager/ack.ts`; the shared `assertLeaseToken` generation check lives in
`queue-manager/delivery.ts`. Whenever a lease record exists, ACK, FAIL, both
ACKB forms, and active manual moves require its exact token in embedded and TCP
mode. Batch ownership is preflighted before the first extraction. An expired
but still-current token is accepted (#101), while a token from an older
processing generation is rejected. With no lease, an administrative active
transition remains valid. `WaiterManager` partitions waiters by queue into `immediate` (unfiltered) and
`deferred` (`minWaitMs > 0`, `minWaiting > 0`, or non-empty `tags`) lanes,
tracks active counts in O(1), and consumes entries through head cursors.
`notifyQueue` always wakes `immediate` waiters before waking parked `deferred`
waiters (and wakes all parked deferred waiters when surplus notifications remain
so stricter `minWaiting` or heterogeneous capability-tag workers cannot starve
one another). Each `notifyQueue` bumps a monotonic `notifyEpoch` captured under
the shard lock (`sinceEpoch`) so concurrent immediate and deferred waiters in
the lock-release-to-park window never lose wakeups to one another (model-checked
in TLC 2.19: `PullMinWaitAndWaiters.tla` and `PullTagRouting.tla`, `3,024`
generated / `719` distinct states plus `MC_HeteroOnly` `247` / `83` states, `0`
errors, `4/4` semantic mutants caught). All pulls (immediate and deferred) park
via
`shard.waitForJob(..., sinceEpoch)` with a timeout bounded by `nextRunAt - now`,
so concurrency/group releases, `moveActiveToWait`, and backdated pushes always
wake parked deferred waiters immediately while `notifyQueue` still suppresses
unnecessary deferred wakeups whenever immediate waiters absorb incoming work.
Each wait timer is a `safeTimeout` (a wait above 2^31 - 1 ms no longer fires
after ~1 ms; Infinity waits for a notification), and a NaN timeout is rejected
with a `TypeError` instead of becoming a ~1 ms re-poll.
Notifications clear the waiter's timer immediately; surplus notifications for
direct `WaiterManager` callers without `sinceEpoch` coalesce into a single
edge-triggered `pending` flag cleared on consumption so ephemeral queue entries
never leak. The array is compacted only after
the consumed prefix reaches 1,024 entries and at least half the array. ACK/fail
and every path that releases concurrency/group ownership notify the released
job's queue, so an unrelated queue cannot steal the wake-up.

Long-poll waiters also accept an optional `AbortSignal`. TCP creates one signal
per connection and aborts it before disconnect-time lease release. Aborting
removes the waiter and timer without creating a pending notification. Pull
checks the signal before attempting a dequeue and immediately after acquiring
the shard lock, before rate/concurrency acquisition. Thus cancellation while
queued on the lock consumes no limiter token. If cancellation lands at the
handoff boundary, the final guard requeues the job and releases
group/concurrency ownership before persistence, pulled counters, events, or
lock-token creation. The same contract applies to single, batch, owner-lock,
detached CLI, and durable recovery paths.

## Edge Cases & Failure Modes

- **Custom-ID push**: a live `customId` returns the existing job only while
  ownership is retained by the local bounded cache; PostgreSQL instead checks
  database identity. Cache eviction is not terminal reuse and does not promise
  preservation of the live generation. A recycled terminal `customId` retires
  stale completed/DLQ state, counters, result, logs, owner indexes and timeout
  markers before publishing the successor (#33/#75). See
  [Deduplication & Unique Jobs](./deduplication-and-unique.md).
- **Dedup of active jobs**: default strategy treats an active job (in `jobIndex`, not in queue) as a duplicate and returns its id without inserting (`src/application/operations/pushDeduplication.ts:93-106`); the returned placeholder carries the correct existing id (`src/application/operations/push.ts:81-91`).
- **Pull loss prevention**: `tryDequeueNextJob` removes the dequeued job from `temporalIndex` in O(1) alongside `decrementQueued` (avoiding orphaned temporal entries), and `requeueJob` restores any job that fails to move to processing (re-adding it via `incrementQueued`).
- **Expired (TTL) jobs** are silently dropped during pull (`isExpired`) and never delivered. Their SQLite row (or pending buffered INSERT) is deleted before the heap/counter/index removal, and their `temporalIndex` entry, owned `uniqueKey`, owned `customIdMap` mapping, and `dependencyResults` consumer edges are released together, preventing restart resurrection and resource leaks while keeping the shard critical section synchronous.
- **markActive / persistence errors** during pull are swallowed: an atomic batch failure retries through scalar `markActive`, and individual failures remain non-fatal because in-memory `processingShards` is the source of truth; SQLite recovery reconciles on restart.
- **Late processor outcomes**: the timeout transition records the exact claimed
  processing generation (`jobId`, `startedAt`, `retryAttempt`, and lease token
  when present) while holding the processing lock. ACK and FAIL classify again
  after their own claim point, closing the validation-to-claim race. Tokenless
  late ACKs arriving while the timed-out job is still queued at `retryAttempt`
  with `startedAt === null` match that retired generation too, preventing
  `completeStallRetriedJob` from phantom-completing the pending retry. An exact
  retired timeout or lock-expired `cron:` lease returns
  `{ applied: false, reason: 'already-finalized' }`; ACKB additionally returns
  ordered `ignoredIds` and `ignoredIndices`. Workers suppress local terminal
  events for those outcomes. Missing IDs, missing/wrong tokens, and duplicate
  outcomes against ordinary completed jobs still throw and cannot release a
  newer lease.
- **Obliterate during terminal extraction:** once ACK/ACKB/FAIL removes a job
  from the processing map, the queue-bearing `jobIndex` remains authoritative.
  The terminal path revalidates it after any shard-lock wait and immediately
  before synchronous publication. If queue obliteration removed that owner in
  the gap, the transition returns ignored/not-found and cannot resurrect the
  old generation.
- **Retry vs. terminal**: `canRetry` uses `attempts < maxAttempts` after `attempts++`; `unrecoverable=true` (from `failJob`) forces the terminal path regardless of attempts.
- **Stack trace persistence** (#74): the last failure's stack is normalized and capped at `stackTraceLimit` before branching; an absent stack (old clients) leaves any prior stack intact; `stackTraceLimit: 0` yields `null`.
- **Memory bounds**: `timeline` is capped at 20 entries (older transitions are
  not recorded once full). `completedJobs`, `jobResults`, `jobLogs`, and
  `customIdMap` are bounded LRU/FIFO collections; result/log queue-owner maps
  follow the same evictions (see [Core Queue Engine](./core-queue-engine.md) /
  [Background Tasks](./background-tasks.md)).
- **removeOnComplete + dependencies**: the full job is dropped but its bare ID
  enters the two-tier `depCompletions` tracker. Proofs referenced by
  `waitingDeps` stay pinned even when a batch is larger than
  `maxCompletedJobs`; after the last reverse edge is durably resolved or
  removed, the proof becomes recent and ordinary FIFO pruning applies. Recent
  proof eviction uses a stale-aware explicit order, so sustained completion
  churn remains amortized O(1) after the retention cap is reached.
- **removeOnComplete + waits**: memory and SQLite keep the result in the
  memory-only `removedResults` record for `removedResultRetentionMs` (60 s) and
  at most `maxRemovedResults` (1,000) records, so a wait that reaches the engine
  after the completion settles on it instead of `Job <id> not found` (issue
  #155 A). `getJobState` still reads `unknown` and `GetResult` stays empty. A
  new generation under the same custom ID, `Cancel`, `obliterate`, shutdown and
  a restart drop the record; the periodic cleanup purges expired ones.
- **Cancel of a completed job**: the same proof as `removeOnComplete`, written in
  the transaction that deletes the row and the result. A failed write throws
  before memory changes (the job stays completed with its result). A completed
  generation evicted from the bounded in-memory set is still found through its
  SQLite row. Removing a job inside its own processor (`job.remove()` on the
  active lease) is refused with the state, as BullMQ refuses a locked job.
- **PostgreSQL completion generations:** a `removeOnComplete` proof is tied to
  one custom-ID generation. Reuse retires the old proof only when it has no live
  consumer. Unreferenced tombstones are retained newest-first up to
  `maxCompletedJobs`; referenced proofs remain pinned outside that cap. The
  result snapshot is bounded independently by `maxJobResults`, while durable
  child-value reads still resolve from PostgreSQL after local eviction.
- **Repeatable jobs**: re-scheduled via `onRepeat` only while `repeat.limit` is undefined or `repeat.count < limit`.

## Configuration

These operations read no environment variables directly; behavior is driven by per-job `JobInput` options and constants:

| Option / constant                            | Default              | Effect                                                          |
| -------------------------------------------- | -------------------- | --------------------------------------------------------------- |
| `JobInput.maxAttempts`                       | `3` (`JOB_DEFAULTS`) | Retry ceiling (`canRetry`).                                     |
| `JobInput.backoff`                           | `1000` ms            | Base retry delay; object form selects `fixed`/`exponential`.    |
| `JobInput.backoff.maxDelay`                  | `3_600_000` ms       | Per-job cap on one retry delay; accepts `0..86_400_000` ms.     |
| `JobInput.priority`                          | `0`                  | Higher = dequeued sooner; >0 sets `prioritized` timeline state. |
| `JobInput.delay`                             | `0`                  | Adds to `runAt`; >0 → `delayed`.                                |
| `JobInput.ttl`                               | `null`               | Expiry; expired jobs skipped on pull.                           |
| `JobInput.timeout`                           | `null`               | Processing timeout enforced by the next-deadline scheduler.     |
| `JobInput.removeOnComplete` / `removeOnFail` | `false`              | Drop job on success / failure.                                  |
| `JobInput.durable`                           | `false`              | SQLite: bypass the ~10 ms buffer; PostgreSQL is transactional.  |
| `JobInput.stackTraceLimit`                   | `10`                 | Max stored stack lines.                                         |
| `DEFAULT_MAX_BACKOFF`                        | `3_600_000` ms       | Backoff cap when `backoff.maxDelay` is absent.                  |
| `MAX_BACKOFF_DELAY`                          | `86_400_000` ms      | Upper bound for `backoff.maxDelay` (the retry-delay cap); `backoff`/`backoff.delay` are unbounded since the cap applies. |
| `MAX_TIMELINE_ENTRIES`                       | `20`                 | Timeline cap.                                                   |
| `pullJob` `timeoutMs`                        | `0` (no wait)        | Long-poll deadline; Worker `pollTimeout` max 30 000 ms.         |
| `DEFAULT_LOCK_TTL`                           | `30_000` ms          | Lock duration (used by `pullWithLock`, not the raw pull).       |

## Related Docs

- [Core Queue Engine](./core-queue-engine.md): QueueManager, shards, `releaseJobResources`.
- [Data Structures](./data-structures.md): PriorityQueue, heaps, indexes.
- [Concurrency & Locking](./concurrency-and-locking.md): RWLock, lock hierarchy, grace window.
- [Persistence](./persistence.md): WriteBuffer, durable writes, recovery.
- [PostgreSQL 17–19 Multi-Broker Persistence](./postgres-multibroker.md): async
  server lifecycle parity, row locks, leases, fencing, and recovery.
- [Dead Letter Queue](./dead-letter-queue.md): terminal failure handling.
- [Deduplication & Unique Jobs](./deduplication-and-unique.md): uniqueKey / customId.
- [FlowProducer & Job Dependencies](./flow-producer.md): `dependsOn`, `waiting-children`, parent propagation.
- [Rate Limiting & Concurrency Control](./rate-limiting-and-concurrency.md): pull-time gating.
- [Client SDK: Worker](./client-worker-sdk.md): locks, heartbeats, long poll.
- [TCP Server Command Handlers](./tcp-server-handlers.md): `PUSH`/`PULL`/`ACK`/`FAIL` routing.
- [Background Tasks](./background-tasks.md): timeout deadlines, stall sweeps, cleanup.
- [architecture](../architecture.md) · [data-model](../data-model.md)
