# Job Lifecycle (push / pull / ack / fail)

> **Category:** Jobs · **Source:** `src/application/operations/{push,pushBatch,pushAdmission,pushDeduplication,pushInsert,pushLocks,pull,pullStateTransition,pullFinalization,pullFilter,ackHelpers,ackResultWrites,jobStateTransitions}.ts`, `src/application/operations/ack/`, `src/application/dependencyCompletions.ts`, `src/domain/job/`, `src/domain/types/jobs/model.ts`, `src/domain/queue/waiterManager.ts`

## Purpose & Scope

Implements the four core job-lifecycle primitives for the memory/SQLite engine: **push** (enqueue), **pull** (dequeue into processing), **ack** (complete), and **fail** (retry or DLQ), plus manual transitions (`moveActiveToWait`, `changeWaitingDelay`, `moveToWaitingChildren`), `Cancel` removal semantics, and `WaiterManager` long-polling.

PostgreSQL exposes the same transport contract through separate async database-authoritative transaction modules without inserting `await` into these synchronous shard critical sections (see [PostgreSQL 17-19 Multi-Broker Persistence](./postgres-multibroker.md)).

Delegated: priority heaps ([Data Structures](./data-structures.md)), shard/lock primitives ([Core Queue Engine](./core-queue-engine.md), [Concurrency & Locking](./concurrency-and-locking.md)), lock token creation/stall/timeout sweeps ([Workers Management](./workers-management.md), [Background Tasks](./background-tasks.md)), DLQ maintenance ([Dead Letter Queue](./dead-letter-queue.md)), flow graph handling ([FlowProducer](./flow-producer.md)), and SQLite batching ([Persistence](./persistence.md)).

## Public Interface & State Model

Core operations:

- `pushJob(queue, input, ctx)` / `pushJobBatch(queue, inputs, ctx)`
- `pullJob(queue, timeoutMs, ctx, signal?, groupOptions?, pullFilter?, processedBy?)` / `pullJobBatch(queue, count, timeoutMs, ctx, options?)`
- `ackJob(jobId, result, ctx, options?)` / `failJob(jobId, error, ctx, options?)`
- `ackJobBatch(jobIds, ctx, leaseTokens?)` / `ackJobBatchWithResults(items, ctx)`
- `moveActiveToWait`, `changeWaitingDelay`, `moveToWaitingChildren` (`jobStateTransitions.ts`)

TCP commands: `PUSH`, `PUSHB`, `PUSHF`, `PULL`, `PULLB`, `ACK`, `ACKB`, `FAIL` (wire definitions in [Protocol](../protocol.md) and [Data Model](../data-model.md)).

**States & normalization:** `JobState` is `waiting | prioritized | delayed | active | completed | failed` (`waiting-children` and `paused` are represented via shard membership and `QueueState.paused`). Every transition appends to `Job.timeline` (capped at `MAX_TIMELINE_ENTRIES = 20`, persisted as MessagePack BLOB). `processedBy` is stamped on `active`, preserved across `completed`/`failed`/DLQ, and overwritten on retry/requeue (zero RAM overhead on `CompactJob.prototype`, persisted in SQLite `extended_options` and PostgreSQL `payload`).

Public admission paths run `validateJobOptions` ([Job Options Validation](./job-options-validation.md)), then `normalizeJobInput` + `createJob`: numeric strings coerce to numbers; `maxAttempts <= 0` normalizes to `1` and fractions round up (capped at `2_147_483_647`); durations clamp to `MAX_JOB_DURATION_MS` (`4.32e15` ms); `removeOnComplete`/`removeOnFail` normalize via `normalizeKeepJobs` (`boolean`, integer `>= -1`, or `{ age?, count?, limit? }`); `backoffConfig` keeps finite `maxDelay` in `0..MAX_BACKOFF_DELAY` (24 h), with `'fixed'` fixed and all other types exponential; NaN/non-number numeric fields fall back to safe defaults so no `NaN` reaches SQLite `NOT NULL` columns. Negative `delay` computes `runAt = createdAt + jobRunDelay(delay)` in the past, creating an immediately `waiting` job that sorts ahead of later equal-priority FIFO siblings.

`isTimedOut(job, now)` shares `processingDeadline` (`src/domain/job/timeoutRule.ts`): absent/`0`/`NaN` never times out, fractional deadlines round up, and the exact deadline is due. Direct `QueueManager.pull*` honors any finite `timeoutMs` (plus `Infinity`; negative/`NaN` = no wait); TCP/HTTP `PULL`/`PULLB` require finite `0..60_000` ms.

## Control Flow

### PUSH (`pushJob`, `pushBatch.ts`)

Before admission, the manager increments a per-queue pending-admission refcount and registers the queue name so periodic empty-queue cleanup cannot unregister the queue across async lock waits (released in `finally`; handles concurrent `obliterate` tombstones cleanly).

1. Acquire `customIdLock` (when `customId` or `parentId` is present) and all target/owner/parent `shardLocks` in ascending order (`withPushWriteLocks`).
2. **Custom-ID idempotency (`handleCustomId`):** checks `customIdMap` and falls back to `jobIndex` if evicted, returning live queued, `waiting-children` (including manually parked), or active generations idempotently. Reusing a completed, DLQ, or dependency-completion generation builds a retirement plan (consulting SQLite if evicted from the hot cache) without mutating RAM yet.
3. **Deduplication (`pushDeduplication.ts`):** default/extend returns the existing ID (including active jobs); replace records the exact pending or active owner without prematurely mutating heap, index, or counters.
4. **Preparation (`pushInsert.ts`):** computes initial state (`waiting`/`prioritized`/`delayed`, or `waiting-children` for unresolved `dependsOn`), removed-completion pins, and parent/child topology without publishing.
5. **Persist before publish:** standard durable batches (`durable: true`, no customId/dedup/dependsOn/group/parent) commit atomically in one `insertJobsBatch(jobs, true)` transaction; complex/terminal-retirement/parent-link admissions commit their matching SQLite transaction before RAM publication; non-durable inserts enter the 10 ms `WriteBuffer`. On storage error (including `SQLITE_FULL`), RAM and prior generations remain completely unchanged.
6. **Publish:** retire old custom-ID ownership, transfer dedup ownership, install dependency pins/edges, insert into heap or wait set, update `jobIndex`/counters, and notify waiters. Dashboard `job:waiting-children` callbacks run after the complete single/batch/flow commit and publication so reentrant `obliterate` cannot leave a partial tail.

`pushJobBatch` guarantees **ordered accepted-prefix semantics**: each item completes admission before the next; a failure at item N leaves items `0..N-1` accepted and `N..end` absent. In-batch dedup replacements lazily build a job-ID index and tombstone superseded pending rows in O(1) so batch persistence stays O(n).

### PULL (`pullJob`, `pullJobBatch`)

1. Under `shardLocks[idx]`, return `null` if paused, else delegate to `tryDequeueNextJob` (`pullStateTransition.ts`).
2. Inspect jobs in priority order. Expired TTL jobs are deleted from persistence/buffer, heap, counters, `temporalIndex`, `uniqueKey`, `customIdMap`, and `dependencyResults` before removal.
3. Non-grouped queues park future delayed jobs in `scan.parked` (one scratch per single pull or shared across an entire batch, restored once in `finally`, keeping batch pull `O((k + b) log n)`). When a non-grouped unfiltered scan finds no due job (`Shard.markExhausted`), subsequent polls take an O(1) `DueTracker` shortcut via `Shard.idleRunAt(queue, now)` until the earliest `runAt` or expiry.
4. Filtered pulls (`minWaitMs > 0`, `minWaiting > 0`, or non-empty `tags`) never call `markExhausted` and skip non-empty `idleRunAt` when `tags` is active so skipped jobs never hide ready work from other workers. Grouped queues delegate to `GroupScheduler.peek` (checking plain jobs and each group lane head without demoting ready-but-ineligible entries).
5. Acquire rate-limit/concurrency capacity only after selecting a candidate; pop, processing insert, and `jobIndex` flip happen in one synchronous critical section. A candidate-identity guard restores slots and job if peek and pop ever disagree.
6. **Worker attribution (`processedBy`):** resolved as explicit trimmed `workerName` -> `workerManager.get(owner)?.name ?? owner` on locked pulls -> `undefined` on anonymous lockless pulls. Snapshots prior `processedBy` for rollback (`requeueJob`), stamps `job.processedBy`, and attaches `worker` to the `active` timeline entry.
7. **Finalization (`pullFinalization.ts`):** `storage.markActive` (or one `markActiveBatch` transaction with scalar fallback; non-fatal on error because RAM is authoritative), increment counters, broadcast `pulled`. If finalization throws, `requeueJob` restores the job and prior `processedBy` (persisted via `markReleased`) under shard -> processing lock order unless already claimed by a management op.
8. **Long-poll wait:** if empty and before deadline, `await shard.waitForJob(queue, wait, sinceEpoch)` where `wait` shortens to `max(1, nextRunAt - now)` only for finite deadlines maturing before the poll deadline. `isReady(job) = !(runAt > now)` so corrupt `NaN` timestamps remain pullable.

### ACK (`ackJob`, `ackJobBatch`, `ackJobBatchWithResults`)

1. Under `processingLocks[procIdx]`, extract from `processingShards`; return `false` if absent (`QueueManagerAck` classifies `false` after the lock into retired-generation `already-finalized`, stall-retried recovery, or missing-job error).
2. Under `shardLocks[idx]`, verify `jobIndex` still points to `{ type: 'processing', queueName: job.queue }` (preventing resurrection after concurrent `obliterate`), release resources via `releaseJobResources`, and release `customIdMap`.
3. **Retained completion & `KeepJobs` pruning:** set `completedAt`, append `completed` timeline, store defined result in `jobResults` + `jobResultQueues` **before** adding to `completedJobs` (so live dependents never observe completion before its result), update `jobIndex`, and persist. Defined-result completions commit `insertResult` + `completeJob` in one `commitCompletionWrites` transaction (falling back to scalar writes for buffered jobs or closed/in-transaction DBs) while settling each write with identical disk-full/log semantics. When the effective policy (`resolveEffectiveKeepJobs(job.removeOnComplete, workerRemoveOnComplete)`) resolves to `prune` (`number > 0` or `{ age?, count?, limit? }`), `applyCompletedKeepJobs` (and `enforcePostgresCompletedRetention` on PostgreSQL HA) prunes finished completed jobs older than `age` seconds (up to `limit`, default `1000`) and excess oldest jobs beyond `count`, preserving active parent/dependency pins and emitting `'removed'` on PostgreSQL so peer snapshots converge.
4. **Immediate `removeOnComplete` (`true`, `0`, or `{ count: 0 }`):** `commitRemovedCompletion` (and `commitRemovedCompletionsBatch` for multi-job `ACKB` batches and `KeepJobs` pruned batches) atomically deletes job/result rows and inserts payload-free `dependency_completions` proofs (`pinned` if a reverse waiter exists, else bounded recent FIFO pruned once per batch), then publishes the in-memory markers. The result is stored only in memory in `removedResults` (default 60 s / 1,000 records) so `WaitJob` / `waitUntilFinished` settles cleanly while `getJobState` stays `unknown` and `GetResult` stays empty (see [Core Queue Engine](./core-queue-engine.md#removed-result-retention)).
5. Bump counters, broadcast `completed`, run `onJobCompleted` (dependency resolution, `clearFlowFailures`, `flow:completed`), and schedule repeatable successors via `onRepeat` while under `repeat.limit`.

**Batch ACK:** short-circuits to parallel `ackJob` for `<= 4` IDs. Larger batches acquire each processing-shard lock and each queue-shard lock at most once (`O(shards)`), preflighting lease tokens before extraction and returning positional booleans (`ignoredIds`/`ignoredIndices` for retired generations so duplicate IDs remain unambiguous). Retained batches without defined results commit via one `markCompletedBatch` transaction (scalar fallback on error); retained batches with defined results use `batchedCompletionWriter`.

### FAIL (`failJob`) & Backoff

1. Extract from `processingShards` (throws if absent or if `jobIndex` ownership was lost to `obliterate`).
2. Increment `attempts`, normalize `stack` (capped at `stackTraceLimit`, default `10`; `0` -> `null`; absent leaves prior stack intact) **before** branching so both retry and DLQ keep it, and append `failed` timeline entry.
3. Under `shardLocks[idx]`, call `releaseJobResources`, then branch:
   - **Retry** (`!unrecoverable && attempts < maxAttempts`): set `runAt = computeRetryRunAt(job, now)` (`now + delay` when positive, or `preserveReadyRunAt(job.runAt, now)` = `Math.min(job.runAt, now)` when zero so zero-backoff retries keep FIFO head order on SQLite and PostgreSQL), push back, `incrementQueued(..., job.runAt > now)`, persist via `updateForRetry`, append `waiting` timeline.
   - **Immediate `removeOnFail` (`true`, `0`, or `{ count: 0 }`):** delete from `jobIndex`, release `customId`, call `storage.commitFailedJob(jobId, null, flowFailure)`, bump `totalFailed`.
   - **Terminal -> DLQ (+ `KeepJobs` pruning):** `addToDlq` (`MaxAttemptsExceeded` or `Timeout`), set `jobIndex` to `dlq`, atomically commit DLQ row + job deletion + `flowFailure` outbox via `commitFailedJob`, bump `totalFailed`, emit `dlq:added` (+ `flow:failed` if `parentId`). When the effective policy (`resolveEffectiveKeepJobs(job.removeOnFail, workerRemoveOnFail)`) resolves to `prune`, `pruneDlqRetention` (and `enforcePostgresFailedRetention` on PostgreSQL HA) deletes oldest failed entries older than `age` seconds (up to `limit`, default `1000`) and excess entries beyond `count`, cleaning `jobIndex`, `customIdMap`, `jobLogs`, and persistence (emitting `'dlq-pruned'` on PostgreSQL).
4. Broadcast `failed` (and `retried` if retried); on terminal failure, invoke `applyChildFailurePolicy` ([FlowProducer](./flow-producer.md#failure-policies-and-recovery)).

**Backoff math (`src/domain/job/state.ts`):** When `backoffConfig.jitter` is omitted, fixed = `delay * (0.8 + rand * 0.4)` (±20% jitter) and exponential = `base * 2^min(attempts, 1023) * (0.5 + rand)` (±50% jitter), capped at `backoffConfig.maxDelay ?? DEFAULT_MAX_BACKOFF` (1 h; zero base stays `0`; invalid base falls back to `1000` ms). When `backoffConfig.jitter` is explicitly set in `[0, 1]`, BullMQ's exact formula applies (`jitter === 0` returns exact deterministic capped delay `d`; `0 < jitter <= 1` returns `Math.floor(rand * d * jitter + d * (1 - jitter))`). `FAIL` also accepts an optional `retryDelay >= 0` override (computed client-side by `WorkerOptions.settings.backoffStrategy`, clamped to `MAX_JOB_DURATION_MS`; returning `-1` sends `unrecoverable: true`). `DelayedError` (`calculateDelayedErrorDelay`) uses base delay without growth or jitter, capped at positive finite `maxDelay` or 1 h (`maxDelay: 0` does not bypass the wait). `maxDelay` and `jitter` propagate to repeat successors and cron-spawned jobs.

### Manual Transitions (`jobStateTransitions.ts`)

- `moveActiveToWait`: processing -> queue with `runAt = preserveReadyRunAt(job.runAt, now)`, clears `startedAt`, releases resources and lease/client ownership (`releaseClaimedJobOwnership`), persists `updateRunAt`, broadcasts `waiting`.
- `changeWaitingDelay`: updates `runAt` in place under shard lock and persists `updateRunAt`.
- `moveToWaitingChildren`: parks active job in `shard.waitingChildren`, releases lease/client ownership, persists `state='waiting-children'`.

### Removing a job (`Cancel`)

`Cancel` (`QueueManager.cancel`, TCP `Cancel`, HTTP `DELETE /jobs/:id`, `job.remove()`, `queue.removeAsync()`, MCP `cancel_job`, cloud `job:cancel`) removes **pending** (`waiting`, `prioritized`, `delayed`, `waiting-children`) and **completed** jobs. **Active** and **failed** jobs are never removed by `Cancel` (failed jobs leave through DLQ commands; active jobs hold a worker lease).

- **Completed removal:** matches `removeOnComplete` state atomically in one SQLite transaction deleting `jobs`/`job_results`/`flow_failures` and writing a payload-free `dependency_completions` proof with the original completion time (pinned if a dependent waits; live consumers retain results via `dependencyResults`). Broadcasts `removed` (`prev: 'completed'`). See [Job Queries & Queue Control](./job-queries-and-control.md#canceljob-jobcancelts-completedremovalts).
- **Retained-result cleanup:** drops any `removedResults` entry before removal and again whenever `cancelWithOutcome` observes state `unknown`, closing the race where a concurrent `removeOnComplete` ACK lands between a refused `Cancel` and the state check.
- **Outcome & retry contract (`domain/job/cancellation.ts`):** `cancelWithOutcome` reads `getJobState` on refusal and retries only when the job transitioned to a removable state (bounded by `MAX_CANCEL_ATTEMPTS = 3`; active/failed stop after 1 attempt; PostgreSQL protected producers stop after 2). Missing jobs reply `Job not found or cannot be cancelled` (awaited client `remove()` resolves idempotently); existing non-removable jobs reply `Job cannot be cancelled: not in queue (current state: <state>)` (awaited client `remove()` rejects).
- **PostgreSQL differences:** deletes the completed row/logs/edges while keeping a `NULL`-result `bunqueue_completions` tombstone; emits a payload-free `removed` event; refuses pending jobs that a live job depends on (protected producers). Removing a job never deletes already-recorded queue event journal entries.

## Concurrency, Locking & WaiterManager

- **Lock order:** `pushJob`/`pushJobBatch` use `withPushWriteLocks` (`customIdLock` -> ascending `shardLocks`); `pullJob` holds `shardLocks[idx]` synchronously across dequeue + processing insert + `jobIndex` flip; `ackJob`/`failJob` take `processingLocks[procIdx]` then `shardLocks[idx]` sequentially (never nested).
- **Lease enforcement (`assertLeaseToken`):** whenever a lease exists, `ACK`, `FAIL`, `ACKB`, and active manual moves require the exact current token (an expired but current token is still accepted; an older generation token is rejected). With no lease, administrative transitions are allowed.
- **Late retired outcomes:** timeout/lock-expired-cron transitions record exact `{ jobId, startedAt, retryAttempt, token? }` while holding the processing lock; matching late ACK/FAIL (including tokenless late ACK against a still-queued `retryAttempt`) returns `{ applied: false, reason: 'already-finalized' }` rather than phantom-completing a retry.
- **`WaiterManager`:** separates per-queue waiters into `immediate` (unfiltered) and `deferred` (`minWaitMs`/`minWaiting`/`tags`) lanes with O(1) active counts, head-cursor compaction (at >= 1,024 consumed entries and >= 50% array), and a monotonic `notifyEpoch` (`sinceEpoch`) captured under the shard lock so concurrent immediate/deferred waiters never miss wakeups (TLC model-checked: `PullMinWaitAndWaiters.tla`, `PullTagRouting.tla`, `3,024`/`719` and `247`/`83` states, `0` errors). `notifyQueue` always wakes immediate waiters first and wakes all parked deferred waiters when surplus notifications remain. Uses `safeTimeout` (rejecting `NaN` with `TypeError`) and `AbortSignal` (TCP aborts on disconnect before lease release; cancelled pulls consume no limiter slots and requeue cleanly if aborted at handoff).

## Defaults & Bounds

| Option / Constant | Default | Notes |
| --- | --- | --- |
| `maxAttempts` / `backoff` / `backoff.maxDelay` | `3` / `1000` ms / `3_600_000` ms | `backoff.maxDelay` accepts `0..86_400_000` ms (`MAX_BACKOFF_DELAY`) |
| `priority` / `delay` / `ttl` / `timeout` | `0` / `0` / `null` / `null` | `priority > 0` sets `prioritized`; `delay > 0` sets `delayed` |
| `removeOnComplete` / `removeOnFail` / `durable` | `false` | `durable: true` bypasses the 10 ms SQLite `WriteBuffer` |
| `stackTraceLimit` / `MAX_TIMELINE_ENTRIES` | `10` / `20` | Capped on persistence |
| `DEFAULT_LOCK_TTL` / `pullJob` `timeoutMs` | `30_000` ms / `0` | Worker `pollTimeout` capped at `30_000` ms |

## Related Docs

- [Core Queue Engine](./core-queue-engine.md) · [Concurrency & Locking](./concurrency-and-locking.md) · [Data Structures](./data-structures.md)
- [Persistence](./persistence.md) · [PostgreSQL 17-19 Multi-Broker](./postgres-multibroker.md) · [Dead Letter Queue](./dead-letter-queue.md)
- [Deduplication & Unique Jobs](./deduplication-and-unique.md) · [FlowProducer](./flow-producer.md) · [Background Tasks](./background-tasks.md)
- [Job Queries & Queue Control](./job-queries-and-control.md) · [Job Options Validation](./job-options-validation.md) · [Data Model](../data-model.md)
