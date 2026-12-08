# Job Queries & Queue Control

> **Category:** Jobs · **Source:** `src/application/operations/query/`, `src/application/operations/queryOperations.ts`, `src/application/operations/jobManagement.ts`, `src/application/operations/jobPromotion.ts`, `src/application/operations/jobCancel.ts`, `src/application/operations/completedRemoval.ts`, `src/application/operations/jobMoveOperations.ts`, `src/application/operations/jobClaim.ts`, `src/application/operations/queueControl.ts`, `src/shared/pausedView.ts`

## Purpose

This module is the read/control surface of the `QueueManager`. It answers point and list queries about jobs (by id, by custom id, by state, results, progress, counts), mutates individual jobs (cancel of a pending or completed job, promote, discard, re-prioritize, re-delay, update data/progress), and drives queue-wide lifecycle operations (pause, resume, drain, obliterate, clean). It exists to keep all of this logic as pure functions that operate on an explicit context object (`shards`, `jobIndex`, locks, storage) rather than baking it into the manager, so the same code paths serve embedded callers, the TCP server, and the HTTP/MCP backends identically.

## Responsibilities & Scope

Owns:

- Job lookups across every location: in-shard run queue, `waitingDeps`/`waitingChildren` maps, processing shards, completed cache, and DLQ, plus SQLite fallback after restart (`src/application/operations/query/jobLookup.ts:6-61`).
- Result lookup with a stable public missing-value contract across memory and
  SQLite: retained `null` remains a real result; an ID with no result is
  `undefined`.
- State resolution including BullMQ v5 distinctions (`waiting` vs `prioritized` by priority, `delayed` by `runAt`, `waiting-children`) and the paused-view derivation (`pausedView.ts`).
- Paginated, multi-source, state-filtered list queries with offset-correct merging (`getJobs`, `src/application/operations/query/pagination.ts:137-251`).
- Single-job and batch mutations: `cancelJob` (pending or completed jobs; `jobCancel.ts`, completed branch in `completedRemoval.ts`, re-exported by `jobManagement.ts`), `updateJobProgress`, `updateJobData`, `changeJobPriority` (`jobManagement.ts`), `promoteJob` and `promoteJobs` (`jobPromotion.ts`), plus `moveJobToDelayed` and `discardJob` (`jobMoveOperations.ts`).
- Queue control: `pauseQueue`, `resumeQueue`, `isQueuePaused`, `drainQueue`, `obliterateQueue`, `cleanQueue`, `getQueueCount`, `listAllQueues` (`queueControl.ts`).

Does NOT own:

- Push/pull/ack/fail lifecycle transitions: see [Job Lifecycle](./job-lifecycle.md).
- Per-state numeric aggregation (`getQueueJobCounts`): lives in `statsManager`; see [Stats, Metrics & Monitoring](./stats-and-monitoring.md). This module only consumes those counts through `pausedView`.
- DLQ insertion mechanics and retry/purge: see [Dead Letter Queue](./dead-letter-queue.md). `discardJob` calls `shard.addToDlq` but the DLQ store/maintenance is elsewhere.
- The manager-level extra cleanup that `obliterate` requires (processing shards, completed/result/log/lock indexes, `customIdMap`, metrics, persisted queue state): lives in `QueueManagerControl.obliterate` (`queue-manager/control.ts`), not in `obliterateQueue` here.
- Counters/temporal index internals: owned by `Shard`; see [Core Queue Engine](./core-queue-engine.md) and [Data Structures](./data-structures.md).
- Wire framing, command dispatch, and response shaping: see [TCP Server Command Handlers](./tcp-server-handlers.md).

## Dependencies

Internal:

- [Core Queue Engine](./core-queue-engine.md): `Shard` methods (`getQueue`, `getDlq`/`getDlqEntries`/`removeFromDlq`, `drain`, `obliterate`, `getOldJobs`, `decrementQueued`/`incrementQueued`, `removeFromTemporalIndex`, `releaseUniqueKey`, `unregisterDependencies`, `addToDlq`, `getCountsPerPriority`).
- [Concurrency & Locking](./concurrency-and-locking.md): `RWLock`, `withReadLock`, `withWriteLock` from `src/shared/lock`.
- [Persistence](./persistence.md): `SqliteStorage` (`getJob`, `getJobStateRaw`, `getDlqEntry`/`hasDlqEntry`, `getResult`, `queryJobs`, `deleteJob`, `deleteDlqEntry`, `saveDlqEntry`).
- [Data Structures](./data-structures.md): `SetLike`/`MapLike` (LRU/Set abstractions) for `completedJobs`, `completedJobsData`, `jobResults`, `customIdMap`.
- `src/shared/hash`: `shardIndex`, `processingShardIndex`, `SHARD_COUNT`.
- [Webhooks, Events & Job Logs](./webhooks-and-events.md): `EventsManager.broadcast`, `WebhookManager.trigger` (used by `updateJobProgress`, `cancelJob`, `moveJobToDelayed`).

External/runtime: this synchronous local path uses Bun's `bun:sqlite` through
`SqliteStorage` and `Date.now()` for temporal comparisons. PostgreSQL overrides
the asynchronous ports with Bun's native `SQL` client and database time.
MessagePack encoding uses `msgpackr`, the package's only third-party runtime
dependency.

## Public Interface

### Exported functions

`queryOperations.ts`:

```typescript
function getJob(jobId: JobId, ctx: QueryContext): Promise<Job | null>;
function getJobResult(jobId: JobId, ctx: QueryContext): unknown;
function getJobByCustomId(customId: string, ctx: QueryContext): Job | null;
function getJobProgress(
  jobId: JobId,
  ctx: QueryContext
): { progress: number; message: string | null } | null;
function getJobState(jobId: JobId, ctx: QueryContext): Promise<JobState | 'unknown'>;
function getJobs(
  queue: string,
  shardIdx: number,
  options: { state?: string | string[]; start?: number; end?: number; asc?: boolean },
  ctx: GetJobsContext
): Job[];
```

`getJobResult` first uses the two in-memory result maps. On SQLite fallback,
`getResult()` alone is intentionally nullable, so `hasResult()` disambiguates a
stored `null` from a missing row. This normalization happens at the
QueueManager boundary and is shared by embedded calls, TCP `GetResult`,
`Queue.waitJobUntilFinished`, and FlowProducer result helpers. No truthiness
check is allowed because `0`, `false`, and `''` are valid results.
The transport-facing discriminated `getCompletionAsync` port returns
`{ found, result }`, so a valid `undefined` result remains distinct from a
missing completion. Memory and SQLite derive `found` from the
retained-completion set, then, for an ID with no current generation in
`jobIndex`, from the memory-only record of a job removed on completion
(`removedResults`, see [Core Queue Engine](./core-queue-engine.md#removed-result-retention)).
Their `getResultAsync` (`GetResult`) reads the retained-completion set only, as
before, so `GetResult` of a job removed on completion stays empty while WaitJob
and the wait readers get its result. PostgreSQL overrides the port with one
direct completion-table read, and its `getResultAsync` delegates to it, so
`GetResult` and late `WaitJob` requests do not depend on the receiving broker's
eventually consistent result projection or a live job row.

`jobCancel.ts` (re-exported by `jobManagement.ts`) and `completedRemoval.ts`:

```typescript
function cancelJob(jobId: JobId, ctx: JobManagementContext): Promise<boolean>;
function removeCompletedJob(jobId: JobId, ctx: CompletedRemovalContext): Promise<boolean>;
```

`domain/job/cancellation.ts` (shared by the TCP/HTTP handler and both client modes):

```typescript
const CANCEL_JOB_NOT_FOUND_ERROR = 'Job not found or cannot be cancelled';
// `Job cannot be cancelled: not in queue (current state: <state>)`
function cancelRefusedError(state: string): string;
function cancelWithOutcome(port: CancelPort, id: JobId): Promise<CancelOutcome>;
// CancelPort = { cancel; getJobState; forgetRemovedResult?(id): void }
// CancelOutcome = { removed: true } | { removed: false; state: string }
```

`jobManagement.ts` (re-exporting `discardJob` and `moveJobToDelayed` from `jobMoveOperations.ts`):

```typescript
function updateJobProgress(
  jobId: JobId,
  progress: number,
  ctx: JobManagementContext,
  message?: string
): Promise<boolean>;
function updateJobData(jobId: JobId, data: unknown, ctx: JobManagementContext): Promise<boolean>;
function changeJobPriority(
  jobId: JobId,
  priority: number,
  ctx: JobManagementContext,
  lifo?: boolean
): Promise<boolean>;
function moveJobToDelayed(jobId: JobId, delay: number, ctx: JobManagementContext): Promise<boolean>;
function discardJob(jobId: JobId, ctx: JobManagementContext): Promise<boolean>;
```

`jobPromotion.ts`:

```typescript
function promoteJob(jobId: JobId, ctx: JobManagementContext): Promise<boolean>;
function promoteJobs(
  queueName: string,
  count: number | undefined,
  ctx: JobManagementContext
): Promise<number>;
```

`queueControl.ts`:

```typescript
function pauseQueue(queue: string, ctx: QueueControlContext): void;
function resumeQueue(queue: string, ctx: QueueControlContext): void;
function isQueuePaused(queue: string, ctx: QueueControlContext): boolean;
function drainQueue(queue: string, ctx: QueueControlContext): number;
function obliterateQueue(queue: string, ctx: QueueControlContext): JobId[];
function listAllQueues(ctx: QueueControlContext): string[];
function cleanQueue(
  queue: string,
  graceMs: number,
  ctx: QueueControlContext,
  state?: string,
  limit?: number
): JobId[];
function getQueueCount(queue: string, ctx: QueueControlContext): number;
```

`pausedView.ts`:

```typescript
interface PausedDerivedCounts {
  waiting: number;
  prioritized: number;
  paused: number;
}
function pausedView(waiting: number, prioritized: number, isPaused: boolean): PausedDerivedCounts;
```

### Context types

`QueryContext`/`GetJobsContext` (`src/application/types/query.ts:9-25`), `JobManagementContext` (`src/application/operations/jobManagement.ts:59-76`, optional `repeatChain`; it extends `CompletedRemovalContext` from `completedRemoval.ts` with the completed/result/log projections the completed branch of Cancel drops), `QueueControlContext` (`queueControl.ts:15-30`). Callers pass these via `QueueManager.contextFactory.get*Context()`.

### TCP commands handled (via `QueueManager` wrappers)

- Query: `GetJob`, `GetState`, `GetResult`, `GetProgress`, `GetJobByCustomId`, `GetJobs`, `GetJobCounts`, `GetCountsPerPriority`, `Count` (`handlers/query.ts`, `handlers/management.ts`, `handlers/advanced.ts`). `handleGetJob` (`handlers/query.ts:36-50`) reads the fast sync result cache first (`ctx.queueManager.getResult(job.id)`) and falls back to authoritative `await ctx.queueManager.getResultAsync(job.id)` only when `state === 'completed'` and the cached result is `undefined` (using `jobViewWithResult` at `handlers/query.ts:22-29` so falsy valid results such as `0`, `false`, `''`, or `null` avoid redundant lookups). In `QueueManagerQueries` (`src/application/queue-manager/queries.ts:36-57`), `getCompletionAsync` and `getResultAsync` call `queryOps.getJobResult` directly instead of re-entering the virtual sync `getResult()` fast path.
- Job management: `Cancel`, `Progress`, `Promote`, `PromoteJobs`, `Discard`, `Update`, `ChangePriority`, `MoveToDelayed`, `ChangeDelay` (`handlers/management.ts`, `handlers/advanced.ts`).
- Queue control: `Pause`, `Resume`, `IsPaused`, `Drain`, `Obliterate`, `Clean`, `ListQueues` (`handlers/management.ts`, `handlers/advanced.ts`).

`ChangeDelay` and `MoveToDelayed` share the manager-level dispatcher in `queue-manager/job-management.ts`: for jobs already queued (`waiting`/`prioritized`/`delayed`) it calls `changeWaitingDelay` (in-place `runAt` mutation → the job becomes/stays `delayed`); for active (`processing`) jobs it falls back to the two-phase `moveJobToDelayed`. `QueueManager.moveToDelayed` delegates to `changeDelay` there so the two stay in lock-step. Previously `moveToDelayed` only handled `processing` jobs, so a waiting job was a **silent no-op over TCP/HTTP/MCP** while the embedded SDK special-cased it; routing through `changeDelay` fixes parity for waiting **and** active jobs. Wire fields: both commands carry a relative `delay` (ms), while the public `moveToDelayed(id, timestamp)` API takes an **absolute** timestamp and the TCP client (`jobMove.ts`) converts it with `delay = max(0, timestamp - now)`. Both commands also accept an optional `token`; the Worker binds its current lease automatically for `Job.changeDelay(delay)`, whose public signature has no token parameter. On HTTP (`http-routes/jobAdvanced.ts:21-46`), `POST /jobs/:id/move-to-delayed` forwards `body.token`, whereas `PUT /jobs/:id/delay` omits `token` (so `PUT /jobs/:id/delay` on an active job succeeds only when the broker has no lock for that job).

For an active job, `MoveToDelayed`, `ChangeDelay`, `MoveToWait`, and
`MoveToWaitingChildren` use the same lease preflight as ACK/FAIL. A current
lock makes its exact token mandatory; missing/wrong tokens leave the active
job and its lock unchanged. When no lock exists, the same transitions are
available as administrative operations. Queue, Worker, Flow, DLQ, sandboxed,
TCP, and embedded proxies all forward the optional wire token consistently.
Because `Job.changeDelay()`, `Job.retry()`, and `Job.discard()` do not expose a
token parameter, processor-created Job objects capture the current Worker
delivery token and forward it implicitly in embedded and TCP modes. `Discard`
also accepts `token?: string` on the wire and `QueueManager.discard(id, token?)`
performs the same lease preflight before removing the job. A stale processor
therefore cannot dead-letter a newer generation; an active job without a lock
retains the administrative form.

### Events emitted

- `cancelJob` → `EventType.Removed` with `prev: 'waiting'` for a pending job (`jobCancel.ts`) and `prev: 'completed'` for a completed one (`completedRemoval.ts`).
- `updateJobProgress` → `progress` event + `job.progress` webhook (`src/application/operations/jobManagement.ts:79-123`).
- `moveJobToDelayed` → `EventType.Delayed` (`jobMoveOperations.ts`).
- `QueueManager.pause`/`resume` wrap `pauseQueue`/`resumeQueue` and emit `EventType.Paused`/`EventType.Resumed` plus dashboard events `queue:paused`/`queue:resumed` (`queue-manager/control.ts`).
- Dashboard-only events from handlers: `job:priority-changed`, `job:promoted`, `job:discarded`, `job:data-updated`, `job:moved-to-delayed`, `job:delay-changed`, `queue:drained`, `queue:obliterated`, `queue:removed`, `queue:cleaned`.

`updateJobData` mutates and persists the payload while holding the job's owning
shard lock. When a job already carries broker-owned flow metadata (`__parentId`,
`__parentQueue`, `__childrenIds`, `__flowParentId`, `__flowParentIds`),
`updatedJobData` (`jobManagement.ts:23-56`) requires the replacement data to be
a plain object, rejects any caller key starting with `__`, and merges the
existing metadata back in so caller updates cannot erase or forge flow links.
This applies to queued jobs, active jobs, and the queued successor
resolved through `repeatChain`, so a successful `Update` response is durable
across broker restarts. SQLite flushes a pending buffered insert before updating
the data blob; otherwise an update performed immediately after a non-durable
push could match no row and the later insert would restore the original payload.

`changeJobPriority` updates the indexed heap and persists both the effective
`priority` and `lifo` tie-break while holding the owning shard lock. The
effective `lifo` value comes from the heap's replacement `Job`, so omitting the
optional flag preserves its current value on disk. As with other post-insert
mutations, SQLite first flushes a pending buffered insert. A successful
`ChangePriority` therefore retains identical scheduling order after broker
recovery.

## Data Models

See [data-model](../data-model.md) for full `Job` and the events shape. Most relevant here:

- `JobLocation` (`src/domain/types/queue.ts:137-141`), the discriminated union stored in `jobIndex` that drives every dispatch:
  ```typescript
  | { type: 'queue'; shardIdx: number; queueName: string }
  | { type: 'processing'; shardIdx: number; queueName: string }
  | { type: 'completed'; queueName: string }
  | { type: 'dlq'; queueName: string }
  ```
- `JobState` (`src/domain/types/jobs/model.ts:6-13`): `waiting | prioritized | delayed | active | completed | failed`. `getJobState` may additionally return the literal `'waiting-children'` (jobs parked in `waitingDeps`/`waitingChildren`) and the sentinel `'unknown'`.
- `PausedDerivedCounts` (`pausedView.ts:14`): when paused, `waiting`+`prioritized` collapse into `paused` to avoid double-counting (#92). Same shape feeds `GetJobCounts` (`handlers/query.ts:65-89`), the client SDK, and the dashboard.

## Business Logic / Control Flow

### getJob (`src/application/operations/query/jobLookup.ts:6-61`)

1. Read `jobIndex.get(jobId)`. If absent, fall back to SQLite: `storage.getBufferedJob` first, then `storage.getJob`, then `storage.getDlqEntry`, and finally `completedJobsData` (`jobLookup.ts:10-18`). This keeps `getJob` working for buffered writes and after a restart before the index is repopulated.
2. Otherwise dispatch on `location.type`. For `queue`, take a read lock and probe run queue → `waitingDeps` → `waitingChildren`. For `processing`, read under the processing lock. For `completed`, prefer SQLite then cache. For `dlq`, prefer the SQLite DLQ entry, then the in-memory DLQ shard.
3. **Stale-snapshot chase (false-null fix):** the location snapshot is only valid until the first await. While the reader waits on the shard read lock (writers have priority), a concurrent pull can pop the job and move it queue -> processing (the pull flips `jobIndex` atomically with the pop, see job-lifecycle.md). On a lookup miss, `getJob` re-reads the index: if the entry object changed identity, the job MOVED and the lookup retries at the fresh location (up to 4 passes, each requiring a further transition of that very job); if unchanged, the miss is genuine and `null` is returned. This preserves the invariant that `getJob(id) === null` is permanent for never-reused uuidv7 ids (no `JOB -> null -> JOB(active)` flicker). Index entries are always replaced, never mutated, so the identity comparison is exact.

### getJobState (`src/application/operations/query/state.ts:25-60`)

1. Fast path: `completedJobs.has(jobId)` → `Completed`.
2. No index entry → `resolveStateFromStorage` (`src/application/operations/query/state.ts`): DLQ → `Failed`; a current buffered row is checked before SQLite, then `completed`/`active`/`waiting-children` map directly and ready states use `runAt`/priority. This keeps a buffered completion reachable after bounded hot-cache eviction.
3. `queue` location → under read lock, classify by map membership and `runAt`/`priority`; `processing` → `Active`; `dlq` → `Failed`.
4. Same stale-snapshot chase as `getJob`: a `queue`-location miss with a changed index entry retries at the fresh location instead of reporting a false `'unknown'` mid-pull.

### getJobs (`src/application/operations/query/pagination.ts`)

The hard part is correct pagination when results come from multiple
non-offset-aware sources (SQLite jobs table + current write-buffer ownership +
in-memory DLQ, `waiting-children` maps, and the paused view).

- Normalizes `state` (string | string[] | empty → `null` = unfiltered).
- Storage path: SQL applies the requested logical-state predicate, stable ordering, and pagination together. `waiting`, `prioritized`, and `delayed` are translated to predicates over persisted `state`, `run_at`, and `priority`; ordering is `(created_at, id)` in the requested direction and uses the schema-v14 queue indexes.
- Accepted jobs can still be owned by SQLite's `WriteBuffer`, including a
  sub-threshold batch. For each ID, `jobIndex` and actual heap, dependency,
  processing, or completed membership are authoritative over the buffered
  object's original admission state. Queries exclude a stale SQLite copy,
  merge the current job without flushing, and include it in the same stable
  order.
- If a derived source contributes (buffered jobs, DLQ, paused jobs, or
  `waiting-children`), every source is gathered from index zero, deduplicated by
  job ID, globally sorted by `(createdAt, id)`, and sliced `[start, end)` exactly
  once. Pushing an offset into only one source would drop or duplicate rows
  across pages.
- Dependency-gated jobs in `waitingDeps` may retain their ready-state row, while jobs explicitly moved into `waitingChildren` persist `state='waiting-children'`. In-memory membership is authoritative while running; their IDs are deduplicated against SQL before global pagination, and they appear only when that logical state is requested.
- Paused semantics: `resolveStateNeeds` (`src/application/operations/query/collect.ts:94-107`) suppresses explicit `waiting`/`prioritized` queries on a paused queue; those jobs are returned only under `paused` (`src/application/operations/query/collect.ts:109-148`). An unfiltered query still lists them by their temporal state.
- In-memory path (embedded, no storage): `collectJobsByState` gathers every matching source before sorting and slicing; it never truncates insertion order before applying descending order.
- Sources are appended with `appendAll` (`src/shared/arrays.ts`) rather than `push(...array)`, which threw `RangeError` on queues of several hundred thousand jobs, and temporal jobs are collected and tagged with their `_state` in a single pass over the queue (`forEachJob`) without intermediate copies. The global sort stays the engine's stable `Array.prototype.sort`: gathered jobs are usually already in `createdAt` order (in either direction), which it handles in about linear time.

### cancelJob (`jobCancel.ts`, `completedRemoval.ts`)

Dispatches on the `jobIndex` location. An active (`processing`) or failed (`dlq`)
job is never removed: `cancelJob` returns `false`.

**Pending job (`type === 'queue'`).** Under the shard write lock it tries three
locations in order, each with different bookkeeping:

1. Run queue: `remove`, `decrementQueued`, `removeFromTemporalIndex`, release owned `uniqueKey` and `customIdMap`, delete index + SQLite row.
2. `waitingChildren`: delete map entry, release owned `customIdMap`, delete index + row; does NOT decrement (these were never counted as queued).
3. `waitingDeps` (#102 fix): delete, `unregisterDependencies(jobId, dependsOn)`, release owned `uniqueKey` and `customIdMap`, delete index + row; no decrement (flow-chain dependents skip `incrementQueued`), but the uniqueKey reservation and dependency-index entries MUST be released here.

On success emits `Removed` with `prev: 'waiting'`.

**Completed job (`type === 'completed'`, or no index entry while SQLite still
holds a `completed` row, issue #155).** The end state is exactly what
`removeOnComplete` would have produced at completion time:

1. Resolve the current completed generation: the `completed` location (its
   queue, and `completedAt` from `completedJobsData` or the SQLite row), or, for
   a generation the bounded `completedJobs` set evicted (or a restart did not
   load), the SQLite `completed` row when no buffered write and no DLQ entry
   exists for the ID. Anything else returns `false`.
2. Take the write lock of that queue's shard (lock order `jobIndex` →
   `completedJobs` → `shards[N]`) and re-resolve the generation; if it was
   retried, cleaned or replaced meanwhile, return `false`.
3. When a live dependency consumer exists and `dependencyResults` does not
   retain the result yet (the consumer registered after the result left the
   bounded `jobResults` cache), retain it from the cache or SQLite, so a flow
   parent keeps reading the child value exactly as for a removeOnComplete child
   (`getChildrenValues` then keys it by the bare child ID, as it does for a
   removeOnComplete child).
4. `commitRemovedCompletion(job, ctx, completedAt)`: one SQLite transaction
   deletes the `jobs` row, the `job_results` row and parent `flow_failures`
   values and upserts the payload-free `dependency_completions` proof with the
   original completion time, pinned when a dependent still waits; only then is
   the proof published in `depCompletions`. A failed write throws before any
   memory changes, so the job, its result and its counters stay untouched.
5. `releaseCompletedProjections` (shared with `cleanCompletedJobs`) drops
   `jobResults`/`jobResultQueues`, `jobLogs`/`jobLogQueues`, `completedJobs`,
   `completedJobsData` and the `jobIndex` entry, each only when this generation
   owns it, so a newer generation under the same custom ID is never touched.
6. Emits `Removed` with `prev: 'completed'` after the lock is released.

The SQLite `completed_job_counts` triggers decrement the retained-completion
count when the row is deleted; without persistence, counts derive from
`completedJobs`. `totalCompleted` stays a lifetime metric. A later dependent
resolves from the proof, and re-adding the same custom ID retires it like any
removeOnComplete proof.

**Reply.** `cancelWithOutcome` (`domain/job/cancellation.ts`) wraps the boolean:
when nothing was removed it reads `getJobState`. Cancel is retried only when that
state is one Cancel removes and differs from the state read after the previous
refusal (the job moved between the refusal and the read, an active job that
completed for instance); a non-removable refusal stops after one attempt, a
stable refusal of a removable state (a PostgreSQL protected producer) after two,
and `MAX_CANCEL_ATTEMPTS` (3) bounds every Cancel. Each attempt targets the job ID,
so a job re-added under the same custom ID while a Cancel is in flight can be the
one removed, as with a Cancel sent a moment later. The TCP/HTTP handler answers
`Job not found or cannot be cancelled` for `unknown` and `Job cannot be cancelled:
not in queue (current state: <state>)` otherwise. When the final state is
`unknown`, the outcome also calls the port's optional `forgetRemovedResult(id)`
synchronously after the read (`QueueManager` drops the ID's `removedResults`
record; PostgreSQL inherits it and never writes that record), so an ACK with
`removeOnComplete` that landed between the refusal and the read leaves no result
behind a Cancel that reports the job missing. Every reporting transport uses this
outcome: the TCP `Cancel` handler, HTTP `DELETE /jobs/:id` (through the same
handler) and the embedded `removeAsync()`/`job.remove()` (`removeJob`). The
boolean callers of `QueueManager.cancel` (embedded fire-and-forget `remove()`, the
MCP embedded backend, the cloud `job:cancel` command, flow rollback) report no
missing job, so only the drop before the removal applies to them.

### moveJobToDelayed (`jobMoveOperations.ts`)

Handles **active** (`processing`) jobs only. Two-phase: remove from the processing shard under `processingLocks[procIdx]`, then under `shardLocks[idx]` release resources, verify `jobIndex` still records `{ type: 'processing', queueName: job.queue }` (so a concurrent `obliterate` cannot be resurrected, notifying waiters on abort only when the queue still exists in `shard.queues`), reset `startedAt = null`, `runAt = now + delay`, push back to the queue, call `incrementQueued` with `job.runAt > now`, call `shard.notify()`, and persist `storage.updateRunAt(jobId, job.runAt)` synchronously inside the shard lock (after in-memory notification so a storage error cannot leave waiting pullers unnotified). Emits `Delayed` only when the move succeeds. Jobs already **in the queue** (`waiting`/`prioritized`/`delayed`) never reach this op: the `QueueManager.moveToDelayed`/`changeDelay` dispatcher routes them to `changeWaitingDelay` (in-place `runAt` update under `shardLocks`). `changeWaitingDelay` updates `ShardMetrics.updateDelayed` so shard delayed tracking stays synchronized, calls `shard.notify` whenever the job becomes immediately ready (`newRunAt <= now`) or earlier (`newRunAt < prevRunAt`), and persists `storage.updateRunAt(jobId, newRunAt)` inside the lock. Both routes persist the new `run_at` via `storage.updateRunAt` (re-deriving `state` from the future timestamp and clearing `started_at`), so the delay survives a restart.

### moveToWaitingChildren (`jobStateTransitions.ts`)

Claims an active job from its processing shard, then under the queue shard lock
releases its concurrency/group/owned unique-key resources, revalidates that
`jobIndex` still records `{ type: 'processing', queueName: job.queue }` (aborting
without resurrection if the queue was obliterated in the gap, and notifying only
when the queue still exists in `shard.queues`), clears `startedAt`,
stores it in `waitingChildren`, updates `jobIndex`, appends the transition,
notifies the queue, and persists synchronously through `markWaitingChildren`
inside the shard lock before emitting `waiting-children` once. The synchronous
critical section contains no `await`. The TCP command and all public Queue/Worker/Job
factories use this same transition, and restart recovery preserves the parked row.

### discardJob (`jobMoveOperations.ts`)

For a **queued** job, executes removal, `decrementQueued`, `removeFromTemporalIndex`, owned `uniqueKey` release, `addToDlq`, `jobIndex` update, `customIdMap`/`dependencyResults` cleanup, and synchronous SQLite persistence (`saveDlqEntry` + `deleteJob`) inside a single shard write lock after revalidating `jobIndex`, preventing concurrent `obliterate` resurrection. For a **processing** job, claims from the processing shard and then under the destination shard lock calls `releaseJobResources`, revalidates `jobIndex` against obliteration (notifying on abort only if the queue still exists in `shard.queues`), calls `shard.notify()`, and commits the DLQ entry, index update, `customIdMap`/`dependencyResults` cleanup, and SQLite writes together (completing in-memory cleanup and notifications before throwing storage calls).

The manager wrapper authorizes the optional lease token before entering this
two-phase claim. Worker `Job.discard()` is public `void`, so the Worker records
and awaits the internal broker settlement: the processor's later return or
throw cannot publish a second terminal outcome, graceful close cannot tear down
the pool under the command, and duplicate calls share one transition.

### Queue control

- `drainQueue` (`queueControl.ts`): `shard.drain` releases owned `uniqueKey` entries and returns `{ count, jobIds, customIds }`; the operation then deletes each `jobIndex` and owned `customIdMap` entry, releases dependency-result consumers, and calls `safeDeleteJob` so a buffered/on-disk add cannot resurrect a drained job.
- `cleanQueue` (`queueControl.ts`): normalizes `wait`→`waiting`, dispatches to
  waiting-like, completed, or failed cleanup, and normalizes the default limit
  to 1000. Waiting-like cleanup loops while `removed.length < maxJobs`, pruning
  orphaned `temporalIndex` entries (jobs already pulled or removed) so stale
  index entries cannot starve cleanup of live queued jobs, and releases owned
  `uniqueKey` and `customIdMap` entries alongside `jobIndex` and SQLite rows.
  SQLite completed cleanup is database-authoritative: it keyset-scans
  `(completed timestamp,id)` oldest-first beyond the bounded hot cache, skips
  results owned by live dependency consumers, and transactionally deletes the
  job, result, and related flow-failure rows before returning exact committed
  ownership records. Memory projections are removed only when they still belong
  to that completed queue, so a newer generation that reused the ID in another
  queue survives. Memory mode compares UTF-8 ID bytes with SQLite `BINARY`
  semantics, so equal-timestamp pages use the same deterministic order.
- `obliterateQueue` (`queueControl.ts`): `QueueManagerControl.obliterate`
  first calls the storage-level `deleteJobsForQueue`, which removes pending
  buffered inserts and atomically clears durable jobs/results, DLQ,
  flow failures, completion proofs/pins, telemetry, and queue/group state without
  loading every historical ID. Only after that transaction succeeds does `shard.obliterate`
  clear the run queue, DLQ, dependency-gated jobs, reverse indexes, unique keys,
  limiters, temporal indexes, and `WaiterManager` queue state (waking any active
  waiters and releasing ephemeral queue entries). Bounded result/log owner maps discover cold
  auxiliary entries; processing jobs already extracted by ACK/FAIL remain
  discoverable through their queue-bearing `jobIndex` location. A storage error
  at any durable deletion step is propagated with all runtime state intact, and
  retrying the operation is safe.

## Concurrency & Locking

Lock acquisition follows the project hierarchy: `jobIndex` (plain `Map`, read without a lock) → `completedJobs` → `shards[N]` → `processingShards[N]`. Pattern throughout: read the index entry first, then acquire the matching `RWLock`.

- Queries use `withReadLock` on `shardLocks[idx]` / `processingLocks[idx]`. `getJobResult`, `getJobProgress`, `getJobByCustomId` read fast paths without shard locks.
- Mutations use `withWriteLock`. `changeJobPriority`, `promoteJob`, `updateJobData` (queue branch) take a single shard write lock.
- `moveJobToDelayed` and `discardJob` are **two-phase** (release processing lock, then acquire a shard lock). There is a window where the job is in neither structure; concurrent queries can briefly report it as `unknown`/not-found. This is accepted because the source job was already removed from processing, so no double-execution occurs.
- `queueControl.pauseQueue`/`resumeQueue`/`getQueueCount` delegate to `Shard` methods that manage their own internal state; no lock taken at this layer.
- Lock acquisition is bounded by `LOCK_TIMEOUT_MS` (default 5000ms); see [Concurrency & Locking](./concurrency-and-locking.md).

PostgreSQL destructive commands share a separate transaction protocol: discover
candidates, lock their dependency identities in sorted order, lock candidate and
live-consumer rows in sorted order, revalidate the command predicate, then delete
only producers whose consumers are deleted in the same transaction. Single-item
operations return `false` for a protected producer; range cleanup skips it;
`obliterate` rejects if another queue still consumes one of its jobs. These rules
are PostgreSQL-specific and do not alter the synchronous SQLite implementation.

## Edge Cases & Failure Modes

- **Post-restart recovery:** `getJob`/`getJobState` fall back to SQLite (buffered writes + jobs table + DLQ + raw state) when `jobIndex` has no entry (`src/application/operations/query/jobLookup.ts:9-19`, `src/application/operations/query/state.ts:6-23`). Without storage (pure embedded) they return `null`/`'unknown'`.
- **Pull-transition visibility:** during a pull, the queue pop, the `processingShards` insert, and the `jobIndex` flip happen in one synchronous critical section (`src/application/operations/pullStateTransition.ts:149-184`), and `getJob`/`getJobState` chase a moved location on miss, so a poller can no longer observe a transient `null`/`'unknown'` for a job that is being handed to a worker (repro: `test/repro-getjob-false-null-during-pull.test.ts`).
- **Paused double-count avoidance (#92):** `pausedView` and `resolveStateNeeds` guarantee a single job is reported in exactly one bucket. Verified by the shared `pausedView` helper used across SDK/TCP/dashboard so surfaces cannot drift.
- **Pagination & read-only queue inspection safety:** logical-state filtering happens before SQL `LIMIT/OFFSET`; `getJobs` returns `[]` immediately for non-finite bounds, `end <= start`, or `start > 10_000_000` (`MAX_PAGE_OFFSET`), clamps negative `start` to `0` and `limit` to `100_000` (`MAX_PAGE_LIMIT`) so scientific-notation or huge query params (e.g. `1e21`) never trigger SQLite `datatype mismatch`, and reads `shard.isPaused(queue)` without creating phantom queue state. `getQueueCount` likewise uses `shard.queues.get(queue)?.size ?? 0` so polling unknown queue names never allocates phantom queues. Derived sources are merged and deduplicated before one final slice. `(created_at, id)` is the deterministic tie-breaker for both ascending and descending pages.
- **`cleanQueue` with `state='active'` is intentionally unsupported** (`queueControl.ts:188-224`): cleaning in-flight jobs would race the worker ack path and leak concurrency/uniqueKey/group slots. Use `fail` or `discard` instead (`cancelJob` never removes an active job). Unknown states also return `[]`.
- **Completed cleanup failure ordering:** SQLite deletion commits before any
  completed cache/index/result/log projection is removed. A storage error is
  propagated with memory unchanged, so retry is safe; protected dependencies
  are scanned past and do not consume the requested deletion limit. Returned
  queue ownership also fences same-ID reuse: cleanup of an old completion never
  removes a newer generation in another queue. If a same-ID DLQ generation
  survives the completed-row deletion, its shared result and flow-failure state
  survive too.
- **Policy publication and empty-queue cleanup:** queue-level pause, rate,
  concurrency, stall, and DLQ mutators publish the queue name before attempting
  their durable state write. If SQLite throws, the name remains reachable for
  inspection/retry. Single, batch, and flow pushes separately reference-count
  queue admissions until their `finally`, so cleanup cannot unregister a name
  while an admission callback or lock wait is in flight. An obliterate during
  that window leaves a tombstone: the final admission release re-registers only
  if post-obliterate state exists, otherwise it synchronously removes the name.
- **Obliterate versus terminal publication:** ACK/ACKB/FAIL revalidate queue
  ownership after processing extraction and before publishing the terminal
  generation. If obliteration wins that gap, the late transition is ignored
  instead of resurrecting a completed or failed job.
- **Idempotency / not-found:** all mutations return `false` (or `[]`) when the job is absent or in the wrong location; `promoteJob`/`changeJobPriority` only act on queued jobs, `cancelJob` acts on queued and completed jobs, and `updateJobProgress` plus the low-level `moveJobToDelayed` claim operation require an active job. The public manager-level `moveToDelayed`/`changeDelay` dispatcher supports both queued and active jobs as described above. `promoteJob` no-ops if `runAt <= now` (already due).
- **Argument validation (2.9.10 results):** `QueueManager.changePriority` accepts any
  finite priority, grouped jobs included (a numeric string is its number), and normalizes
  any non-nullish `lifo` via `Boolean(lifo)` (`domain/job/mutations.ts:60-71`); `updateProgress` never rejects (`normalizeProgress`: NaN is
  0, `'50'`/`true`/`null` are 50/1/0, other text is 0 with the text as the message);
  `updateJobData` requires JSON-serializable data, with no size limit; `changeDelay`/
  `moveToDelayed`/`changeWaitingDelay` take any finite delay (`delayArgument`: a negative
  one keeps its past run time, `now + delay`, so the job is ready at once and sorts
  ahead of equal-priority FIFO jobs with later run times, as on 2.9.10; priority
  and LIFO ordering still apply); `clearLogs` applies `keepLogsArgument` (0 or less
  clears all, a fraction keeps its whole part) and rejects only NaN or text; `pull*`
  honour any `timeoutMs` (`pullTimeoutArgument`: negative or NaN is no wait, no 60 s cap) and `pullWithLock`/`extendLock`
  grant any finite lease. See [Job Options Validation](./job-options-validation.md).
- **Progress clamping and durability:** `updateJobProgress` clamps to `[0,100]`,
  preserves the prior message when a later update omits one, refreshes
  `lastHeartbeat`, and writes all three values through to SQLite while the
  processing lock is held. A confirmed update therefore survives active-job
  crash recovery. PostgreSQL applies the same omitted-message rule under its
  job-row lock and commits the effective payload and event atomically; it does
  not alter the synchronous SQLite path. The progress webhook failure is caught
  and logged, never propagated.
- **Active-to-waiting durability:** `moveActiveToWait` persists `runAt`, derived
  `state='waiting'`, and `startedAt=NULL` after the in-memory claim/requeue.
  Restart therefore reloads the job as ready work without charging a phantom
  crash attempt.
- **`updateJobData` repeat-chain follow:** when the target id is completed/missing, it follows `repeatChain` to patch the successor job created by `handleRepeat` (`src/application/operations/jobManagement.ts:171-196`).
- **Other SQLite cleanup failures swallowed:** waiting/failed cleanup still
  uses `safeDeleteJob`/`safeDeleteDlqEntry` and catches errors (for example
  `SQLITE_FULL`) after clearing memory. Completed cleanup uses the
  storage-first transaction described above and propagates failures.
- **Memory-bound visibility:** completed-job queries depend on bounded LRU/Set collections: `completedJobs` (50k), `jobResults` (10k), `jobLogs` (10k), `customIdMap` (50k). Once evicted, results/custom-id lookups fall back to SQLite or return `null`. `getJobByCustomId` returns `null` if the LRU has evicted the mapping.
- **Dependency-safe obliterate:** `shard.obliterate` removes queue-owned jobs from both `waitingDeps` and `waitingChildren`. Removing a `waitingDeps` job goes through `DependencyTracker.removeWaitingJob`, so its waiter id is also deleted from every reverse `dependencyIndex` entry. The returned id set then drives global-index and SQLite cleanup; no `waiting-children` ghost remains queryable after the operation.
- **Memory-only completion ownership:** payload-free `removeOnComplete` evidence
  retains its source queue alongside the bounded ID. Memory-only obliteration
  deletes just that queue's proofs, while eviction, hydration, and same-ID reuse
  transfer or clear the owner with the proof.
- **PostgreSQL completion-only obliterate:** queue-owned completion tombstones
  are candidates even when their full job rows have already been removed.
  Obliteration therefore cannot leave an old generation observable, while a
  cross-queue live consumer makes the complete transaction fail atomically.
- **Dependency counts on the public Queue client:** `Queue.getJobCounts()` and `getJobCountsAsync()` expose the server/manager's `'waiting-children'` bucket in both embedded and TCP modes. An empty or obliterated queue returns the key with value `0`, preserving a stable shape and allowing count/list conservation checks at the public boundary.
- **`finishedOn`/`processedOn` on list queries (#104):** these fields are populated client-side. `getJob` (single) already returned them via `buildJobProperties`, but list paths build results with `createSimpleJob`, which hard-codes them `undefined`. The fix patches `src/client/queue/operations/query.ts` to mirror the single-job mapping (numeric `startedAt`/`completedAt` → `processedOn`/`finishedOn`, `null`→`undefined`). Failed jobs intentionally keep `finishedOn` undefined (no `completedAt`). See [Client SDK: Queue](./client-queue-sdk.md).

## Configuration

- `cleanQueue` `limit` default: 1000 (`queueControl.ts:204`); `getJobs` default `end`: 100. An explicit `end: -1` is exhaustive: embedded reads use an effectively unbounded end, while the TCP client drains 1,000-row pages until exhaustion.
- `LOCK_TIMEOUT_MS` (default 5000) bounds the read/write locks taken by these operations.
- Memory-bound sizes (affect query result availability): `completedJobs=50000`, `jobResults=10000`, `jobLogs=10000`, `customIdMap=50000`; cleanup runs every 10s. `completedRetentionMs` is separately disabled by default and enables bounded durable SQLite cleanup when set. See [Configuration & Entrypoint](./configuration.md).
- `BUNQUEUE_DATA_PATH` (and the `BQ_DATA_PATH`/`DATA_PATH`/`SQLITE_PATH` fallbacks) determine whether the SQLite fallback paths in queries are active.

## Related Docs

- [Job Lifecycle (push / pull / ack / fail)](./job-lifecycle.md)
- [Core Queue Engine (QueueManager & Shards)](./core-queue-engine.md)
- [Dead Letter Queue (DLQ)](./dead-letter-queue.md)
- [Stats, Metrics & Monitoring](./stats-and-monitoring.md)
- [TCP Server Command Handlers](./tcp-server-handlers.md)
- [Concurrency & Locking](./concurrency-and-locking.md)
- [Persistence (SQLite, WriteBuffer, ReadThrough)](./persistence.md)
- [FlowProducer & Job Dependencies](./flow-producer.md)
- [Client SDK: Queue](./client-queue-sdk.md)
- [Architecture](../architecture.md) · [Data Model](../data-model.md)
