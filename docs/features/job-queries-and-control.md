# Job Queries & Queue Control

> **Category:** Jobs · **Source:** `src/application/operations/query/`, `src/application/operations/{queryOperations,jobManagement,jobPromotion,jobCancel,completedRemoval,jobMoveOperations,jobClaim,queueControl}.ts`, `src/domain/job/cancellation.ts`, `src/shared/pausedView.ts`

## Purpose & Scope

Implements the read and mutation surface of `QueueManager` as pure context-driven functions shared across embedded, TCP, HTTP, and MCP: point/list job queries, state and result resolution, individual job mutations (cancel, promote, discard, re-prioritize, re-delay, update data/progress), and queue-wide controls (`pause`, `resume`, `drain`, `obliterate`, `clean`, `listQueues`, `count`).

Delegated: push/pull/ack/fail ([Job Lifecycle](./job-lifecycle.md)), aggregate count computation (`statsManager`, [Stats & Monitoring](./stats-and-monitoring.md)), DLQ maintenance ([Dead Letter Queue](./dead-letter-queue.md)), manager-level `obliterate` orchestration (`queue-manager/control.ts`), and wire framing ([TCP Server Handlers](./tcp-server-handlers.md)).

## Public Interface & State Model

- **Queries (`queryOperations.ts`):** `getJob`, `getJobResult`, `getJobByCustomId`, `getJobProgress`, `getJobState`, `getJobs(queue, shardIdx, { state?, start?, end?, asc? }, ctx)`.
- **Cancellation (`jobCancel.ts`, `completedRemoval.ts`, `domain/job/cancellation.ts`):** `cancelJob`, `removeCompletedJob`, `CANCEL_JOB_NOT_FOUND_ERROR`, `cancelRefusedError`, `cancelWithOutcome`.
- **Mutations (`jobManagement.ts`, `jobPromotion.ts`, `jobMoveOperations.ts`):** `updateJobProgress`, `updateJobData`, `changeJobPriority`, `moveJobToDelayed`, `discardJob`, `promoteJob`, `promoteJobs`.
- **Queue control (`queueControl.ts`, `pausedView.ts`):** `pauseQueue`, `resumeQueue`, `isQueuePaused`, `drainQueue`, `obliterateQueue`, `cleanQueue`, `getQueueCount`, `listAllQueues`, `pausedView`.

`JobLocation` in `jobIndex` dispatches every lookup: `{ type: 'queue' | 'processing', shardIdx, queueName }` or `{ type: 'completed' | 'dlq', queueName }`. `getJobState` returns `JobState | 'waiting-children' | 'unknown'`. When a queue is paused, `pausedView` collapses `waiting` + `prioritized` into `paused` so jobs are never double-counted.

TCP commands: `GetJob`, `GetState`, `GetResult`, `GetProgress`, `GetJobByCustomId`, `GetJobs`, `GetJobCounts`, `GetCountsPerPriority`, `Count`, `Cancel`, `Progress`, `Promote`, `PromoteJobs`, `Discard`, `Update`, `ChangePriority`, `MoveToDelayed`, `ChangeDelay`, `Pause`, `Resume`, `IsPaused`, `Drain`, `Obliterate`, `Clean`, `ListQueues` (see [Protocol](../protocol.md)).

## Query Semantics

### `getJob` & `getJobState` (`query/jobLookup.ts`, `query/state.ts`)

- Reads `jobIndex` first; if absent, falls back to SQLite (`getBufferedJob` -> `getJob` -> `getDlqEntry` -> `completedJobsData`).
- **Stale-snapshot chase:** because a concurrent pull atomically pops the job, inserts into `processingShards`, and replaces its `jobIndex` entry while a reader waits on `shardLocks`, a lookup miss re-reads `jobIndex`; if the entry identity changed, it retries at the new location (up to 4 passes) rather than returning a transient `null` / `'unknown'`.
- **Result contract:** `getJobResult` distinguishes persisted `null` from missing via `hasResult()` (never truthiness, preserving `0`, `false`, `''`, `null`). `getCompletionAsync` returns `{ found, result }`, consulting retained completions then `removedResults` ([Core Queue Engine](./core-queue-engine.md#removed-result-retention)); `getResultAsync` (`GetResult`) reads retained completions only. PostgreSQL overrides `getCompletionAsync` with a direct completion-table read. `handleGetJob` checks the sync result cache first and only awaits `getResultAsync` when `state === 'completed'` and cached result is `undefined`.

### `getJobs` (`query/pagination.ts`, `query/collect.ts`)

- Applies logical-state filtering (`waiting`, `prioritized`, `delayed`, `waiting-children`, `paused`, `active`, `completed`, `failed`) before slicing, ordered deterministically by `(created_at, id)` in the requested direction (using schema-v14 queue indexes on SQLite).
- Bounds safety: returns `[]` for non-finite bounds, `end <= start`, or `start > 10_000_000` (`MAX_PAGE_OFFSET`); clamps negative `start` to `0` and limit to `100_000` (`MAX_PAGE_LIMIT`); avoids allocating phantom queues on unknown names (same for `getQueueCount`).
- When derived sources contribute (unflushed `WriteBuffer` rows, DLQ, paused view, `waiting-children`), gathers all sources from index `0` (with `jobIndex`/live memory authoritative over stale buffered states), deduplicates by ID, globally sorts by `(createdAt, id)` (using `appendAll` instead of spread `push`), and slices `[start, end)` once.
- On a paused queue, explicit `waiting`/`prioritized` queries return `[]` while `paused` returns them; unfiltered queries list all jobs by temporal state.

## Mutation Semantics

### `cancelJob` (`jobCancel.ts`, `completedRemoval.ts`)

Dispatches by `jobIndex` location; **never removes `processing` or `dlq` jobs** (returns `false`):

- **Pending (`type === 'queue'`):** under the shard write lock checks run queue (`remove`, `decrementQueued`, `removeFromTemporalIndex`, release `uniqueKey`/`customIdMap`, delete index + row), `waitingChildren` (no queued decrement), then `waitingDeps` (also `unregisterDependencies` + `uniqueKey`/`customIdMap`, no queued decrement). Broadcasts `Removed` (`prev: 'waiting'`).
- **Completed (`type === 'completed'` or cold SQLite `completed` row):** resolves generation under `jobIndex -> completedJobs -> shards[N]`, retains result in `dependencyResults` if a live consumer exists, commits `commitRemovedCompletion` (one SQLite transaction deleting `jobs`/`job_results`/`flow_failures` and upserting a payload-free `dependency_completions` proof with the original completion time, pinned if referenced), then drops memory projections (`releaseCompletedProjections`, checking ownership so reused custom IDs survive) and emits `Removed` (`prev: 'completed'`). Failed SQLite writes throw before mutating memory.
- **Reply & retry (`cancelWithOutcome`):** retries on refusal only if `getJobState` reports a different removable state (max `MAX_CANCEL_ATTEMPTS = 3`). Replies `Job not found or cannot be cancelled` for `unknown` (calling `forgetRemovedResult(id)` to close the concurrent `removeOnComplete`-ACK race) and `Job cannot be cancelled: not in queue (current state: <state>)` otherwise.

### Delay, Priority, Data, Progress & Discard

- **`ChangeDelay` / `MoveToDelayed`:** share the manager dispatcher in `queue-manager/job-management.ts`. Queued jobs run `changeWaitingDelay` in place (updating `ShardMetrics.updateDelayed`, notifying when `newRunAt <= now` or earlier, persisting `updateRunAt`); active jobs run two-phase `moveJobToDelayed` (extract from processing -> under shard lock release resources, revalidate `jobIndex` against `obliterate`, set `startedAt = null`, `runAt = now + delay`, push, increment queued, notify, persist `updateRunAt`, emit `Delayed`). Public `moveToDelayed(id, timestamp)` converts absolute timestamps to relative `delay = max(0, timestamp - now)`.
- **Lease enforcement on active mutations:** `MoveToDelayed`, `ChangeDelay`, `MoveToWait`, `MoveToWaitingChildren`, and `Discard` enforce the same lease preflight as ACK/FAIL when a lock exists (missing/wrong token leaves job/lock intact; lockless jobs allow administrative calls). Processor-bound `Job` proxies forward the worker's delivery token implicitly; `PUT /jobs/:id/delay` omits `token` (requires lockless active job or queued job) while `POST /jobs/:id/move-to-delayed` forwards `body.token`.
- **`moveToWaitingChildren`:** claims from processing, releases resources under shard lock, revalidates `jobIndex`, clears `startedAt`, parks in `waitingChildren`, notifies, and persists `markWaitingChildren` synchronously before emitting `waiting-children`.
- **`discardJob`:** moves queued (single shard write lock) or active (two-phase processing -> shard lock, revalidating `jobIndex` against `obliterate`) jobs to DLQ and persists `saveDlqEntry` + `deleteJob` synchronously inside the shard lock. Worker `Job.discard()` awaits internal settlement so the processor cannot emit a second terminal outcome.
- **`updateJobData`:** mutates and persists under shard lock (flushing any pending buffered insert first), following `repeatChain` if the target already completed. For jobs with broker-owned flow metadata (`__parentId`, `__parentQueue`, `__childrenIds`, `__flowParentId`, `__flowParentIds`), requires a plain object, rejects caller `__*` keys, and merges existing metadata back atomically.
- **`changeJobPriority`:** updates heap and persists effective `priority` and `lifo` under shard lock (flushing buffered inserts first).
- **`updateJobProgress`:** clamps to `[0, 100]`, preserves prior message when omitted, refreshes `lastHeartbeat`, persists under processing lock (PG commits payload + event atomically), emits `progress` + webhook (webhook failures logged, never thrown).
- **`promoteJob` / `promoteJobs`:** promotes delayed queued jobs (`runAt <= now` is a no-op).
- **Argument coercion:** `changePriority` accepts any finite priority (numeric strings coerced; `Boolean(lifo)`); `updateProgress` normalizes via `normalizeProgress` (never rejects); `changeDelay`/`moveToDelayed` accept any finite delay (negative delays set past `runAt`, making the job immediately waiting ahead of later FIFO peers); `clearLogs` uses `keepLogsArgument` (rejects `NaN`/text).

### Queue Control (`queueControl.ts`)

- **`pauseQueue` / `resumeQueue`:** publish queue name before durable `queue_state` write; emit `Paused`/`Resumed` + dashboard events.
- **`drainQueue`:** clears run queue, releases owned `uniqueKey`/`customIdMap`/`jobIndex`/`dependencyResults`, and calls `safeDeleteJob`.
- **`cleanQueue`:** normalizes `wait` -> `waiting`, default `limit = 1000`. **`state='active'` and unknown states return `[]`** (cleaning active jobs would race ACK and leak slots). Waiting cleanup prunes orphaned `temporalIndex` entries. SQLite completed cleanup keyset-scans `(completed_at, id)` oldest-first beyond the hot cache, skips live dependency consumers, commits SQLite deletion before clearing owned memory projections (fencing reused custom IDs; preserving surviving DLQ generations' results/flow-failures), and propagates storage errors (waiting/failed cleanup swallows storage errors via `safeDelete*`). Memory mode uses UTF-8 `BINARY` ID tie-breaking matching SQLite.
- **`obliterateQueue`:** `QueueManagerControl.obliterate` first runs storage-level `deleteJobsForQueue` (clears buffered inserts, jobs, results, DLQ, flow failures, completion proofs/pins, telemetry, queue/group state); only on commit does `shard.obliterate` wipe run queue, DLQ, `waitingDeps`, `waitingChildren`, reverse indexes, unique keys, limiters, temporal indexes, and `WaiterManager` waiters. Storage failure leaves runtime state intact for retry.

## Concurrency & PostgreSQL Differences

- **Lock hierarchy:** `jobIndex` (lock-free read) -> `completedJobs` -> `shards[N]` -> `processingShards[N]`, bounded by `LOCK_TIMEOUT_MS` (`5000` ms). Queries use `withReadLock`; single-shard mutations use `withWriteLock`. `moveJobToDelayed`, `moveToWaitingChildren`, and `discardJob` (active branch) are two-phase (processing lock released before shard lock; brief window where concurrent queries may see `unknown`, no double execution).
- **Obliterate vs terminal ops:** ACK/ACKB/FAIL revalidate `jobIndex` under the shard lock so a concurrent `obliterate` is never resurrected.
- **PostgreSQL destructive ops:** discover candidates, lock dependency identities and candidate/consumer rows in sorted order, revalidate predicates, and refuse/skip protected producers with live consumers (`obliterate` rejects atomically if another queue consumes one of its jobs).
- **Memory bounds & pagination defaults:** `completedJobs=50_000`, `jobResults=10_000`, `jobLogs=10_000`, `customIdMap=50_000`; `getJobs` default `end=100` (`end=-1` is exhaustive: unbounded embedded, 1,000-row pages over TCP); `cleanQueue` default `limit=1000`.

## Related Docs

- [Job Lifecycle](./job-lifecycle.md) · [Core Queue Engine](./core-queue-engine.md) · [Dead Letter Queue](./dead-letter-queue.md)
- [Concurrency & Locking](./concurrency-and-locking.md) · [Persistence](./persistence.md) · [FlowProducer](./flow-producer.md)
- [Job Options Validation](./job-options-validation.md) · [Stats & Monitoring](./stats-and-monitoring.md) · [Data Model](../data-model.md)
