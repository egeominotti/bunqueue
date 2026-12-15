# Client SDK: Queue

> **Category:** Client SDK · **Source:** `src/client/job.ts`, `src/client/jobJson.ts`, `src/client/jobClone.ts`, `src/client/jobScheduler.ts`, `src/client/asyncFifoQueue.ts`, `src/client/lockManager.ts`, `src/client/relay/`, `src/client/telemetry.ts`, `src/client/telemetryConstants.ts`, `src/client/telemetryTrace.ts`, `src/client/telemetryHelpers.ts`, `src/client/backoffs.ts`, `src/client/types/metricsTime.ts`, `src/client/queue/queue.ts`, `src/client/queue/prometheus.ts`, `src/client/queue/runtime/`, `src/client/queue/types/`, `src/client/queue/operations/`, `src/client/queue/job-proxy/`, `src/client/queue/dlq.ts`, `src/client/queue/backgroundCommand.ts`, `src/client/queue/addBatcher.ts`, `src/client/events.ts`, `src/client/queueEventsProducer.ts`, `src/client/queue-events/`, `src/client/types/events.ts`, `src/client/jobConversion.ts`, `src/client/jobRemoval.ts`, `src/client/jobWait.ts`, `src/client/job-wait/`, `src/client/manager.ts`, `src/client/queueGroup.ts`

## Purpose

Producer-side, BullMQ-style `Queue<T, R, N> extends EventEmitter` SDK surface driving **embedded mode**
(`getSharedManager`) or **TCP mode** (`TcpConnectionPool` + `AddBatcher`). Its thin
façade inherits focused runtime capabilities (`state`, `groups`, `queries`, `control`,
`configuration`, `scheduling`, `compatibility`, `connection`) with contracts under
`queue/types/` (including typed `QueueEventMap<T, R, N>` for `waiting`, `paused`, `resumed`,
`cleaned`, `removed`, `progress`, and `error`). Also exports runtime `class Job<T, R, N>`
(with `Job.PRIORITY_LIMIT`, `Job.fromId`, `Job.fromJSON`, `Job.fromJob`, `Job.create`,
`Job.createBulk`, `Job.addJob`, `Job.optsFromJSON`, `Job.addJobLog`, `job.gid`, `job.prefix`,
`job.queueQualifiedName`, `job.deferredFailure`, `job.attemptsStarted`, `job.addJob()`,
`job.toFlowEntry()`, `job.asJSONSandbox()`, `job.setBatch()`, `job.getBatch()`, and
`instanceof Job` across all job factories), standalone `JobScheduler` / `isJobScheduler`,
`Relay` (`RelayError`, `RelayErrorCode`), `AsyncFifoQueue`, `LockManager`, `GroupStatus`,
`ConcurrencyPool`, `SpanKind` / `MetricNames` / `TelemetryAttributes` / `Gauge` / `Telemetry` /
`withDetachedContext` / `trace`, `MetricsTime`, `Backoffs`, `QueueEvents<R, P>`,
`QueueEventsProducer`, `QueueGroup`, `ErrorCode` (`-1..-11`), and error classes
`BunqueueError`, `GroupMaxSizeExceededError`, `UnrecoverableError`, `DelayedError`,
`RateLimitError`, `WaitingError`, and `WaitingChildrenError` (plus legacy aliases `QueuePro`,
`QueueEventsPro`, `JobPro<T, R, N>`).

TCP operations never lazily initialize a local embedded SQLite manager (`createDlqJobMethods`
and `QueueGroup.listQueuesAsync()` inspect the shared manager only via `peekSharedManager`).

## Responsibilities & Scope

Owns:

- Option merging (`defaultJobOptions`), client-side `validateJobOptions` pre-checks,
  `__parentId`/`__parentQueue` injection, and `PUSH`/`PUSHB` payload building (`operations/add/`).
- Live `Job<T>` object hydration (`createJobProxy`, `createSimpleJob`, `toPublicJob`/
  `createPublicJob`, `dlqJobMethods.ts`) with unified lifecycle reflection (`metadataFromJob`,
  `buildJobOpts`, group priority).
- Concurrent TCP `add()` batching (`AddBatcher`) with per-job bypass for `durable`,
  `group.maxSize`, and `parent`.
- Unified job removal (`jobRemoval.ts`), BullMQ Pro group operations (`operations/groups.ts`),
  live job streaming (`getJobStream`/`streamJob`), `QueueEvents`, unified `waitUntilFinished`
  (`client/jobWait.ts`), and structured fire-and-forget error reporting (`backgroundCommand.ts`).

Does NOT own:

- Job consumption ([Client SDK: Worker](./client-worker-sdk.md)), queue internals ([Core Queue Engine](./core-queue-engine.md)), TCP pooling/framing ([Client Transport](./client-transport.md)), server handlers ([TCP Server Command Handlers](./tcp-server-handlers.md)), or edge forwarding ([Store-and-Forward](./store-and-forward.md)).

## Construction & Embedded Singleton

- `new Queue<T>(name, opts?)` sets `queueKey = (opts.prefixKey ?? opts.prefix ?? '') + name` (all
  contexts forward `queueKey`; workers must use the same prefix). Also exposes `token` (per-instance
  UUID), `jobsOpts`, `defaultJobOptions`, `qualifiedName` (`<prefix || 'bull'>:<name>`),
  `metaValues`, `jobScheduler` (lazily bound `JobScheduler` closed with the queue), and `closing`.
- `embedded = opts.embedded ?? FORCE_EMBEDDED`. In TCP mode, `rejectLegacyConnectionOptions()`
  throws immediately if top-level `host`, `port`, `token`, or `tls` is passed instead of
  `connection: { host, port, token, tls }` (enforced across `Queue`, `Worker`,
  `FlowProducer`, `QueueEvents`, `Bunqueue`, `SandboxedWorker`, and workflow `Engine`).
- **Embedded manager identity (`client/manager.ts`):** `getSharedManager(dataPath?, timers?)`
  creates one process-wide `QueueManager` using `dataPath` or env precedence
  `BUNQUEUE_DATA_PATH > BQ_DATA_PATH > DATA_PATH > SQLITE_PATH` (canonicalized absolute
  path or `:memory:`). Subsequent clients omitting `dataPath` join the active manager; a
  different explicit `dataPath` throws synchronously. Switch paths only after closing all
  embedded clients and calling `shutdownManager()`. Optional test-only `timers`
  (`stallCheckMs`, `dlqMaintenanceMs`) apply only on manager creation.
- **TCP pool & `AddBatcher`:** reuses the shared 4-connection pool for unauthenticated
  default TCP config; otherwise allocates a dedicated `TcpConnectionPool`.
  `resolveAutoBatchConfig` normalizes `enabled` (default `true`; booleans/`0`/`1`/
  `'true'`/`'false'`; invalid logs a warning and stays enabled), `maxSize` (default `50`;
  `< 1` -> `1`, fractional rounds up, non-finite/huge -> `Infinity`), and `maxDelayMs`
  (default `5`; negative/non-finite -> `0`; supports values above `2^31 - 1` ms via
  `safeTimeout`).

## Public Interface

### Runtime `Job` Class & Queue Events (`src/client/job.ts`, `src/client/jobClone.ts`, `src/client/queue/types/events.ts`)

- Runtime `class Job<T, R, N>` exposes `Job.PRIORITY_LIMIT` (`2_097_152`), `Job.fromId(queue, id)`,
  `Job.fromJSON(queue, json, jobId?)` (with prototype-safe JSON parsing and `WeakMap`-bound live
  queue methods), `Job.fromJob(queue, job)` (re-hydrating and binding a cloned `Job` including
  cloned `opts.group` and batch members), `Job.create(queue, name, data, opts?)`,
  `Job.createBulk(queue, jobs)`, `Job.addJob(queue, name, data, opts?)`, `Job.optsFromJSON(rawOpts)`
  (expanding short option aliases `fpof`/`rdof`/`idof`/`cpof`/`kl`/`sl`/`de`/`tm`), and
  `Job.addJobLog(queue, jobId, logRow, keepLogs?)`. Every job factory returns `instanceof Job`.
- `Job` instances expose `gid?: string`, `prefix` getter/setter, `queueQualifiedName`,
  `deferredFailure?: string` (causes the job to fail unrecoverably on claim), `attemptsStarted`,
  `addJob(): Promise<string>`, `toFlowEntry(parentKeyOpts?): FlowEntry`, `asJSONSandbox():
  JobJsonSandbox<T, R, N>` (extending `JobJson` with `queueName`, `prefix`, `token?`,
  `attemptsStarted`, `stalledCounter`, `priority`, `parent?`, `processedBy?`,
  `deduplicationId?`, `repeatJobKey?`, `gid?`, and `deferredFailure?`), and `WeakMap`-backed
  `setBatch(jobs)` / `getBatch()` so `class Job` remains structurally typed with zero private fields.
- `Queue<T, R, N>` extends `EventEmitter` with typed `QueueEventMap<T, R, N>` (`waiting` on
  `add`/`addBulk`, `paused`, `resumed`, `removed`, `progress`, `cleaned`, and `error` fallback for
  fire-and-forget failures). Non-error emissions use `safeEmitQueueEvent` so a throwing listener
  never rejects or aborts committed queue mutations; `close()` calls `removeAllListeners()`.

### Add, Bulk & Telemetry (`operations/add/`, `src/client/telemetryHelpers.ts`)

- `add(name, data, opts?)`: merges `defaultJobOptions`, validates via `validateJobOptions`
  before batching (so an invalid job never poisons a `PUSHB` batch), and bypasses
  `AddBatcher` when effective options include `durable: true`, `group.maxSize`, or
  `parent` (individual `PUSH`). Exceeding `group.maxSize` rejects with
  `GroupMaxSizeExceededError`. A non-linkable `parent` rejects without publishing the child.
- `addBulk(jobs)`: returns `[]` for empty input, validates every entry (`jobs[i]: <error>`)
  before admission, and preflights all parent references under shard locks. Throws on
  `!response.ok`.
- **Producer OpenTelemetry (`QueueOptions.telemetry`, `FlowProducerOptions.telemetry`, `JobOptions.telemetry`):**
  when `telemetry` is configured on `Queue` or `FlowProducer`, `add`/`addBulk` and flow
  `add`/`addBulk` open a `SpanKind.PRODUCER` span (`add <queue>.<job>`, `addBulk <queue>`),
  serialize active context via `contextManager.getMetadataFromContext` (or `getMetadata`),
  and inject `opts.telemetry.metadata` onto cloned job options unless `opts.telemetry.omitContext`
  is `true` or explicit `opts.telemetry.metadata` is already set. User telemetry errors are
  isolated and never fail admission.

### Queries, Streaming & Counts (`operations/query*.ts`, `operations/counts.ts`)

- `getJob(id)`, `getJobState(id)`, `getChildrenValues(id)`, `getJobStream(id, opts?)`,
  `streamJob(id, opts?)` (replay + live async iterable with automatic `afterSeq` reconnect
  over `SubscribeJobStream`).
- List queries: `getJobs`/`getJobsAsync` (supporting both bunqueue's `{ state?, start?, end?, asc? }`
  options object and BullMQ's positional `(types?, start?, end?, asc?)` overloads), `getRanges(types?, start?, end?, asc?)`
  (returning job IDs over inclusive `[start, end]` for `JobRangeType`), and per-state pairs
  (`getWaiting*`, `getDelayed*`, `getActive*`, `getCompleted*`, `getFailed*`, `getPrioritized`,
  `getWaitingChildren`, `getGroupJobs`).
  - `end: -1` traverses exhaustively (TCP pages in 1,000-row chunks via `queryTcpPages.ts`).
  - Finite slices are half-open `[start, end)` for `getJobs*`, per-state aliases, and
    `getPrioritized()`, and inclusive `[start, end]` for `getRanges()`, `getGroupJobs()`, and
    `getWaitingChildren()`.
  - `asc: false` orders descending by `(createdAt, id)` before slicing in both runtimes.
  - TCP `getJob`/`getJobState`/`getChildrenValues` throw on broker/auth/storage errors
    (returning `null`/`'unknown'` only on genuine not-found). Embedded `getJob` falls back
    to `getResultAsync` for evicted completed results.
- Counts, Telemetry & Metrics: `getJobCounts`/`getJobCountsAsync` (0-arg returns full `JobCounts`; variadic
  `(...types)` returns `Record<string, number>` with BullMQ `'wait' -> 'waiting'` and `'paused'`
  normalization; TCP sync delegates to async), `getJobCountByTypes(...types)`,
  `getWaitingCount`..`getDelayedCount` (backed by `GetJobCounts`, uncapped), `count*`,
  `getCountsPerPriority*`, `exportPrometheusMetrics(globalVariables?)` (Prometheus text format
  backed by `getJobCountsAsync`), `recordJobCountsMetric()` (records per-state counts on
  `MetricNames.QueueJobsCount` via optional `telemetry.meter.createGauge`), `trace(spanKind, op, dest, cb, srcMeta?)`,
  `getQueueEvents()` (lazily creates and tracks a bound `QueueEvents` closed on queue teardown),
  `MetricsTime` enum (`1..80640` minutes), and `Backoffs` (`builtinStrategies`, `normalize`, `calculate`). When paused, embedded `pausedView` moves ready
  (waiting + prioritized) counts into `paused` while keeping `delayed` separate.
- **Sync TCP boundary:** synchronous `getJobs`, per-state getters, `count()`,
  `getCountsPerPriority()`, `isPaused()`, and sync DLQ reads return empty/zero/false over
  TCP; use `*Async` variants for remote authoritative values.

### Groups (`runtime/groups.ts`, `operations/{groups,groupAdmin}.ts`)

All group methods are async in both runtimes: `getGroupJobsCount`, `getGroupsJobsCount`,
`getGroupActiveCount`, `getGroupJobs`, `getCountsPerPriorityForGroup(groupId, priorities?)`,
`setGroupRateLimit`, `getGroupRateLimit`, `removeGroupRateLimit`, `getGroupRateLimitTtl`,
`setGroupConcurrency(groupId, concurrency, opts?: ConcurrencyOptions)`, `getGroupConcurrency`,
`removeGroupConcurrency`, `deleteGroupConcurrency`, `pauseGroup`, `resumeGroup`,
`isGroupPaused`, `getGroups`, `getGroupsByStatus`, `getGroupsCount`, `getGroupsCountByStatus`,
`getGroupStatus`, `deleteGroup`, `deleteGroups`, `getGroupMeta`, `removeGroupMeta`,
`removeOrphanedJobs`, `repairMaxedGroup`, `repairStalledKey`. `JobOptions.group` accepts
`{ id, priority?, maxSize? }` (`priority` integer `0..2_097_151`, lower served first; atomic
`maxSize` check raising `GroupMaxSizeExceededError`).

### Control, Management, Move & Config

- **Queue control (`operations/control.ts`):** fire-and-forget `pause`, `resume`, `drain`,
  `obliterate(opts?)` vs acknowledged `pauseAsync`, `resumeAsync`, `drainAsync` (returns
  removed count), `obliterateAsync(opts?)`, `getVersion()`, `getMeta()` (returns
  `QueueMeta { paused, maxLenEvents?, version?, concurrency? }`), `isPaused*`, `waitUntilReady`.
  `obliterate`/`obliterateAsync` accept optional `{ count?, force? }` (`force: false`
  rejects when active jobs exist); `getVersion()` returns `bunqueue:<VERSION>` in embedded
  mode and `<server>:<version>` via `Hello` in TCP mode. Always await `obliterateAsync()`
  before subsequent `add()` calls over a pooled TCP connection (fire-and-forget commands
  may race across pool sockets). `*Async` methods validate `response.ok === true`.
- **Job removal (`client/jobRemoval.ts`):** shared by `removeAsync(id)` and every
  `job.remove()` (Queue, Worker, SandboxedWorker, FlowProducer). Removes pending or
  completed jobs; resolves idempotently when already missing; rejects for `active`,
  `failed`, or PG live-dependency-referenced jobs (`Job <id> cannot be removed (current state: <state>)`).
  On TCP legacy `Job not found or cannot be cancelled` replies from older brokers, issues
  `GetState` on the same transport and resolves only for `unknown`. Embedded `removeAsync`
  awaits `manager.cancel()` inside its write lock.
- **Job mutations & setters (`operations/management.ts`, `operations/jobSetters.ts`):**
  `retryJob(id, state?, opts?: RetryJobOpts)` (supports `'failed'` and `'completed'` states,
  `fieldsToUpdate`, `resetAttemptsMade`, and `resetAttemptsStarted`; TCP: `MoveToWait`),
  `retryJobs({ state: 'failed'|'completed', count?, timestamp? })`,
  `clean*`, `promoteJobs({ count? })` (stable `(createdAt, id)` order), `promoteJob`,
  `updateJobProgress` (normalized via `normalizeProgress`, never throws on value; objects
  stored as `0` + JSON message), `getJobLogs(id, start?, end?, asc?)`/`addJobLog(id, logRow, keepLogs?)`/
  `clearJobLogs` (enforcing `keepLogs` trim in embedded/in-memory, TCP, and PostgreSQL, honoring
  `asc = false` and `end = -1`, and returning true total `count` over TCP), `updateJobData` (also
  synchronizing local `job.data`), `changeJobDelay`, `changeJobPriority` (optional `priority`,
  defaulting to `0`), `extendJobLock`, `job.remove(opts?)`, `job.retry(state?, opts?)`,
  `getJobDependencies(id, opts?: GetDependenciesOpts)` / `getJobDependenciesCount(id, opts?)`
  (cursor-paginated `processed`, `unprocessed`, `failed`, `ignored` views), and
  deprecated aliases `getDebounceJobId` / `removeDebounceKey`. Argument validation uses `queue/commandArgs.ts`
  before sending (see [Job Options Validation](./job-options-validation.md)).
- **Move (`jobMove.ts`):** `moveJobToCompleted`, `moveJobToFailed` (forwards
  stacktrace and `UnrecoverableError`), `moveJobToWait`, `moveJobToDelayed(id, timestamp, token?, opts?: MoveToDelayedOpts)`
  (absolute timestamp plus optional `fieldsToUpdate`, `skipAttempt`, `fetchNext`),
  `moveJobToWaitingChildren(id, token?, opts?)` (supports dynamic
  children added while the parent is active and optional `opts.child`, returning `false` when all
  children already finished so the parent stays active, or parking the parent in `waitingDeps` /
  `waitingChildren` and throwing on invalid lock token or non-active state), `waitJobUntilFinished`.
- **Stall, DLQ, Rate Limit & Schedulers:** `set/getStallConfig*`, `set/getDlqConfig*`
  (TCP keeps `LRUMap(10_000)` sync caches evicted on `obliterate*`), `getDlq*`,
  `getDlqStats*`, `retryDlq*`, `purgeDlq*`, `removeDlqJob`/`removeDlqJobAsync` (always
  returns `Promise<boolean>`, propagates broker/storage errors), `setGlobalRateLimit`,
  `removeGlobalRateLimitAsync` / `removeRateLimitKey()`, `rateLimit(expireTimeMs)`,
  `setGlobalConcurrency(concurrency, opts?: ConcurrencyOptions)` /
  `setGlobalConcurrencyAsync(concurrency, opts?)`, `upsertJobScheduler` (plus standalone
  `JobScheduler` class), `getMetrics`, `trimEvents`.
- **`QueueGroup`:** tracks queues registered through the group; `listQueuesAsync`,
  `pauseAllAsync`, `resumeAllAsync`, `drainAllAsync`, `obliterateAllAsync` work across
  both runtimes without initializing an unused embedded manager.
- **Connection teardown (`runtime/connection.ts`):** `disconnect()` flushes and awaits
  in-flight `AddBatcher` requests before closing; `close()` releases TCP pool ownership
  idempotently (at most once). In embedded mode, `close()`/`disconnect()` call best-effort
  `peekSharedManager()?.flushPendingWrites()` (backoff-aware `flushIfReady`, never throws,
  does not shut down the shared manager).

### Wire Commands & `QueueEvents`

- **TCP commands emitted:** `PUSH`, `PUSHB`, `GetJob`, `GetState`, `GetChildrenValues`,
  `GetJobs`, `GetJobCounts`, `GetCountsPerPriority`, `Count`, `Pause`, `Resume`, `Drain`,
  `Obliterate`, `IsPaused`, `Ping`, `Cancel`, `MoveToWait`, `MoveToWaitingChildren`,
  `SetDlqConfig`, `GetDlqConfig`, `Dlq`, `GetDlqStats`, `RetryDlq`, `PurgeDlq`,
  `RemoveDlqJob`, `RetryCompleted`, `Clean`, `Promote`, `PromoteJobs`, `Progress`,
  `GetLogs`, `AddLog`, `ClearLogs`, `Update`, `ChangeDelay`, `ChangePriority`,
  `ExtendLock`, `ACK`, `FAIL`, `MoveToDelayed`, `WaitJob`, `SetStallConfig`,
  `GetStallConfig`, `RateLimit`, `RateLimitClear`, `SetConcurrency`, `ClearConcurrency`,
  `GetQueueLimits`, `Cron`, `CronDelete`, `CronList`, `GetGroupJobsCount`,
  `GetGroupsJobsCount`, `GetGroupActiveCount`, `SetGroupRateLimit`, `GetGroupRateLimit`,
  `RemoveGroupRateLimit`, `GetGroupRateLimitTtl`, `SetGroupConcurrency`,
  `GetGroupConcurrency`, `RemoveGroupConcurrency`, `PauseGroup`, `ResumeGroup`,
  `IsGroupPaused`, `GetGroups`, `GetGroupsByStatus`, `GetGroupsCount`,
  `GetGroupsCountByStatus`, `GetGroupStatus`, `GetGroupJobs`,
  `GetCountsPerPriorityForGroup`, `DeleteGroup`, `DeleteGroups`, `GetGroupMeta`,
  `RemoveGroupMeta`, `RemoveOrphanedJobs`, `RepairMaxedGroup`, `RepairStalledKey`,
  `Hello` (for `getVersion()`), `GetDeduplicationJobId`, `RemoveDeduplicationKey`,
  `RemoveJobDeduplicationKey`, `ListWorkers`, `Metrics`, `TrimEvents`, `GetResult`,
  `GetFailedChildrenValues`, `GetIgnoredChildrenFailures`, `RemoveChildDependency`,
  `RemoveUnprocessedChildren`, `Discard`, `StreamChunk`, `GetJobStream`,
  `SubscribeJobStream`, `UnsubscribeJobStream`, `SubscribeEvents`, `PublishEvent`.
- **`QueueEvents` & `QueueEventsProducer`:** defaults to embedded when called without options; pass
  `{ connection }` or `{ embedded: false, connection }` for a dedicated authenticated TCP event
  socket that auto-resubscribes on reconnect, `{ prefix? }` (alias of `prefixKey`), `{ autorun: false }`
  to defer subscription until `run()`, `{ telemetry? }`, and `{ lastEventId? }` (`'0-0'`, `'<ts>-<seq>'`, or `'$'`) to
  replay buffered queue events before live delivery (deduplicating live arrivals across the replay
  boundary in embedded and TCP/PostgreSQL modes). Both `QueueEvents` and `QueueEventsProducer`
  extend `EventEmitter` and expose `opts`, `qualifiedName`, `closing`, and `trace()`. `QueueEvents` supports typed `on`/`once`/`off`, per-job
  `${event}:${jobId}` listeners, and emits `waiting`, `added` (`{ jobId, name }`), `active`,
  `completed`, `failed` (with `terminal: boolean`), `retries-exhausted` (`{ jobId, attemptsMade }`),
  `progress`, `stalled`, `removed`, `delayed`, `duplicated`,
  `deduplicated` (`{ jobId, deduplicationId, deduplicatedJobId }`), `retried`, `waiting-children`,
  `drained`, `paused`, `resumed`, `groups:paused` (`{ groupId }`), `groups:resumed` (`{ groupId }`),
  `cleaned` (`{ count }`), custom events published via
  `QueueEventsProducer.publishEvent(args, maxEvents?)` (`PublishEvent` command; also supports `prefix`),
  `error` (only when a listener is attached), plus internal `WeakMap` signals `resubscribed` and
  `closed` for job waits.

## Waiting for a Job (`client/jobWait.ts`)

`Queue.waitJobUntilFinished(id, queueEvents, ttl?)` and every `Job.waitUntilFinished(...)`
share one implementation under `client/job-wait/`:

| Path | Mode | Outcome source | Already finished | Finishes during wait | Job gone |
| --- | --- | --- | --- | --- | --- |
| QueueEvents | embedded | manager events (+ emitter) | first read | event | `removed` or safety-net read |
| none | embedded | manager events | first read | event | `removed` or safety-net read |
| QueueEvents | TCP | QueueEvents events | read after ready | event | `removed` or safety-net read |
| none | TCP | `WaitJob` holds (40/conn FIFO) + scheduled reads | first read | hold slot (immediate) or next read | next read |
| QueueEvents closed | TCP | falls back to TCP without QueueEvents | next read | hold/read | next read |

- **Settlement:** resolves on `completed` (including after retries); rejects with final
  `failedReason` (fallback `'Job already failed'`) on terminal `failed` (ignores
  `terminal: false`); settles exactly once and cleans up all listeners/timers/slots.
- **TTL:** positive finite TTL arms a dedicated monotonic chunked `safeTimeout` timer (no 24.8-day
  wrap, immune to wall-clock jumps); `0`/negative/`NaN`/`Infinity` means no timeout; omitted means no timeout with
  `QueueEvents` and `30_000` ms without. On expiry, performs one bounded (<= 1 s) final
  read if budget allows before rejecting with timeout.
- **Embedded:** one shared manager listener per `QueueManager` (`O(1)` per event). Uses
  `peekSharedManager()`; rejects with `waitUntilFinished: the embedded engine was shut down`
  if started after or pending during `shutdownManager()`.
- **TCP without `QueueEvents` (`brokerWait.ts`, `holdLimiter.ts`):** leases at most
  `HOLDS_PER_CONNECTION = 40` concurrent `WaitJob` slots per pool socket (never exceeding
  half of `maxInFlight`; 160 on a 4-connection pool), cycling FIFO (`HOLD_TURN_MS = 30 s`),
  with per-hold `SendOptions.timeout = hold + 5 s` so `commandTimeout` never aborts a
  valid hold. Parallel scheduled reads (`1 s -> 2 s -> 4 s ... 30 s`) detect failures.
  Use `QueueEvents` for high-concurrency request/response.
- **Read budget (`readScheduler.ts`):** background safety-net/scheduled/resubscribe reads
  share a token bucket (`20/s` per TCP transport, `1,000/s` embedded) with unref'd timers
  and `+/-25%` jitter so thousands of waits never saturate broker rate limits.
- **Missing & `removeOnComplete` jobs:** if a state read sees `unknown`, embedded checks
  `getCompletionAsync` and TCP checks `WaitJob(timeout=0)` before settling with
  `Job <id> not found` (backed by `removedResults` in memory/SQLite — default 60 s /
  1,000 entries — or PG completion tombstones; TCP + `QueueEvents` confirms via
  `waitUntilReady()` so an in-flight `completed` event still wins).
- **Errors:** transient read errors (`Rate limit exceeded`, `Command timeout`,
  `Connection lost`, `Not connected`) retry on schedule; auth/protocol errors and closed
  pools reject immediately. Detached jobs without a runtime reject with
  `waitUntilFinished: no connection`.

## Concurrency & Failure Modes

- **`AddBatcher`:** flushes immediately when idle (zero latency for sequential awaits);
  buffers while a flush is in flight until `maxSize` or `maxDelayMs`, draining newly
  queued items after each flush. At `maxPending` (default 10,000), drops and rejects the
  oldest ~10% (`Add buffer overflow - oldest entries dropped`). `stop()` rejects remaining
  callers with `AddBatcher stopped`.
- **Background command failures (`backgroundCommand.ts`):** fire-and-forget mutators
  (`pause`, `resume`, `drain`, `obliterate`, `remove`, config setters, fire-and-forget DLQ
  ops, and `job.discard()` on query/DLQ/TCP proxies) wrap rejections into
  `BackgroundCommandError` (`command`, `queue`, `cause`) and route them to Simple Mode's
  `WeakMap` listener or `console.error` (never unhandled rejections; `ClientClosedError`
  and server `ok: false` replies are silent). Use `*Async` methods when outcomes matter.
- **Duplicate suppression & errors:** custom `jobId` idempotency is bounded by the
  engine's 50,000-ID cache in memory/SQLite and authoritative in PostgreSQL. Throwing
  `UnrecoverableError` skips remaining retries; `DelayedError` re-delays via base backoff
  capped at positive `backoff.maxDelay` without charging a failure.

## Configuration

- **`QueueOptions`:** `embedded` (falls back to `BUNQUEUE_EMBEDDED=1`), `dataPath`,
  `defaultJobOptions`, `connection` (`host = 'localhost'`, `port = 6789`, `poolSize = 4`),
  `autoBatch` (`enabled = true`, `maxSize = 50`, `maxDelayMs = 5`), `prefix` / `prefixKey`,
  `streams` (`{ events?: { maxLen?: number } }`), `skipMetasUpdate`,
  `settings` (`{ repeatStrategy?: RepeatStrategy }`), `telemetry`.
- **Embedded removed-result retention env vars:** `BUNQUEUE_REMOVED_RESULT_RETENTION_MS`
  (default `60000`) and `BUNQUEUE_MAX_REMOVED_RESULTS` (default `1000`, `0` disables) are
  read when creating the shared manager via `readRemovedResultRetention()` (invalid
  non-integer forms like `5s`/`1e12` throw `ConfigError`). See
  [Core Queue Engine](./core-queue-engine.md#removed-result-retention).
- **`StallConfig` defaults:** `enabled: true`, `stallInterval: 30000`, `maxStalls: 3`,
  `gracePeriod: 5000`.

## Related Docs

- [Client SDK: Worker](./client-worker-sdk.md), [Client Transport](./client-transport.md)
- [Core Queue Engine](./core-queue-engine.md), [Job Lifecycle](./job-lifecycle.md),
  [Job Options Validation](./job-options-validation.md), [Job Queries & Control](./job-queries-and-control.md)
- [Dead Letter Queue](./dead-letter-queue.md), [Deduplication](./deduplication-and-unique.md),
  [FlowProducer](./flow-producer.md), [Store-and-Forward](./store-and-forward.md),
  [Simple Mode](./simple-mode.md)
- [Architecture](../architecture.md), [Data Model](../data-model.md)
