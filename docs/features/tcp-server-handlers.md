# TCP Server Command Handlers

> **Category:** Transport · **Source:** `src/infrastructure/server/handler.ts`, `src/infrastructure/server/errors.ts`, `src/infrastructure/server/handlerRoutes.ts`, `src/infrastructure/server/handlers/`, `src/infrastructure/server/tcp/eventSubscriptions.ts`, `src/infrastructure/server/tcp/eventFanout.ts`, `src/infrastructure/server/tcp/connections.ts`, `src/infrastructure/server/tcp/eventSubscriberIndex.ts`, `src/infrastructure/server/tcp/storageGuard.ts`, `src/infrastructure/server/bootstrap.ts`, `src/infrastructure/server/types/`

## Purpose

This module is the request-handling layer of the server: it takes an already-decoded `Command` object (a msgpack frame unpacked by the TCP transport), authenticates it, dispatches it through a chain of category routers to the matching handler function, and returns a typed `Response`. Each handler is a thin adapter that validates wire input, calls one method on the selected manager, and shapes the result into a response builder; it contains no queue business logic itself. Memory/SQLite manager calls remain synchronous; handlers return a promise only for durable operations exposed by the optional PostgreSQL manager (or async handler wrappers such as `handlers/groups.ts`). `bootstrap.ts` is the single place that wires a full server together (selected storage manager + TCP server + HTTP server + SQLite-only S3 backup + Cloud agent + stats interval + graceful shutdown), so both entry points (`bunqueue` bare and `bunqueue start`) cannot drift.

## Responsibilities & Scope

Owns:

- The top-level dispatch entry point `handleCommand(cmd, ctx)` (`handler.ts:58`) and the per-command authentication gate.
- Authentication: constant-time token comparison and the "Not authenticated" gate (`handler.ts:36-53`, `handler.ts:68-70`).
- Category routing: ten `route*Command` functions that switch on `cmd.cmd` and
  return `Response | Promise<Response> | null` where durable PostgreSQL I/O is
  possible. `DashboardOverview` is async in PostgreSQL mode because it reads the
  durable worker, cron, stats, and `bunqueue_brokers` cluster registries (attaching optional `cluster` metadata); the remaining dashboard commands and the
  complete memory/SQLite dashboard path stay synchronous (`handlerRoutes.ts`).
- Per-handler wire-input validation (queue name, job data size, numeric-field bounds, webhook URL/events, config-number sanitization) before delegating to `QueueManager`.
- Mapping `QueueManager` return values / thrown errors into the typed `Response` union via the `resp.*` builders.
- Client-job ownership registration on pull and de-registration on ack/fail (`registerClientJob` / `unregisterClientJob`).
- Emitting `*` dashboard events on mutating operations (e.g. `job:promoted`, `dlq:purged`, `cron:created`).
- Server bootstrap wiring and lifecycle (`bootstrap.ts`).
- Transport-owned `SubscribeEvents` / `UnsubscribeEvents` handling, including
  auth, queue validation, optional `eventTypes` filtering (`validateEventTypes`
  in `tcp/eventFanout.ts`, 1–32 names of 1–64 chars), per-connection selection,
  coalesced batch event fan-out (`broadcastEvents`), and manager-bridge cleanup.
  `TcpConnectionRegistry` keeps live subscribers in an `EventSubscriberIndex`
  (queue → sockets, iterated in connection order), so a job event costs
  O(subscribers of `event.queue`) rather than O(all connections), and the bridge
  is released when that index is empty. A socket that closed before its
  `SubscribeEvents` ran is never indexed and never receives events.

Does NOT own:

- Framing, msgpack pack/unpack, pipelining semaphore, slowloris/write-queue bounds, connection lifecycle: see [TCP Wire Protocol & Framing](./tcp-protocol.md) and [Client Transport](./client-transport.md). The frame is already a decoded `Command` when it reaches `handleCommand`.
- The actual queue mutations, locking, and shard ownership: delegated entirely to `QueueManager`. See [Core Queue Engine](./core-queue-engine.md) and [Concurrency & Locking](./concurrency-and-locking.md).
- TLS/CORS/auth-token resolution and HTTP routing: see [Security: TLS, Auth, CORS](./security-tls-auth.md) and [HTTP / REST / SSE / WebSocket API](./http-api.md). This module only consumes the resolved `authTokens` set.
- Job state-machine semantics (push/pull/ack/fail): see [Job Lifecycle](./job-lifecycle.md).

## Dependencies

Internal:

- `src/application/queueManager.ts`: the single delegate target for every handler; reached via `ctx.queueManager`. See [Core Queue Engine](./core-queue-engine.md).
- `src/domain/types/command.ts`: the discriminated `Command` union (switch key is `cmd.cmd`).
- `src/domain/types/response.ts`: the `Response` union and the `resp.*` builders (`ok`, `error`, `batch`, `job`, `nullableJob`, `pulledJob`, `pulledJobs`, `jobs`, `counts`, `stats`, `metrics`, `data`, `hello`).
- `src/domain/types/job.ts`: `jobId()` branding of wire strings to the `JobId` type.
- `src/infrastructure/server/protocol.ts`: `validateQueueName`,
  `validateGroupId`, `validateJobData`, `validateWebhookUrl`, and (re-exported
  from `src/domain/job/options.ts`, see
  [Job Options Validation](./job-options-validation.md)) `validateJobOptions`,
  `validateBackoffField`, `validateNumericField`, `validateDelayArgument`,
  `validateLockDuration`, `validatePullTimeout` (enforces the `[0, 60000]` ms
  wire bound on TCP/HTTP `PULL`/`PULLB`, whereas direct `QueueManager.pull*`
  calls use `pullTimeoutArgument` to coerce invalid/negative values to `0`
  without a 60 s cap). `ExtendLock` replies `LOCK_NOT_EXTENDED_ERROR`
  for a missing lease, which clients report as `0`.
- `src/shared/hash.ts`: `constantTimeEqual` (auth), `SHARD_COUNT` (bootstrap banner/events).
- `src/shared/pausedView.ts`: `pausedView` (paused-aware count bucketing, #92).
- `src/shared/storageHealth.ts`: common degraded-state predicate and the
  client-safe projection that keeps SQLite disk-full detail while redacting
  non-disk infrastructure diagnostics.
- `src/application/throughputTracker.ts`, `src/application/latencyTracker.ts`: rate/latency snapshots for stats, metrics, dashboard.
- `src/domain/types/webhook.ts`: `WEBHOOK_EVENTS` allow-list for webhook validation.
- `bootstrap.ts` additionally depends on `./tcp`, `./http`, `./tlsReload` (`handleTlsReloadSignal`), `../backup` (`S3BackupManager`), `../cloud` (`CloudAgent`), `./rateLimiter`, `../../config`, `../../shared/logger`.

External / runtime: Bun (`Bun.env`, `Bun.sleep`, `process.memoryUsage`, signal handlers), msgpack via the transport (not in this module directly). Zero third-party runtime deps.

## Public Interface

Exported functions:

- `handleCommand(cmd: Command, ctx: HandlerContext): Promise<Response>` (`handler.ts:58`): the dispatch entry point.
- Ten category routers (`handlerRoutes.ts`): core/query/management are async;
  queue-control, DLQ, rate, config, cron, monitoring, and dashboard return
  `Response | Promise<Response> | null`.
- `bootServer(fileConfig: BunqueueConfig | null, config: ResolvedConfig): Promise<void>` (`bootstrap.ts`).
- `PROTOCOL_VERSION = 3` and `SUPPORTED_CAPABILITIES = ['pipelining', 'separate-job-name']`, returned by `Hello`. Revision 3 uses top-level `job.name` and leaves `job.data` unchanged; legacy requests without a top-level name are decoded only by the inbound command handlers.
- `interface HandlerContext` re-exported from `handler.ts` (defined in `src/infrastructure/server/types.ts:8-26`).

TCP commands handled (exact `cmd.cmd` values), by router:

- **Auth**: handled inline before routing (`handler.ts:63`), always allowed.
- **Core** (`routeCoreCommand`): `PUSH`, `PUSHB`, `PUSHF`, `PULL`, `PULLB`, `ACK`, `ACKB`, `FAIL`.
- **Query** (`routeQueryCommand`): `GetJob`, `GetState`, `GetResult`, `GetJobCounts`, `GetCountsPerPriority`, `GetJobByCustomId`, `GetJobs`, `Count`, `GetProgress`, `GetChildrenValues`, `GetQueueLimits`, `GetDeduplicationJobId`. (Note: `Count`'s handler lives in `advanced.ts` and `GetProgress`'s in `management.ts`, despite being routed here.)
- **Management** (`routeManagementCommand`): `Cancel`, `Progress`, `Update`, `UpdateParent`, `ChangePriority`, `Promote`, `MoveToDelayed`, `MoveToWaitingChildren`, `Discard`, `WaitJob`, `ChangeDelay`, `MoveToWait`, `PromoteJobs`, `ExtendLock`, `ExtendLocks`, `GetFailedChildrenValues`, `GetIgnoredChildrenFailures`, `RemoveChildDependency`, `RemoveDeduplicationKey`, `RemoveJobDeduplicationKey`, `RemoveUnprocessedChildren`.
- **Queue control** (`routeQueueControlCommand`): `Pause`, `Resume`, `IsPaused`, `Drain`, `Obliterate`, `ListQueues`, `Clean`.
- **DLQ** (`routeDlqCommand`): `Dlq`, `GetDlqStats`, `RetryDlq`, `PurgeDlq`, `RemoveDlqJob`, `RetryCompleted`.
- **Rate/groups** (`routeRateLimitCommand`): `RateLimit`, `RateLimitClear`,
  `SetConcurrency`, `ClearConcurrency`, `GetGroupJobsCount`,
  `GetGroupsJobsCount`, `GetGroupActiveCount`, `Set/Get/RemoveGroupRateLimit`,
  `GetGroupRateLimitTtl`, `Set/Get/RemoveGroupConcurrency`, `PauseGroup`,
  `ResumeGroup`, `IsGroupPaused`, and `RateLimitGroup`.
- **Config** (`routeConfigCommand`): `SetStallConfig`, `GetStallConfig`, `SetDlqConfig`, `GetDlqConfig`.
- **Cron** (`routeCronCommand`): `Cron`, `CronGet`, `CronDelete`, `CronList`.
- **Monitoring** (`routeMonitoringCommand`): `Stats`, `Metrics` (global or
  queue/type metrics), `TrimEvents`, `Prometheus`, `AddLog`, `GetLogs`,
  `StreamChunk`, `GetJobStream`, `Heartbeat`, `JobHeartbeat`, `JobHeartbeatB`,
  `Ping`, `Hello`, `RegisterWorker`, `UnregisterWorker`, `ListWorkers`,
  `AddWebhook`, `RemoveWebhook`, `ListWebhooks`, `StorageStatus`, `ClearLogs`,
  `SetWebhookEnabled`, `CompactMemory`.
- **Dashboard** (`routeDashboardCommand`): `DashboardOverview`, `DashboardQueues`, `DashboardQueue`.
- **Event & stream subscriptions** (intercepted by `src/infrastructure/server/tcp.ts` before `handleCommand`):
  `SubscribeEvents`, `UnsubscribeEvents`, `SubscribeJobStream`, `UnsubscribeJobStream`. They still pass the connection rate
  limiter and semaphore and return normal `reqId`-correlated responses.

Any unmatched command returns `resp.error("Unknown command: <cmd>")` (`handler.ts:105`).

Dashboard events emitted (non-exhaustive): `auth:failed`, `job:data-updated`, `job:priority-changed`, `job:promoted`, `job:moved-to-delayed`, `job:discarded`, `job:delay-changed`, `queue:cleaned`, `ratelimit:set`/`ratelimit:cleared`, `concurrency:set`/`concurrency:cleared`, `config:stall-changed`/`config:dlq-changed`, `worker:heartbeat`, `webhook:added`/`webhook:removed`, `cron:created`/`cron:updated`/`cron:deleted`, `dlq:retried`/`dlq:retry-all`/`dlq:purged`. Bootstrap additionally emits `server:started`, `server:shutdown` (`bootstrap.ts:237-241`, `bootstrap.ts:263`).

## Data Models

See [data-model](../data-model.md) for full definitions. The key shapes for this module:

- `HandlerContext` (`src/infrastructure/server/types.ts:8-26`): `{ queueManager: QueueManager; authTokens: Set<string>; authenticated: boolean; clientId?: string; signal?: AbortSignal; drainSignal?: AbortSignal; connectionSignal?: AbortSignal }`. Constructed once per connection by `TcpConnectionRegistry.init` (`tcp/connections.ts:42-72`), called from `open` and idempotently from `data`, and mutated in place (notably `authenticated`). The signal (`AbortSignal.any` of the connection's own signal and the server drain signal) aborts connection-scoped waits when the socket closes or the server starts its shutdown drain; HTTP requests and WebSocket messages carry the drain signal alone. `drainSignal` (the server drain) and `connectionSignal` (the client's connection, or the server's `stop()`) let the pull handlers tell the two causes apart: a client that is gone gets its empty answer at once, a drained pull holds until its timeout.
- `Command`: discriminated union keyed on `cmd`; each handler narrows via `Extract<Command, { cmd: '<X>' }>`.
- `Response`: discriminated success/error union; `ErrorResponse` is `{ ok: false; error: string; reqId? }`. Every response carries the request's `reqId` so a pipelined client can correlate out-of-order replies.

## Business Logic / Control Flow

Main dispatch (`handleCommand`, `handler.ts:58`):

1. Read `reqId` from the command.
2. If `cmd.cmd === 'Auth'`, call `handleAuth` immediately and return; auth is always allowed regardless of authentication state (`handler.ts:63`).
3. Auth gate: if `ctx.authTokens.size > 0 && !ctx.authenticated`, return `error('Not authenticated')` (`handler.ts:68-70`). When no tokens are configured, the TCP `open` handler pre-sets `ctx.authenticated = true` so this gate is a no-op.
4. Run the routers in fixed order (`handler.ts:75`–`103`): core → query → management → queue-control → dlq → rate-limit → config → cron → monitoring → dashboard. The first router returning a non-null `Response` wins (`if (result) return result;`).
5. If all routers return `null`, return `error('Unknown command: ...')`.
6. Any thrown error is caught at the dispatch boundary and passed to
   `sanitizeServerError`. PostgreSQL SQLSTATE/driver/constraint diagnostics,
   SQLite failures, and connection details become `'Internal server error'`;
   intended domain validation and lifecycle errors remain actionable. Handlers
   with local `catch` blocks apply the same sanitizer instead of bypassing the
   outer boundary, and dependency reads propagate failures rather than
   fabricating successful empty values.

The TCP adapter handles event subscription commands beside this router because
they mutate socket-owned state. `handleEventSubscription` applies the same auth
gate, validates the selected queue and optional `eventTypes` filter
(`validateEventTypes` in `tcp/eventFanout.ts`, 1–32 names of 1–64 chars), and
asks `TcpConnectionRegistry` to attach or clear the subscription. The registry
lazily owns one QueueManager listener for all TCP subscribers, coalesces and
filters matching batch events (`broadcastEvents` at `tcp/connections.ts:216-256`),
releases that listener when idle, and clears it during server shutdown.

Auth (`handleAuth`, `handler.ts:36-53`): iterate configured tokens, comparing with `constantTimeEqual` (timing-safe). On match, set `ctx.authenticated = true` and return `ok()`; on no match, emit `auth:failed` and return `error('Invalid token')`.

The handler admission cap sometimes labeled 10 MB below counts
10 × 1024 × 1024 JSON string characters, not bytes. `Update` has no job-data
size cap. Atomic flows also count JSON characters for their aggregate bound;
the TCP frame limit remains a separate 64 MiB byte limit.

Core paths:

- `handlePush` (`core.ts`): validates queue name, JSON data length (≤10 × 1024 × 1024 string characters), and numeric
  option bounds. Memory/SQLite validates each `dependsOn` id against
  `jobIndex`, `completedJobs`, or `depCompletions`. PostgreSQL first queries the
  authoritative namespace so a remote parent is accepted even while the local
  event snapshot lags; admission repeats the existence assertion inside the
  write transaction under the dependency locks, closing the preflight/removal
  TOCTOU. On success it returns the new job id via `resp.ok(job.id)`.
- `handlePushBatch` (`src/infrastructure/server/handlers/core.ts`) validates the
  queue, then runs async-capable `validatePushBatchJobs` per job with the same
  bounds and engine-aware dependency gate as `PUSH`. Same-batch custom IDs are
  accepted in either order. PostgreSQL performs one set-based preflight and one
  transaction-final assertion, so a planned parent that deduplicates to a
  different ID rolls the entire batch back. SQLite keeps its synchronous local
  validation. On validation failure, the handler returns an indexed
  `jobs[i]: ...` error when available; on success it returns `resp.batch(ids)`.
  Memory/SQLite pre-validates both parent links (`validateParentLinkInputs`) and
  `group.maxSize` capacity (`validateBatchGroupCapacity` in
  `src/application/operations/pushGroupCapacity.ts`) before mutating shard state
  so group-cap overflows reject atomically with zero phantom prefix; later
  storage-persistence errors still preserve any already-committed buffered prefix.
  Whenever `handlePush` or `handlePushBatch` (`src/infrastructure/server/handlers/core.ts:87-95,123-132`) catches a failure that `sanitizeServerError(err)` redacts to `'Internal server error'`, it logs `tcpLog.error('PUSH failed' | 'PUSHB failed', serverErrorDiagnostics(err))` (including `queue`, `batchSize` for `PUSHB`, and optional `reqId`), matching `handleAckBatch`.
- **PostgreSQL degraded-storage TCP shedding (`tcp.ts`, `tcp/storageGuard.ts`, `tcp/connections.ts`)**:
  When `queueManager.storageBackend === 'postgres'`, `createTcpServer()` runs an
  `.unref()`'d storage-health watchdog (`TcpServerConfig.storageHealthPollMs`,
  default `1_000` ms, `0` disables) that sheds open TCP sockets on healthy →
  degraded transitions with per-socket `abandonJobsOnClose = true` (preserving
  remote PostgreSQL leases without calling `releaseClientJobsWithRetry` and
  recording the internal degradation `reason` from `status.error` in the
  server-side warning log), and
  fast-fails storage-dependent commands while degraded (`'Storage unavailable'`
  followed by `socket.end()`, allowing only `Auth`, `Hello`, and `StorageStatus`)
  so persistent client pools reconnect to healthy Kubernetes pods instead of
  stalling for 30 seconds (`test/repro-tcp-degraded-storage-shedding.test.ts`).
  Single-node SQLite `diskFull` connections are unaffected.
- `handlePushFlow` (`flow.ts`): passes the fully resolved multi-queue graph to
  `QueueManager.pushFlow`. The application validator checks the complete batch
  before mutation, including strict string/array/boolean wire types, internal
  parent metadata, duplicate/missing/asymmetric edges, cycles, mutually
  exclusive failure policies, 10,000 jobs, 10 × 1024 × 1024 JSON string characters
  per job and 64 × 1024 × 1024 characters across the graph. Success uses
  `resp.data({ jobs })`; any validation, ownership, or
  persistence error rejects the whole command.
- `handlePull` (`src/infrastructure/server/handlers/pull.ts:48-86`): caps `timeout`
  to `[0, 60000]`, validates optional group defaults, and forwards them to the
  manager. If `cmd.owner` is set, it uses `pullWithLock` and returns the lock
  token; otherwise it uses plain `pull`. Either way the job is registered
  against `ctx.clientId` for connection-loss release unless the plain pull set
  `cmd.detach`.
- `handlePullBatch` (`src/infrastructure/server/handlers/pull.ts:88-141`): caps
  `count` to `[1, 1000]` and `timeout` to `[0, 60000]`, validates/forwards the
  same group defaults as `PULL`, and registers every returned job with the
  client in both lock and non-lock branches.
- `handleAck` / `handleAckBatch` (`src/infrastructure/server/handlers/core.ts`): `ACK` passes optional `result`, `token`, and `removeOnComplete` (`core.ts:115-117`). `ACKB` validates that optional `tokens`, `results`, and `removeOnCompletes` arrays match `ids.length` (`core.ts:131-139`); `ackBatchWithResults` is used when `results.length === ids.length` (forwarding per-job `removeOnCompletes[i]`, `core.ts:148-153`), else the result-less `ackBatch`. Applied positions are unregistered from client tracking. Exact retired timeout/cron generations return structured ignored evidence and stay registered, so a duplicate ID cannot unregister a newer active lease.
- `handleFail` (`src/infrastructure/server/handlers/core.ts:191-198`): defensively coerces `cmd.stack` to `string[]` and slices to 100 elements before it reaches the domain (#74); the authoritative cap is later in `failJob` via `job.stackTraceLimit`. Forwards optional `removeOnFail` and propagates the same `applied:false` retired-generation envelope as ACK, unregistering only an applied transition.

Notable management/advanced flows:

- `handleMoveToWait` (`src/infrastructure/server/handlers/advanced/jobs.ts`):
  dispatches on the job's current state: `active`→`moveActiveToWait`,
  `delayed`→`promote`, `failed`→the PostgreSQL `retryDlqDurable` method when
  present or the unchanged synchronous SQLite `retryDlq` fallback,
  `waiting`/`prioritized`→no-op success, anything else→error.
- `handleMoveToWaitingChildren` requires an active job and delegates the full resource/index/persistence transition to `QueueManager`; a non-active id returns an error.
- The introspection handlers return live queue-limit status and owner-aware deduplication lookup/removal through `DataResponse` payloads.
- `handlers/groups.ts` (`handleGroupCommand` and `handleGroupsJobsCount`, both
  `async` returning `Promise<Response>`) validates queue/group IDs and positive
  safe-integer limits across all 14 group commands (depth, active count,
  rate-limit config/TTL, concurrency, `PauseGroup`, `ResumeGroup`,
  `IsGroupPaused`, and `RateLimitGroup`). `SetGroupRateLimit`,
  `SetGroupConcurrency`, and `RateLimitGroup` return `OkResponse`; the remaining
  11 commands return wrapped `DataResponse` payloads.
- `handleDlq` returns both jobs and full filtered entries; `handleGetDlqStats` returns the authoritative aggregate. Filtered retries and completed retries pass their `count`/`timestamp` selectors to the manager instead of dropping them. `handleRemoveDlqJob` returns `data.removed` from the durable, idempotent selective deletion; thrown persistence errors are converted by the top-level handler into an error response rather than a false miss.
- `handleProgress` / `handleGetProgress` / `handleMoveToDelayed`: on failure they re-query `getJobState` to disambiguate "Job not found" (state `unknown`) from "not active" (`management.ts:54-60`, `management.ts:79-83`, `src/infrastructure/server/handlers/advanced/jobs.ts:74-93`).
- `handleCancel` (`management.ts`, also behind HTTP `DELETE /jobs/:id`): removes a
  pending or a completed job (issue #155) through `cancelWithOutcome`
  (`domain/job/cancellation.ts`), which re-reads `getJobState` when nothing was
  removed and retries Cancel only when the job moved into a removable state that
  differs from the one read after the previous refusal (a stable refusal stops
  after at most two attempts; three attempts at most in every case). Replies:
  `{ ok: true }` when removed; `Job not found or cannot be cancelled` for a
  missing job (legacy text, external SDKs match "not found"); `Job cannot be
  cancelled: not in queue (current state: <state>)` for an active, failed or
  otherwise refused job (on PostgreSQL also a pending producer a live job depends
  on, for example `current state: waiting`). The refusal avoids "not found" (the
  external SDKs keep raising for it) and says "not in queue" because bunqueue-mcp
  2.9.13 matches that phrase, not "cannot be cancelled", to report
  `success: false` (`test/repro-mcp-tcp-negative-outcome.test.ts`). HTTP keeps
  status `200` for every reply.
- `handleWaitJob` (`src/infrastructure/server/handlers/advanced/jobs.ts`): caps
  `timeout` to `[0, 600000]` (default 30s); returns immediately if
  `job.completedAt` is set, otherwise links `context.connectionSignal` (when
  present) with its local `AbortController` via `AbortSignal.any` so
  disconnected memory/SQLite callers release waiters and timers immediately
  (`PostgresQueueManager.waitForJobResult` does not yet wire `_signal`), holds on
  `QueueManager.waitForJobResult`, and answers with the `{ completed, result }`
  it resolves with. A hold woken by
  the job's `completed` event answers with that event's data, the worker's
  return value, so a job added with `removeOnComplete`, which keeps no result,
  still returns it to a hold registered when it completed (issue #155: the hold
  used to re-read `completedJobs`/SQLite after waking and answered
  `completed: true` with `result: undefined`). A hold released without an event
  (the manager shut down) reads the stored result, as before. If a late
  request arrives after `removeOnComplete` deleted the live row, the handler
  checks the discriminated completion port before reporting `Job not found`.
  The other successful branches use the manager's asynchronous result port. On
  PostgreSQL this reads the durable completion row instead of an eventually
  consistent broker projection; its `waitForJobResult` override keeps waiting
  through `waitForJobCompletion` and then reads that row, and the manager
  registers a cancellable event waiter before its durable completion recheck
  so a remote completion cannot be lost between check and subscribe. Before its
  first read the handler also subscribes to the job's `completed` event, so a
  completion that lands during its reads answers at once even when it leaves
  nothing a later read finds; `QueueManager.capturedCompletionResult` names the
  result of that answer: the event's data on memory and SQLite, which broadcast
  the event in the step that completes the job, and the completion record on
  PostgreSQL, whose events arrive after their commit, so a captured event can
  predate a `Cancel` that removed the completed job and cleared its result
  (issue #162, `test/postgres-waitjob-cancel-stale-result.test.ts`). On memory
  and SQLite the completion port also answers from the memory-only record of a
  job removed on completion (`removedResults`, 60 s and 1,000 records by
  default, see [Core Queue Engine](./core-queue-engine.md#removed-result-retention)):
  a completion that no hold was waiting for answers `completed: true` with its
  result while the record lives, and `Job not found` after that (TTL, cap,
  `Cancel`, `Obliterate`, a new generation under the same ID, a restart, or a
  retention of 0). The client's state reader asks this lookup with a 0 ms hold
  before it settles a wait as missing (issue #155 A).
- `handleIsPaused` prefers the PostgreSQL manager's asynchronous durable point
  read when that optional port exists. A successful `Pause` or `Resume` is
  therefore immediately visible to the requesting or another SDK connection,
  even before LISTEN-driven projection refresh completes. Memory and SQLite use
  the existing synchronous `isPaused` method without an extra persistence read.
- Config setters (`handleSetStallConfig`, `handleSetDlqConfig`): run `sanitizeConfigNumbers` (`handlers/advanced/configNumbers.ts:7-27`) to coerce numeric strings and drop non-numeric garbage so the manager's merge never stores `NaN` (a string `stallInterval` would otherwise silently disable stall detection).

Query/dashboard count handling: `handleGetJobCounts` and
`handleDashboardQueue` both run `pausedView(waiting, prioritized, isPaused)` so
a paused queue reports its ready jobs under `paused` rather than double-counting
(#92, BullMQ semantics). `DashboardOverview` is async only for PostgreSQL and
reads the shared worker, cron, stats, and `bunqueue_brokers` cluster registries (including optional `cluster` peer/lease metadata); memory/SQLite retains the original
synchronous local-manager path.

`handleGetJobs` forwards `cmd.asc ?? true` to the manager. Ordering therefore
occurs over the complete logical state result before `offset`/`limit` slicing;
an explicit `false` must not be collapsed to the ascending default.

Webhook creation (`handleAddWebhook`, `handlers/monitoring/webhooks.ts:13-29`): validates the URL (SSRF guard via `validateWebhookUrl`) and rejects any event not in `WEBHOOK_EVENTS` (a webhook on a dead event would be created "ok" then never fire).

Bootstrap (`bootServer`, `bootstrap.ts`): applies logging config, validates the
storage/backup combination, resolves cloud/TLS config, and awaits
`createServerQueueManager()`. That factory returns the unchanged `QueueManager`
for memory/SQLite or an initialized `PostgresQueueManager` for PostgreSQL. Only
then does bootstrap print the banner and bind TCP + HTTP. `S3BackupManager` starts
only for persistent SQLite. Shutdown dispatches to synchronous SQLite cleanup or
awaited PostgreSQL lease/worker/broker/listener/pool cleanup.

Signals: `SIGINT` and `SIGTERM` run the graceful shutdown (`createServerShutdown`,
below), and so do `uncaughtException` and `unhandledRejection`. `SIGHUP` depends on
TLS. With `TLS_CERT_FILE`/`TLS_KEY_FILE` it reloads the certificate on the TCP
listener and then the HTTP listener (`handleTlsReloadSignal`, see
[Security: TLS, Auth, CORS](./security-tls-auth.md)) and the process keeps running.
Without TLS, bootstrap installs **no** `SIGHUP` handler, so the signal keeps the
disposition the process inherited, as in 2.9.21: the default action (terminate, exit
129, no drain), or the "ignore" of `nohup`, which a handler would override; a non-TLS
broker under `nohup` survives an SSH logout or a logrotate `kill -HUP`
(`test/repro-issue-189-tls-reload-process.test.ts`). With TLS, `SIGHUP` is claimed
with `process.on` just **before** the listeners bind, through a dispatch that the
synchronous block after the bind points at the reload: the kernel completes TCP
handshakes as soon as a socket listens, so a client can reach the port, and signal
the process, before JavaScript returns from the bind. A `SIGHUP` that is dispatched
while startup is still awaiting (only the bind-failure path awaits after that point)
logs `SIGHUP ignored: the server is still starting`. A `SIGHUP` during a shutdown
never rebinds a listener: after `beginDrain()`, `prepareTlsReload` throws
`TlsReloadShuttingDownError` and the server logs `SIGHUP ignored: the server is
shutting down`.

## Concurrency & Locking

The handler layer itself takes **no locks**; every mutation is delegated to `QueueManager`, which owns the lock hierarchy (`jobIndex → completedJobs → shards[N] → processingShards[N]`). See [Concurrency & Locking](./concurrency-and-locking.md).

Concurrency relevant to this layer:

- The transport processes frames of a single connection in parallel under a per-connection `Semaphore(50)` (`tcp/constants.ts:11`, constructed at `tcp/connections.ts:63` and acquired at `src/infrastructure/server/tcp.ts:124`), so multiple `handleCommand` calls can be in flight on the same `ctx`. Handlers are therefore expected to be safe against concurrent invocation, and they are, because they hold no per-call state and `QueueManager` serializes the underlying mutations.
- `ctx.authenticated` is the single shared mutable field; once `handleAuth` flips it to `true` it is monotonic for the connection's lifetime, so the concurrent reads in the auth gate are benign.
- Client-job ownership: `registerClientJob` (on pull) / `unregisterClientJob`
  (on applied ack/fail) keep a per-`clientId` set for disconnect cleanup. TCP
  retries cleanup with a backend-specific force-release fallback: local engines
  expire heartbeat/start state, whereas PostgreSQL queues transactional,
  token-fenced release of the retained session. Release only touches eligible
  current deliveries and excludes renewed leases; local protected cron jobs
  are discarded, while PostgreSQL dependency-protected cron IDs use ordinary
  release. Ignored retired generations do not clear a newer lease's tracking.
  See [Webhooks, Events & Job Logs](./webhooks-and-events.md) and
  [Worker Registry & Management](./workers-management.md).
- Lock tokens (`token`) are an opaque ownership credential minted by `pullWithLock`/`pullBatchWithLock` and verified by `ack`/`fail`/`extendLock`/`renewJobLock`; the handlers only pass them through.

## Edge Cases & Failure Modes

- **Error sanitization (double layer):** `handleCommand` and the TCP frame
  boundary both call `server/errors.ts`. Storage SQLSTATE, constraint, driver,
  host, and network diagnostics are never returned to a protocol client, while
  domain errors are preserved. Non-throwing storage-health payloads use
  `clientStorageStatus` for the same guarantee across health/readiness,
  dashboard, MCP, and Cloud boundaries; SQLite `diskFull:true` retains its
  actionable message and timestamp.
- **PUSHB validation parity:** batch push runs the same option bounds and `dependsOn` existence gate as single `PUSH` (`pushBatchValidation.ts`); a job `PUSH` would reject is rejected inside a batch too, with the error naming the offending index. `dependsOn` may additionally reference any same-batch custom id.
- **`Stats`/broker-wide `Metrics` routing quirk:** `Stats` and broker-wide `Metrics` (when neither `queue` nor `type` is set) are dispatched as `handleStats(ctx, reqId)` / `handleMetrics(ctx, reqId)` without the `cmd` argument (`src/infrastructure/server/handler-routes/monitoring.ts:42-47`), while queue-scoped `Metrics` calls `handleQueueMetrics(command, context, requestId)`; all other handlers receive `cmd` first.
- **`MetricsData` placeholder fields:** `sqliteSizeMb` and `activeConnections` are hard-coded to `0` in `handleMetrics` (`src/infrastructure/server/handlers/management.ts:164-181`); real connection/SSE/WS counts are only surfaced via the bootstrap stats interval and the Cloud agent handles.
- **Idempotency / custom id:** `customId` (`cmd.jobId`) and `uniqueKey` dedup are enforced inside `QueueManager.push`, not here. The handler just forwards them. See [Deduplication & Unique Jobs](./deduplication-and-unique.md).
- **Flow-value read failures:** `GetChildrenValues`,
  `GetFailedChildrenValues`, and `GetIgnoredChildrenFailures` return a sanitized
  error response when their authoritative read fails. An empty successful map
  now means the read succeeded and found no values; database failures can no
  longer masquerade as that result.
- **NaN / non-finite guards:** `validateNumericField` rejects `NaN`/`Infinity` (important for `WaitJob`/`PULL` timeouts, which a hand-rolled `<min`/`>max` check would let through and resolve instantly; `src/domain/job/options.ts:77-94`, re-exported at `protocol/validation.ts:18`), and `toFiniteNumber` guards `RateLimit`/`SetConcurrency` limits (`handlers/advanced/configNumbers.ts:1-5`).
- **Auth bypass surface:** `Auth` is processed before the auth gate, so it is always reachable; failed attempts emit `auth:failed` but otherwise return a generic `Invalid token`. There is no per-connection attempt counter at this layer.
- **`ConnectionState.authenticated` is vestigial:** `protocol/commands.ts:29-31` sets it to `false`, but the authoritative auth flag is `HandlerContext.authenticated` (set to `authTokens.size === 0` at `tcp/connections.ts:53`). Do not read `state.authenticated` for gating.
- **Bootstrap fail-fast:** partial TLS, ambiguous/missing storage configuration,
  unsupported backup mode, PostgreSQL initialization failure, a malformed
  server-runtime env var, or a port-bind failure prevents a half-started server.
  A manager created before bind failure is shut down. The standalone server
  validates `LOCK_TIMEOUT_MS`, `WORKER_*`, `TCP_*` and `RATE_LIMIT_*` in
  `resolveServerConfig`, before storage opens and before the banner, and prints one
  `Fatal error:` line naming the variable and the value
  (`Invalid TCP_IDLE_TIMEOUT_MS: "1e12" (expected ...)`). For embedded and
  programmatic use, QueueManager construction (`LOCK_TIMEOUT_MS`, `WORKER_*`) and
  `createTcpServer`/`createHttpServer` (`TCP_*`, `RATE_LIMIT_*`) still apply the
  same rules before anything binds.
- **Shutdown order:** `createServerShutdown` (`shutdownCoordinator.ts`) runs, each step best-effort: stats timer → **intake stop** (`stopTcpIntake` → `TcpServer.beginDrain()`, `stopHttpIntake` → `HttpServer.beginDrain()`) → S3 backup stop → **active-job drain** → TCP stop → HTTP stop → rate-limiter cleanup → `server:shutdown` event → Cloud stop (bounded) → storage shutdown (bounded, retried once). Previously TCP and HTTP were stopped before the drain, so no ACK/FAIL could reach the broker during it: the drain always ran the full `shutdownTimeoutMs` (30 s, longer than `docker stop`'s 10 s grace) and the rows stayed `active`, to be charged by startup recovery (`test/repro-sigterm-active-jobs-penalized.test.ts`).
- **Intake stop:** `beginDrain()` stops the current listener from accepting connections (`Bun.listen` `stop(false)`, `Bun.serve` `stop()`, the same for TLS and the HTTP Unix socket; a listener retired by a TLS reload already stopped accepting, and the connections it accepted are drained and closed like any other) and aborts a server-wide drain signal. Every pull context carries it (TCP: `AbortSignal.any` with the connection's own signal; HTTP requests and WebSocket messages: the signal itself), so `PULL`/`PULLB`, including long polls already parked, claim no job (the PostgreSQL claim loop also checks the signal before every claim). **Drain-time pulls:** a pull that comes back empty during the drain does not answer at once (`holdEmptyPullWhileDraining`, `handlers/pull.ts`): one with `timeout > 0`, new or already parked, holds without delivering until its own timeout expires or its connection ends (`HandlerContext.connectionSignal`: the client disconnects, or `stop()` closes the connection or aborts the HTTP server's stop signal), then returns `null` / `[]`. A pull with `timeout` 0 returns empty immediately, as for an empty queue, and a pull whose own client is gone is not held. Answering every drained long poll at once made an SDK Worker with `pollTimeout > 0` re-poll every 10 ms for the whole drain (about 180 PULLs per worker in 2 s); holding keeps it to one pull per `pollTimeout` (`test/server-drain-long-poll.test.ts`). Held pulls are not active jobs, so they never extend the drain. Every other command keeps working on the open TCP connections and WebSockets: ACK/ACKB/FAIL, `JobHeartbeat`/`ExtendLock`, `Progress`, and also `PUSH`/`PUSHB`/flows, which are accepted and persisted by the storage shutdown (SQLite flushes the WriteBuffer on close; PostgreSQL writes are transactional). Plain HTTP requests need a new connection and are refused, so an HTTP-only worker cannot ACK during the drain (its job is handled as one still active at the deadline). An SDK worker without a long poll re-polls on its usual empty-queue cadence (`drainDelay`, 50 ms by default) until the server closes its connection (`test/server-shutdown-intake.test.ts`).
- **Shutdown drain bound:** active jobs are awaited only up to `shutdownTimeoutMs`, and the drain ends at the first poll that finds none (it polls once per second), so a worker that ACKs during the drain shortens shutdown accordingly. Jobs still active after the deadline are abandoned to the next process's startup recovery: `TcpServer.stop()` after a drain calls `closeAll(true)`, which closes the remaining connections without the disconnect release, so their rows stay `active` (a `stop()` without a drain still releases). The drain polls with `sleep`, never one timer for the whole window, so any `shutdownTimeoutMs` (including one above 2^31 - 1 ms) is waited in full and never skipped; the Cloud and storage step timeouts use `safeTimeout` (`test/server-runtime-shutdown-drain.test.ts`, `test/server-shutdown-coordinator.test.ts`).

## Configuration

Environment variables read or applied by this module's files:

| Var                        | Default | Effect                                                                                                                                                                                                                                     |
| -------------------------- | ------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| `WORKER_TIMEOUT_MS`        | `30000` | `handlers/monitoring/workers.ts:23`: threshold for `ListWorkers` to mark a worker `active` vs `stale`, read through `workerTimeoutMs()` (`src/shared/workerTimeouts.ts`) like the dashboard, WS/SSE and HTTP worker views. Whole ms >= 1. |
| `LOG_FORMAT` / `LOG_LEVEL` | unset   | Resolved by `src/config/logging.ts` into `ResolvedConfig` (`config.logFormat`/`config.logLevel`, with file config overriding env) and applied at `bootstrap.ts:104-105`.                                                                   |

Resolved-config fields consumed by `bootServer` include the existing transport,
auth, telemetry, timeout, SQLite path, TLS, Cloud, and S3 fields plus
`storageDriver`, `postgresUrl`, `postgresNamespace`, `postgresBrokerId`,
`postgresPoolSize`, `postgresLeaseDurationMs`, and
`postgresPollIntervalMs`. See [Configuration & Entrypoint](./configuration.md),
[PostgreSQL 17–19 Multi-Broker Persistence](./postgres-multibroker.md), and
[Security: TLS, Auth, CORS](./security-tls-auth.md).

Input-validation limits enforced by the handlers (from `protocol.ts`): queue name must be a string, ≤256 chars and `^[a-zA-Z0-9_\-.:]+$`; job data ≤10MB; `PULL`/`PULLB` timeout `[0,60000]`; `PULLB` count `[1,1000]`; `WaitJob` timeout `[0,600000]`. Job options go through the shared `validateJobOptions` (the same validator and rules as atomic flows, embedded `Queue.add`/`addBulk` and cron templates), which refuses only what no job can run with and admits every value 2.9.10 accepted in either mode ([Job Options Validation](./job-options-validation.md)): a non-number, `NaN` or an infinity is refused (a plain numeric string counts as its number); `priority` is any finite number (grouped: `group.priority` integer `[0,2097151]`); a negative job `delay` keeps its past run time (ready at once; among equal-priority FIFO jobs, earlier run times go first, as on 2.9.10; priority and LIFO ordering still apply); `timeout` and `ttl` cannot be negative; `maxAttempts` of 1 or less runs once (`Infinity` is stored as 2,147,483,647); `stallTimeout`, `stackTraceLimit`, `keepLogs`, `sizeLimit`, `dedup.ttl` and `debounceTtl` only need to be finite; `timestamp` within ±4.32e15; `groupMaxSize` a positive safe integer; `repeat.every` positive. Durations above `MAX_JOB_DURATION_MS` (4.32e15 ms) are clamped by `normalizeJobInput`, which also stores the normalized values. `PUSH` passes the whole command. `backoff` accepts either a number (ms) or the object form `{ type, delay?, maxDelay? }` (`validateBackoffField`): any `type` (`fixed` is fixed, anything else runs as exponential), a missing `delay` is the 1000 ms default, a given `delay` must be a finite number `>= 0`, and an optional `maxDelay` (per-job retry-delay cap; `null` = absent) must be a finite number in `[0, 1day]` (`MAX_BACKOFF_DELAY`); `PUSH`, `PUSHB` (per job, via `validatePushBatchJobs`, error `jobs[i]: ...`) and `PUSHF` validate the applicable rules. `PUSHF` additionally caps the full graph as described above. `ChangeDelay`/`MoveToDelayed` require a finite `delay` (`validateDelayArgument`; the engine keeps a negative one as a past run time, `now + delay`); `PULL`/`PULLB` `lockTtl`, `ExtendLock` `duration`, `ExtendLocks` `durations[i]` and a non-zero `JobHeartbeat` `duration` must be finite numbers, any sign, passed through as on 2.9.10 (`validateLockDuration`; `NaN`, an infinity or a string is refused before any job is claimed or lease changed). `ChangePriority` takes any finite priority (missing = 0) and normalizes `lifo` to a boolean; `Progress` is never refused (`normalizeProgress`); `Update` needs only JSON-serializable data (no size limit); `ClearLogs` applies `keepLogsArgument`. `Cron` template options, spawned `priority`/`dedup.ttl` and `repeatEvery` (at most `MAX_JOB_DURATION_MS`) are validated by `assertValidCronInput` with the same rules, and the thrown message is returned as the protocol error.

## Related Docs

- [TCP Wire Protocol & Framing](./tcp-protocol.md): the layer that decodes frames into `Command` and serializes `Response`.
- [HTTP / REST / SSE / WebSocket API](./http-api.md): the parallel transport that reuses much of the same `QueueManager` surface.
- [Security: TLS, Auth, CORS](./security-tls-auth.md): token resolution and `constantTimeEqual`.
- [Client Transport](./client-transport.md): the client side (pool, reconnect, batching) that produces these commands.
- [Core Queue Engine](./core-queue-engine.md) and [Concurrency & Locking](./concurrency-and-locking.md): the `QueueManager` delegate and its lock hierarchy.
- [Job Lifecycle](./job-lifecycle.md), [Job Queries & Queue Control](./job-queries-and-control.md), [Dead Letter Queue](./dead-letter-queue.md), [Scheduler & Cron](./scheduler-and-cron.md), [Webhooks, Events & Job Logs](./webhooks-and-events.md), [Worker Registry & Management](./workers-management.md), [Stats, Metrics & Monitoring](./stats-and-monitoring.md), [Rate Limiting & Concurrency Control](./rate-limiting-and-concurrency.md), [FlowProducer & Job Dependencies](./flow-producer.md): the feature areas the individual handler groups front.
- [Configuration & Entrypoint](./configuration.md): `bootServer` and the resolved config it consumes.
- [architecture](../architecture.md), [data-model](../data-model.md).
