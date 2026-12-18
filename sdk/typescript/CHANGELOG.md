# Changelog

All notable changes to `bunqueue-client` (TypeScript SDK) are documented here.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [0.3.1] - 2026-12-18

### Security

- **MessagePack pre-auth amplification defense (`sdk/typescript/src/msgpack-decode.ts`, `sdk/typescript/src/msgpack-validate.ts`, shared `src/shared/msgpack/*`):** Added cumulative `pending` slot accounting (`pending + needed <= remainingBytes`) and bounded upfront array pre-allocation (`MAX_ARRAY_PREALLOC = 1,024`) across both the portable legacy and canonical MessagePack decoders/validators so nested array/map allocation bombs inside small frames fail fast with `MessagePack map/array length exceeds frame bytes` while larger valid arrays grow dynamically.

### Fixed

- **Prototype-safe `TtlChecker`, bounded `shardCache`, and `SandboxedWorker` IPC/RSS hardening (canonical portable client):** Isolated `TtlChecker` `perName` entries in a null-prototype map (`Object.create(null)`) without mutating caller config objects, skipped `shardCache` insertion for queue names longer than `256` chars, ignored `null` and non-object `SandboxedWorker` IPC `event.data` payloads instead of throwing `TypeError`, and added periodic parent-side OS RSS cross-checking (`intervalMs * 2`) on non-Linux platforms (macOS and Windows) so child processes cannot spoof low IPC memory reports.

## [0.3.0] - 2026-12-16

### Added

- **Native `Relay` topic pub/sub:** Exported `Relay`, `RelayError`, `RelayErrorCode` (`-1..-6`), and full Relay TypeScript types (`RelayOptions`, `RelayMessage`, `RelayPublishOpts`, `RelayPublishResult`, `RelaySubscription`, `RelayCounts`, `RelayNodeInfo`, `RelayNodeState`, `RelaySubscriptionState`, `RelaySubscriptionFilter`, `RelayPatternState`, `RelayRetainedMessage`, `RelayRetainedState`, `RelayNodeConnection`, `RelayLagInfo`, `RelayEventMap`) supporting dot-delimited topics, `*` and trailing `>` wildcards, retained-before-live replay with `mid` deduplication, `deleteRetained`, bounded durable inboxes with `'lag'` / `'swept'` / `'recovered'` events, lease heartbeats, and admin introspection across TCP and Embedded modes (requires `bunqueue >= 2.10.0` in TCP mode).
- **Standalone `JobScheduler`, `isJobScheduler`, `RepeatOpts` / `RepeatStrategy`, and `Queue` v6/v7 APIs:** Added `JobScheduler` (`upsertJobScheduler`, `getScheduler`, `removeJobScheduler`, `getJobSchedulers`, `getSchedulersCount`, `qualifiedName`, `closing`, `waitUntilReady()`, `trace()`, `close()`, `disconnect()`), `isJobScheduler()`, `RepeatOpts` (`tz`, `startDate`, `endDate`, `key`), `QueueSettings.repeatStrategy` (`RepeatStrategy`), `JobSchedulerJson` / `JobSchedulerTemplateJson` (`key`, `iterationCount`, `tz`, `startDate`, `endDate`, `template`), `QueueOptions` (`prefix`, `streams: QueueStreamOptions`, `skipMetasUpdate`, `settings: QueueSettings`), `QueueMeta`, `JobRangeType`, and `Queue` members (`token`, `jobsOpts`, `defaultJobOptions`, `qualifiedName`, `metaValues`, `jobScheduler`, `closing`, `getMeta()`, `getRanges()`, `removeRateLimitKey()`, `recordJobCountsMetric()`, `trace()`, `getQueueEvents()`, `getVersion()`, `obliterate({ count?, force? })` / `obliterateAsync({ count?, force? })`).
- **`QueueEvents` `lastEventId` replay and `QueueEventsProducer` v6 parity:** Added `QueueEventsOptions.{lastEventId, prefix, telemetry}`, `QueueEvents.{opts, qualifiedName, closing, trace}`, monotonic `<timestamp>-<seq>` event IDs with automatic TCP reconnect resumption from `latestEventId`, `'groups:paused'` / `'groups:resumed'` typed events (`GroupsPausedEvent`, `GroupsResumedEvent`), and upgraded `QueueEventsProducer` to extend `EventEmitter` with `opts`, `qualifiedName`, `closing`, `telemetry`, `waitUntilReady()`, `trace()`, and `publishEvent(args, maxEvents?)`.
- **`Job`, `SandboxedJob`, `FlowProducer`, and `Worker` v6/v7 API parity:** Added `Job.gid`, `Job.fromJob()`, `Job.optsFromJSON()`, `Job.addJob()`, `job.addJob()`, `job.asJSONSandbox()`, `job.setBatch()` / `job.getBatch()`, `job.toFlowEntry()` (`FlowEntry`), `job.prefix`, `job.queueQualifiedName`, `job.attemptsStarted`, `JobOptions.{deferredFailure, prevMillis, repeatJobKey}` / `Job.deferredFailure`, `DeduplicationOptions.reschedule`, `MoveToDelayedOpts` (`fetchNext`, `fieldsToUpdate`, `skipAttempt`), `RetryJobOpts` (`fieldsToUpdate`, `resetAttemptsMade`, `resetAttemptsStarted`, plus `'completed'` state retry), cursor-paginated `GetDependenciesOpts` with `failed` and `ignored` buckets and `<childQueue>:<childId>` cross-queue keys, `FlowProducer.opts`, `WorkerOptions` (`prefix`, `maxStartedAttempts`, `maximumRateLimitDelay`, `stalledInterval`, `runRetryDelay`, `metrics: MetricsOptions`, `useWorkerThreads`, `workerForkOptions`, `workerThreadsOptions`), `Worker` members (`qualifiedName`, `jobScheduler`, `minimumBlockTimeout`, `maximumBlockTimeout`, `processJob()`, `trace()`, `disconnect()`), `SandboxedWorkerOptions` (`prefix`, `useWorkerThreads`, `workerForkOptions`, `workerThreadsOptions`), and full `SandboxedJob` / `JobJsonSandbox` parity (`finishedOn`, `debounceId`, `deferredFailure`, `prefix`, `queueQualifiedName`, `gid`, `asJSONSandbox`, `toFlowEntry`, `MoveToDelayedOpts`, `RetryJobOpts`, `GetDependenciesOpts`).
- **Native v7 Job Groups API, `GroupStatus`, `GroupMaxSizeExceededError`, `ConcurrencyOptions.ttlSeconds`, and live `groupConcurrency`:** Added `GroupStatus` (`'waiting' | 'limited' | 'maxed' | 'paused'`), `GroupMaxSizeExceededError` (extending `BunqueueError`), `ConcurrencyOptions` (`{ ttlSeconds?: number }` on `Queue.setGlobalConcurrency`, `Queue.setGlobalConcurrencyAsync`, and `Queue.setGroupConcurrency`), `15` `Queue` group discovery/status/metadata/deletion/repair methods (`getGroups`, `getGroupsByStatus`, `getGroupsCount`, `getGroupsCountByStatus`, `getGroupStatus`, `getGroupJobs`, `getCountsPerPriorityForGroup(groupId, priorities?)`, `deleteGroup`, `deleteGroups`, `getGroupMeta`, `removeGroupMeta`, `deleteGroupConcurrency`, `removeOrphanedJobs`, `repairMaxedGroup`, `repairStalledKey`), and dynamic `Worker.groupConcurrency` / `SandboxedWorker.groupConcurrency` getters/setters.
- **Shared `ConcurrencyPool`, non-blocking per-group batching, Observable checkpointing, and `WorkerOptions.ttl`:** Exported `ConcurrencyPool` and `ConcurrencyPoolOptions` (`max` dynamic getter/setter, `active`, `waiting`, `tryAcquire()`, `acquire(signal?)`) wired into `WorkerOptions`, `SandboxedWorkerOptions`, and `BunqueueOptions`; forwarded `group.batch: { minSize, timeoutMs }` on `PULLB` when `batch.groupAffinity` is enabled; sequentially persisted `ObservableLike` `next()` checkpoints via lease-fenced `UpdateResult` / `checkpointResult` and hydrated `job.returnvalue` on retry; and added scalar/per-job-name `WorkerOptions.ttl` / `SandboxedWorkerOptions.ttl` (`JobTtlMap`) with cooperative abort, Observable checkpoint drain, and bounded sandbox grace termination.
- **Pluggable zero-dependency OpenTelemetry `Telemetry`, constants, `Gauge`, `ErrorCode`, `AsyncFifoQueue`, and `LockManager`:** Exported structural `SpanKind`, `Telemetry`, `Tracer`, `Span`, `ContextManager` (`root?()`), `Meter` (`createGauge?()`), `Counter`, `Histogram`, `Gauge`, `TelemetryJobOptions` (`{ metadata?, omitContext? }`), `MetricNames` (`8` `bunqueue.*` metrics), `TelemetryAttributes` (`37` `bunqueue.*` attributes), `withDetachedContext()`, `trace()`, numeric `ErrorCode` (`-1..-11`) on `BunqueueError.code`, completion-order `AsyncFifoQueue<T>`, and standalone `LockManager` (`LockManagerOptions`, `LockManagerWorkerContext`).

### Changed

- **`ConcurrencyPool` multi-worker water-filling fair-share scalar pull:** Upgraded scalar pool leasing from uniform `floor(available / activeWorkers)` clamping to max-min water-filling fair-share targeting (`computeFairShareTarget`) backed by an external `WeakMap` contender registry, preventing `count = 1` pull/ack collapse under contended multi-worker pools (`+110.0%` 4-worker PostgreSQL 19.0 TCP drain, `+43.4%` SQLite WAL TCP drain; TLA+/TLC verified across `11,879,974` generated / `691,209` distinct states, `0` errors).
- **Deno `--allow-sys` runtime compatibility and `prefix` colon normalization:** Added `safeHostname()` (`'unknown'` fallback when `os.hostname()` is denied) and guarded `process.getuid()` in `SandboxedWorker` wrapper directory resolution so canonical `Worker`, `SandboxedWorker`, and `bunqueue-client/legacy` `Worker` run under Deno without `--allow-sys`. Normalized `prefix` with a single trailing `:` across `Queue`, `Worker`, `SandboxedWorker`, `FlowProducer`, `QueueEvents`, `QueueEventsProducer`, and `JobScheduler` while keeping `prefixKey` verbatim.

### Fixed

- **Preserved `debounceId` and `debounceTtl` on TCP-pulled jobs:** Fixed `parseJobFromResponse` dropping `debounceId` and `debounceTtl` on TCP `PULL` / `PULLB` responses across TCP `Worker`, `worker.getNextJob()`, file-path `Worker`, and `SandboxedWorker`.
- **Pinned `TcpConnectionPool` primary control socket (`clients[0]`) for `Worker` and `SandboxedWorker`:** Pinned `RegisterWorker`, `Heartbeat`, `UnregisterWorker`, and primary connect/disconnect lifecycle listeners exclusively to `clients[0]` with generation fencing and closing-phase heartbeat suppression, eliminating PostgreSQL `'Worker not found'` heartbeat errors and `SandboxedWorker` re-registration churn when `poolSize > 1` (TLA+/TLC verified across `4,231` generated / `1,269` distinct states, `0` errors).
- **Distinct unaliased `Error` instances per rejected TCP command and connect waiter:** Cloned distinct `Error` instances in `CommandQueue.rejectAll()` / `rejectInFlight()` and `TcpClientConnectivity` (`cloneRejectionError()`) so concurrent callers attaching contextual properties never mutate sibling errors.
- **Fail-closed TLS `rejectUnauthorized: false` transport handshake and Auth-phase close preservation:** Failed closed in `isTlsTransportFailure()` on TLS transport/protocol errors (`ECONNRESET`, `EPROTO`, `ETIMEDOUT`, `EPIPE`, `ECONNABORTED`, `ERR_TLS_HANDSHAKE_TIMEOUT`, `ERR_SSL_*`, `ERR_SOCKET_*`, or unnegotiated cipher) even when `rejectUnauthorized: false`, and deferred setting `established = true` until `authenticate()` succeeds so pre-`Auth` socket closes reject only in-flight `Auth` via `CommandQueue.rejectInFlight('Connection lost')` and preserve queued user commands (TLA+/TLC verified across `409` generated / `175` distinct states, `0` errors).

### Testing

- **Zero-mock TypeScript SDK suite and `501`-entry `7`-cell packed-tarball certification:** Eliminated all fake `Connection`/`Queue`/`Worker`/`Job`/`Broker` doubles, inline scripted MsgPack servers, and method monkey-patches across `38` TypeScript SDK test files (`sdk/typescript/tests/real-tcp-proxy.ts`), and certified all `501` compiler-discovered public entries of packed `bunqueue-client-0.3.0.tgz` at 100% coverage across `bun-embedded` (`442/442`), `bun-tcp` (`478/478`), `node-tcp` Node 22 & Node 20 (`478/478`), `deno-tcp` Deno 2.9 (`478/478`), `postgres-tcp` PostgreSQL 19.0 (`478/478`), and Cloudflare Workers `workers-tcp` (`406/406` across `35/35` `workerd` routes) with `0` mocks.

## [0.2.8] - 2026-12-14

### Added

- **Full-surface packed-tarball certification (`406` entries across `7` runtime cells, `0` mocks):** Certified the packed `bunqueue-client-*.tgz` npm artifact (with CJS re-bundle verification and TypeScript compiler-API discovery over `dist/index.d.ts`) at 100% coverage across `bun-embedded` (`347/347`), `bun-tcp` (`383/383`), `node-tcp` Node 22 (`383/383`), `node-tcp` Node 20 (`383/383`), `deno-tcp` Deno 2.9.6 (`383/383`), `postgres-tcp` PostgreSQL 19.0 (`383/383`), and Cloudflare Workers `workers-tcp` (`315/315` across `32/32` `workerd` routes), covering `BrokerAdmin`, `Connection`, `ConnectionPool`, TLS/mTLS, IPv6 `[::1]`, auth, `SIGTERM` restart recovery, lease fencing, and frame bounds.

### Changed

- **Hot-path optimizations across canonical client and portable `Connection` (`-22.1%` active CPU on Node 22, `-15.7%` on Deno 2.9.6):** Added a clean-JSON fast path guarding `stripProtoReviver` plus direct `hydrateJobFromJson` (`micro-job-fromjson` `+163.0%` Bun TCP, `+185.5%` Bun Embedded, `+200.5%` Node 22, `+145.2%` Deno 2.9.6), fused client payload validation and framing into single-pass `encodeFramedClientMessagePack` with inline `reqId` and upfront container/slab `MAX_FRAME_SIZE` guards, replaced per-RPC timer churn with an O(1) intrusive doubly-linked `CoalescedTimeoutPool` (at most one active timer per connection), added microtask `SocketCork`, write-queue fast path, and single-pass `serializeCommand` to portable `Connection` (`connection-pool-4-pipelined` `+13.3%` Bun TCP, `+23.8%` Node 22, `+52.3%` Deno 2.9.6; `micro-connection-msgpack` `+20.7%` Node 22, `+7.8%` Deno 2.9.6), unrolled `<= 8`-byte short-ASCII decode and 1-byte map-value reads in MessagePack, and converted embedded `createSimpleJob` to a prototype-backed `SimpleJob` class. Verified 5-cycle post-GC leak-proof across Bun, Node 22, and Deno 2.9.6 (`0.50%` to `2.16%` drift).

### Fixed

- **Unified error hierarchy and bundled `.name` mangling:** Consolidated `BunqueueError` and all `6` subclasses (`AuthError`, `CommandError`, `CommandTimeoutError`, `ConnectionClosedError`, `SerializationError`, `UnrecoverableError`) plus `isUnrecoverableError` and `UNRECOVERABLE_ERROR_BRAND` into one canonical hierarchy with explicit literal `.name` properties (`UnrecoverableError` now extends `BunqueueError` and `isUnrecoverableError()` rejects unbranded plain non-Error objects), eliminating bundled `BunqueueError2`/`AuthError2` name mangling and cross-entrypoint `instanceof` and brand mismatches (including `failWire.ts`).
- **Client-side MessagePack payload bounds (`BigInt`, `Symbol`, depth `<= 256`, `64 MiB`):** Rejected `BigInt`, `Symbol`, cyclic graphs, nesting depth `> 256`, and frame payloads `> 64 MiB` with `SerializationError` before oversized slab allocation or socket writes.
- **TCP auth reconnect loop, TLS handshake race, IPv6 brackets, pool ref-counting, and secret redaction:** Stopped `TcpClient` automatic reconnect loops on `AuthError` (keeping `state === 'disconnected'` for explicit reconnects), fenced TLS handshake `onClose()` races with `closedBeforeEstablished` and `released` guards (TLA+/TLC verified across `5,974` generated / `2,049` distinct states, `0` errors), aligned `CLIENT_MAX_WRITE_QUEUE_BYTES` to `64 MiB + 4` (`67,108,868`), stripped IPv6 `[::1]` host brackets, evicted closed clients in `getSharedTcpClient()` (added `releaseSharedTcpClient()`), prevented `TcpConnectionPool.release()` ref-count underflow, and redacted `token`, `tls.key`, and `tls.passphrase` behind non-enumerable getters and custom `toJSON`/`util.inspect`.
- **Error propagation, Worker/Queue/Flow fixes, `Bunqueue` Simple Mode, and monotonic timers:** Propagated `{ ok: false }` and malformed broker replies across `Queue`, `Worker`, `Job`, heartbeat, and ACK paths (throwing `ConnectionClosedError` when TCP is unavailable), clamped `AckBatcher.batchSize` to resolved `opts.batchSize`, forwarded `opts.group` in `Worker.getNextJob()`, normalized `repeat.startDate`/`endDate` to epoch ms, validated `PUSHB` ID counts, scoped DLQ/stall caches per broker endpoint, guarded `flowPlan.ts` `queuesOptions` with `Object.hasOwn`, stopped retrying `UnrecoverableError` and control-flow errors in `Bunqueue`, failed expired TTL jobs with `UnrecoverableError`, preserved `null` batch results, drained `BatchAccumulator` on `close(false)` while rejecting on `close(true)`, and switched all 7 relative client timer sites from wall-clock `Date.now()` to monotonic `performance.now()`.

## [0.2.7] - 2026-12-12

### Added

- **BullMQ v5 complete parity across canonical `bunqueue-client` (`class Job`, 3 generics, `Queue extends EventEmitter`, `QueueEventsProducer`, `keepLastIfActive`, dynamic active-parent children, `SandboxedWorker` GA):** Rebuilt the default portable entry from `bunqueue` `v2.9.29` (`src/client/`) adding runtime `class Job<T, R, N>` (`instanceof Job`, `Job.PRIORITY_LIMIT`, `fromId`, `fromJSON`, `create`, `createBulk`, `addJobLog`), optional 3rd generic `<T, R, N>` across client classes, `Queue extends EventEmitter`, `Worker(name, null | string | URL, opts)` manual and sandbox overloads, `MetricsTime`, `Backoffs`, `QueueEventsProducer`, variadic `getJobCounts`/`getJobCountsAsync`, `getJobCountByTypes`, positional `getJobs`/`getJobsAsync`, `exportPrometheusMetrics`, active-parent `{ parent: { id, queue } }` + `moveToWaitingChildren`, `DeduplicationOptions.keepLastIfActive`, `FlowProducerOptions` + atomic root deduplication, `QueueEvents` `autorun`/`run`/`${event}:${jobId}`/custom events, and production-grade `SandboxedWorker` (`isolation: 'thread' | 'process'`, hard OS RSS `maxMemory` watchdogs, full IPC RPC, `PULLB`/`ACKB`, control-flow error routing).
- **BullMQ custom `backoffStrategy`, `BackoffOptions.jitter`, and `FAIL.retryDelay` (`C26`):** Widened `BackoffOptions` across `bunqueue-client` and `bunqueue-client/legacy` (`JobOptions`, `AddCronJobOptions`) to support custom string `type` names, optional `delay`, and BullMQ `jitter` in `[0, 1]` with client-side validation and `Job.opts.backoff` reflection; exported `BackoffOptions`, `BackoffStrategy`, and `AdvancedWorkerOptions`; added `WorkerOptions.settings.backoffStrategy` and `BunqueueOptions.settings` forwarding; wired custom backoff evaluation on `Worker` failure settlement (`worker-backoff.ts`, emitting `FAIL.retryDelay` for finite delays `>= 0`, `unrecoverable: true` for `-1`, and falling back to broker backoff with a `'backoff-strategy'` worker error on throw or invalid return); and updated `sdk/conformance/drivers/typescript.ts` to support `backoffStrategy` (`'linear150'`, `'zero'`, `'abort'`).
- **BullMQ `KeepJobs` retention (`removeOnComplete` / `removeOnFail`, `C25`):** Widened `removeOnComplete` and `removeOnFail` across `bunqueue-client` and `bunqueue-client/legacy` (`JobOptions`, `AddCronJobOptions`, `WorkerOptions`, `BunqueueOptions`) to `boolean | number | KeepJobs` (`KeepJobs = { age?: number; count?: number; limit?: number }`), exported `KeepJobs` and `KeepJobsPolicy`, added validation and non-mutating normalization matching the broker (`keep-jobs.ts`), forwarded normalized retention policies on `PUSH`, `PUSHB`, `PUSHF`, `Cron`, `ACK` (`removeOnComplete`), `ACKB` (`removeOnCompletes`), and `FAIL` (`removeOnFail`), and updated `sdk/conformance/drivers/typescript.ts` to forward worker retention policies and support `until.processed`.
- **Worker `lockRenewalFailed` (#223), `locksRenewed`, lifecycle events, and control-flow errors (`C24`):** Added delivery-fenced `lockRenewalFailed(jobIds)` (at most once per lost delivery, unique-`jobId` batch partitioning, ignoring local completion races and transient broker/transport errors, with per-ID fallback for older brokers omitting `JobHeartbeatB.stale`) and `locksRenewed({ count, jobIds })` across both canonical `bunqueue-client` and `bunqueue-client/legacy` (`worker-lock-renewal.ts`), exposed `worker.id`, `WorkerOptions.lockRenewTime`, isolated `paused`/`resumed`/`closing` events, exported `WaitingError` and `WaitingChildrenError` with cross-realm `RateLimitError`/`WaitingError`/`WaitingChildrenError` interception on canonical `Worker`, and wired conformance check `C24` (`observeLockRenewalFailed`).

### Changed

- **Native MessagePack codec hotpaths & lazy Worker `AbortController` (`+34.1%` Bun / `+36.0%` Node.js drain, `-16.3%` RSS, `+23.9%` 2KB `PUSHB` encode):** Removed `DataView` from encoder slabs and per-frame decoder state (using big-endian bit-shifts and native `Buffer.writeDoubleBE`/`writeBigInt64BE`/`readDoubleBE`/`readFloatBE`/`readBigInt64BE`/`readBigUInt64BE`), raised the initial reusable slab to `64 KiB` with inline room checks and cached `Buffer.prototype.utf8Write`, extended inline ASCII encoding to `<= 64` chars (`str8` `0xd9`, covering 36-char UUIDv7 `id`/`token` without `copyWithin`), upgraded the fixstr key cache to a 2048x2-way set-associative cache with inline `fixstr` decoding in `readMap`, switched `5..64`-byte ASCII decoding to `Buffer.toString('latin1')`, and introduced `LazyAbortHandle` + `DeliveryAbortRegistry` in canonical `Worker` to avoid per-job `AbortController`/`Set` allocations when `ctx.signal` is unused.

### Fixed

- **Lockless `ACKB` PostgreSQL token omission & `jobParser` `removeOnFail`:** Omitted `tokens` on canonical lockless `ACKB` flushes (`useLocks: false`) when no batch entry carries a lock token (preventing PostgreSQL brokers from rejecting solo lockless `ACKB` batches), and parsed structured `removeOnFail` policies alongside `removeOnComplete` in TCP `jobParser`.

## [0.2.6] - 2026-12-11

### Added

- **Live job streaming (`job.stream()`, `queue.getJobStream()`, `queue.streamJob()`, `C22`)**: Added bounded, lease-fenced incremental chunk streaming on both canonical `bunqueue-client` and `bunqueue-client/legacy` (`Job.stream()`, `Queue.getJobStream()`, `Queue.streamJob()`, `Bunqueue.getJobStream()`, `Bunqueue.streamJob()`, and `SandboxedWorker` ordered IPC flush before `ACK`/`FAIL`), supporting `afterSeq` replay, `AbortSignal` cancellation, and `SubscribeJobStream`/`UnsubscribeJobStream` framing.
- **Worker display names (`WorkerOptions.name`) and `Job.processedBy` attribution (#220, #221)**: Added optional trimmed worker display `name` (non-empty, `1..256` UTF-16 code units, no NUL `\0`, raising `TypeError`/`RangeError`) on canonical `WorkerOptions`, `SandboxedWorkerOptions`, `BunqueueOptions.workerName`, and `bunqueue-client/legacy` `WorkerOptions` / `BunqueueOptions.workerName`. Preserved BullMQ v5 parity on the default canonical entry (`worker.name` stays the queue name, `worker.opts.name` holds the optional validated trimmed name, and `worker.workerName` holds `opts.name ?? queueKey`), sent `name` in `RegisterWorker` and `workerName` on `PULL`/`PULLB` (omitted when unnamed on legacy `PULLB` for backward wire compatibility), exposed `Job.processedBy` (`string | undefined`, omitted when never claimed) across canonical and legacy `Job` handles, and wired `workerName`, `returnProcessedBy`, and `getJob.processedBy` in `sdk/conformance/drivers/typescript.ts` (conformance check `C23`, bringing total coverage to `23` checks `C01-C23`).
- **Worker capability / tag routing (`tags`)**: Added optional `tags?: readonly string[]` pull filtering (`job.tags @> tags` ALL containment) to `Worker`, `SandboxedWorker`, and `Bunqueue` on the default entry (`bunqueue-client`, built from canonical `src/client/`) and to `Worker` and `Bunqueue` on `bunqueue-client/legacy`. Validates up to 64 non-empty strings (1..256 characters, no NUL bytes, raising `TypeError`/`RangeError`), deduplicates entries while preserving order, normalizes empty arrays to `undefined` and omits `tags` from `PULL`/`PULLB` wire frames when unset or empty, and updates the TypeScript conformance driver (`sdk/conformance/drivers/typescript.ts`) to forward `tags` in `processUntil` (C21).
- **Weighted rate limiting (`weight` / TPM budgets)**: Added optional per-job `weight` (positive safe integer `1..Number.MAX_SAFE_INTEGER`, default `1`, omitted on `PUSH`/`PUSHB`/`PUSHF` wire frames when unset or `1`) across canonical `bunqueue-client` and `bunqueue-client/legacy` (`JobOptions`, `Queue.add`, `Queue.addBulk`, `FlowProducer`, `Bunqueue`, and `Job.weight` / `Job.opts.weight` reflection when `> 1`). Updated client-side rate limiters (`WorkerRateLimiter` and legacy `RateGate`) for O(1) weighted rolling-window accounting with oversize admission on empty windows, and updated the TypeScript conformance driver to forward optional `weight` in `add` and `addBulk`.
- **Worker pull predicates (`minWaitMs`, `minWaiting`) (#219)**: Added `minWaitMs` and `minWaiting` pull filter options to `Worker`, `SandboxedWorker`, and `Bunqueue` on the default entry (`bunqueue-client`, built from canonical `src/client/`) and to `Worker` and `Bunqueue` on `bunqueue-client/legacy`, validating non-negative safe integers (`TypeError`/`RangeError`) and omitting zero or unset fields from `PULLB` frames.
- **Legacy Job Group & rate-limit parity (`bunqueue-client/legacy`)**: Added `Queue.rateLimitGroup(groupId, duration)` (`RateLimitGroup`), optional `WorkerOptions.group` (`concurrency`, `limit`) forwarded on `PULLB`, and optional `ttl` parameter on `Queue.setGlobalRateLimit(max, duration?, ttl?)` and `Bunqueue.setGlobalRateLimit(max, duration?, ttl?)`.
- **`DashboardOverview.cluster?` typing**: Added optional `cluster?: Record<string, unknown>` to `DashboardOverview` matching the PostgreSQL broker protocol payload.

### Changed

- **Zero runtime dependencies (native standard MessagePack codec)**: Replaced `msgpackr` in both the canonical client bundle and `bunqueue-client/legacy` with a self-contained, portable pure-TypeScript standard MessagePack codec (`src/msgpack-{utf8,slab,encode,decode}.ts` and `../../src/shared/msgpack/`), eliminating the last runtime dependency and Deno `msgpackr-extract` warnings while maintaining 100% wire, `C01-C23` polyglot, Node 20+, Bun, Deno 2+, and Cloudflare Workers (`workerd`) compatibility with faster single-pass validated decoding and bounded `<= 512 KiB` encoder slabs.
- **Refreshed `README.md` for `0.2.6`**: Updated package documentation for zero runtime dependencies, AI/LLM/GPU queue positioning, live `job.stream()` / `queue.streamJob()` streaming examples, and Interactive Tutorial links (strict-TypeScript verified against published `dist/*.d.ts`).

### Fixed

- **Graceful `Worker.close(false)` heartbeat preservation (`bunqueue-client/legacy`)**: Distinguished polling stop (`stopped`) from heartbeat shutdown (`heartbeatsStopped`) so active leases continue renewing until in-flight deliveries and `AckBatcher` settle, while force `close(true)` stops heartbeats immediately.
- **Cross-entry `UnrecoverableError` brand alignment & Simple Mode retry**: Aligned `UNRECOVERABLE_ERROR_BRAND` with canonical `Symbol.for('bunqueue.unrecoverable')` while keeping `isUnrecoverableError` backward-compatible with `Symbol.for('bunqueue.UnrecoverableError')`, and stopped Simple Mode `executeWithRetry` from retrying `UnrecoverableError`.
- **64 MiB frame write-queue cap**: Increased default `MAX_WRITE_QUEUE_BYTES` / `DEFAULT_MAX_WRITE_QUEUE_BYTES` to `MAX_FRAME_SIZE + 4` (`67,108,868`) so a valid 64 MiB payload plus its 4-byte wire length prefix is never rejected or tears down the socket.
- **Legacy `Bunqueue.close(false)` drain ordering**: Deferred `RateGate.destroy()` to `finally` on graceful close so in-flight jobs awaiting `rateGate.acquire()` drain cleanly while `close(true)` still aborts immediately.
- **Bounded transient settlement retries (`bunqueue-client/legacy`)**: Added bounded capped-exponential retries (up to 5 retries) on transient transport/timeout/broker-saturation errors for `ACK`, `ACKB`, `FAIL`, and `MoveToWait`, failing fast on permanent `CommandError`s, serialization/auth errors, and force close / `AckBatcher.stop()`.
- **Flow & option-builder hygiene**: Guarded `FlowProducer.getFlow` `depth` and `maxChildren` against `NaN`/non-finite/negative values, used `Object.hasOwn` for `queuesOptions` lookups in `planFlows`, and stripped nested `undefined` keys in option builders (`BrokerAdmin.addCron` `dedup`/`jobOptions`, `setDlqConfig`, `setStallConfig`, `PULLB.group`) without weakening user `data` validation.
- **`Queue.waitForJob` & `BrokerAdmin.waitUntilReady`**: Propagated non-not-found `GetState` errors in `Queue.waitForJob`, added the single `WaitJob(timeout: 0)` probe on `unknown` state for the `removeOnComplete: true` race, and preserved the underlying error `{ cause }` in `BrokerAdmin.waitUntilReady()`.
- **Conformance driver (`sdk/conformance/drivers/typescript.ts`)**: Mapped `repeat.tz` to `timezone` and checked `null` returns in `upsertScheduler`, removed redundant not-found masking in `getJobByCustomId`, fell back to `GetResult` in `getResult`, preserved explicit `null`/falsy `result` payloads, closed cached queues/admin on `connect`, and used monotonic `performance.now()` deadlines in `processUntil`.
- **Transport, framing & TLS hardening**: Enforced bounded `<= 512 KiB` encoder slabs and single-pass MessagePack DoS/UTF-8/extension validation in the native codec, normalized non-numeric `socket.writableLength` and emitted `telemetry.timeout` + `noteTimeout` on write-queue drain timeouts, stripped IPv6 host brackets (`[::1]`) before `net.connect`/`tls.connect`, stored `Connection` TLS config in ES private `#tls` (exposing `useTls`), and defaulted TLS `minVersion` to `TLSv1.2`.
- **Worker, `AckBatcher` & Simple Mode lifecycle hardening (`bunqueue-client/legacy`)**: Applied jittered exponential reconnect backoff to post-startup `Worker.register()` and `AuthError` failures, guarded `Worker.run()` after close starts, skipped `UnregisterWorker` when disconnected, aborted idle `PULLB` long-polls promptly on `Worker.close(false)`, broke processor self-close deadlocks via `AsyncLocalStorage`, suppressed auto-`ACK` after `Job.changeDelay()`, isolated `ACKB` evidence validation and connection-wide auth errors from per-item fallback, clamped `ackBatch.maxSize` / chunked `JobHeartbeatB` to 10,000 items, triggered worker re-registration on `Heartbeat` `Worker not found`, drained `Bunqueue` workers/batches/triggers before `queue.close()`, preserved explicit `null` batch results, rejected buffered batch jobs on force close, and switched `RateGate` to monotonic `performance.now()` with bounded cardinality and amortized pruning.
- **Queue wire validation, option forwarding & legacy exports**: Validated `PUSH`, `PUSHB`, and `GetJobCounts` responses, defaulted omitted `data` to `{}` in `addCron`/`every`/`upsertJobScheduler`, forwarded `connectTimeoutMs`, `commandTimeoutMs`, `maxInFlight`, and `maxWriteQueueBytes` across `Queue`, `Worker`, `FlowProducer`, and `Bunqueue`, returned numeric/boolean broker results from `retryCompleted` and `removeChildDependency`, re-exported `ExtendLockEntry`, removed the last `any` in `bunqueue-api.ts`, and fixed excluded tarball links in `LEGACY.md`.

## [0.2.5] - 2026-12-04

### Added

- **Typed `BrokerAdmin` upgrade & canonical `{ connection }` support**: `BrokerAdmin` now accepts canonical `{ connection: { host, port, token, tls, socketPath, ... } }` options in addition to flat connection options and `Connection` / `ConnectionPool` instances, supports `BQ_TOKEN` / `BUNQUEUE_TOKEN` env fallback, replaces all `Record<string, unknown>` returns with strict typed interfaces (`BrokerStats`, `BrokerMetrics`, `BrokerQueueMetrics`, `QueueLimitsInfo`, `StorageStatus`, `WorkerInfo`, `WorkersListResult`, `CronInfo`, `WebhookInfo`, `WebhookCreated`, `DashboardOverview`, `DashboardQueueSummary`, `DashboardQueueDetail`, `JobProgress`), and adds `waitUntilReady()`, `getQueueMetrics()`, `getQueueLimits()`, `getJob()`, `getJobState()`, `getJobLogs()`, and `clearJobLogs()`.
- **Canonical client feature completeness**: Added `QueueEventsOptions.eventTypes` stream filtering, `getHealth(): PoolHealth | null` on `Queue`, `Worker`, `FlowProducer`, and `Bunqueue`, `TcpConnectionPool.hello()`, `waitUntilReady()` on `Bunqueue`, `SandboxedWorker`, and `Forwarder`, `SandboxedWorker.close(force?)`, `Worker.getNextJob(token?, { block: true })`, `BQ_TOKEN`/`BUNQUEUE_TOKEN` fallback in `FlowProducer` and `SandboxedWorker`, and `UnrecoverableError` cross-entry symbol branding (`Symbol.for('bunqueue.unrecoverable')`).
- **Focused `README.md` and dedicated `MIGRATION.md`**: Rewrote `sdk/typescript/README.md` with a quickstart-first production cookbook (strict TypeScript verified by `test/docs-sdk-typescript-readme.test.ts`) and moved the detailed 0.1.x migration tables into `sdk/typescript/MIGRATION.md`.

### Fixed

- **Transport, reconnection & event subscription hardening**:
  - Emit `'disconnected'` from `TcpClient.forceReconnect()` when previously connected so `QueueEvents` and `Worker` stalled subscriptions re-subscribe after half-open recovery (verified with TLA+ / TLC).
  - Isolate throwing `'connected'` and `'queueEvent'` user listeners so they cannot stall command queues or trigger false `malformed_frame` teardowns.
  - Honor `pipelining: false` (`maxInFlight = 1`), fail fast on `autoReconnect: false` connect refusal, skip double reconnect on `Ping` timeout, guard `ping()` generation and single-flight execution, fix double-counting in `HealthTracker.totalCommands`, strip IPv6 brackets for TLS SNI, destroy sockets immediately on pending TLS/connect errors and `writableEnded` writes, and add bounded exponential retry + best-effort `UnsubscribeEvents` on `TcpEventSubscription`.
  - Eliminate the zero-listener socket handoff window in legacy `openSocket` / `ConnectionBase` and roll back partial `Queue` / `Worker` / `PriorityAger` / `CircuitBreaker` setup on legacy `Bunqueue` constructor failure.
- **Worker, batcher & Simple Mode concurrency hardening**:
  - Grant `pollTimeout + 10_000` `minTimeout` headroom for TCP `PULL`/`PULLB` long-polls, bound `groupBlockedBuffer` under hot blocked groups, retry `RegisterWorker` after initial registration failure and reconnect, guard job/worker heartbeats as single-flight, isolate `'active'`/`'completed'`/`'failed'` listener throws (preventing `BatchExecution` deadlocks), reject buffered `pendingAcks` in `AckBatcher.stop()`, bound `AddBatcher` concurrent flushes (`maxConcurrentFlushes`), clamp backward clock jumps in `ReadScheduler`, sanitize `queueName` in `SandboxedWorker` wrapper filenames, harden `BatchAccumulator` post-destroy and `WorkerCircuitBreaker` hooks/epochs, and flush `autoBatch` via `queue.disconnect()` in `Bunqueue.close()`.

### Performance

- **Single-pass zero-copy framing & hot-path allocation cuts**: Added `encodeFramedMessagePack` (`RESERVE_START_SPACE | 4` zero-copy TX framing), `FrameParser.forEachFrame` zero-copy RX parsing, O(1) head-index `CommandQueue` and `SocketWriteQueue`, load-aware `TcpConnectionPool.getNextClient()`, cached `QueueState` contexts, prototype-backed `TcpJobProxy` (eliminating ~34 closures/job), direct `PUSH`/`PUSHB` payload building without `compact()`, lazy `WorkerJobContext` getters (eliminating ~20 closures/job), omitted `ACKB` `results` array on void completions, pooled CSPRNG UUIDv7 in portable runtime, and readable minification + slimmer npm package tarball (-21.9% JS bytes, -67 files, -21.4% unpacked size).

## [0.2.4] - 2026-12-03

### Added

- **`BrokerAdmin` (`bunqueue-client` and `bunqueue-client/legacy`)**: Added a
  typed broker-wide administration client mapping all 22 broker-wide `v2.9.24`
  TCP commands (`ping`, `hello`, `getStats`, `getMetrics`,
  `getPrometheusMetrics`, `getStorageStatus`, `compactMemory`, `listQueues`,
  `listWorkers`, `listCrons`, `getCron`, `addCron`, `deleteCron`, `addWebhook`,
  `removeWebhook`, `listWebhooks`, `setWebhookEnabled`, `getDashboardOverview`,
  `getDashboardQueues`, `getDashboardQueue`, `getJobByCustomId`, `getProgress`).
- **Full TLS/mTLS/SNI and Unix domain socket support (`socketPath`)**: Both the
  canonical entry (`ConnectionOptions`) and the low-level/legacy transport
  (`LowLevelConnectionOptions`, `TlsConfig`) now support inline PEM `ca`, `cert`,
  `key`, `certFile`, `keyFile`, `passphrase`, explicit/automatic SNI
  `servername`, and local Unix domain sockets via `socketPath`. Shared pool keys
  hash inline PEM material without storing raw secrets.
- **Full `v2.9.24` legacy entry coverage (`bunqueue-client/legacy`)**: Added
  `QueueGroupsApi` (all 13 broker Job Group commands + `groupMaxSize`),
  `Queue.removeDeduplicationKey`, `Queue.removeJobDeduplicationKey`,
  `Queue.removeDlqJob`, `Queue.getDlqStats`, `Queue.getQueueLimits`,
  `Queue.trimEvents`, `Queue.compactMemory`, `Queue.getStorageStatus`,
  `Queue.getPrometheusMetrics`, `Queue.getDashboardOverview`,
  `Queue.getDashboardQueues`, `Queue.getDashboardQueue`, `Queue.extendJobLocks`,
  `Queue.discard(id, token?)`, `Job.heartbeat(opts?)`, and
  `Job.moveToWaitingChildren(token?)`. Exported `isUnrecoverableError` and
  `UNRECOVERABLE_ERROR_BRAND` for cross-entry unrecoverable error detection.

### Fixed

Default entry (`bunqueue-client`, compiled from the canonical `bunqueue/client`):

- **Node.js 20 batch execution compatibility**: Replaced ES2024
  `Promise.withResolvers()` and unguarded `AbortSignal.any()` in
  `BatchExecution` with an ES2022 deferred helper and abort-signal fallback so
  batch workers run cleanly on Node.js 20 as well as Node.js 22+, Bun, and Deno.
- **Authentication failure propagation**: Fixed a race in TCP connect/auth
  where socket teardown on `Auth` rejection masked `'Authentication failed'` as
  `'Connection lost'` for queued commands.
- **Portable transport and socket lifecycle hardening**: Added an explicit
  attempt state machine (`pending | open | failed`), guarded `setNoDelay` /
  `setKeepAlive` errors before settling, enforced the 64 MiB outbound frame cap
  and `writableEnded` checks before writing, and guarded `installClientClosedFilter`
  for runtimes without `process.listeners`/`process.on`.
- **Windows and cross-runtime `SandboxedWorker` hardening**: Normalized Windows
  paths with `isAbsolute`, `pathToFileURL`, and `os.tmpdir()`, guarded temp-file
  `rmSync`, lazy-loaded `node:worker_threads`, and forwarded `maxMemory` to
  `resourceLimits.maxOldGenerationSizeMb`.
- **Runtime portability and packaging cleanup**: Replaced bare `'os'`/`'events'`
  imports with `'node:os'`/`'node:events'`, removed the server config loader
  (`s3BackupDefaults`) from the client bundle, switched `canonical-transport`
  UUIDv7 generation to RFC 9562 monotonic sequence with rollback protection,
  buffered early `onSharedManagerShutdown` listeners before embedded engine load,
  pruned broken `"src"` from published `package.json` `files`, added
  `typesVersions` for legacy TypeScript resolution, and pinned package/entry
  `__version__` parity in `check-client-parity`.
- **Includes canonical `bunqueue/client` fixes landed since `0.2.3`**: Suppressed
  spurious `ClientClosedError` emissions from in-flight heartbeats and
  `RegisterWorker` calls after `worker.close()` starts; isolated `TcpClient`
  encoding/framing/write throws per command; rejected pending `connectWaiters`
  on connect failure or `forceReconnect()`; cleared the outbound write queue on
  `FrameSizeError`; isolated auto-ACK failures and throwing `completed`
  listeners from `handleJobFailure`; immediately rejected `AckBatcher.queue()`
  after `stop()`; enforced `limiter` and `groupLimiter` across native batches;
  switched Worker event subscriptions to `stalled`-only; fixed `BatchAccumulator`
  synchronous throws and `Bunqueue` abort handling; and preserved removed job
  results for late `WaitJob` holds.

Low-level transport and legacy entry (`bunqueue-client/legacy`):

- **TLA+ / TLC formal concurrency fixes**:
  - **Stale backpressure epoch fencing (`Connection`)**: Checked
    `bpEpoch !== this.backpressure.epoch` after `Backpressure.acquire()` and
    `DrainController.wait()` resumes so a microtask awakened across `teardown()`
    and reconnect rejects instead of bypassing `maxInFlight` on the new socket.
  - **`AddBatcher` concurrent flush & short-response safety**: Replaced the
    boolean `flushing` flag with an `activeFlushes` counter, tracked manual
    `flush()` calls in `inFlightFlushes`, looped `waitForInFlight()` until
    drained, and rejected callers if the broker returns fewer IDs than batched.
  - **Simple Mode `WorkerCircuitBreaker` epoch fencing & post-destroy guard**:
    Fenced `onSuccess`/`onFailure` by monotonic `epoch` (`acquireEpoch()`) so
    stale `closed`-era or pre-`reset()` jobs cannot hijack an active `half-open`
    probe, and rejected admissions after `destroy()`.
  - **`getGroupRateLimitTtl` fallback parity**: Aligned missing-TTL fallback to
    `-2` to match canonical `src/client/queue/operations/groups.ts`.
- **Hot-path performance optimizations (A/B verified on native macOS)**:
  - Reworked `serialization.ts` to single-pass command preparation, copy-on-write
    nested traversal, fast-path array/plain-object checks, and a zero-allocation
    ancestor stack (preserving all security guards; `1.21x–1.42x` faster
    `serializeCommand`).
  - Added zero-copy `FrameParser.forEachFrame()` for `ConnectionBase.handleData`,
    a single-timer fast path in `TcpClient.send()`, single-pass `AckBatcher`
    payload packing (with `waitForInFlight()` drain loop), prototype-backed
    `PublicJob` instances with cached stateless Worker handlers, batch-draining
    `WorkerPolling.tryProcess()`, and a single-delivery fast path in
    `WorkerExecution.startDeliveries()` (`+23.2%` canonical Worker throughput on
    Node.js, `7,319 → 9,019 jobs/s`).
- **Transport, framing, backpressure, and serialization hardening**: Stored auth
  tokens in ES private `#token` fields; aborted in-flight connect/auth
  handshakes on `close()`; serialized auth before commands under
  `connectTimeoutMs`; tightened `FrameParser` with amortized doubling, zero/oversize
  frame rejection, isolated `Unpackr({ copyBuffers: true })`, and null-prototype
  `compact()`; replaced backpressure waiting with an O(1) counting semaphore
  supporting deadlines; added pre-serialize backpressure and a 64 MiB write-queue
  cap with shared `'drain'` waiting; prevented `reqCounter` wraparound; made
  `ConnectionPool` health-aware with full partial-connect cleanup and listener
  teardown; enforced DAG/node/byte/depth budgets in serialization; and preserved
  error `{ cause }` chains.
- **`AckBatcher`, `Worker`, `Queue`, `Job`, `FlowProducer`, and Simple Mode
  (`Bunqueue`) hardening**: Omitted `results` on undefined-only `ACKB` batches,
  split mixed void/valued batches, fell back to per-job `ACK` on `v2.9.24`
  lease-fencing `CommandError`s, and tracked in-flight flushes on shutdown;
  preserved `null` processor results; tracked active deliveries per lease token
  so stall redelivery never drops live heartbeats; made `Worker.close(force)`
  idempotent with immediate force interrupt; isolated processor failures from
  `ACK`/`FAIL`/event emitters; re-registered workers after reconnect and returned
  jobs pulled while paused/stopped via `MoveToWait`; enforced `v2.9.24`
  non-empty lock tokens in `Job.extendLock`; fixed `getDeduplicationJobId`,
  `getJobs(start >= 1000)`, `addBulk([])`, `data: undefined`, `waitForJob`,
  `retryJobs` completed `count`, `FlowProducer` diamond DAG backtracking and
  `ConnectionLike` support, and Simple Mode `getDlqStats`/`getDlq`,
  `BatchAccumulator`, `TriggerManager`, middleware double-`next()` guards,
  `CircuitBreaker` single half-open probing, abortable `RateGate`, `PriorityAger`
  scan caps, and `DedupDebounceMerger` binary/Map keys.

### Changed

- The legacy `Job.updateProgress` (from `bunqueue-client/legacy`) and its
  `ProgressHook` accept `number | object`, like the main client's `Job`. The
  broker already stored an object as 0, with its JSON as the message when none
  is given, so the
  behavior and the emitted JavaScript are unchanged; only the type widens.
- A non-byte TypedArray (`Float32Array`, `Uint16Array`, `BigInt64Array`, ...) or a
  `DataView` in job data is now sent as a msgpack `bin` of exactly its own bytes,
  as the broker writes it, instead of being refused with `SerializationError`.
  Readers receive a `Uint8Array` with those bytes; the element type is not
  carried (`tests/serialization-binary-views.test.ts`).

### Tooling

- Development only: type checking uses Bun's built-in `bun check` for both
  `tsconfig.json` and `tsconfig.legacy.json`, and formatting uses Bun's
  built-in `bun fmt`, configured in the new `bunfig.toml`. `oxlint`, `oxfmt`
  and `oxlint-tsgolint` are removed with their configuration files and the
  `lint`, `lint:fix` and `check:oxc` scripts; linting is dropped. The
  `tinypool` override, needed only because `oxfmt` pinned a vulnerable
  `tinypool` 2.1.0, is removed with it. The published package is unchanged.

### Testing

- Added `tests/canonical-e2e.mjs` (Auth rejection, `BrokerAdmin`, `QueueEvents`,
  `autoBatch` flush on `disconnect()`, Simple Mode, and `v2.9.24` lease fencing /
  `ExtendLock` / `JobHeartbeat` token enforcement on Bun, Node 20/22, and Deno),
  Node 20 batch-worker coverage in `tests/canonical-worker.mjs`, 20 total
  Cloudflare Workers `workerd` routes (adding `/canonical-auth` and
  `/canonical-admin`), and hardening regression suites
  `tests/transport-hardening.test.ts`, `tests/worker-queue-hardening.test.ts`,
  and `tests/bunqueue-hardening.test.ts`.
- The cooperative-cancel e2e test waits until both jobs run in the worker, not
  only until the broker counts them active: `cancelAllJobs` cancels jobs the
  worker holds, and a pull reply still in flight made it cancel one job instead
  of two, so the test timed out intermittently.

## [0.2.3] - 2026-10-05

Bun and Node.js run a timer whose delay is `NaN`, negative or above 2^31 - 1 ms
(about 24.8 days) after about 1 ms. Durations reached timers from options
without validation, so a typo became a hot loop, a spurious timeout or a stuck
job. Both entries now validate durations and counts where they enter, and arm
every timer through the shared helpers, which honour any delay.

### Security

- Default entry: shared TCP pools and clients are keyed by every connection
  option and the full 64-bit hash of the token (never the token itself). The
  previous key used a 16-bit token fingerprint (about 1,900 distinct values),
  so two callers with different auth tokens could share a pool, and the second
  caller's commands ran authenticated as the first. Callers with equal options
  still share a pool; callers with different timeouts or ping and reconnect
  settings now get separate pools, so they open more connections.

### Fixed

Default entry (`bunqueue-client`, compiled from the bunqueue client):

- The portable `sleep` and the Node.js connect timeout honour durations above
  about 24.8 days. Before, they fired after about 1 ms.
- `job.waitUntilFinished()` and `Queue.waitJobUntilFinished()` TTLs above
  about 24.8 days hold for the whole TTL. Before, the wait rejected with
  `timed out after <ttl>ms` within milliseconds. This is the bunqueue 2.9.10
  fix, which 0.2.2 did not include.
- Durations and counts are checked at construction, keeping every 0.2.2
  result that was not broken: a plain-digit string is its number
  (`port: process.env.PORT`), a fraction rounds as 0.2.2's comparisons did
  (`concurrency: 2.5` runs 3), a negative or `NaN` interval that 0.2.2 guarded
  with `> 0` means disabled, an option the active mode does not use is not
  checked, and `undefined` and `null` mean the default. Values 0.2.2 could not
  run with (a hot loop, a ~1 ms timer, a lease that is already expired, a pull
  loop that never processes) throw a `TypeError` or `RangeError` naming the
  owner and the option, for example
  `Worker: heartbeatInterval must be a finite number of milliseconds >= 1 (got 0.5)`.
  The rules cover `ConnectionOptions` and pool options (`poolSize` up to
  65535), `Worker`, `SandboxedWorker`, `Queue` `autoBatch` and the `Bunqueue`
  Simple Mode options.
- In TCP mode a synchronous Queue method (`pause()`, `remove()`,
  `setDlqConfig()`, the rate-limit setters and the others) no longer ends the
  process when the broker is unreachable: the failure is logged as one line
  naming the command and the queue, or emitted on Simple Mode's `error` event
  while a listener is attached.
- A Worker whose pull is refused backs off (100 ms to 30 s) and retries,
  instead of idling as if the queue were empty. A permanent refusal (a bad
  token) goes to the `error` listener, or else to one `console.error` line a
  minute, and never ends the process.
- Connection races: `close()` during `connect()` wins, and the attempt closes
  its socket. A socket that hits the connect timeout is closed, and events
  from a stale socket no longer reach the current connection. `close()` inside
  a `'reconnecting'` listener no longer reconnects.

Legacy entry (`bunqueue-client/legacy`). Every timer that takes an option
value now honours delays beyond 24.8 days. Where an option accepts `Infinity`,
no timer is armed.

- A `heartbeatIntervalS` above about 24.8 days (2147484 s or more) sent a
  `Heartbeat` about every millisecond.
- A `commandTimeoutMs` or per-call `timeoutMs` beyond the limit timed out
  every command at once. After three timeouts this also forced a reconnect.
  `commandTimeoutMs: Infinity` now means no client-side deadline.
- A `connectTimeoutMs`, `ackBatch.maxDelayMs`, Simple Mode retry delay,
  `circuitBreaker.resetTimeout`, `batch.timeout`, `cancel()` grace period,
  `priorityAging.interval` or rate-limit window beyond the limit fired after
  about 1 ms. `circuitBreaker.resetTimeout: Infinity` now stays open until
  `resetCircuit()`.
- A Worker with `pollTimeoutMs: 0` re-polled an empty queue at once: 8,244
  `PULLB` per second against a local broker, until the broker's rate limiter
  cut it off. After an empty pull the Worker now pauses as the default entry
  does: 50 ms with `pollTimeoutMs: 0` (19 `PULLB`/s), 10 ms after a long poll.
- `maxInFlight: NaN` parked every command forever. `new ConnectionPool(NaN)`
  built a pool with no connection, and `new ConnectionPool(Infinity)` threw
  `Invalid array length`.
- A Worker `pollTimeoutMs` or `lockTtlMs` of `NaN` made every `PULLB` fail
  serialization. The Worker emitted `error` every 200 ms and never pulled a job.
  A negative `pollTimeoutMs` was sent to the broker, which rejected every pull.
  `queue.waitForJob(id, NaN)` failed with a generic `SerializationError`.
- Simple Mode retry backoffs saturate at `Number.MAX_SAFE_INTEGER` ms. Before,
  `exponential`, `jitter` and `fibonacci` overflowed to `Infinity` (a retry
  after about 1 ms), or to `NaN` with a zero base delay.
- Simple Mode: when `retry.customBackoff` returns `Infinity` or a value that
  is neither a number nor a numeric string, the job fails with a `RangeError`
  or `TypeError` whose `cause` is the processor error. Before, the job retried
  after about 1 ms. `NaN`, a negative number, `undefined` and `null` still
  retry at once, as in 0.2.2.
- `cancel()` and `close()` end a pending Simple Mode retry wait with
  `Job cancelled`.
- Simple Mode: a processor or middleware that throws synchronously, with or
  without `retry`, is handled like a rejection. Before, the circuit breaker did
  not count it, `retry` skipped the remaining attempts, and the job's
  cancellation registration was never released (one leaked entry per job). A
  throwing circuit-breaker hook (`onOpen`, `onClose`) no longer skips that
  release either. This mirrors the bunqueue client fix.
- Priority aging runs at most one tick at a time. A failed job scan is skipped
  instead of raising an unhandled rejection, which ends a Node.js process by
  default.
- The SDK clamps of `sdk/CLAUDE.md` rule 4 and the protocol spec hold
  for every number, and never throw for one.
  - `heartbeatIntervalS`: `0`, negative, `NaN`, `±Infinity` or a non-number
    disables heartbeats; any positive period is honoured.
  - `batchSize`: clamped to [1, 1000]; `NaN`, `±Infinity` or a non-number
    means 10.
  - `pollTimeoutMs`: clamped to [0, 30000]; `NaN` means 5000.
  - `waitForJob()` ttl: clamped to [0, 600000]; `NaN` means 30000.
  - `Bunqueue` `heartbeatInterval` and `pollTimeout` are forwarded under the
    same rules.
  The default entry has its own rules for these options; `LEGACY.md` lists
  the differences.
- Option values that 0.2.2 turned into a hot loop, a hang, a crash or a timer
  firing after about 1 ms now throw in the constructor, with a `TypeError` or
  `RangeError` that names the option, for example
  `Queue: commandTimeoutMs must be a finite number of milliseconds >= 1 or Infinity (got 0)`.
  Every other value keeps its 0.2.2 result. `LEGACY.md` ("Option validation")
  lists each option.
  - `Connection`, `Queue`, `ConnectionPool`: a `connectTimeoutMs` or
    `commandTimeoutMs` of 0, negative or `NaN` (every attempt or command timed
    out after about 1 ms), `connectTimeoutMs: Infinity`, `maxInFlight: NaN`,
    and a pool size of `NaN`, `Infinity` or above 65535.
  - `Worker`: a `concurrency` that is `NaN` or fractional (the pull loop sent
    invalid counts and emitted `error` every 200 ms) or `Infinity` (worker
    registration failed serialization), and a `lockTtlMs` that is `NaN`,
    below 1 or `Infinity`.
  - `Bunqueue`: a `priorityAging.interval` that is `NaN`, below 1 ms or
    `Infinity` (a 1 ms spin), `priorityAging.maxScan: Infinity`, a string
    `priorityAging.boost`, a rate limit `max` that is 0, negative, `NaN` or
    omitted (it waited forever on a 1 ms poll), and `duration: Infinity`.
  - `Infinity` where it does not mean "never": `ackBatch.maxDelayMs`,
    `retry.delay`, `batch.timeout` and the `cancel()` grace period.

### Changed

Behavior changes to check when upgrading the legacy entry. Every option value
that worked in 0.2.2 keeps its 0.2.2 result: a numeric string is read as its
number, a negative `maxInFlight` is unbounded, a fractional pool size is
floored, a `retry.maxAttempts` of 0 is one attempt, an unknown
`retry.strategy` is a fixed delay, and a `NaN` or negative one-shot delay runs
at once. Only the following change:

- The values listed under "Fixed" throw at construction instead of failing
  later.
- `concurrency` below 1 throws a `RangeError` (still an `Error`) whose message
  contains 0.2.2's `concurrency must be >= 1`, now prefixed with `Worker: ` and
  followed by the received value.
- A negative `pollTimeoutMs` clamps to 0, and a `NaN` one means 5000. Both used
  to fail every pull.
- A numeric string `lockTtlMs` or rate limit `duration` is read as its number.
  0.2.2 sent the string to the broker, or appended it to the wait and then
  polled every millisecond.
- A string that is not a number throws a `TypeError` where 0.2.2 fed it to a
  timer, for example `cancel(id, 'soon')`.
- Long durations are honoured. For example, a 30-day `resetTimeout` no longer
  half-opens after about 1 ms.

### Tests

- Seven deterministic `bun:test` files now run in `bun run test:property`.
  Five pin the fixes: `tests/legacy-connection-durations.test.ts`,
  `tests/legacy-worker-durations.test.ts`,
  `tests/legacy-simple-mode-durations.test.ts`,
  `tests/legacy-simple-mode-validation.test.ts` and
  `tests/legacy-simple-mode-sync-throw.test.ts`; 50 of their 59 cases fail
  against 0.2.2. Two pin 0.2.2 compatibility:
  `tests/legacy-compat-options.test.ts` and
  `tests/legacy-compat-simple-mode.test.ts`; all 39 cases pass against 0.2.2.
- `tests/e2e-durations.ts` and `tests/e2e-legacy-compat.ts`, registered in
  `tests/e2e.ts`, run the built package against a real broker on Bun, Node.js
  and Deno. All five `e2e-durations` cases failed before the fix (336
  heartbeats in about 600 ms on Bun, 333 on Node.js; 8,244 `PULLB`/s). All five
  `e2e-legacy-compat` cases pass against the 0.2.2 package and broker.

### Development

- `bun run typecheck`, part of `bun run check` (and so of CI), checks every
  source with the compiler options of the build's declaration emit
  (`tsconfig.json`). It also checks the legacy entry with NodeNext and only
  Node.js types (`tsconfig.legacy.json`), which enforces explicit `.js`
  imports and no `Bun` globals. Before, `tsc -p tsconfig.json` failed with 43
  `rootDir` and resolution errors.
- `connection.ts` and `queue-query.ts` are split (`connection-base.ts`,
  `queue-counts.ts`) to keep every source file within 250 lines. The public API
  is unchanged.

## [0.2.2] - 2026-10-03

### Added

- `TcpConnectionPool.send(command, { timeout })` accepts a per-command
  timeout, and `TcpConnectionPool.reserveLongPoll(perConnection)` leases
  long-poll slots per connection; both are optional and additive.
- `QueueEvents` `failed` payloads carry `terminal`: `false` for an attempt
  that will be retried, `true` once the job failed for good.

### Fixed

These fixes apply to the default entry (`bunqueue-client`);
`bunqueue-client/legacy` is unchanged.

- `Queue.waitJobUntilFinished()` and `job.waitUntilFinished()` settle on the
  job's final outcome. A failed attempt that will be retried no longer rejects
  the wait; a job that runs out of retries, or that the stall detector moves to
  the DLQ, rejects with the last attempt's error; a job that no longer exists
  rejects with `Job <id> not found`.
- Over TCP without `QueueEvents`, a failed job is reported by the next state
  read (1 s after the start, then every 2 to 30 s ±25%, while at most about 600
  waits share a pool) instead of at the TTL. Waits are no longer cut short by
  `commandTimeout`, and TTLs above 600000 ms are honoured (up to about 24.8
  days, the runtime's timer limit). At most 40 waits per connection hold
  `WaitJob`, so other commands keep broker slots; further waits queue and can
  see a completion seconds late, so use `QueueEvents` for high-concurrency
  request/response.
- Waits survive a `QueueEvents` `close()`, reconnects and broker outages:
  rate-limit refusals, timeouts and lost connections are retried within a
  per-pool read budget, and the wait settles once the client has reconnected
  (which can lag by the reconnect backoff, up to 30 s, plus the next state
  read) or at its TTL.
- Behavior changes to check when upgrading: embedded waits reject when
  `shutdownManager()` stops the engine (add a `.catch` to fire-and-forget
  waits) and never restart it; a `Job` without a connection rejects with
  `waitUntilFinished: no connection` instead of resolving `undefined`; TCP
  `Job` objects now listen to the `QueueEvents` they are given; an embedded
  `queue.add()` job accepts `null` instead of `QueueEvents`; a refused state
  read rejects with the broker's error; and a TTL of `0` means no timeout.

### Documentation

- README rewritten: standard SDK header, the same tested quick start as the
  bunqueue docs, waiting for a result with `QueueEvents`, a runtime support
  table, and notes on ESM-only loading, CommonJS bundling, embedded mode and
  Deno. The migration guide from 0.1.x keeps its anchor.

## [0.2.1] - 2026-10-02

### Fixed

- Ships the bunqueue 2.9.7 engine and client fixes this package compiles in
  (they apply to embedded mode and to the canonical Queue/Worker classes):
  periodic cleanup no longer drops active jobs that are still sending
  heartbeats or renewing their lock; orphan recovery goes through the stall
  path and releases the concurrency slot, group slot and unique key; recovery
  sweeps act only on the current delivery; `backoff.maxDelay` is kept on job
  creation and caps retry delays; `DelayedError` honors `backoff.maxDelay`,
  and TCP workers keep the backoff configuration the server sends.
- `BackoffOptions` accepts `maxDelay`, so `backoff: { type, delay, maxDelay }`
  type-checks.

## [0.2.0] - 2026-10-01

### BREAKING CHANGES

This is a breaking minor release. Follow the
[migration guide](./README.md#migrating-from-01x), or switch the import to
`bunqueue-client/legacy`, which keeps the 0.1.x API unchanged.

- The default `bunqueue-client` entry is now the canonical `bunqueue/client`
  API (see Changed below); the 0.1.x API moved to `bunqueue-client/legacy`.
- Connection settings must be passed as `connection: { host, port, token, tls }`.
  Top-level `host`, `port`, `token`, or `tls` now throw an `Error` naming the
  keys, in `Queue`, `Worker`, `FlowProducer`, `QueueEvents`, `Bunqueue`,
  `SandboxedWorker`, `QueueGroup.getQueue()/getWorker()`, and the workflow
  `Engine`, instead of silently connecting to `localhost:6789` without the
  token or TLS.
- In TCP mode `pause()`, `resume()`, `drain()`, `obliterate()`, `remove()`,
  and the synchronous rate-limit, concurrency, stall, and DLQ setters send
  their command without waiting for the broker. Await `pauseAsync()`,
  `resumeAsync()`, `drainAsync()`, `obliterateAsync()`, `removeAsync()`, and
  the other `*Async` variants before enqueuing follow-up work.
- Synchronous reads (`isPaused()`, `count()`, `getJobs()`, `getWaiting()` and
  the other state lists, `getCountsPerPriority()`, `getDlq()`, `getDlqStats()`,
  `getStallConfig()`, `getDlqConfig()`, `clean()`) are embedded-only and return
  defaults in TCP mode; use their `*Async` variants. `getJobCounts()` returns
  a `Promise` in TCP mode.
- `Job` is exported as a type only (`import type { Job }`); there is no `Job`
  constructor and no `job.raw`.
- Removed type exports: `BunqueueConnection`, `TlsOption`, `BackoffOptions`,
  `DeduplicationOptions`, `RepeatOptions`, `SchedulerOptions`, `FlowOptions`,
  `GetFlowOptions`, `BulkJobEntry`, `JobCounts`, `JobStateName`, `JobRaw`,
  `CircuitState`, `TelemetryErrorOperation`, `WorkerEventMap`,
  `AckBatchOptions`, `Command`, `Response`, and the `*Response` wire types.
  The migration guide lists each replacement.
- `AuthError`, `BunqueueError`, `CommandError`, `CommandTimeoutError`,
  `ConnectionClosedError`, and `SerializationError` remain exported for the
  low-level `Connection`/`ConnectionPool`, but `Queue`, `Worker`,
  `FlowProducer`, and `QueueEvents` reject with plain `Error` instances.
- `@types/node` is no longer installed with the package. The declarations
  import `events` and `node:net`, so TypeScript consumers must provide
  `@types/node` themselves (20 or newer), including Workers projects that
  type-check with `skipLibCheck: false`.
- After any client `close()`, an unhandled rejection in your application is
  no longer swallowed: without your own `unhandledRejection` handler the
  process reports it and exits with code 1, as Bun and Node do by default.

### Changed

- The default entry now uses the canonical Bun client implementation and
  public types. Queue/Worker/Job behavior, defaults, events, groups, batches,
  dependency helpers, and Async methods share one source across packages.
  Historical flat-option SDK APIs remain available at `bunqueue-client/legacy`.
- Builds reject stale source/artifact manifests and any public type/API drift.
  Shared native contracts and generated histories exercise the compiled SDK;
  Bun, Node 20/22, Deno, protocol conformance, and Workers are release gates.
- Portable TCP/TLS and worker-thread adapters replace runtime I/O only. The
  real embedded backend is loaded under Bun and remains Bun-only.

### Removed

- Removed the StrykerJS mutation gate, its `stryker.config.mjs` configuration
  and the `test:mutation` script. The engine's transitive dependencies were the
  only source of this package's advisory findings and never reached published
  code; the pure planners and snapshot validator stay covered by the fast-check
  campaigns in `bun run test:property`. The published runtime dependency set is
  unchanged (`msgpackr` only).

### Added

- Add independent-connection idempotency and single-lease race tests,
  fixed-seed generated payload invariants, malformed mutation fuzzing, and an
  opt-in sustained producer profile.

### Fixed

- A command issued before the broker listens now waits for the canonical
  reconnect under Node, Deno, and Workers, as it does under Bun. The portable
  transport reported every refused connection attempt as a lost connection,
  which rejected queued commands with `Connection lost` within milliseconds
  and made Workers emit repeated errors.
- The published JavaScript no longer uses top-level `await`, so CommonJS
  bundlers such as `esbuild --bundle --format=cjs` accept it again. Under Bun
  the embedded engine now loads synchronously on first embedded use; Node,
  Deno, and Workers still never load it.
- The published declarations no longer reference `bun-types`, Bun globals, or
  `bun:sqlite`, and `bun-types`/`@types/node` are no longer runtime
  dependencies. Strict NodeNext projects with `@types/node` 20 or 22 now
  type-check with `skipLibCheck: false` (with or without the DOM library), and
  `Bun` is no longer declared in Node projects. The build fails if a Bun or
  DOM-only type reaches the published declaration graph again.
- Wake the saturated Worker pull loop when an ACK or FAIL releases a
  concurrency slot, retaining the existing 20 ms fallback while avoiding a
  full polling delay between completion waves.
- Treat broker-authoritative late `ACK`/`FAIL` outcomes as ignored rather than
  locally completed or failed. Batched ACKs now use `ignoredIndices`, so
  duplicate job IDs are settled by input position without false events or
  counter increments.
- Forward a Worker-owned Job's lease token through `retry()`, `changeDelay()`,
  `moveToDelayed()`, and `discard()`, and accept the token on the matching Queue
  mutation methods. Active transitions now satisfy broker ownership instead
  of failing, silently leaving the job active, or allowing an old delivery to
  discard a newer generation.
- Negotiate wire protocol v3 and advertise the `separate-job-name`
  capability in `Hello`.
- Send `PUSH`/`PUSHB` names through top-level `name`, preserve user `data`
  without wrapping or reserving `data.name`, decode legacy envelopes on read,
  and send scheduler job names through `jobName`.
- Forward the optional `duration` from `setGlobalRateLimit(max, duration)` to
  the broker instead of silently applying the one-second default.
- Let the operating system allocate an independent HTTP port for every E2E
  broker fixture, preventing nested auth and restart fixtures from colliding
  with an adjacent TCP listener.
- Emit dependency-free, typed, sanitized `error` telemetry for connection,
  socket, write, and serialization failures without forwarding raw error
  messages, tokens, commands, or payloads.
- Reject MessagePack payloads larger than the protocol's 64 MiB frame cap
  locally with `SerializationError`, before allocating or writing the framed
  buffer.
- Normalize MessagePack encoder failures to `SerializationError` and serialize
  commands before registering their timer, pending entry, or backpressure slot,
  preventing malformed commands from reducing connection capacity.
- Validate command values recursively: reject `BigInt`, non-string map keys,
  cycles, non-finite numbers, accessors, symbols, functions, and non-portable
  object types while retaining standard objects, arrays, dates, and binary.

## [0.1.10] - 2026-07-30

Never published to npm; these changes first ship in 0.2.0.

### Added

- Add deterministic fast-check campaigns for generated flow trees, shrinking,
  ID uniqueness, graph closure, reciprocal links, shape isomorphism, option
  forwarding, chain/fan-in topology, and broker snapshot validation.
- Add a Stryker mutation gate scoped to the pure tree/legacy planners and
  snapshot validator, plus explicit Cloudflare Workers coverage for generated
  portable IDs.

### Fixed

- Compile trees, bulk trees, chains, and fan-in graphs with all IDs preallocated
  and commit them through one broker-side atomic `PUSHF` command. Partial
  `PUSH`/`UpdateParent` graphs and best-effort rollback are no longer possible.
- Map public `jobId` to the planned ID and wire `customId`, reject unsupported
  repeat/deduplication/debounce and caller-owned topology, protect internal data
  markers, reject `jobId` queue defaults, and reject nested children in flat
  flow methods.
- Validate the exact returned snapshot ID/queue set and build every public
  `FlowNode` from those committed snapshots.

## [0.1.9] - 2026-07-14

Conformance-suite driven: the SDK is now certified by the cross-language
conformance kit (`sdk/conformance`, 17/17) against the formal wire spec
(`docs/protocol.md`).

### Fixed

- **`drain()` now returns the number of removed jobs** (was `void`,
  silently discarding the wire `count` — the "discarded return value"
  class the conformance suite checks for).

## [0.1.8] - 2026-07-14

Spec-alignment audit against the core protocol. Every fix ships with a repro
test in `tests/e2e-spec-align.ts`.

### Fixed

- **`heartbeatIntervalS: 0` now disables heartbeats.** Previously it armed
  `setInterval(fn, 0)`, flooding the server with hundreds of `Heartbeat`
  commands per second. `0` (or negative) now matches the official client's
  "0 = disabled" semantics.
- **`batchSize` is clamped to the server maximum (1000).** The server rejects
  `PULLB` with `count > 1000`; an unclamped `batchSize` combined with
  `concurrency > 1000` wedged the pull loop in a permanent error cycle.
- **Simple Mode `cron()`/`every()` forward the execution `limit`.** The option
  was silently dropped (the "client drops a wire-supported field" class,
  #111); it now reaches the scheduler as wire `maxLimit`, matching the
  official client's signature.
- **`waitForJob()` clamps `ttlMs` to the server cap (600000).** Larger values
  were rejected by the server with "timeout must be at most 600000" instead
  of waiting.
- **`PROTOCOL_VERSION` bumped to 2**, matching the version the server
  advertises in `Hello`.

## [0.1.7] - 2026-07-10

Audit fixes: typed worker events, error-path hygiene and two more members of
the "client drops a wire-supported field" class (#111).

### Added

- **Typed Worker events.** `worker.on('completed', (job, result) => ...)` now
  gets typed `Job<T>`/`R`/`Error` parameters in strict mode instead of
  `unknown[]` (TS18046). The new `WorkerEventMap<T, R>` covers `ready`,
  `active`, `completed`, `failed`, `progress`, `error`, `drained`, `cancelled`
  and `closed`; unknown event names keep a generic overload, so existing code
  compiles unchanged. (H1)
- `"prepublishOnly": "bun run build"` so a publish can never ship a stale
  `dist/`. (H3)

### Fixed

- **Bunqueue constructor crash vector.** `new Bunqueue(..., { dlq })` fired
  `setDlqConfig` with no rejection handler: an unreachable server at
  construction time killed the process with an unhandled rejection. The
  failure now routes to the worker's `'error'` event (swallowed when no
  listener is attached, matching `pause()`/`resume()`). (H2)
- **ACK/completed asymmetry.** In the non-batched path the worker emitted
  `'completed'` and incremented `processed` even when the ACK never reached
  the server. Both the ACK and FAIL paths now mirror the batched semantics:
  on a wire failure only `'error'` fires, with no counter increment. Errors
  emitted on `'error'` are now always `Error` instances. (M1)
- **Not-found swallowing.** `getJobScheduler`, `getJob` and
  `getJobByCustomId` caught every error (including `ConnectionClosedError`
  and `CommandTimeoutError`) and returned `null`. The catch is narrowed to a
  `CommandError` matching `/not found/i`; everything else rethrows. (M2)
- **Scheduler template priority/deduplication dropped.**
  `upsertJobScheduler` put `priority` inside `jobOptions`, where the server's
  `CronJobOptions` ignores it, and never sent the template's deduplication.
  Both now travel as the top-level `priority`/`uniqueKey`/`dedup` Cron fields
  the handler reads, matching the reference client. (#111 class, F3)
- **moveJobToFailed lost the stack and the unrecoverable flag.** It sent only
  `error.message`; when given an `Error` it now sends the leading stack lines
  and `unrecoverable: true` for `UnrecoverableError`, mirroring the worker
  FAIL path. (#111 class, F4)

## [0.1.6] - 2026-07-09

Enterprise-grade hardening. All additive and backward-compatible; defaults are
unchanged (observability is silent, backpressure unbounded, ACK batching off).

### Added

- **Observability.** Every `Connection`/`Queue`/`Worker`/`FlowProducer` accepts
  an injectable `logger` and an `onTelemetry` sink (zero hard deps — bridge it to
  OpenTelemetry/Prometheus yourself). `TelemetryEvent` is a typed union covering
  per-command latency, connect/disconnect/reconnect, auth and backpressure.
  `Connection` is now an `EventEmitter` emitting `connect` / `disconnect` /
  `reconnect_scheduled`. Ships `noopLogger` (default) and `consoleLogger`.
- **Backpressure.** `maxInFlight` bounds concurrent in-flight commands; callers
  park until a slot frees instead of growing memory unbounded under load.
- **ACK batching.** Opt-in `Worker({ ackBatch: { enabled: true } })` coalesces
  completed-job ACKs into `ACKB` round-trips for higher throughput; a job stays
  active (lock renewed) until its batch is confirmed.
- **Connection pool.** `Queue({ poolSize: N })` fans producer commands across N
  round-robin connections (`ConnectionPool`, producer-side; workers stay single-
  connection by design).
- **Typed responses.** `call<R>()` is generic over the exported response shapes
  (`JobResponse`, `PulledJobsResponse`, `JobCountsResponse`, …); internal
  `as Record<string, unknown>` casts removed across the query/control/flow paths.

### CI

- GitHub Actions runs both SDK suites on every `sdk/`/`src/` change (TypeScript
  on Bun + Node + Deno, Python 3.10/3.12); an npm release workflow publishes
  with build provenance, gated on the e2e suite.

## [0.1.5] - 2026-07-08

Protocol-coherence audit against the bunqueue server. Every fix ships with a
RED→GREEN repro in `tests/e2e-audit-fixes.ts`.

### Fixed

- **addBulk dropped the custom job id.** PUSHB entries are `JobInput`
  (`customId`), not the single-PUSH `jobId` the server renames — the batch
  path now renames `jobId`→`customId`, so `getJobByCustomId` and idempotent
  bulk ingest work. (H1)
- **Half-open link wedge.** Enable TCP keepalive (~15s idle) and tear down the
  socket after 3 consecutive command timeouts so the next call reconnects,
  instead of wedging until the OS abandons the writes. The teardown is
  generation-guarded so a stale-connection timeout can't abort a fresh
  reconnect. (H2)
- **getFlow crashed on a missing job.** A missing root/child now yields `null`
  and is skipped (partial tree) instead of throwing; the catch is narrowed to
  `'not found'` so real server errors still surface, and a `visited` set guards
  against cycles now that depth defaults to unlimited. (H4)
- **waitForJob returned `undefined` on timeout.** It now rejects on
  non-completion: a `failed` job throws `CommandError`, otherwise
  `CommandTimeoutError` — the `completed` flag is no longer ignored. (M1)
- **getWaitingCount / getWaiting counted prioritized jobs.** Now waiting-only,
  matching BullMQ and the Python SDK. (M2)

### Changed

- `addJobLog(id, message, level?)` accepts an optional level;
  `getJobLogs` formats entries as `[level] message` (no longer drops the level).
- `retryJobs`: the dead `count` field is no longer sent on the wire (the server
  has no partial RetryDlq; `count` is accepted only for API parity).
- Worker `FAIL` keeps the leading stack lines (`slice(0, N)`) so the error
  message is preserved on long stacks.

## [0.1.4] - initial published release

- Cross-runtime (Node/Bun/Deno) TCP client: `Queue`, `Worker`, `FlowProducer`,
  `Bunqueue` Simple Mode, msgpack wire protocol, TLS, auth, pipelining.
