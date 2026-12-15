# Client SDK: Worker (& sandboxed)

> **Category:** Client SDK · **Source:** `src/client/concurrencyPool.ts`, `src/client/asyncFifoQueue.ts`, `src/client/lockManager.ts`, `src/client/telemetry.ts`, `src/client/telemetryConstants.ts`, `src/client/telemetryTrace.ts`, `src/client/telemetryCore.ts`, `src/client/telemetryHelpers.ts`, `src/client/telemetryConsumer.ts`, `src/client/worker/worker.ts`, `src/client/worker/runtime/` (including `v6Options.ts`), `src/client/worker/types/`, `src/client/worker/handlers/`, `src/client/worker/lazyAbort.ts`, `src/client/worker/poolLease.ts`, `src/client/worker/poolFairShare.ts`, `src/client/worker/sandboxedPoolLease.ts`, `src/client/worker/checkpointHook.ts`, `src/client/worker/workerTtl.ts`, `src/client/worker/processor.ts`, `src/client/worker/processorOutcome.ts`, `src/client/worker/outcomeRetry.ts`, `src/client/worker/processorResult.ts`, `src/client/worker/sandboxProcessor.ts`, `src/client/worker/batchExecution.ts`, `src/client/worker/ackBatcher.ts`, `src/client/worker/ackFrontier.ts`, `src/client/worker/workerPull.ts`, `src/client/worker/pullFailureLog.ts`, `src/client/worker/workerHeartbeat.ts`, `src/shared/hostname.ts`, `src/domain/job/timeoutRule.ts`, `src/client/queue-events/tcpSubscription.ts`, `src/client/sandboxed/worker.ts`, `src/client/sandboxed/runtime/`, `src/client/sandboxed/types/`, `src/client/sandboxed/wrapper.ts`, `src/client/sandboxed/queueOps.ts`

## Purpose

BullMQ-style consumer SDK for embedded and TCP runtimes. The thin `Worker` façade
(and `WorkerPro` alias) inherits focused state, control, manual-processing, lifecycle,
buffer, polling, and execution layers under `worker/runtime/`. `SandboxedWorker` isolates
processors in Bun Worker threads under `sandboxed/runtime/`. Both share the same lease,
heartbeat, and broker transition contracts.

## Responsibilities & Scope

Owns:

- Pull loop, leased concurrency gate, batch pulling, long-poll/drain backoff, and
  single-tick draining of buffered deliveries up to `concurrency`.
- Processor execution with cached per-connection handlers, prototype-backed `PublicJob`
  with lazy `opts` and `WorkerJobContext` getters, single-delivery fast path, native
  batches (`batchExecution.ts`), structural `Observable` results (`processorResult.ts`),
  and lazy cooperative `AbortSignal` cancellation (`lazyAbort.ts`: `LazyAbortHandle` +
  `DeliveryAbortRegistry` materializing native `AbortController` and `Set` only on
  `.signal` access or duplicate-ID overlap, with first-call-wins abort semantics).
- ACK batching (`ackBatcher.ts`) with dynamic reachable-outcome frontier (`ackFrontier.ts`),
  retry/per-item fallback, and `ACKB` fast path.
- Single-flight job-lease and worker-registration heartbeats (`workerHeartbeat.ts`,
  `worker/runtime/registration.ts`), `RegisterWorker`/`UnregisterWorker` (pinned to the
  `TcpConnectionPool` primary control socket via `tcp/poolControl.ts` with
  generation-fenced primary connect/disconnect re-registration), and dedicated
  queue-scoped `stalled` subscriptions.
- Client-side weighted rate limiting (`workerRateLimiter.ts`) and per-group concurrency
  (`groupConcurrency.ts`), graceful/forced shutdown, and sandboxed thread pools.

Does NOT own:

- Queue storage, priority scheduling, server stall detection, or DLQ policy ([Core Queue Engine](./core-queue-engine.md), [Job Lifecycle](./job-lifecycle.md), [Dead Letter Queue](./dead-letter-queue.md)).
- TCP framing/pooling ([Client Transport](./client-transport.md)) or job production ([Client SDK: Queue](./client-queue-sdk.md)).

## Public Interface

### `Worker<T, R, N>`

```ts
class Worker<T = unknown, R = unknown, N extends string = string> extends EventEmitter {
  constructor(
    name: string,
    processor?: string | URL | null | Processor<T, R, N>,
    options?: WorkerOptions
  );
  static RateLimitError(): RateLimitError;
  readonly name: string; // logical queue name (BullMQ v5 parity)
  readonly workerName: string; // effective registered name (`opts.name ?? queueKey`)
  readonly opts: ExtendedWorkerOptions;
  get qualifiedName(): string; // `<prefix || 'bull'>:<name>`
  get jobScheduler(): Promise<JobScheduler>; // lazily bound scheduler closed on worker.close()
  get minimumBlockTimeout(): number; // 0.001 s
  get maximumBlockTimeout(): number; // 10 s

  run(): void; // throws 'No process function is defined.' when constructed with null/undefined processor
  pause(): void;
  resume(): void;
  isRunning(): boolean;
  isPaused(): boolean;
  isClosed(): boolean;
  get concurrency(): number;
  set concurrency(val: number); // < 1 or null -> 1, fractional rounds up, Infinity kept; NaN/non-number throws
  get groupConcurrency(): number | undefined;
  set groupConcurrency(value: number); // positive safe integer; updates group.concurrency live on pulls
  get closing(): Promise<void> | null;
  waitUntilReady(): Promise<void>; // TCP: Ping + stalled subscription readiness; embedded: no-op
  getHealth(): WorkerHealth;

  getNextJob(token?: string, opts?: { block?: boolean }): Promise<ManualJob<T, N> | undefined>;
  processJob(job, token?, fetchNextCallback?): Promise<ManualJob<T, N> | undefined>;
  processJobManually(job, token?, fetchNextCallback?): Promise<ManualJob<T, N> | undefined>;
  extendJobLocks(jobIds: string[], tokens: string[], duration?: number | null): Promise<number>;

  cancelJob(jobId: string, reason?: string): boolean;
  cancelAllJobs(reason?: string): void;
  isJobCancelled(jobId: string): boolean;

  getRateLimiterInfo(): { current: number; max: number; duration: number } | null;
  rateLimit(expireTimeMs: number): void; // non-positive / NaN / Infinity / null = no-op; non-number throws
  isRateLimited(): boolean;
  rateLimitGroup(job: Job<T, unknown, N>, duration: number): Promise<void>;
  trace<TReturn>(
    spanKind: SpanKind,
    operation: string,
    destination: string,
    callback: (span?: Span, dstPropagationMetadata?: string) => TReturn | Promise<TReturn>,
    srcPropagationMetadata?: string
  ): Promise<TReturn>;

  startStalledCheckTimer(): Promise<void>; // no-op (server-side)
  delay(ms?: number, abortController?: AbortController): Promise<void>;
  close(force?: boolean): Promise<void>;
}
```

When constructed with a `string` file path or `file:` `URL`, `resolveWorkerProcessor()` (`src/client/worker/sandboxProcessor.ts`) wraps a pooled sandbox worker via `spawnSandboxWorker()` (`src/client/sandboxed/runtime/spawn.ts`), using `'thread'` by default (forwarding `workerThreadsOptions` to `new Worker(...)`) or `'process'` when `useWorkerThreads: false` (forwarding `workerForkOptions` to `child_process.fork()` while preserving `serialization: 'advanced'` and stripped inspector flags), chaining `progress`/`log`/`stream` side effects in order, retiring slots on explicit `job.fail()` or `AbortSignal`, and cleaning up workers and temp wrappers on `close()`. Passing `null` or `undefined` enters manual mode (`autorun` skipped, `getNextJob()` enabled, `run()`/`processJobManually()` throw `'No process function is defined.'`).

### `SandboxedWorker<T>`

```ts
class SandboxedWorker<T = unknown> extends EventEmitter {
  constructor(queueName: string, options: SandboxedWorkerOptions);
  start(): Promise<void>;
  stop(force?: boolean): Promise<void>;
  close(force?: boolean): Promise<void>;
  waitUntilReady(): Promise<void>;
  isRunning(): boolean;
  pause(): void;
  resume(): void;
  isPaused(): boolean;
  isClosed(): boolean;
  get closing(): Promise<void> | null;
  get concurrency(): number;
  set concurrency(value: number);
  get groupConcurrency(): number | undefined;
  set groupConcurrency(value: number); // positive safe integer; updates group.concurrency live and wakes pull loop
  getHealth(): PoolHealth | null;
  cancelJob(jobId: string, reason?: string): boolean;
  cancelAllJobs(reason?: string): void;
  isJobCancelled(jobId: string): boolean;
  rateLimit(expireTimeMs: number): void;
  isRateLimited(): boolean;
  getRateLimiterInfo(): { current: number; max: number; duration: number } | null;
  rateLimitGroup(job: Job<T>, duration: number): Promise<void>;
  getStats(): { total: number; busy: number; idle: number; recycled: number; restarts: number };
}
```

- **TCP commands sent:** `PULL`, `PULLB`, `ACKB`, `ACK` (sandboxed/fallback), `FAIL`,
  `UpdateResult` (lease-fenced Observable checkpoint), `MoveToWait`, `MoveToDelayed`,
  `MoveToWaitingChildren`, `RateLimitGroup`, `JobHeartbeat`, `JobHeartbeatB`, `Heartbeat`,
  `RegisterWorker`, `UnregisterWorker`, `Ping`, `ExtendLock`, `ExtendLocks`,
  `SubscribeEvents` (`eventTypes: ['stalled']`), `GetJobCounts`, plus processor `Job`
  commands (`Progress`, `AddLog`, `StreamChunk` fenced with active token, `GetState`,
  `GetResult`, `GetChildrenValues`, `GetFailedChildrenValues`,
  `GetIgnoredChildrenFailures`, `RemoveChildDependency`, `RemoveJobDeduplicationKey`,
  `RemoveUnprocessedChildren`, `Cancel`, `Update`, `Promote`, `ChangeDelay`,
  `ChangePriority`, `ClearLogs`, `Discard`, `WaitJob`, `GetJob`).
  Child/dependency queries and `AddLog` validate `response.ok === true` so broker errors
  reject rather than fabricating empty results (`AddLog` treats `'Job not found'` as
  no-op).
- **Events emitted:** `Worker` emits `ready`, `active`, `completed`, `failed`, `progress`,
  `stalled(jobId, reason)`, `error`, `cancelled({ jobId, reason })`, `log`, `drained`,
  `paused`, `resumed`, `closing(msg)`, `lockRenewalFailed(jobIds)`,
  `locksRenewed({ count, jobIds })`, `closed`. `SandboxedWorker` emits the same full
  16-event surface (`ready`, `active`, `completed`, `failed`, `progress`, `log`, `stalled`,
  `drained`, `paused`, `resumed`, `cancelled`, `error`, `closing(msg)`, `lockRenewalFailed`,
  `locksRenewed`, `closed`) with typed `on`/`once`/`off` overloads. Both expose
  `readonly id: string` and `Bunqueue` forwards all worker events. Listeners for
  `active`/`completed`/`failed`/`paused`/`resumed`/`closing`/`closed`/`lockRenewalFailed`/`locksRenewed`
  are isolated so throwing observers cannot break execution or `close()`.
- **Control-flow processor errors (`errors.ts`, `processorOutcome.ts`):** `Worker` exports
  `UnrecoverableError`, `DelayedError`, `RateLimitError` (`Worker.RateLimitError()`),
  `WaitingError`, and `WaitingChildrenError`. Throwing `RateLimitError` or `WaitingError`
  moves the active job back to wait (`MoveToWait`) without failing, burning attempts, or
  emitting `failed`; throwing `WaitingChildrenError` parks the job in `waiting-children`
  without failing (preserving cross-realm `Error` names and retrying transient TCP errors).
- **Wire job parsing (`jobParser.ts`):** parses `processedBy` and object `backoffConfig`
  (`{ type, delay, maxDelay? }`) so `job.opts.backoff` and `DelayedError` caps round-trip
  over TCP; `SandboxedWorker` forwards `processedBy` across IPC.

## Options Validation & Construction

Both `Worker` (`worker/runtime/options.ts`) and `SandboxedWorker`
(`sandboxed/runtime/options.ts`) call `rejectLegacyConnectionOptions()` in TCP mode
(rejecting top-level `host`/`port`/`token`/`tls` outside `connection`), validate the
canonical embedded `dataPath` against `getSharedManager()`, and validate all durations
and counts before allocating pools or timers. Plain numeric strings coerce to numbers;
options unused in the active mode (`drainDelay` when `pollTimeout > 0`, `lockDuration`
when `useLocks: false`, `batchSize` under native `batch`) are skipped. All timers use
`safeTimeout`/`safeInterval` so delays beyond `2^31 - 1` ms never wrap.

| Option | Default | Accepted & behavior |
| --- | --- | --- |
| `name` | `undefined` | Trimmed non-empty string (`1..256` UTF-16 units, no `\0`). Sent as `workerName` (`job.processedBy`) and `RegisterWorker`; `worker.name` stays the queue name. |
| `concurrency` | `1` | `Worker`: `> 0` (rounded up) or `Infinity`. `SandboxedWorker`: finite number (rounded up, min `1`; `Infinity`/`NaN` throw). |
| `heartbeatInterval` | `10000` (Sandboxed embedded: `5000`) | `<= 0` disables heartbeats (`Worker` also disables on `NaN`; `SandboxedWorker` rejects `NaN`); otherwise finite `>= 1`. |
| `lockRenewTime` | `undefined` | BullMQ-compatible alias for `Worker` and `SandboxedWorker` `heartbeatInterval` (used when `heartbeatInterval` is omitted; skipped on `SandboxedWorker` when `skipLockRenewal: true`). |
| `pollTimeout` | `0` | `>= 0` or `Infinity` (clamped to `30000`; negative/`NaN` -> `0`). |
| `drainDelay` | `50` | Finite `>= 1` (checked only when `pollTimeout === 0`). |
| `lockDuration` | `30000` | Finite `1..Number.MAX_SAFE_INTEGER` (checked only when `useLocks` is true; honored by both `Worker` and `SandboxedWorker`). |
| `batchSize` | `10` | `> 0` (rounded up) or `Infinity`, clamped to `1000` (ignored under native `batch`). |
| `minWaitMs` / `minWaiting` | `0` / `0` | Non-negative safe integers; composed with `AND` server-side; omitted on wire when `0`. |
| `tags` | `undefined` | Up to 64 non-empty strings (`1..256` chars, no `\0`); deduplicated; server enforces `job.tags @> worker.tags` (ALL containment). |
| `concurrencyPool` | `undefined` | Optional `ConcurrencyPool` instance shared across `Worker`, `SandboxedWorker`, and `Bunqueue` instances for pre-pull FIFO slot leasing (`TypeError` if not `instanceof ConcurrencyPool`). |
| `ttl` | `undefined` | Optional worker-side execution TTL in ms: positive finite number (`<= MAX_JOB_DURATION_MS`) or `JobTtlMap` (`Record<string, number>`, defensively cloned into a frozen null-prototype map). Supported on `Worker` and `SandboxedWorker`. |
| `telemetry` | `undefined` | Optional pluggable zero-dependency OpenTelemetry `Telemetry` adapter (`{ tracer, contextManager, meter? }`). Supported on `Worker`, `SandboxedWorker`, and `Bunqueue`. |
| `prefix` / `prefixKey` | `undefined` | Queue namespace prefix (`prefix` is an alias for `prefixKey` on `Worker` and `SandboxedWorker`). |
| `maxStartedAttempts` | `undefined` | Positive safe integer; jobs exceeding this start count fail unrecoverably. |
| `maximumRateLimitDelay` | `undefined` | Caps rate-limit poll wake delay (`>= 1` ms). |
| `stalledInterval` / `metrics` | `undefined` | Validated BullMQ v6 compatibility options on `WorkerOptions` (`stalledInterval >= 1` ms, `MetricsOptions { maxDataPoints }` `> 0`) with no client-side timer; broker-side stall detection interval is configured via `Queue.setStallConfig({ stallInterval })` and queue metrics retention via broker queue metrics. |
| `useWorkerThreads` / `workerForkOptions` / `workerThreadsOptions` | `undefined` | Sandbox processor runtime controls for file-path `Worker` processors and `SandboxedWorker`: `useWorkerThreads: false` selects isolated child-process execution (`'process'`); `workerForkOptions` is forwarded to `child_process.fork()` (preserving `serialization: 'advanced'` and stripped inspector flags) and `workerThreadsOptions` is forwarded to `new Worker(...)`. |
| `SandboxedWorker` extras | `maxMemory=256` (`<=64` -> `smol`), `timeout=30000`, `autoRestart=true`, `maxRestarts=10`, `pollInterval=10`, `idleTimeout=0`, `idleRecycleMs=30000`, `autoStart=false`, `autoStartPollMs=5000`, `useLocks=true`, `skipLockRenewal=false`, `removeOnComplete`/`removeOnFail` | `processor` must be a non-empty string or `file:` URL; `maxMemory` finite `> 0`; `maxRestarts` non-negative integer; `timeout`/`idleTimeout`/`idleRecycleMs` finite `> 0` or `0`/non-positive/`NaN`/`Infinity` to disable; `pollInterval`/`autoStartPollMs` finite `>= 1`. |

### Exported Concurrency & Lock Primitives (`asyncFifoQueue.ts`, `lockManager.ts`)

- **`AsyncFifoQueue<T>(ignoreErrors = false)`:** FIFO completion queue for concurrent in-flight promises (`add`, `fetch`, `numPending`, `numQueued`, `numTotal`, `waitAll`) delivering settlements strictly in completion order without unhandled rejections.
- **`LockManager(worker, opts)`:** periodic job lock renewal loop and per-job `AbortController` tracker (`start`, `close`, `isRunning`, `trackJob`, `untrackJob`, `getActiveJobCount`, `getTrackedJobIds`, `cancelJob`, `cancelAllJobs`), emitting `locksRenewed`/`lockRenewalFailed`/`error` and wrapping renewals in `worker.trace(SpanKind.INTERNAL, 'extendLocks', ...)` with `TelemetryAttributes.WorkerId`, `WorkerName`, and `WorkerJobsToExtendLocks`.

## Control Flow

### Lifecycle, heartbeats & pull loop

- **`run()`:** sets running, defers `ready` via `queueMicrotask`, subscribes to queue-scoped
  `stalled` events (TCP: dedicated socket with `eventTypes: ['stalled']`), calls
  `RegisterWorker` (pinned to the `TcpConnectionPool` primary control socket `clients[0]`
  via `src/client/tcp/poolControl.ts` and `src/client/worker/runtime/registration.ts` so
  PostgreSQL `bunqueue_workers.client_id` ownership stays invariant across `poolSize > 1`,
  re-registering only on primary socket transitions with generation fencing, resolving
  hostname via cached `safeHostname()` in `src/shared/hostname.ts` so Deno runs safely
  without `--allow-sys` by falling back to `'unknown'`), and starts lease +
  registration heartbeats (also pinned to `clients[0]`, suppressing late closing replies
  after `UnregisterWorker`). The TCP job-lease loop (`workerHeartbeat.ts`) uses a
  single-flight chained `safeTimeout` timed with monotonic `performance.now()`
  (`Math.max(0, intervalMs - elapsed)` on success, full `intervalMs` on error/`ok: false`)
  so slow RTTs trigger immediate catch-up instead of skipping ticks.
- **`pause()` / `resume()` / `close()`:** `pause()` stops new pulls while keeping
  heartbeats alive for active and in-flight buffered deliveries. `close()` is monotonic:
  once started, `run()` and `resume()` are no-ops.
- **Pull loop (`runtime/polling.ts`):** uses a single earliest-deadline `safeTimeout`
  scheduler across concurrency, empty-poll, rate-limit, and error-backoff wake-ups (no
  orphan timer chains). Completion callbacks coalesce follow-up pulls via
  `processingScheduled` so released waves issue one `PULLB`.
- **Leased concurrency & buffer (`runtime/buffer.ts`):** `doPullBatch()` caps pulls by
  `concurrency - (pulledJobIds.size + pendingPull)`, batch max `1000`, and remaining
  rate-limiter budget, recording leases before releasing the slot reservation. In
  multi-connection TCP pools, freshly buffered deliveries trigger an immediate targeted
  heartbeat for only the newly pulled IDs. `advancePendingJobsHead()` clears consumed
  slots and resets/compacts `pendingJobs` on drain.
- **Generations & limiters:** every pull gets a monotonic local delivery generation so
  stall-recovered redeliveries do not collide with stale handlers; cleanup is
  generation-conditional. `WorkerRateLimiter` tracks an `O(1)`-space weighted rolling
  window (`resolveJobWeight(job)`, default `1`; oversize `weight > max` runs solo on an
  empty window) plus `rateLimit(ms)` overrides. `GroupConcurrencyLimiter` bounds
  `limiter.max` per `groupKey` (bounding `groupBlockedBuffer` and permitting pull-ahead
  when blocked).
- **Native batch mode (`batch: { size, minSize, timeout, groupAffinity }`):** passes a
  leading job whose `getBatch()` returns all leased members (`setAsFailed(err)` fails
  selectively). `groupAffinity` keeps one group per batch; when `minSize` is set with
  `groupAffinity: true`, `PULLB` forwards `group.batch: { minSize, timeoutMs }` so the
  broker skips below-threshold groups without head-of-line blocking while waiting for
  `minSize` or `timeout`. Global rate limiters reject `minSize > limiter.max` and cap
  assembled batch count/weight to `limiter.max`.
- **Shared `ConcurrencyPool` (`src/client/concurrencyPool.ts`, `src/client/worker/poolFairShare.ts`, `poolLease.ts`, `sandboxedPoolLease.ts`):**
  `new ConcurrencyPool({ max })` exposes `max` (dynamic getter/setter waking FIFO waiters
  immediately on increase), `active`, `waiting`, `tryAcquire()`, and `acquire(signal?)`.
  Bound `Worker`, `SandboxedWorker` (`SandboxedPoolLease`), and `Bunqueue` instances
  acquire pool slots before issuing pulls (1 native batch = 1 slot; manual `getNextJob()`
  bypasses the pool), queue in strict FIFO order without barging (`tryAcquire()` never
  skips queued waiters), and release unused slots on empty/refused pulls, pause, or close.
  Under contended multi-worker scalar pulls, `poolFairShare.ts` tracks active contenders in
  an external `WeakMap<ConcurrencyPool, Set<FairShareContender>>` (preserving
  `ConcurrencyPool`'s 3/6 inline JSC object shape with zero Butterfly spill) and computes
  water-filling max-min fair-share targets (`computeFairShareTarget`, ascending `workerCap`
  with deterministic `leaseId` tie-breaking, deferring over-share workers and waking
  deferred peers on peer idle or scale-down) to prevent `count=1` pull/ack collapse
  (`ConcurrencyPool.tla`: `145,552` generated / `12,861` distinct states, `0` errors;
  `ConcurrencyPoolFairShare.tla`: `11,879,974` generated / `691,209` distinct states,
  depth `46`, `0` errors, `2/2` mutants caught).
- **Manual mode (`getNextJob` / `processJobManually`):** respects `block: true`, returns
  `undefined` once closing (re-queuing any late delivery), reuses the tracked lease token
  when omitted, and runs the configured job heartbeat while manual processors execute
  even when `autorun: false`.

### Processing, timeouts & outcomes

- **Processor invocation & Observable checkpointing (`processor.ts`, `processorResult.ts`, `checkpointHook.ts`):**
  builds `PublicJob` (with `job.returnvalue` pre-hydrated from any prior checkpoint on
  retry/recovery), emits `active`, and invokes `processor(job, { signal })`. Structural
  `ObservableLike` return values synchronously update `job.returnvalue` (`onEmit`) and
  persist each `next(val)` emission sequentially (`onNext`, drained up to `5_000 ms` on
  complete, error, or abort before settlement): embedded calls
  `QueueManager.checkpointResult()` (`jobs.checkpoint_result`), TCP sends lease-fenced
  `UpdateResult`, `SandboxedWorker` invokes IPC RPC `checkpointResult`, and PostgreSQL
  updates `bunqueue_jobs.result` plus an internal `'checkpoint'` HA journal event
  (`ObservableCheckpoint.tla`: 200,473 generated / 54,206 distinct states, 0 errors).
  On retry, processors read `job.returnvalue` to resume from the last durable checkpoint;
  final completion clears `checkpointResult`. Any confirmed manual transition
  (`moveToCompleted`, `moveToFailed`, `retry`, `changeDelay`, `moveToWait`,
  `moveToDelayed`, `moveToWaitingChildren`) consumes the generation so automatic ACK/FAIL
  is skipped.
- **Worker-side execution TTL (`WorkerOptions.ttl`, `workerTtl.ts`, `sandboxed/runtime/ttl.ts`):**
  accepts a scalar ms limit or `JobTtlMap` (`Record<string, number>`) per job name. Armed
  only when strictly shorter than broker `job.timeout` (or `SandboxedWorker` effective
  timeout). On expiry (`Job <id> exceeded worker TTL of <ttlMs>ms`): `Worker` aborts
  `ctx.signal` without setting `shouldAbandonOutcome` so Observable `unsubscribe()` runs,
  pending checkpoints drain, and broker `FAIL` executes (allowing retries to resume from
  `job.returnvalue`); `SandboxedWorker` first posts a cooperative `{ type: 'abort' }` IPC
  message and arms a bounded grace window (`Math.min(Math.max(killGraceMs, 250), 2_000)`
  ms) before hard termination (`onTimeout`) for non-cooperative CPU loops.
- **Pluggable OpenTelemetry `Telemetry` (`telemetry.ts`, `telemetryConstants.ts`, `telemetryTrace.ts`, `telemetryCore.ts`, `telemetryHelpers.ts`, `telemetryConsumer.ts`):**
  zero-dependency structural interfaces (`SpanKind`, `MetricNames` (8 `bunqueue.*` keys),
  `TelemetryAttributes` (37 `bunqueue.*` keys), `Telemetry`, `Tracer`, `Span`,
  `ContextManager` supporting `root?()`, `getMetadataFromContext` / `getMetadata`, and
  `fromMetadata`, `Meter` with optional `createGauge?()`, `Counter`, `Histogram`, `Gauge`,
  plus `withDetachedContext` and `trace`) compatible with `@opentelemetry/api` adapters.
  Consumer spans (`process <queue>`, `SpanKind.CONSUMER`) extract parent trace context
  from `job.opts.telemetry.metadata`, record `bunqueue.queue.name`, `bunqueue.job.id`,
  `bunqueue.job.name`, `bunqueue.job.attempts_made` (and `bunqueue.worker.sandboxed` on
  `SandboxedWorker`), record exceptions on real failures (ignoring control-flow errors
  `DelayedError`/`RateLimitError`/`WaitingError`/`WaitingChildrenError`), and record
  optional `meter` instruments (`MetricNames.JobsCompleted`, `MetricNames.JobsFailed`,
  `MetricNames.JobDuration`, and `MetricNames.QueueJobsCount` gauge via `Queue.recordJobCountsMetric()`).
  Every user hook is fault-isolated (`telemetryCore.ts` / `telemetryTrace.ts`) so a
  throwing telemetry adapter never fails job processing or masks processor errors.
- **Auto-ACK & error isolation:** automatic ACK and `completed` emission run outside the
  processor `try/catch`, so ACK errors (`context: 'ack' | 'ack-stale'`) or throwing
  `completed` listeners (`context: 'completed-listener'`) never send `FAIL`.
- **Per-job timeout (`src/domain/job/timeoutRule.ts`):** shared with the broker's
  `JobTimeoutScheduler` (`processingDeadline` / `processingTimeoutDelay`). Absent/`0`/`NaN`/
  non-safe-integer deadlines arm no timer; otherwise a `safeTimeout` from `startedAt`
  aborts `ctx.signal` and sets `shouldAbandonOutcome` so the worker sends no late ACK/FAIL
  while the broker settles the timeout.
- **`Job.discard()`:** registers a single non-rejecting pending disposition with the
  captured lease token; `processJob` awaits it before settling so it never races ACK/FAIL.
- **Failure & retry (`processorOutcome.ts`, `outcomeRetry.ts`):**
  - `DelayedError` re-delays via `calculateDelayedErrorDelay(job)` (`min(base, cap)`,
    default base `1000`, positive finite `backoffConfig.maxDelay` cap; `maxDelay: 0` is
    ignored to prevent tight zero-wait loops). `SandboxedWorker` routes `DelayedError`,
    `RateLimitError`, `WaitingError`, and `WaitingChildrenError` across IPC via
    `settleSandboxControlFlow` without calling `FAIL`.
  - `UnrecoverableError` skips remaining retries; stack frames are capped at 50 on wire.
  - TCP `FAIL` and `MoveToDelayed` retry recognized transient broker/transport rejections
    with capped exponential backoff (`10` retries, `100 ms` base, `2,000 ms` cap), failing
    fast on `ClientClosedError`, permanent auth/ownership/not-found errors, or
    `shouldAbandonOutcome` (while still retrying transient `FAIL` for cooperative
    `cancelJob`).
  - A broker response with `applied: false` (retired timeout/cron generation) is silent:
    no `completed`/`failed`/`error` event is emitted.
- **`rateLimitGroup(job, duration)`:** commits a broker-authoritative group cooldown before
  returning the active job to waiting with its lease token.

### SandboxedWorker threads & child processes (`sandboxed/runtime/`)

- **Isolation backends (`spawn.ts`, `processAdapter.ts`, `processUtils.ts`):** supports
  `isolation: 'thread'` (default lightweight Bun `Worker` / Node `worker_threads`, forwarding
  `workerThreadsOptions` to `new Worker(...)`) and `isolation: 'process'` (true OS child
  processes via lazy-loaded `node:child_process` `fork()`, forwarding `workerForkOptions`
  while preserving `serialization: 'advanced'` and stripped inspector flags alongside
  `--smol` / `--max-old-space-size`, `SIGTERM` -> `SIGKILL` escalation on `killGraceMs`,
  instant `SIGKILL` on job timeouts or force stop, hard OS RSS `maxMemory` watchdog via
  Linux `/proc/<pid>/status` (`VmRSS:`) and async macOS IPC + `ps` fallback, and
  `process.once('exit')` zero-orphan cleanup).
- **Lifecycle & hardened wrappers (`wrapper.ts`, `lifecycle.ts`, `poolHelpers.ts`):**
  accepts `string | URL` (`file:`) processor specifiers, resolves process UID safely via
  `resolveProcessUid()` (falling back to `null` on Windows or Deno without `--allow-sys`),
  creates `$TMPDIR/bunqueue-workers`
  with `0o700`, writes exclusive `O_EXCL` (`'wx'`, `0o600`) wrapper files with CSPRNG
  `crypto.randomUUID()` names (`.ts` in `'thread'` mode, `.mjs` in `'process'` mode),
  tracks active wrappers for `process.once('exit')` sync cleanup, and awaits pending
  thread/process terminations before unlinking the wrapper. A monotonic lifecycle epoch
  ensures user `stop()` wins over idle-stop/auto-start races. Holds at most one shared TCP
  pool reference (`stopAndWatch()` retains it; terminal stops release it once).
  `autoStart` chains one-shot `Count` checks (exponential backoff up to `30 s` on failed
  restart). `closed` fires once per start/stop cycle.
- **Throughput & batching (`pool.ts`, `tcpPullOps.ts`, `tcpQueueOps.ts`):**
  `resetWorkerState()` immediately calls `wakePullLoop()` when a slot becomes idle (removing
  the `pollInterval` throughput ceiling) and `notifyAckCapacity()`. Multi-slot pools pull
  up to `idleCount` jobs per round trip via `PULLB` (`pullBatch`) and coalesce concurrent
  TCP completions via `AckBatcher` (`ACKB`) with dynamic active/settling frontier flushing.
- **Thread readiness, crashes & timeouts (`thread.ts`, `dispatch.ts`, `recovery.ts`):** new
  threads start `loading`, validate `typeof default === 'function'` before posting `ready`
  (awaited up to `READY_TIMEOUT_MS = 5 s`), and serialize non-cloneable results outside the
  processor `try/catch` as unrecoverable `DataCloneError` failures so already-executed side
  effects never retry. Unplanned exit triggers `handleCrash` once (respecting `settling` so
  in-flight `complete()`/`fail()` settlements are never double-failed), emits `error`
  (`context: 'crash'`), and respawns while `consecutiveCrashes < maxRestarts`; healthy
  completions reset `worker.consecutiveCrashes = 0` while `getStats().restarts` tracks
  total thread respawns. Per-job timeouts honor `Math.min(options.timeout,
  processingTimeoutDelay(job))` and respawn via `handleTimeoutRespawn` without consuming
  `maxRestarts`.
- **Bidirectional IPC RPC, cancellation, registration & controls (`wrapperTemplate.ts`, `rpcHandler.ts`, `registration.ts`, `control.ts`):**
  processors receive full BullMQ `Job` properties (`queueName`, `prefix`, `queueQualifiedName`,
  `attemptsMade`, `attemptsStarted`, `opts`, `token`, `timestamp`, `delay`, `priority`, `parent`,
  `parentKey`, `stalledCounter`, `processedOn`, `deduplicationId`, `repeatJobKey`, `gid`,
  `deferredFailure`, `stacktrace`, `returnvalue`) plus async RPC methods (`updateProgress`,
  `checkpointResult`, `stream` returning `JobStreamReceipt`, `updateData`, `extendLock`,
  `getState`/`is*`, `getChildrenValues`/`getFailedChildrenValues`/`getIgnoredChildrenFailures`,
  `getDependencies(opts?)`/`getDependenciesCount(opts?)`, `moveToDelayed(ts, token?, opts?)`,
  `moveToWait`/`moveToWaitingChildren`/`moveToCompleted`/`moveToFailed`, `discard`,
  `changeDelay`/`changePriority`, `promote`, `remove`, `retry(state?, opts?)`, `clearLogs`,
  `removeChildDependency`, `removeDeduplicationKey`, `removeUnprocessedChildren`, `toJSON`,
  `asJSON`, `asJSONSandbox`, `toFlowEntry`), cooperative `{ signal: AbortSignal }` as the 2nd processor
  argument, and `ObservableLike` return resolution with incremental checkpointing and
  abort auto-unsubscribe. `SandboxedRegistration` sends `RegisterWorker`/`UnregisterWorker`/
  periodic `Heartbeat` pinned to the `TcpConnectionPool` primary control socket (`clients[0]`)
  via `tcp/poolControl.ts` with epoch + generation fencing, and subscribes to queue-scoped
  `stalled` events (unless `skipStalledCheck: true`). `SandboxedControl` adds `pause`/`resume`/`isPaused`/
  `isClosed`/`closing`/`getHealth`/`cancelJob`/`cancelAllJobs`/`isJobCancelled`, dynamic
  `concurrency` and `groupConcurrency`, `concurrencyPool`, `ttl`, `telemetry`,
  `limiter`/`rateLimit`/`isRateLimited`/`group`/`rateLimitGroup`, and
  `prefixKey`/`dataPath`/`embedded`.
  `sendHeartbeat` skips already-transitioned manual outcomes and ignores ambiguous stale
  replies only while `worker.outcomeInFlight`, `worker.manualOutcome`, or an in-flight
  manual transition RPC is active, so concurrent `ACK` or manual transition commits never
  emit false `lockRenewalFailed` while real lease loss during IPC drain is still detected.

## Concurrency, Locking & Failure Modes

- **Lock & disconnect fencing:** automatic workers renew all `pulledJobIds` (active and
  buffered) with `lockTtl = lockDuration`. In PostgreSQL multi-broker mode, disconnect
  cleanup snapshots immutable `(jobId, token)` pairs so custom-ID reuse cannot release a
  newer lease.
- **Pull errors & refusals (`workerPull.ts`, `pullFailureLog.ts`):**
  - Non-`ok` `PULL`/`PULLB` replies raise `PullRefusedError`.
  - Transient refusals (`Rate limit exceeded`, `LOCK_TIMEOUT_MESSAGES`, `Internal server error`)
    re-poll on the normal empty-pull cadence (`pollTimeout > 0 ? 10 : drainDelay` or `10 ms`
    for `SandboxedWorker`) without escalating backoff, emitting `drained`, or firing
    `error`.
  - Embedded `LockTimeoutError` and transient transport errors (`Command timeout`,
    `Connection lost`, `Not connected`) retry with backoff (`100 ms -> 30 s`) and emit
    `error` only when a listener is attached.
  - Permanent failures emit `error` to an attached listener (catching throwing listeners)
    or log one console line per minute — never throwing unhandled `EventEmitter` errors.
  - `getNextJob()` returns `undefined` on refusals (reporting permanent ones) and rejects
    on transport errors / embedded `LockTimeoutError`.
- **ACK batching & frontier (`ackBatcher.ts`, `ackFrontier.ts`):**
  - Flushes when pending ACKs reach the dynamic reachable-outcome frontier (pending +
    active generations + startable buffered deliveries, capped by concurrency/rate/groups)
    or after `50 ms`. Frontier callback errors fall back to static `batchSize` and report
    `context: 'ack-threshold'` without rejecting ACKs.
  - `MAX_PENDING_ACKS = 10000` applies backpressure (never drops ACKs).
  - Omits `tokens` on `ACKB` when no item in the batch carries a lock token (`useLocks: false`),
    matching `JobHeartbeatB` and single `ACK` so PostgreSQL brokers resolve their internal
    active lease token instead of rejecting explicit empty `""` entries on solo flushes.
  - Omits the `results` and `removeOnCompletes` arrays on `ACKB` when no item has a result
    or an active `removeOnComplete` policy (`KeepJobsPolicy`), taking the broker's fast
    `ackBatch` path. When any item carries an active worker-level `removeOnComplete` policy
    (`true`, `number`, or `{ age?, count?, limit? }`), sends aligned `removeOnCompletes` (and
    forwards worker-level `removeOnFail` on `FAIL`).
  - Permanent connection errors (`AckBatcher stopped`, auth failures) fail fast;
    item-scoped permanent errors on multi-item batches (`Job not found`, invalid/expired
    lock token, `Job is not active`) fall back to per-item `ACK` so one stale token never
    poisons sibling ACKs.
  - Transient failures retry up to `10` times (`100 ms -> 2,000 ms`) with cancellable
    timers; `ignoredIndices` settles only those indices as `false`; `stop()` immediately
    rejects queued ACKs with `AckBatcher stopped`; `waitForInFlight()` drains in a loop.
- **Shutdown & in-flight `ClientClosedError`:** `close(false)` returns unstarted leases
  and keeps heartbeats running until active processors/ACKs settle (embedded skips the
  100 ms TCP settle wait); `close(true)` stops renewals immediately and abandons late
  processor returns. Once `close()` starts, `isOwnCloseRejection` silently drops
  `ClientClosedError` from already-in-flight heartbeats or `RegisterWorker` calls.
- **Job mutations & duration helpers:** `changeDelay`, `moveToDelayed`, `extendLock`,
  `updateProgress` (`normalizeProgress`), `delay(ms, abortController?)`, `rateLimit(ms)`,
  and `extendJobLocks(ids, tokens, duration?)` validate arguments via `commandArgs.ts` /
  `assertDuration` before sending and propagate broker rejections consistently across
  embedded and TCP modes.

## Related Docs

- [Client SDK: Queue](./client-queue-sdk.md), [Client Transport](./client-transport.md)
- [Job Lifecycle](./job-lifecycle.md), [Job Options Validation](./job-options-validation.md),
  [Concurrency & Locking](./concurrency-and-locking.md),
  [Rate Limiting & Concurrency](./rate-limiting-and-concurrency.md),
  [Shared Timers & Durations](./shared-timers.md)
- [Core Queue Engine](./core-queue-engine.md), [Dead Letter Queue](./dead-letter-queue.md),
  [Simple Mode](./simple-mode.md), [TCP Server Command Handlers](./tcp-server-handlers.md)
- [Architecture](../architecture.md), [Data Model](../data-model.md)
