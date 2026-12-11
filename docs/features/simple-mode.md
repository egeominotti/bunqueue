# Simple Mode (Bunqueue All-in-One)

> **Category:** Client SDK · **Source:** `src/client/bunqueue.ts`, `src/client/bunqueue/{runtime,types,validation,circuitBreaker,batch,retry,aging,cancellation,triggers,ttl,dlqRateLimit,dedupDebounce}.ts`

## Purpose & Scope

`Bunqueue<T, R>` pairs a [`Queue`](./client-queue-sdk.md) and [`Worker`](./client-worker-sdk.md) for the same queue behind one ergonomic class, layering opt-in in-process conveniences: named `routes`, onion middleware (`use`), in-process `retry` with backoff, `circuitBreaker`, `batch` accumulation, `priorityAging`, processing-time `ttl`, cooperative `cancel` with grace periods, event `trigger`s, `deduplication`/`debounce` injection, and DLQ/rate-limit/cron passthrough. Delegates all transport and persistence to `Queue`/`Worker` (embedded or TCP; forwards `prefixKey` to both).

## Public API & Modes

Exactly one processing mode must be supplied to `new Bunqueue(name, opts)`: `processor`, `routes` (`Record<name, Processor>`; unknown job names throw), or `batch` (`{ size, timeout?, processor }`).

- **Queue / cron / lifecycle:** `add`, `addBulk`, `getJob`, `getJobCounts[Async]`, `count[Async]`, `cron`, `every`, `removeCron`, `listCrons`, `pause[Async]`, `resume[Async]`, `close(force?)`, `isRunning`, `isPaused`, `isClosed`, `on`/`once`/`off` (forwarded to `Worker`).
- **Simple-mode controls:** `use(middleware)`, `cancel(jobId, gracePeriodMs?)`, `isCancelled(jobId)`, `getSignal(jobId)`, `getCircuitState()`, `resetCircuit()`, `trigger(rule)`, `setDefaultTtl(ms)`, `setNameTtl(name, ms)`, plus sync/async DLQ (`set/getDlqConfig`, `getDlq`, `getDlqStats`, `retryDlq`, `purgeDlq`) and global rate-limit helpers. (Use `*Async` methods over TCP; fire-and-forget failures emit `BackgroundCommandError` on `error` or log via `console.error` if no listener is attached.)

## Per-Job Pipeline & Subsystems

Construction validates mode and feature options (`resolveBunqueueFeatures`) **before** constructing `Queue`/`Worker`; any subsequent error stops the `Worker` and closes the `Queue` (releasing shared TCP pool refs).

Each delivered job runs synchronously through:
1. **Circuit breaker (`WorkerCircuitBreaker`):** rejects with `Circuit breaker is open` when open. Consecutive failures `>= threshold` (or any failure in `half-open`, including cancellations/aborts) open the circuit, **pause the `Worker`**, and arm one `safeTimeout(resetTimeout)` (`Infinity` stays open until `resetCircuit()`) that flips to `half-open` and **resumes the `Worker`**.
2. **TTL (`TtlChecker`):** rejects with `Job expired` if `Date.now() - job.timestamp > ttl` (flows through normal `Worker` failure/DLQ; does not delete unpulled jobs).
3. **Cancellation (`CancellationManager`):** registers a generation-scoped `AbortController` linked to the `Worker`'s per-delivery `AbortSignal` (so broker timeouts, `worker.cancelJob()`, `app.cancel()`, and `close()` all abort it). Repeated `cancel(id, grace)` calls keep the earliest monotonic `performance.now()` deadline; completion/failure removes only its own controller generation in `finally`. Cooperative once inside user code (checked at middleware `next()` boundaries; read `getSignal(job.id)` inside long async work).
4. **In-process retry (`executeWithRetry`):** runs **inside** one pull (multiplies with queue-level `JobOptions.attempts`). Honors `retryIf`, aborts pending `safeTimeout` waits immediately on cancel/`close()`, and supports `fixed`, `exponential`, `jitter`, `fibonacci`, and `custom` (`customBackoff`, saturating at `Number.MAX_SAFE_INTEGER` ms with no 1 h cap; negative/`NaN`/`null`/`undefined` retry immediately; `+Infinity`/non-number fails the job with `cause`).
5. **Middleware onion (`use`):** `mw1 -> mw2 -> ... -> base -> ... -> mw1`, checking `signal.aborted` before each step.

Other subsystems:
- **Batch mode (`BatchAccumulator`):** buffers up to `size` (needs `concurrency >= size` to fill without timing out) or flushes on `safeTimeout(timeout)` and on `close()`; aligns results positionally (throwing rejects all batch members).
- **Triggers (`TriggerManager`):** subscribes lazily on first `trigger()`, enqueuing follow-up jobs on `completed`/`failed` via background command handling.
- **Priority aging (`PriorityAger`):** single-flight `safeInterval` (drops overlapping ticks rather than bursting) boosting up to `maxScan` waiting/prioritized jobs aged `>= minAge` toward `maxPriority` (best-effort; query/update failures swallowed).
- **Dedup/debounce (`DedupDebounceMerger`):** injects `deduplication.id = "${name}:${JSON.stringify(data)}"` (default TTL 1 h) and/or metadata-only `debounce = { id: name, ttl }`.
- **Shutdown (`close(force?)`):** destroys ager, circuit breaker (terminal), batch accumulator (flushes pending), cancels/aborts active controllers, then closes `Worker` and `Queue` cleanly with all timers cleared.

## Option Validation & Defaults

All durations use `safeTimeout`/`safeInterval` ([Shared Timers](./shared-timers.md)); numeric strings coerce; `undefined`/`null` use defaults; invalid values throw `TypeError`/`RangeError`:

| Option | Default | Accepted / Notes |
| --- | --- | --- |
| `retry.maxAttempts` / `delay` / `strategy` | `3` / `1000` ms / `'exponential'` | `maxAttempts` (`< 1 -> 1`, ceil, `NaN`/`Inf` = unlimited); `delay` finite (`< 0`/`NaN -> 0`, `Inf` rejected); unknown strategy warns -> `'fixed'` |
| `circuitBreaker.threshold` / `resetTimeout` | `5` / `30000` ms | `threshold` (`< 1 -> 1`, `NaN`/`Inf` = never opens); `resetTimeout` finite (`< 0`/`NaN -> 0`) or `Infinity` |
| `batch.size` / `timeout` | required / `5000` ms | `size` (`< 1 -> 1`, `NaN`/`Inf` = timeout-only); `timeout` finite (`< 0`/`NaN -> 0`, `Inf` rejected) |
| `priorityAging.interval` / `minAge` / `boost` / `maxPriority` / `maxScan` | `60000` / `60000` / `1` / `100` / `100` | `interval` finite `>= 1`; `boost` non-`NaN`; `maxScan` non-`Infinity` |
| `cancel(jobId, gracePeriodMs)` | `0` | Finite ms (`< 0`/`NaN -> 0`, `Infinity`/non-number throws) |
| `ttl.defaultTtl` / `deduplication.ttl` | `0` (off) / `3600000` ms | TTL `<= 0` or `NaN` disables |

## Related Docs

- [Client SDK: Queue](./client-queue-sdk.md) · [Client SDK: Worker](./client-worker-sdk.md) · [Shared Timers & Durations](./shared-timers.md)
- [Deduplication & Unique Jobs](./deduplication-and-unique.md) · [Dead Letter Queue](./dead-letter-queue.md) · [Scheduler & Cron](./scheduler-and-cron.md)
