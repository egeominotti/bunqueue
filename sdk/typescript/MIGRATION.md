# Migrating `bunqueue-client` from 0.1.x to 0.2.x

`bunqueue-client` 0.2.0 made the canonical `bunqueue/client` API the default package entrypoint. Nothing in this guide is required if you switch your import to `bunqueue-client/legacy`.

---

## 1. Keep the 0.1.x API unchanged

The compatibility entry keeps the historical flat-option API, method signatures, `Job` class, error classes, and wire types unchanged. See [LEGACY.md](./LEGACY.md).

```typescript
// Before (0.1.x)
import { Queue, Worker } from 'bunqueue-client';
// After: same behavior, no other change
import { Queue, Worker } from 'bunqueue-client/legacy';
```

## 2. Connection options live inside `connection`

```typescript
// Before (0.1.x)
const queue = new Queue('emails', { host: 'queue.internal', port: 6789, token, tls: true });

// After (0.2.x)
const queue = new Queue('emails', {
  connection: { host: 'queue.internal', port: 6789, token, tls: true },
});
```

The same applies to `Worker`, `FlowProducer`, `QueueEvents`, `Bunqueue`, `SandboxedWorker`, and `QueueGroup.getQueue()` / `getWorker()`. Passing legacy top-level `host`, `port`, `token`, or `tls` throws an `Error` naming the keys to move inside `connection`. (`BrokerAdmin` accepts both `{ connection: { ... } }` and flat connection options.)

## 3. Await the `*Async` control methods in TCP mode

`pause()`, `resume()`, `drain()`, `obliterate()`, `remove()`, `setGlobalConcurrency()`, `removeGlobalConcurrency()`, `setGlobalRateLimit()`, `removeGlobalRateLimit()`, `setStallConfig()`, `setDlqConfig()`, `retryDlq()`, `retryDlqByFilter()`, `purgeDlq()`, and `retryCompleted()` return synchronously and send their command in the background. Awaiting them does not wait for the broker, so a job added immediately after `obliterate()` or `drain()` can race with the control command. Use the `*Async` variant instead:

```typescript
// Before (0.1.x)
await queue.obliterate();
await queue.add('fresh', data);

// After (0.2.x)
await queue.obliterateAsync(); // also pauseAsync, resumeAsync, drainAsync, removeAsync, ...
await queue.add('fresh', data);
```

## 4. Use `*Async` reads in TCP mode

The synchronous read helpers serve embedded mode. Over TCP they return a local default without contacting the broker:

| 0.1.x call (TCP) | 0.2.x sync result over TCP | Use instead |
| --- | --- | --- |
| `await queue.isPaused()` | `false` | `await queue.isPausedAsync()` |
| `await queue.count()` | `0` | `await queue.countAsync()` |
| `await queue.getJobs(...)` | `[]` | `await queue.getJobsAsync(...)` |
| `await queue.getWaiting()` (and `getActive`, `getDelayed`, `getCompleted`, `getFailed`) | `[]` | `await queue.getWaitingAsync()` (and the matching `*Async`) |
| `await queue.getCountsPerPriority()` | `{}` | `await queue.getCountsPerPriorityAsync()` |
| `await queue.getDlq(...)` | `[]` | `await queue.getDlqAsync(...)` |
| `queue.getDlqStats()` | empty stats | `await queue.getDlqStatsAsync()` |
| `queue.getStallConfig()` / `getDlqConfig()` | local cache or defaults | `await queue.getStallConfigAsync()` / `getDlqConfigAsync()` |
| `await queue.clean(...)` | `[]` | `await queue.cleanAsync(...)` |

`getJobCounts()` returns a `Promise` in TCP mode; await it or call `getJobCountsAsync()`.

## 5. `Job` is a type, not a class

```typescript
// Before (0.1.x)
import { Job } from 'bunqueue-client';
if (value instanceof Job) {
  /* ... */
}

// After (0.2.x): jobs come from add(), getJob(), and Worker callbacks
import type { Job } from 'bunqueue-client';
```

There is no `job.raw`; use `job.toJSON()` (`JobJson`) or `job.asJSON()` (`JobJsonRaw`).

## 6. Removed type exports

| 0.1.x type | 0.2.x replacement |
| --- | --- |
| `BunqueueConnection` | `ConnectionOptions` |
| `TlsOption` | `ConnectionOptions['tls']` |
| `BackoffOptions` | `Exclude<NonNullable<JobOptions['backoff']>, number>` |
| `DeduplicationOptions` | `NonNullable<JobOptions['deduplication']>` |
| `RepeatOptions` | `NonNullable<JobOptions['repeat']>` |
| `SchedulerOptions` | `RepeatOpts` (with `JobTemplate` for the job) |
| `FlowOptions` | `FlowOpts` |
| `GetFlowOptions` | `Parameters<FlowProducer['getFlow']>[0]` |
| `BulkJobEntry<T>` | `Parameters<Queue<T>['addBulk']>[0][number]` |
| `JobCounts` | `Awaited<ReturnType<Queue['getJobCountsAsync']>>` |
| `JobStateName` | `Awaited<ReturnType<Queue['getJobState']>>` |
| `JobRaw` | `JobJson` / `JobJsonRaw` |
| `CircuitState` | `ReturnType<Bunqueue['getCircuitState']>` |
| `TelemetryErrorOperation` | `Extract<TelemetryEvent, { type: 'error' }>['operation']` |
| `WorkerEventMap`, `AckBatchOptions` | none: `Worker.on()` overloads type every event |
| `Command`, `Response`, `*Response` wire types | none: import them from `bunqueue-client/legacy` |

## 7. Error classes

`AuthError`, `BunqueueError`, `CommandError`, `CommandTimeoutError`, `ConnectionClosedError`, and `SerializationError` are still exported, but only the low-level `Connection` and `ConnectionPool` throw them. `Queue`, `Worker`, `FlowProducer`, and `QueueEvents` reject with standard `Error` instances (`Command timeout`, `Authentication failed`, `Connection lost`, or the broker's error message). `UnrecoverableError`, `DelayedError`, and `RateLimitError` are the canonical processor errors (and `isUnrecoverableError(err)` recognizes `UnrecoverableError` across both entries).

## 8. TypeScript setup

The package no longer installs `bun-types` or `@types/node`. Node.js projects bring their own `@types/node` (20 or newer); Bun globals are not declared.
