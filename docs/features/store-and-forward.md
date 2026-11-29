# Store-and-Forward & BullMQ Compatibility

> **Category:** Edge / Integration · **Source:** `src/client/forwarder.ts`, `src/client/queue/bullmqCompat.ts`

## Purpose

This module groups two unrelated client-side concerns that share the "compatibility / integration" theme.

1. **Store-and-Forward** (`forwarder.ts`): drains jobs from a local (typically embedded SQLite) queue to a remote bunqueue server over TCP/TLS. Built for the edge/gateway pattern: a device buffers work locally while offline, then ships it to a central broker when the uplink is up. With a surviving SQLite volume, a remote failure leaves the forward in the local retry/backoff/DLQ path. Re-forwards use a deterministic remote `jobId`; suppression depends on the remote backend's live-ownership/cache limits, not a guaranteed time window.

2. **BullMQ v5 compatibility shims** (`bullmqCompat.ts`): a thin adapter exposing BullMQ-named read APIs (`getPrioritized`, `getWaitingChildren`, `getJobDependencies`, …) on the [Client SDK: Queue](./client-queue-sdk.md), so code written against BullMQ can read prioritized jobs, waiting-children, and parent/child dependency views with minimal changes. The asynchronous read paths are authoritative in embedded and TCP modes; synchronous compatibility snapshots retain the explicit transport boundaries described in [Public API Completeness](./public-api-completeness.md).

## Responsibilities & Scope

**Owns:**

- `Forwarder`: the lifecycle (worker + remote queue) that moves local jobs to a remote server, the deterministic remote `jobId` scheme, and `forwarded` / `error` event emission.
- BullMQ-compatible read shims: prioritized-job listing/count, waiting-children listing/count, and dependency (parent → children results) listing/count.

**Does NOT own (delegated elsewhere):**

- The actual local consumption loop, retry/backoff, and DLQ routing: owned by [Client SDK: Worker](./client-worker-sdk.md) and the [Dead Letter Queue](./dead-letter-queue.md). The Forwarder is just a `Worker` whose processor pushes to a remote queue.
- The remote push transport (pooling, framing, reconnect): owned by [Client Transport](./client-transport.md) and a remote `Queue` instance injected as `RemoteQueueCtor`.
- Server-side custom-id dedupe that backs idempotency: owned by [Deduplication & Unique Jobs](./deduplication-and-unique.md).
- The underlying dependency/child-result storage read by the BullMQ shims: owned by [FlowProducer & Job Dependencies](./flow-producer.md) and the shared [Core Queue Engine](./core-queue-engine.md) (`getSharedManager()`).

## Dependencies

**Internal:**

- `./worker` (`Worker`): the forwarder runs a single `Worker<unknown, ForwardedInfo>` over the source queue (`forwarder.ts:19`, `forwarder.ts:93`).
- `./types`: `ConnectionOptions`, `Job`, `QueueOptions` (`forwarder.ts:20`).
- `../flowJobDependencies` (`getFlowDependencies`, which internally uses `getSharedManager` and `jobId`): embedded and TCP flow-dependency resolution for the BullMQ shims (`bullmqCompat.ts:7`).
- A `RemoteQueueCtor` (the `Queue` class itself) is injected by `Queue.forward()` to avoid an import cycle (`src/client/queue/queue.ts`).

**External / runtime:** Node `events` (`EventEmitter`) for `Forwarder` (`forwarder.ts:18`). No other external runtime dependencies; the remote transport reuses Bun's TCP socket layer via the injected `Queue`.

## Public Interface

### Store-and-Forward (`forwarder.ts`)

Entry point is `Queue.forward()` (`src/client/queue/queue.ts`), which constructs a `Forwarder`:

```typescript
// src/client/queue/queue.ts
forward(options: ForwardOptions): Forwarder
```

```typescript
// src/client/forwarder.ts:23
export interface ForwardOptions {
  to: ConnectionOptions;     // remote server connection (host/port/tls/token…)
  queue?: string;            // remote queue name (default: same as source)
  concurrency?: number;      // parallel forwards (default: 4)
  durable?: boolean;         // remote durable:true (bypasses SQLite buffering)
}
```

```typescript
// src/client/forwarder.ts:35-44
export interface ForwardSource {
  name: string;              // logical source queue name
  queueKey: string;          // prefixKey + name, used in the deterministic jobId
  prefixKey?: string;
  embedded: boolean;
  dataPath?: string;
  connection?: ConnectionOptions;
}

// src/client/forwarder.ts:57
export type RemoteQueueCtor = new (name: string, opts: QueueOptions) => RemoteQueueLike;

// src/client/forwarder.ts:60
export interface ForwardedInfo {
  id: string;        // local job id
  remoteId: string;  // deterministic remote id: fwd:<queueKey>:<id>
  name: string;      // job name
}

// src/client/forwarder.ts:73
export class Forwarder extends EventEmitter {
  constructor(source: ForwardSource, options: ForwardOptions, RemoteQueue: RemoteQueueCtor);
  async close(): Promise<void>;   // idempotent
}
```

`Forwarder` and `ForwardOptions` / `ForwardedInfo` are re-exported from the client entry (`src/client/index.ts:47-48`).

**Events emitted** (`forwarder.ts:74-75`):

- `forwarded` (`(info: ForwardedInfo)`): emitted after a successful remote push.
- `error` (`(error: Error)`): emitted only when at least one `error` listener is attached (see failure modes).

### BullMQ Compatibility (`bullmqCompat.ts`)

These are free functions taking a `CompatibilityContext` (`bullmqCompat.ts:9-39`); focused queue runtime layers surface them as `Queue` methods:

```typescript
// src/client/queue/bullmqCompat.ts
export function getPrioritized<T>(ctx, start = 0, end = -1): Promise<Job<T>[]>          // :42
export async function getPrioritizedCount<T>(ctx): Promise<number>                      // :51
export async function getWaitingChildren<T>(ctx, start = 0, end = -1): Promise<Job<T>[]> // :56
export async function getWaitingChildrenCount<T>(ctx): Promise<number>                   // :70
export function getDependencies(ctx, parentId, type?, start?, end?): Promise<{…}>        // :75
export async function getJobDependencies(ctx, id, opts?): Promise<JobDependencies>       // :102
export async function getJobDependenciesCount(ctx, id, opts?): Promise<JobDependenciesCount> // :127
```

Public `Queue` methods wire through `src/client/queue/runtime/scheduling.ts:77-92` for job dependency queries and `src/client/queue/runtime/compatibility.ts:7-35` for prioritized/waiting-children queries.

No HTTP endpoints or CLI commands are defined by this module. The forwarder
reuses the standard `PULL`/`ACK`/`PUSH` path through its `Worker` and remote
`Queue`; dependency reads reuse `GetJob`, `GetResult`, and `GetJobs`, while the
state transition uses `MoveToWaitingChildren`.

## Data Models

See [data-model](../data-model.md) for full definitions. Most relevant shapes:

```typescript
// src/client/types/job.ts:53
interface GetDependenciesOpts {
  processed?: { cursor?: number; count?: number };
  unprocessed?: { cursor?: number; count?: number };
}

// src/client/types/job.ts:58
interface JobDependencies {
  processed: Record<string, unknown>;   // keyed `${queue}:${childId}` → completed or failed child result (null when absent)
  unprocessed: string[];                // `${queue}:${childId}` keys for children neither completed nor failed
  nextProcessedCursor?: number;
  nextUnprocessedCursor?: number;
}

// src/client/types/job.ts:65
interface JobDependenciesCount { processed: number; unprocessed: number; }

// src/client/types/connection.ts:6 (relevant fields for forward({ to }))
interface ConnectionOptions {
  host?: string; port?: number; socketPath?: string;
  tls?: boolean | ClientTlsOptions; token?: string; poolSize?: number; /* … */
}
```

The deterministic remote id is plain string-formatted: `` `fwd:${source.queueKey}:${job.id}` `` (`forwarder.ts:96`). `queueKey` is `prefixKey + name` (`src/client/queue/runtime/state.ts:20-21,33-34`), so the remote id is namespaced by the source queue's full key.

## Business Logic / Control Flow

### Store-and-forward (`Forwarder` construction, `forwarder.ts:84-130`)

1. **Build the remote sink.** The constructor instantiates the injected `RemoteQueue` against `options.queue ?? source.name` with `embedded: false`, `connection: options.to`, and `autoBatch: { enabled: false }` (auto-batching is disabled so each forward is an individual push, `forwarder.ts:87-91`).
2. **Build the local consumer.** A `Worker` is created on `source.name` with the source's mode (`embedded`, `dataPath`, `connection`, `prefixKey`) and `concurrency: options.concurrency ?? 4` (`forwarder.ts:93`, `forwarder.ts:112-118`). This worker drains the local queue.
3. **Per-job processor** (`forwarder.ts:95-111`): compute `remoteId = fwd:<queueKey>:<localId>`, then `remote.add(job.name, job.data, { jobId: remoteId, …priority, …durable })`. `priority` is forwarded only when set; `durable: true` only when `options.durable` (`forwarder.ts:96-101`).
4. **Emit `forwarded`.** After a successful remote push, the processor emits `forwarded` inside a `try/catch` (`forwarder.ts:105-109`). A throwing user listener is swallowed: the forward already succeeded remotely, so letting the listener error propagate would fail an already-done local job and trigger a spurious local retry.
5. **Return `info`**: the worker stores `ForwardedInfo` as the local job result.

### Failure path

A failed `remote.add` throws inside the processor → the local `Worker` marks the local job failed → standard local retry/backoff applies, and on exhausting attempts the job goes to the local [DLQ](./dead-letter-queue.md). Locally persisted work survives an uplink outage while its process or persistent volume survives; `durable: true` removes SQLite's buffered-write crash window. The `Forwarder` separately listens to the worker's `failed` and `error` events purely for observability (`forwarder.ts:124-129`).

### BullMQ shims

- **`getPrioritized` / `getPrioritizedCount`** (`bullmqCompat.ts`): the list delegates to `getJobsAsync({ state: 'prioritized', … })` preserving half-open `[start, end)`; `end=-1` exhausts every TCP page. The count reads the authoritative `prioritized` counter instead of deriving a total from a bounded list.
- **`getWaitingChildren`** queries the dedicated `waiting-children` state through `getJobsAsync`, converting finite `end` to inclusive (`end + 1`) and fixing `asc: true` (`bullmqCompat.ts:56-67`), so embedded and TCP paths share ordering and pagination.
- **`getDependencies`** resolves every child through `getFlowDependencies`, uses the child's actual queue in each key, sorts both result sets deterministically, applies `type` filtering, then slices the inclusive `start`/`end` range.
- **`getJobDependencies`** uses the same authoritative graph and independently applies `processed` and `unprocessed` cursor/count windows, returning a next cursor of `0` at the end.
- **`getJobDependenciesCount`** reads the same graph and returns total processed/unprocessed cardinalities.

## Concurrency & Locking

The Forwarder holds no locks of its own. Concurrency is the `Worker`'s `concurrency` (default 4, `forwarder.ts:117`): up to N local jobs forward in parallel, each an independent pull/process/ack cycle. Lock-based ownership, heartbeats, and stall detection are entirely the `Worker`'s responsibility; see [Concurrency & Locking](./concurrency-and-locking.md) and [Client SDK: Worker](./client-worker-sdk.md).

`close()` is guarded by a `closed` flag (`forwarder.ts:133-135`) so concurrent/duplicate calls are safe; it closes the worker first, then the remote queue (`forwarder.ts:136-137`).

## Edge Cases & Failure Modes

- **Re-forward suppression is ownership-bounded.** Every push carries
  `jobId = fwd:<queueKey>:<localId>`. A memory/SQLite destination returns the
  live generation only while its bounded ownership cache retains the ID
  (50,000 entries by default); after eviction, preserving that generation is
  not guaranteed. PostgreSQL checks locked database identity independently.
  Completion/DLQ permits a new generation in either backend. Keep external
  effects idempotent and reconcile uncertain forwards; see
  [Deduplication & Unique Jobs](./deduplication-and-unique.md). Local job-ID
  reuse across database resets must also be considered.
- **Listener-error isolation.** A throwing `forwarded` listener is caught and ignored so it cannot fail an already-succeeded forward (`forwarder.ts:105-109`).
- **`error` event suppression.** Worker `failed`/`error` are only re-emitted as `Forwarder` `error` when `listenerCount('error') > 0` (`forwarder.ts:125,128`). This prevents `EventEmitter`'s default "throw on unhandled error" from crashing the process on a transient uplink failure, but it also means errors are silently dropped if you never attach an `error` listener. Failed forwards remain local jobs; they survive process restart only when the source uses a surviving SQLite volume, subject to the normal buffered/durable write boundary and retry/DLQ retention.
- **Auto-batch disabled on the remote.** The remote queue forces `autoBatch:{ enabled:false }` (`forwarder.ts:90`); forwards are individual pushes, not coalesced.
- **Deterministic pagination:** dependency keys are sorted before slicing so repeated cursor reads cannot reorder cross-queue children. A missing queried parent returns empty dependencies (`{ processed: {}, unprocessed: [] }` / `{ processed: 0, unprocessed: 0 }`) in both runtimes (`flowJobDependencies.ts:18,23`), while a missing child referenced by an existing parent throws `Flow child job <childId> not found` (`flowJobDependencies.ts:35,52`).
- **Waiting-children state:** manually parked jobs and flow parents are read through the dedicated state, not inferred from user data. The TCP and embedded views therefore expose the same jobs.
- **Exact counts:** `getPrioritizedCount` and `getWaitingChildrenCount` read the broker's state counters and are not constrained by list-page size. See [Public API Completeness](./public-api-completeness.md) for the regression contract and the offset-pagination concurrency caveat.

## Configuration

This module is configured per call, not via env vars.

| Option | Where | Default |
| --- | --- | --- |
| `to` | `ForwardOptions` | required: remote `ConnectionOptions` (host/port/tls/token) |
| `queue` | `ForwardOptions` | source queue `name` |
| `concurrency` | `ForwardOptions` | `4` |
| `durable` | `ForwardOptions` | `false` (SQLite remotes buffer by default; PostgreSQL admission is transactional either way) |

The source side inherits its mode (`embedded`, `dataPath`, `connection`,
`prefixKey`) from the originating `Queue` via `ForwardSource`
(`src/client/forwarder.ts:35-44`). The remote side is always `embedded: false`
with `autoBatch` disabled (`forwarder.ts:87-91`). Standard server env vars
(`TCP_PORT`, `TLS_CERT_FILE`, `AUTH_TOKENS`, …) apply to whatever bunqueue
server `to` points at; see [Configuration](./configuration.md). The BullMQ
shims take no configuration.

## Related Docs

- [Client SDK: Queue](./client-queue-sdk.md): exposes `forward()` and the BullMQ-compatible methods.
- [Client SDK: Worker](./client-worker-sdk.md): the consumer the Forwarder is built on; owns retry/heartbeat/locks.
- [Client Transport](./client-transport.md): TCP pool/reconnect/batching used by the remote `Queue`.
- [Dead Letter Queue](./dead-letter-queue.md): where exhausted local forwards land.
- [Deduplication & Unique Jobs](./deduplication-and-unique.md): server-side custom-id dedupe that backs forward idempotency.
- [FlowProducer & Job Dependencies](./flow-producer.md): the parent/child model the dependency shims read.
- [Simple Mode (Bunqueue all-in-one)](./simple-mode.md): common edge consumer pattern.
- [Security: TLS, Auth, CORS](./security-tls-auth.md): TLS/token options for the `to` connection.
- [architecture](../architecture.md) · [data-model](../data-model.md)
