# Store-and-Forward & BullMQ Compatibility

> **Category:** Edge / Integration · **Source:** `src/client/forwarder.ts`, `src/client/queue/bullmqCompat.ts`

## Purpose

Covers two client-side integration adapters:

1. **Store-and-Forward (`Forwarder`):** drains a local (typically embedded SQLite) queue to a remote bunqueue server over TCP/TLS so edge nodes can buffer work offline and ship it when connected.
2. **BullMQ v5 compatibility shims (`bullmqCompat.ts`):** exposes BullMQ-named prioritized, waiting-children, and parent/child dependency read methods on [Client SDK: Queue](./client-queue-sdk.md).

Local pull/retry/DLQ mechanics remain owned by [Client SDK: Worker](./client-worker-sdk.md) and [Dead Letter Queue](./dead-letter-queue.md); remote TCP framing/reconnect by [Client Transport](./client-transport.md); server-side dedupe by [Deduplication & Unique Jobs](./deduplication-and-unique.md); dependency storage by [FlowProducer & Job Dependencies](./flow-producer.md).

## Store-and-Forward (`src/client/forwarder.ts`)

Entry point: `queue.forward(options: ForwardOptions): Forwarder` (injects the `Queue` constructor as `RemoteQueueCtor` to avoid an import cycle). Re-exported from `src/client/index.ts`.

| Option (`ForwardOptions`) | Default | Description |
| --- | --- | --- |
| `to` | required | Remote `ConnectionOptions` (`host`, `port`, `socketPath`, `tls`, `token`, `poolSize`, …) |
| `queue` | source `name` | Remote target queue name |
| `concurrency` | `4` | Parallel forwarding worker concurrency |
| `durable` | `false` | Passes `durable: true` on remote pushes (bypasses SQLite write buffer; PG is always transactional) |

### Lifecycle & Control Flow

1. **Remote sink:** instantiates `RemoteQueue` on `options.queue ?? source.name` with `embedded: false`, `connection: options.to`, and **`autoBatch: { enabled: false }`** so each forward is an individual push.
2. **Local consumer:** starts a `Worker` on `source.name` inheriting the source queue's `embedded`, `dataPath`, `connection`, and `prefixKey` with `concurrency: options.concurrency ?? 4`.
3. **Per-job push:** computes deterministic remote ID `` `fwd:${source.queueKey}:${job.id}` `` (where `queueKey = prefixKey + name`) and calls `remote.add(job.name, job.data, { jobId: remoteId, ...priority, ...durable })`. Forwards `priority` only when set and `durable: true` only when `options.durable` is enabled.
4. **Events & result:** emits `forwarded` (`ForwardedInfo { id, remoteId, name }`) inside `try/catch` — a throwing listener is swallowed so an already-succeeded remote push cannot fail and trigger a spurious local retry. Returns `ForwardedInfo` as the local job result.
5. **Failure path:** if `remote.add` throws, the local `Worker` applies normal local retry/backoff and DLQ routing. Worker `failed`/`error` events are re-emitted on `Forwarder` as `error` **only when `listenerCount('error') > 0`** to prevent `EventEmitter` unhandled-error crashes on transient outages.
6. **Shutdown:** `close()` is idempotent (guarded by a `closed` flag) and closes the local worker before the remote queue.

### Operational Invariants

- **Live-generation dedupe only:** `fwd:<queueKey>:<localId>` deduplicates while that generation is live on the remote broker (`customIdMap` + `jobIndex` fallback on SQLite; locked DB identity on PostgreSQL). Once completed or moved to DLQ, a new generation is permitted. Keep downstream side effects idempotent and account for local ID reuse across DB resets.
- **Local durability:** surviving an uplink outage or process restart requires a persistent local SQLite volume (and `durable: true` if crash-window zero-loss is required).

## BullMQ Compatibility Shims (`src/client/queue/bullmqCompat.ts`)

Wired into `Queue` via `src/client/queue/runtime/compatibility.ts` and `scheduling.ts`:

| Method | Behavior & Edge Cases |
| --- | --- |
| `getPrioritized(start = 0, end = -1)` | Delegates to `getJobsAsync({ state: 'prioritized', … })`, half-open `[start, end)`; `end = -1` exhausts all TCP pages. |
| `getPrioritizedCount()` | Reads the broker's authoritative `prioritized` state counter (unconstrained by page size). |
| `getWaitingChildren(start = 0, end = -1)` | Queries the dedicated `waiting-children` state via `getJobsAsync` with inclusive finite `end` (`end + 1`) and `asc: true` across embedded and TCP. |
| `getWaitingChildrenCount()` | Reads the broker's authoritative `waiting-children` state counter. |
| `getDependencies(parentId, type?, start?, end?)` | Resolves children via `getFlowDependencies` (`GetJob` / `GetResult` / `GetJobs`), keys results by `${childQueue}:${childId}`, sorts deterministically, filters by `type`, and slices inclusive `[start, end]`. |
| `getJobDependencies(id, opts?)` | Applies independent `{ cursor, count }` windows to `processed` (`Record<string, unknown>`) and `unprocessed` (`string[]`), returning `next*Cursor = 0` at exhaustion. |
| `getJobDependenciesCount(id, opts?)` | Returns `{ processed, unprocessed }` cardinalities from the same dependency graph. |

**Missing-node rules:** querying a missing parent returns empty dependencies (`{ processed: {}, unprocessed: [] }` / `{ processed: 0, unprocessed: 0 }`) in both modes; a missing child referenced by an existing parent throws `Flow child job <childId> not found`. See [Data Model](../data-model.md) for `GetDependenciesOpts`, `JobDependencies`, and `JobDependenciesCount`.

## Related Docs

- [Client SDK: Queue](./client-queue-sdk.md) · [Client SDK: Worker](./client-worker-sdk.md) · [Client Transport](./client-transport.md) · [Deduplication & Unique Jobs](./deduplication-and-unique.md) · [FlowProducer](./flow-producer.md) · [Public API Completeness](./public-api-completeness.md) · [Security: TLS & Auth](./security-tls-auth.md)
