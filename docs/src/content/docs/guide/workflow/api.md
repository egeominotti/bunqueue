---
title: "Workflow Engine API Reference"
description: "Every method, event type and field of the bunqueue workflow engine: Workflow builder, Engine facade, execution shape, event catalogue and known limitations."
head:
  - tag: meta
    attrs:
      property: og:image
      content: https://bunqueue.dev/og/guide/workflow/api.png
  - tag: meta
    attrs:
      name: keywords
      content: "workflow engine api, engine reference, workflow events, execution state, rollbackStatus, resumeCompensation, typescript workflow api"
---

<div class="bq-wrap bq-hero">
  <span class="bq-eyebrow">guide · workflow engine</span>
  <h1 class="bq-hero-h1 bq-bench-h1">Every method, <em>every field.</em></h1>
  <p class="bq-hero-sub">The builder, the engine facade, the execution shape, the fifteen event types, and an honest list of what this engine does not do.</p>
</div>

## `Workflow<TInput, TSteps>`

The builder. Pure data: it performs no work and touches nothing until an `Engine` runs it. Each method returns a re-typed builder so step results accumulate into `TSteps`.

`new Workflow(name, { revision? })` defaults `revision` to `"1"`. Registration
seals the graph; bump the revision when handler semantics change without a
structural graph change.

| Method | Notes |
|---|---|
| `step(name, handler, options?)` | `options`: `retry` (3), `timeout` (30000 ms), `compensate`, `inputSchema`, `outputSchema`. Schema `parse()` output is used, so coercion applies. `retry` counts ATTEMPTS, so `1` means one try with no retry, and anything below `1` or non-integer throws where it is written |
| `branch(condition)` | Must be followed by `path()` |
| `path(name, builder)` | Steps only, other node types are rejected |
| `parallel(builder)` | Requires at least one step |
| `subWorkflow(name, inputMapper, options?)` | Result under `ctx.steps['sub:<name>']`; `options.timeout` defaults to 300000 ms and `options.pollInterval` to 100 ms |
| `waitFor(event, { timeout? })` | Parks the run. One gate per event name, and omit `timeout` to wait indefinitely: `0` is a deadline already past |
| `doUntil(condition, builder, { maxIterations? })` | Default 100. Builder must add at least one `step()` node (other node types throw); `condition` may be sync or async and must return a boolean (non-booleans throw) |
| `doWhile(condition, builder, { maxIterations? })` | Default 100. Builder must add at least one `step()` node (other node types throw); `condition` may be sync or async and must return a boolean (non-booleans throw) |
| `forEach(items, name, handler, options?)` | `items` must return an array; anything else throws. Accepts all `StepOptions` (`retry`, `timeout`, `compensate`, `inputSchema`, `outputSchema`) plus `maxIterations` (default 1000) |
| `map(name, fn)` | Transform intended to be pure; no retry or timeout, but full running/completed/failed records and step events |
| `pivot()` | Point of no return; nothing is compensated once passed |
| `revision` | Read-only string revision declared in the constructor (defaults to `"1"`) |
| `seal()` | Seals the workflow definition and returns its durable structural SHA-256 hash |
| `getStepNames()` | Returns the flat list of declared step names |
| `getIndexedStepNames()` | Returns step names that generate indexed per-iteration records (`name:0`, `name:1`, ...) |

`register()` refuses a definition that could not behave as written:

- a workflow name that is already registered on this engine
- a workflow with no steps
- a definition whose graph hash differs from a run of the same name that is still active in the store: throws an `Error` with `name === 'WorkflowDefinitionMismatchError'` (the class itself is internal and not exported from `bunqueue/workflow`; `compensation-stuck` runs do not count)
- duplicate step names
- declaring one branch path name twice (thrown earlier, by `path()` while building)
- a step name colliding with a loop's `name:index` namespace
- user step names beginning with reserved `__` or `sub:` prefixes
- two `waitFor` gates on the same event, since one signal would open both
- a `waitFor` with an empty event name, or one named `__proto__`, which cannot be stored as a signal key

## `Engine`

```typescript
// Local SQLite (single process)
const engine = new Engine({
  embedded: true,              // in-process (or connection: { port: 6789 } for TCP)
  dataPath: './data/wf.db',    // SQLite path; omit it and the workflow store is in memory
  concurrency: 10,             // concurrent workflow-node jobs (default: 5)
  queueName: '__wf:steps',     // internal queue name (default)
  onEvent: (event) => {},      // global listener
});

// Multi-pod PostgreSQL (Kubernetes / multiple replicas)
const pgEngine = new Engine({
  embedded: false,
  connection: { host: 'bunqueue.internal', port: 6789 },
  postgres: {
    url: process.env.DATABASE_URL!,
    namespace: 'production',       // default: 'default'
    poolSize: 10,                  // default: 10
    leaseDurationMs: 30_000,       // default: 30_000 (auto-renewed)
    waitSweepIntervalMs: 1_000,    // default: 1_000 (0 disables background sweep)
  },
  concurrency: 10,
});
await pgEngine.ready();
```

`postgres` also accepts a plain `postgres://` or `postgresql://` connection string and is mutually exclusive with `dataPath`. Without `dataPath` or `postgres`, only the workflow store (executions, signals, archive) is in memory. In
embedded mode the internal step queue still uses the process's embedded manager, which
reads `BUNQUEUE_DATA_PATH` (then `BQ_DATA_PATH`, `DATA_PATH`, `SQLITE_PATH`) when no path is
given, so its jobs can still be written to that file.

| Method | Returns | Description |
|---|---|---|
| `register(workflow)` | `this` | Register a definition |
| `ready()` | `Promise<void>` | Initialize PostgreSQL schema and verify registered definitions against active runs (no-op on SQLite) |
| `start(name, input?)` | `Promise<{ id, workflowName }>` | Start a run |
| `getExecution(id)` | `Execution \| null` | Full state by id (SQLite only; throws on PostgreSQL) |
| `getExecutionAsync(id)` | `Promise<Execution \| null>` | Full state by id (SQLite and PostgreSQL) |
| `listExecutions(name?, state?, options?)` | `Execution[]` | Filtered page (SQLite only); `options` is `{ limit?: 1..1000, offset?: number }`, default 100 |
| `listExecutionsAsync(name?, state?, options?)` | `Promise<Execution[]>` | Filtered page (SQLite and PostgreSQL); same `options` bounds and ordering |
| `signal(id, event, payload?)` | `Promise<void>` | First delivery wins. A duplicate cannot replace its payload and throws; empty and `__proto__` event names are invalid |
| `recover()` | `Promise<RecoverResult>` | Resume orphaned runs after a restart (skips runs actively leased by other PostgreSQL pods) |
| `resumeCompensation(id)` | `Promise<void>` | Retry the handler that parked a `compensation-stuck` run |
| `abandonCompensation(id)` | `Promise<void>` | Accept a partial rollback; the rest are recorded as skipped |
| `on(type, cb)` / `onAny(cb)` | `this` | Subscribe (`off` / `offAny` to detach) |
| `subscribe(id, cb)` | `() => void` | Follow one run; returns unsubscribe |
| `cleanup(maxAgeMs, states?)` | `number` | Delete old executions where `updatedAt <= now - maxAgeMs` (SQLite only); `states` defaults to `['completed', 'failed']` |
| `cleanupAsync(maxAgeMs, states?)` | `Promise<number>` | Async cleanup (SQLite and PostgreSQL) |
| `archive(maxAgeMs, states?)` | `number` | Move executions where `updatedAt <= now - maxAgeMs` (SQLite only) to the archive table, max 1000 per call |
| `archiveAsync(maxAgeMs, states?)` | `Promise<number>` | Async archive (SQLite and PostgreSQL), max 1000 per call |
| `getArchivedCount()` | `number` | Archived row count (SQLite only) |
| `getArchivedCountAsync()` | `Promise<number>` | Async archived row count (SQLite and PostgreSQL) |
| `close(force?)` | `Promise<void>` | Shut down engine, wait sweeper, queue, worker and store |

:::caution[`close()` does not end the process]
Background maintenance timers are process-wide. Call `shutdownManager()` from `bunqueue/client` after `close()` in a script that must terminate.
:::

## `Execution`

```typescript
{
  id: string;
  workflowName: string;
  state: ExecutionState;
  input: unknown;
  steps: Record<string, StepRecord>;
  currentNodeIndex: number;
  resolvedSteps?: string[];
  decisions?: Record<string, unknown>; // journaled control-flow choices
  definitionHash?: string;             // sealed graph + explicit revision
  signals: Record<string, unknown>;
  rollbackStatus?: RollbackStatus;
  failureReason?: string;
  committedAt?: number;          // node index where .pivot() committed
  parentExecutionId?: string;    // child workflow ownership
  createdAt: number;
  updatedAt: number;
}
```

### `ExecutionState`

| Value | Meaning |
|---|---|
| `running` | Working through nodes |
| `waiting` | Parked at a `waitFor` |
| `compensating` | Unwinding |
| `completed` | Finished successfully |
| `failed` | Terminal; the unwind finished, was not applicable, or was abandoned (`rollbackStatus: 'stuck'`) |
| `compensation-stuck` | **Non-terminal.** A reversal failed; awaiting an operator |

### `RollbackStatus`

Independent of `failureReason`: `completed`, `not-applicable`, `stuck`. The field is **absent** until an unwind is attempted, so test for `undefined` rather than for a "nothing happened yet" value.

### `StepRecord`

```typescript
{
  status: 'pending' | 'running' | 'completed' | 'failed';
  result?: unknown;
  error?: string;
  startedAt?: number;
  completedAt?: number;
  attempts?: number;
  compensatable?: boolean;       // declared a compensate handler when it ran
  idempotencyKey?: string;       // run:step#occurrence:direction
  occurrence?: number;           // loop iteration index
  loopItem?: unknown;            // forEach __item, for compensation
  loopIndex?: number;            // forEach __index, for compensation
  childExecutionId?: string;     // on a sub:<name> record
  compensation?: {
    status: 'compensated' | 'compensation-failed' | 'compensation-skipped';
    at: number;
    error?: string;
  };
}
```

## Events

15 types. Subscribe with `on`, `onAny`, `subscribe`, or the `onEvent` constructor option.

| Group | Types |
|---|---|
| Lifecycle | `workflow:started`, `workflow:completed`, `workflow:failed`, `workflow:waiting`, `workflow:compensating` |
| Steps | `step:started`, `step:completed`, `step:failed`, `step:retry` |
| Signals | `signal:received`, `signal:timeout` |
| Rollback | `compensation:started`, `compensation:completed`, `compensation:failed`, `compensation:skipped` |

Every event carries `type`, `executionId`, `workflowName`, and `timestamp`. `WorkflowLifecycleEvent` adds `state` and optional `input`; `StepEvent` (step and compensation events) adds `stepName` and optional `result` / `error` / `attempt` / `maxAttempts`; `SignalEvent` adds `event` and optional `payload`. `WorkflowEmitter` is also exported from `bunqueue/workflow` if you need to instantiate or type an emitter directly.

These are live in-process notifications, not a persisted event log. A
subscriber attached after an event was emitted does not receive a replay; use
`getExecution()` for durable truth. A listener that throws cannot break engine
delivery because dispatch isolates each callback.

## Step context

```typescript
{
  input: TInput;
  steps: TSteps;
  signals: Record<string, unknown>;
  executionId: string;
  signal?: AbortSignal;               // aborted when this attempt times out
  idempotencyKey?: string;           // this execution of this step
  forwardIdempotencyKey?: string;    // compensate handlers only
}
```

`forEach` handlers, and their compensate handlers, additionally see `ctx.steps.__item` and `ctx.steps.__index`. `doUntil`/`doWhile` bodies do not.

## How it works

`engine.start()` writes an execution row and enqueues the first top-level node
as an ordinary bunqueue job on an internal queue. A worker picks it up, persists
the records produced inside that node, and enqueues its successor. Inline
branch, parallel and loop steps are not separate queue jobs, but each has its
own durable step record. Signals store their payload and re-enqueue a parked
node. A failure walks eligible records in reverse start order and calls their
`compensate` handlers.

Queue delivery supplies persistence and worker concurrency. Workflow execution
state, decision journaling and the event stream come from the workflow store
and emitter, so they remain distinct from queue-job state.

## Limitations

| Limitation | Details |
|---|---|
| **One engine per process (SQLite)** | Local SQLite mode has no cross-process coordination. Use `postgres` with TCP `connection` to run multiple Kubernetes pods against a shared PostgreSQL database. [Details](/guide/workflow/durability/#one-engine-per-process). |
| **At-least-once** | Recovered steps may re-run. Make external effects idempotent. |
| **No `indeterminate` state** | A failed step is treated as possibly-committed and is compensated. There is no way yet to declare "this failed before any effect", so a clean failure is compensated too. |
| **At-least-once interrupted work** | Completed records inside branches, parallel groups, loops and maps are skipped; a record left running has an unknown outcome and can replay. |
| **Compensations get no retry** | A handler runs once, bounded by the step's own `timeout`. A transient failure parks the run instead of being retried. |
| **No isolation between sagas** | Sagas are ACD, not ACID: a concurrent saga can read state another will later compensate. |
| **Recovery is manual** | `engine.recover()` must be called on startup. |
| **`close()` does not exit** | Pair it with `shutdownManager()`. |
| **Sub-workflows are polled** | Timeout and poll interval are configurable, but the parent holds a worker slot while waiting. Timeout does not forcibly cancel a live child. |
| **Offset pages are not snapshots** | Ordering is total and newest-first (`createdAt DESC`, then `id DESC`), but inserts between pages can shift offsets. |

When these matter, reach for [Temporal](https://temporal.io) for multi-region HA, or [Inngest](https://www.inngest.com) for serverless-first operation. For parent/child job dependencies without rollback, bunqueue's own [Flow Producer](/guide/flow/) is lighter than a workflow.
