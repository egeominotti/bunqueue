---
title: "Durability: Idempotency Keys & Crash Recovery"
description: "What survives a crash in the bunqueue workflow engine, what replays, and how stable idempotency keys keep a retry from charging a card twice."
head:
  - tag: meta
    attrs:
      property: og:image
      content: https://bunqueue.dev/og/guide/workflow/durability.png
  - tag: meta
    attrs:
      name: keywords
      content: "durable execution bun, idempotency key, crash recovery workflow, at-least-once, resume after crash, stripe idempotency, replay safety"
---

<div class="bq-wrap bq-hero">
  <span class="bq-eyebrow">guide · workflow engine</span>
  <h1 class="bq-hero-h1 bq-bench-h1">Survive the <em>restart.</em></h1>
  <p class="bq-hero-sub">What is written down, what is replayed, and why a stable idempotency key is the difference between a retry and a second charge.</p>
</div>

## Idempotency keys

Every step is given a key that is **stable across retries and across crash-resume**, and different for a different run. Pass it to a provider and a repeat lands on the same operation instead of creating a new one:

```typescript
.step('charge', async (ctx) => {
  return stripe.charges.create(
    { customer: ctx.steps.validate.customerId, amount: 4900 },
    { idempotencyKey: ctx.idempotencyKey },     // identical on every attempt
  );
}, {
  compensate: async (ctx) => {
    // The forward step may have committed without persisting its output.
    // Reconcile by key rather than depending on a result that may not exist.
    const charge = ctx.steps.charge
      ?? await stripe.charges.retrieveByIdempotencyKey(ctx.forwardIdempotencyKey);
    if (charge) {
      await stripe.refunds.create({ charge: charge.id }, { idempotencyKey: ctx.idempotencyKey });
    }
  },
})
```

The shape is `run:step#occurrence:direction`, for example
`wf_7ad3…c910:charge#0:forward`. Run IDs are opaque `wf_` plus 128 bits from the
runtime cryptographic entropy source.

| Part | Why |
|---|---|
| `run` | A different run is a different logical operation |
| `step` | Each step is its own operation |
| `occurrence` | Loop iterations share a step name; the index separates them, and comes from the iteration so a replay presents the key it used the first time |
| `direction` | `forward` or `compensate`, because a refund is not the charge |

:::danger[Never derive a key from the attempt number]
It is the most common way to get this wrong: every retry then asks the provider for a brand-new charge instead of being deduplicated into the first one. The key must be **invariant** across attempts, which is exactly what the engine gives you.
:::

The compensate handler additionally receives `ctx.forwardIdempotencyKey`, the key the forward execution used, so a rollback can ask the provider *"did this actually happen?"* when the outcome is in doubt.

## Crash recovery

Call `recover()` on startup, after registering every workflow and before starting new ones:

```typescript
const engine = new Engine({ embedded: true, dataPath: './data/wf.db' });
engine.register(orderFlow);
engine.register(paymentFlow);

const recovered = await engine.recover();
console.log(`Recovered ${recovered.total} executions`);
// { running, waiting, compensating, total }
```

| State found | What recovery does |
|---|---|
| `running` | Re-enqueues the current node so the run continues |
| `waiting` | Re-arms the signal timeout for its **remaining** time; if the signal was already recorded before recovery, resumes immediately |
| `compensating` | Re-enters the unwind. A reversal recorded as succeeded is skipped, and one recorded `compensation-failed` still blocks the chain, so the run parks again rather than reporting a clean rollback |
| `failed` with no `rollbackStatus` | The failure was persisted but the process died before the unwind recorded an outcome, so rollback is still owed. Recovery re-drives it exactly like `compensating` and counts it under `compensating` |

A timeout is re-armed on the time that is left, not from zero. A 24-hour approval window on a process restarted after 23 hours fires in one hour.

If `close(true)` is followed immediately by a replacement Engine in the same
process, a JavaScript compensate handler from the old Engine may still be
settling after its store closed. Recovery waits for that exact local claim,
reloads the durable row through the replacement store, and retries only if the
unwind is still owed. The claim prevents overlapping local reversals; it is not
a distributed lock, so provider-side idempotency is still required across
process crashes or multiple processes.

A forced close aborts the old Engine's execution generation before Worker
teardown. Every asynchronous continuation (retry backoff, map or loop work,
sub-workflow polling, signal waits, and recovery) checks that generation before
it can persist, publish, emit, or start more user code. A replacement Engine
continues from the last SQLite checkpoint; the old parent cannot advance merely
because a child completed after shutdown. This does not cancel a handler that
had already started, so its external effect can still be observed before
recovery replays the unknown outcome and the idempotency requirement remains.
An already-started compensation retains its local claim long enough to
checkpoint and release it, while no following reversal starts. Plain `close()`
is graceful and does not abort the generation: it waits for active control flow
to finish and checkpoint normally.

:::caution[Recovery is a manual call]
Do not rely on anything resuming on its own. A node job that already reached the queue's SQLite file can be redelivered when the engine starts again, but a timed `waitFor`, an interrupted unwind, or a run whose node job never reached the queue is driven again only by `recover()`.
:::

## What resumes, and what replays

This is the honest picture, and it is the main difference from a replay-based engine like Temporal.

| | Behaviour after a crash |
|---|---|
| A chain of `.step()` nodes | **Resumes** at the node it reached. Completed steps are not re-run. |
| Loop iterations (`doUntil`, `doWhile`, `forEach`) | **Resume** at the interrupted iteration. Earlier ones are memoised and skipped. |
| The interrupted step or iteration itself | **Replays** within its remaining cumulative `retry` budget, because it never finished and cannot be assumed done. When `retry: 1` has no attempts left, recovery fails the step with a clear diagnostic rather than exceeding the retry bound. |
| A `branch` path or `parallel` group | **Resumes unfinished records.** The chosen branch is journaled and completed inner steps are skipped; work left running can replay. |
| Compensations | **Resume.** A reversal with a persisted terminal outcome is skipped; one interrupted before that write can replay. |
| `waitFor` gates | **Survive.** A signal persisted before a crash is still there, and the remaining timeout is reconstructed. |
| Branch/loop/item decisions | **Replay from the journal.** Conditions and extractors are not re-evaluated after their choice was persisted. |

So an agent killed at turn 7 of a loop resumes at turn 7. A parallel
group interrupted halfway re-enters the group, but completed siblings
short-circuit and only records with an unknown outcome can dispatch again.

## At-least-once, and what to do about it

If a step partially committed to an external system before the crash, the engine cannot know. The step re-runs. That is the guarantee, stated plainly:

> Externally visible steps must be idempotent.

`ctx.idempotencyKey` is stable across resume precisely so a provider can absorb the repeat. Where the provider has no such mechanism, make the operation naturally idempotent: write with a deterministic id, upsert instead of insert, check before creating.

## Persistence

### Local SQLite

```typescript
new Engine({ embedded: true, dataPath: './data/wf.db' })
```

Without `dataPath` or `postgres`, the execution store is **in-memory**: runs vanish on restart and `recover()` finds nothing. That is fine for a test and wrong for anything else.

### Multi-pod PostgreSQL (Kubernetes)

For horizontal scaling across multiple pods without local SQLite files, pass `postgres` alongside a TCP `connection` pointing at your bunqueue server (standalone or multi-broker PostgreSQL):

```typescript
const engine = new Engine({
  embedded: false,
  connection: { host: 'bunqueue.internal', port: 6789 },
  postgres: {
    url: process.env.DATABASE_URL!,
    namespace: 'orders',
    leaseDurationMs: 30_000,
    waitSweepIntervalMs: 1_000,
  },
});

engine.register(orderFlow);
await engine.ready();
await engine.recover();
```

In PostgreSQL mode:

- Schema bootstrap (`bunqueue_workflow_executions`, `bunqueue_workflow_executions_archive`, `bunqueue_workflow_schema_migrations`) runs safely under a PostgreSQL advisory transaction lock across simultaneously booting pods.
- Node steps and saga compensations acquire renewed, token-fenced PostgreSQL leases so two pods cannot drive the same node or double-compensate the same execution.
- `signal()`, `parkForSignal()`, and `waitFor` timeout expiry serialize on row-level `SELECT ... FOR UPDATE` locks, preserving first-writer-wins semantics across pods.
- A background `waitFor` sweeper claims due waiting gates via `FOR UPDATE SKIP LOCKED`, so timed gates still expire and compensate on surviving replicas even if the pod that parked the wait is killed.
- `recover()` skips executions actively leased by other live pods and only recovers orphaned or lease-expired work.
- Read and maintenance calls use the async methods (`getExecutionAsync`, `listExecutionsAsync`, `cleanupAsync`, `archiveAsync`, `getArchivedCountAsync`), which also work on SQLite for storage-agnostic code.
- Keep pod clocks synchronized (for example via NTP or chrony) when tuning `leaseDurationMs` below its 30 second default, because lease expiry comparisons use pod timestamps.
- Schedule periodic `cleanupAsync` or `archiveAsync` runs in production so completed and settled historical rows do not grow `bunqueue_workflow_executions` without bound.

Execution rows accumulate, so trim them:

```typescript
// SQLite (sync) or storage-agnostic async (*Async works on both SQLite and PostgreSQL)
await engine.cleanupAsync(7 * 24 * 60 * 60 * 1000);                  // delete after 7 days
await engine.cleanupAsync(7 * 24 * 60 * 60 * 1000, ['completed']);   // only completed ones
await engine.archiveAsync(30 * 24 * 60 * 60 * 1000);                 // move to the archive table
await engine.getArchivedCountAsync();
```

`cleanup` / `cleanupAsync` deletes eligible rows. `archive` / `archiveAsync` moves up to 1000 eligible rows to
`workflow_executions_archive` (SQLite, in one transaction) or `bunqueue_workflow_executions_archive` (PostgreSQL, in 1000-row `FOR UPDATE SKIP LOCKED` keyset batches). The age cutoff includes runs
that finished in the current millisecond when you pass zero. Retention keeps
a failed run that still owes rollback, actively leased runs (PostgreSQL), and a child whose result or reversal an
ancestor still needs. A completed parent can keep its own children available
for a pending grandparent's rollback.

## Nested runs belong to their parent

A `subWorkflow` child is a row like any other, but its lifecycle is owned by the parent
that started it. During recovery the parent controls forward execution and
rollback. The engine restores each child's parked signal gate, including gates
nested several levels deep. Its timer keeps the original deadline even when
the parent is waiting for an operator to resolve a rollback.

The parent claims its child as soon as it starts one, before waiting on it, and a later
entry into that node resumes the existing child instead of starting another. That
matters most after a restart, when `recover()` re-enqueues the parent's current node:
without the claim the child ran twice, so a child that provisions a resource could
provision it twice. If a restarted parent re-enters `.subWorkflow()` and finds an
owned child that crashed mid-rollback (`state === 'compensating'`, or `state === 'failed'`
with `rollbackStatus === undefined`), the parent resumes the child's compensation before
polling for its terminal state instead of timing out waiting for the child.

The child poll deadline is measured from the child's original creation time, so
restarting the parent does not grant a fresh timeout window. Configure it at the
node:

```typescript
.subWorkflow('payment', (ctx) => ctx.input, {
  timeout: 15 * 60_000,
  pollInterval: 250,
})
```

Expiry fails the parent but does not forcibly cancel a child that is still
running. The parent can therefore park in `compensation-stuck` until the child
settles and an operator resumes or abandons the unwind.

If a parent row is removed unexpectedly, its non-terminal child becomes an
orphan. Recovery includes that child again instead of filtering it forever, so
the execution is observable and can make progress rather than remaining
stranded.

## Definition identity

Registration seals the workflow graph. Every execution persists a SHA-256
identity covering node shape and scheduling options, plus the workflow's
explicit semantic revision:

```typescript
const flow = new Workflow('orders', { revision: 3 });
```

Bump `revision` when handler or condition behavior changes without changing the
graph shape. A live persisted execution cannot be driven by a different
definition; the engine fails closed rather than silently changing its schedule
mid-run.

## One engine per process

In **SQLite mode**, the engine has no distributed coordination, and the limit is tighter than it first looks: it is one engine per **process**, not one per database.

Two embedded engines in the same process cannot own different databases. `getSharedManager()` memoises the first `QueueManager` it builds and rejects a later explicit `dataPath` that identifies another database. This fail-fast check prevents two workflow stores from silently sharing one internal `__wf:steps` queue.

```typescript
const a = new Engine({ embedded: true, dataPath: './a.db' });
const b = new Engine({ embedded: true, dataPath: './b.db' }); // throws dataPath conflict
```

`Engine.close()` does not shut down the process-wide queue manager. Register every workflow on one engine, or close all embedded clients and call `shutdownManager()` before switching paths. For multi-pod / multi-process deployments, switch from `dataPath` to `postgres` plus TCP `connection` so replicas coordinate through PostgreSQL leases and `FOR UPDATE` transactions.
