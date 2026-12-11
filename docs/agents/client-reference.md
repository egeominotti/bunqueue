# Client Reference (agents)

Quick API reference for coding agents. The guides under [`docs/src/content/docs/`](../src/content/docs/) and feature specs under [`docs/features/`](../features/) are authoritative; keep this summary updated in the same change-set. Index: [docs/agents/README.md](./README.md).

## Simple Mode (`Bunqueue`)

All-in-one wrapper around `Queue` + `Worker` (`src/client/bunqueue.ts`). Configure exactly one of `processor`, `routes`, or `batch` (mutually exclusive). Middleware runs in onion order (`mw1 -> mw2 -> processor -> mw2 -> mw1`); `cron()`/`every()` delegate to `queue.upsertJobScheduler()`. Use `Queue` + `Worker` directly for distributed topologies.

```typescript
import { Bunqueue } from 'bunqueue/client';

const app = new Bunqueue('tasks', {
  embedded: true,
  routes: { 'send-email': async (job) => ({ sent: true }) },
  concurrency: 10,
});
app.use(async (job, next) => await next());
await app.cron('daily', '0 9 * * *', { type: 'report' });
await app.every('ping', 30000, { type: 'health' });
await app.add('send-email', { to: 'user@test.com' });
await app.close();
```

## Workflow Engine (`bunqueue/workflow`)

Saga orchestrator in `src/client/workflow/`: `Workflow` is a pure DSL builder (`step`, `branch`/`path`, `parallel`, `waitFor`, `subWorkflow`, `doUntil`/`doWhile`, `forEach`, `map`, `pivot`); `Engine` orchestrates Queue + Worker (`__wf:steps`) + SQLite/PG store + Executor + Emitter (`register`, `start`, `signal`, `subscribe`, `on`, `recover`, `resumeCompensation`, `abandonCompensation`, `getExecution`, `listExecutions`, `cleanup`, `archive`).

- **Execution semantics:** exponential backoff retries, `parallel` via `Promise.allSettled`, duck-typed `.parse()` schema validation & coercion (return value used), 15 typed events, reverse-start compensation on failure (unresolved failed reversal stays parked rather than claiming clean rollback).
- **Pure testable modules:** `unwindPlan.ts` (unwind decisions), `admission.ts` (node eligibility), and `clock.ts` (single source of time/randomness). Key files: `workflow.ts`, `engine.ts`, `executor.ts`, `store.ts`, `runner.ts`, `emitter.ts`, `loops.ts`, `compensator.ts`, `recovery.ts`, `waitFor.ts`, `rollbackControl.ts`, `storeSignals.ts`, `storeWaitExpiry.ts`, `storeCodec.ts`, `identity.ts`.

```typescript
import { Workflow, Engine } from 'bunqueue/workflow';

const flow = new Workflow('order')
  .step('charge', async () => ({ txId: 'tx_123' }), { compensate: async () => {}, retry: 3 })
  .waitFor('approval', { timeout: 86_400_000 })
  .step('finalize', async (ctx) => ({ approved: ctx.signals['approval'] }));

const engine = new Engine({ embedded: true });
engine.register(flow);
const run = await engine.start('order', { orderId: 'ORD-1' });
await engine.signal(run.id, 'approval', { approved: true });
```

## Client SDK (`bunqueue/client`)

```typescript
import { Queue, Worker } from 'bunqueue/client';

// TCP (+ optional TLS: true | { caFile } | { rejectUnauthorized: false }) or Embedded
const queue = new Queue<T>('emails', { connection: { host: '127.0.0.1', port: 6789 } });
const local = new Queue<T>('emails', { embedded: true, dataPath: './data/myapp.db' });

await queue.add('send', { email: 'user@test.com' });
await queue.add('payment', data, { durable: true }); // bypasses SQLite WriteBuffer & autoBatch

// Authoritative async control, stall config, and DLQ (sync snapshots are embedded-only; sync TCP mutations are fire-and-forget)
await queue.pauseAsync();
await queue.resumeAsync();
await queue.setStallConfigAsync({ stallInterval: 30000, maxStalls: 3, gracePeriod: 5000 });
await queue.setDlqConfigAsync({ autoRetry: true, maxAge: 604800000, maxEntries: 10000 });
const entries = await queue.getDlqAsync({ reason: 'timeout' });

// Store-and-forward (edge -> central; deterministic remote jobId fwd:<queueKey>:<localId>, live-generation dedupe only)
const fwd = local.forward({ to: { host: 'central', port: 6789, tls: true }, queue: 'ingest' });
await fwd.close();

const worker = new Worker('emails', async (job) => {
  await job.updateProgress(50);
  return { sent: true };
}, { concurrency: 5, heartbeatInterval: 10000 });
```

- **Auto-batching (TCP):** enabled by default (`autoBatch: { maxSize: 50, maxDelayMs: 5 }`); flushes immediately when idle, coalesces concurrent `add()` calls into `PUSHB`, bypassed by `durable: true`. Disable via `{ autoBatch: { enabled: false } }`.
- **Additional `src/client/index.ts` exports:** `SandboxedWorker`, `FlowProducer` (atomic `PUSHF`), `QueueEvents`, `QueueGroup`, `Forwarder`, BullMQ Pro aliases (`QueuePro`, `WorkerPro`, `QueueEventsPro`), typed errors (`UnrecoverableError`, `DelayedError`, `RateLimitError`), lifecycle/pooling (`shutdownManager`, `closeSharedTcpClient`, `TcpConnectionPool`, `getSharedPool`, `closeAllSharedPools`, `defineConfig`).
- **Optional agent helpers (`bunqueue/agents`):** `AgentJournal`, `consumeAgentTurn`, `runAgentEffect`, `mapClaudeMessages` — see [Agent Integrations](../features/agent-integrations.md).

## Job Options (`src/client/types/options.ts`)

| Option | Summary |
| --- | --- |
| `priority`, `delay`, `lifo` | Priority (higher = sooner ungrouped; lower = sooner in a group), delay ms, LIFO tie-breaking |
| `attempts`, `backoff`, `timeout` | Max attempts including first (`3`), delay ms (`1000`) or `{ type: 'fixed' \| 'exponential', delay, maxDelay? }`, processing timeout |
| `jobId`, `deduplication`, `debounce` | Live-generation custom ID dedupe (50k cache on SQLite; DB check on PG), `{ id, ttl?, extend?, replace? }`, metadata-only `{ id, ttl }` |
| `removeOnComplete`, `removeOnFail`, `durable` | Boolean retention flags; `durable: true` bypasses SQLite write buffer |
| `group`, `repeat`, `parent` | `{ id, maxSize?, priority? }`, `{ every?, pattern?, limit?, tz?, ... }`, `{ id, queue }` |

Full `JobOptions` fields (including `stallTimeout`, `stackTraceLimit`, `keepLogs`, `sizeLimit`, `timestamp`, and parent failure policy flags): [Data Model](../data-model.md#joboptions).

## Worker Options (`src/client/types/worker.ts`)

| Option | Default | Summary |
| --- | --- | --- |
| `concurrency` / `autorun` | `1` / `true` | Parallel processor slots; start polling immediately |
| `heartbeatInterval` / `lockDuration` / `useLocks` | `10000` / `30000` / `true` | Heartbeat cadence (`0` disables), lease TTL ms, lock ownership |
| `batchSize` / `pollTimeout` | `10` (max `1000`) / `0` (max `30000`) | Pull batch size and long-poll wait ms |
| `limiter` / `group` / `batch` / `prefixKey` | unset | `{ max, duration, groupKey? }`, `{ concurrency?, limit? }`, `{ size, minSize?, timeout?, groupAffinity? }`, queue prefix |

Additional options (`connection`, `embedded`, `dataPath`, `maxStalledCount`, `skipStalledCheck`, `skipLockRenewal`, `drainDelay`, `removeOnComplete`, `removeOnFail`): [Client SDK: Worker](../features/client-worker-sdk.md).
