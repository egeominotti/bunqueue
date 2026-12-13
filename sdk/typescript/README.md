<div align="center">

<a href="https://bunqueue.dev/guide/sdks/typescript/">
  <img src="https://raw.githubusercontent.com/egeominotti/bunqueue/main/.github/logo.png" alt="bunqueue logo" width="104" />
</a>

# bunqueue-client

**The official TypeScript client for [bunqueue](https://bunqueue.dev): zero-dependency job queues for apps, AI, and GPU workers without Redis.**

One canonical API (`Queue`, `Worker`, `FlowProducer`, `QueueEvents`, `Bunqueue`, `BrokerAdmin`) for **Node.js 20+**, **Bun**, **Deno 2+**, and **Cloudflare Workers**.

[![npm](https://img.shields.io/npm/v/bunqueue-client?style=flat-square&color=d3156d&label=npm)](https://www.npmjs.com/package/bunqueue-client)
[![downloads](https://img.shields.io/npm/dm/bunqueue-client?style=flat-square&color=ff4f9f)](https://www.npmjs.com/package/bunqueue-client)
[![license](https://img.shields.io/badge/license-MIT-1a1a2e?style=flat-square)](https://github.com/egeominotti/bunqueue/blob/main/sdk/typescript/LICENSE)
[![deps](https://img.shields.io/badge/runtime%20deps-0-2ea44f?style=flat-square)](#runtime-support)
[![runtimes](https://img.shields.io/badge/runtimes-Node%2020%2B%20%7C%20Bun%20%7C%20Deno%202%2B%20%7C%20Workers-2ea44f?style=flat-square)](#runtime-support)
[![conformance](https://img.shields.io/badge/protocol-v3%20C01--C26%20conformant-d3156d?style=flat-square)](https://github.com/egeominotti/bunqueue/tree/main/sdk/conformance)

[Docs](https://bunqueue.dev/guide/sdks/typescript/) · [Interactive Tutorial](https://bunqueue.dev/tutorial/) · [AI & GPU Guide](https://bunqueue.dev/guide/ai-gpu-queues/) · [Table of Content](https://bunqueue.dev/table-of-content/) · [Protocol Spec](https://github.com/egeominotti/bunqueue/blob/main/docs/protocol.md) · [Changelog](https://github.com/egeominotti/bunqueue/blob/main/sdk/typescript/CHANGELOG.md)

</div>

---

- **Zero runtime dependencies.** Built-in pure-TypeScript standard MessagePack codec with zero native addons, zero `msgpackr` dependency, and clean installs on Node.js 20+, Bun, Deno 2+, and Cloudflare Workers.
- **Canonical single-source client.** Built directly from `bunqueue/client` with portable Node I/O adapters so options, semantics, and strict types stay identical across every JS runtime.
- **Fast binary TCP transport.** Pipelined MessagePack framing, load-aware connection pooling, automatic `add()` batching, batched `ACKB` settlement, and zero-copy frame parsing.
- **AI, LLM & GPU queue primitives.** 64-bit weighted TPM rate limiting (`weight`), capability `tags` routing (`@>` ALL containment), `minWaitMs`/`minWaiting` spillover tiers, live `job.stream()` / `queue.streamJob()` token streaming, and `job.processedBy` attribution.
- **Production-hardened.** Lease heartbeats, automatic reconnect & re-subscription, TLS / mTLS / SNI & Unix domain sockets, `BQ_TOKEN` / `BUNQUEUE_TOKEN` auth fallback, circuit breakers, typed `BrokerAdmin`, and strict `NodeNext` declarations (`skipLibCheck: false`, no `bun-types` needed).

## Install

```sh
npm install bunqueue-client
# also works with: pnpm add | yarn add | bun add | deno add npm:bunqueue-client
```

## Quick start

**1. Start a bunqueue server.** With Docker:

```sh
docker run -d --name bunqueue \
  --restart unless-stopped \
  -p 127.0.0.1:6789:6789 \
  -p 127.0.0.1:6790:6790 \
  -v bunqueue-data:/app/data \
  egeominotti/bunqueue:alpine
```

Or, with Bun installed, `bunx bunqueue start --host 127.0.0.1 --data-path ./bunqueue.db`.
Check that it is up with `curl --fail http://127.0.0.1:6790/health`.

**2. Add a job and process it.** Save this as `jobs.mjs`:

```javascript
import { Queue, Worker } from 'bunqueue-client';

const options = {
  embedded: false,
  connection: { host: '127.0.0.1', port: 6789 },
};
const queue = new Queue('emails', options);

const worker = new Worker(
  'emails',
  async (job) => {
    console.log('Processing:', job.data.to);
    return { sent: true };
  },
  options
);

worker.on('error', (error) => console.error(error));
await queue.add('welcome', { to: 'hello@example.com' });
```

**3. Run it.**

```sh
node jobs.mjs
```

The worker prints `Processing: hello@example.com` and keeps listening until you stop it with `Ctrl+C`. The same file runs unchanged with `bun jobs.mjs`.

## Runtime support

| Runtime | Version | TCP client | Embedded SQLite |
| --- | --- | --- | --- |
| **Node.js** | 20+ | Yes | No |
| **Bun** | 1.4+ | Yes | Yes (`embedded: true`) |
| **Deno** | 2+ | Yes | No |
| **Cloudflare Workers** | `nodejs_compat` | Yes (`poolSize: 1`) | No |

- **TCP is the default.** You do not need to pass `embedded: false` unless `BUNQUEUE_EMBEDDED=1` may be set in your environment. Embedded mode requires Bun; on Node.js, Deno, and Workers, `embedded: true` throws immediately.
- **Auth env fallback.** If `connection.token` is omitted, the client automatically reads `BQ_TOKEN` or `BUNQUEUE_TOKEN`.
- **ESM only, bundler-friendly.** Use `import` (or dynamic `await import('bunqueue-client')` from CommonJS). The published bundle has no top-level `await`, so `esbuild --bundle --format=cjs` works cleanly.
- **Cloudflare Workers & Deno.** On Workers, set `connection: { poolSize: 1, tls: true }` (respecting Cloudflare's 6-connection cap) and call `await queue.disconnect()` in `finally`. On Deno, zero native addon install scripts run; pass `--minimum-dependency-age=0` during a release's first 24 hours.

## Production recipes

### Retries, backoff & dead-letter queue

```typescript
import { Queue, UnrecoverableError, Worker } from 'bunqueue-client';

interface EmailJob {
  to: string;
  template: string;
}

const connection = { host: '127.0.0.1', port: 6789 };
const queue = new Queue<EmailJob>('emails', {
  connection,
  defaultJobOptions: {
    attempts: 5,
    backoff: { type: 'exponential', delay: 1_000, maxDelay: 60_000 },
  },
});

const worker = new Worker<EmailJob, { sent: boolean }>(
  'emails',
  async (job) => {
    if (!job.data.to.includes('@')) {
      throw new UnrecoverableError('invalid recipient'); // skips retries -> DLQ
    }
    await job.updateProgress(50, 'dispatching');
    return { sent: true };
  },
  { connection, concurrency: 10, lockDuration: 30_000, heartbeatInterval: 10_000 }
);

worker.on('error', (err) => console.error('worker error:', err));

await queue.add('welcome', { to: 'ada@example.com', template: 'welcome-v2' });
const dlq = await queue.getDlqAsync();
if (dlq.length > 0) await queue.retryDlqAsync();
```

### Wait for results (`QueueEvents`)

Filter the broker stream with `eventTypes` so busy queues only push events you need:

```typescript
import { Queue, QueueEvents } from 'bunqueue-client';

const connection = { host: '127.0.0.1', port: 6789 };
const queue = new Queue<{ orderId: string }>('checkout', { connection });
const events = new QueueEvents('checkout', {
  connection,
  eventTypes: ['completed', 'failed'],
});
await events.waitUntilReady();

const job = await queue.add('charge', { orderId: 'ord-42' });
const result = await queue.waitJobUntilFinished(job.id, events, 30_000);
console.log(result);

events.close();
await queue.disconnect();
```

### Delayed & recurring jobs

```typescript
import { Queue } from 'bunqueue-client';

const queue = new Queue<{ reportId: string }>('reports', {
  connection: { host: '127.0.0.1', port: 6789 },
});

// One-off delayed job (runs in 10 minutes)
await queue.add('follow-up', { reportId: 'r-1' }, { delay: 10 * 60_000 });

// Recurring cron scheduler (idempotent upsert)
await queue.upsertJobScheduler(
  'daily-digest',
  { pattern: '0 9 * * *', timezone: 'UTC' },
  { name: 'digest', data: { reportId: 'daily' } }
);
```

### Atomic flows (`FlowProducer`)

Submit a parent/children DAG in a single atomic `PUSHF` command: children run in parallel, then the parent executes with `await job.getChildrenValues()`:

```typescript
import { FlowProducer } from 'bunqueue-client';

const flow = new FlowProducer({ connection: { host: '127.0.0.1', port: 6789 } });

await flow.add({
  name: 'publish-video',
  queueName: 'media',
  data: { videoId: 'v-9' },
  children: [
    { name: 'transcode-1080p', queueName: 'media', data: { videoId: 'v-9' } },
    { name: 'extract-captions', queueName: 'media', data: { videoId: 'v-9' } },
  ],
});

flow.close();
```

### Simple mode (`Bunqueue`)

Combine queue, worker, named routes, middleware, and a circuit breaker in one class:

```typescript
import { Bunqueue } from 'bunqueue-client';

const app = new Bunqueue<{ to: string }, { ok: boolean }>('notifications', {
  connection: { host: '127.0.0.1', port: 6789 },
  routes: {
    email: async (job) => ({ ok: job.data.to.includes('@') }),
    sms: async () => ({ ok: true }),
  },
  concurrency: 10,
  circuitBreaker: { threshold: 5, resetTimeout: 30_000 },
});

app.on('error', (err) => console.error(err));
await app.waitUntilReady();
await app.add('email', { to: 'ada@example.com' });
await app.close();
```

### Spillover & backlog-gated workers (`minWaitMs`, `minWaiting`)

Gate when secondary workers claim jobs without blocking primary workers:

```typescript
import { Worker } from 'bunqueue-client';

const spillover = new Worker(
  'emails',
  async (job) => ({ handledBy: 'spillover', id: job.id }),
  {
    connection: { host: '127.0.0.1', port: 6789 },
    minWaitMs: 5_000, // only claim jobs waiting at least 5 seconds
    minWaiting: 10, // only claim when at least 10 ready jobs are queued
  }
);
spillover.on('error', (err) => console.error(err));
await spillover.close();
```

### Capability & tag routing (`tags`)

Route jobs in a shared queue to workers matching every required capability tag (`job.tags @> tags` ALL containment), composing with `minWaitMs` and `minWaiting`. Omitting `tags` or passing `[]` leaves the worker unfiltered:

```typescript
import { Queue, Worker } from 'bunqueue-client';

const connection = { host: '127.0.0.1', port: 6789 };
const queue = new Queue<{ prompt: string }>('inference', { connection });

await queue.add(
  'generate',
  { prompt: 'hello' },
  { tags: ['gpu:h100', 'region:eu', 'model:llama3'] }
);

const h100Worker = new Worker<{ prompt: string }, { ok: boolean }>(
  'inference',
  async (job) => ({ ok: job.data.prompt.length > 0 }),
  {
    connection,
    tags: ['gpu:h100', 'region:eu'], // claims only jobs carrying all listed tags
  }
);
h100Worker.on('error', (err) => console.error(err));
await h100Worker.close();
await queue.disconnect();
```

### Weighted rate limiting (TPM / cost budgets)

Assign a positive safe integer `weight` (default `1`, omitted on wire when unset or `1`) to enforce token, credit, or compute-cost budgets across broker queue limits, group limits, and worker limiters:

```typescript
import { Queue, Worker } from 'bunqueue-client';

const connection = { host: '127.0.0.1', port: 6789 };
const queue = new Queue<{ prompt: string }>('llm-requests', { connection });

// Enforce a 100,000 tokens-per-minute budget on the broker and/or worker
await queue.setGlobalRateLimitAsync(100_000, 60_000);

await queue.add('summarize', { prompt: 'short' }, { weight: 500 });
await queue.add('analyze', { prompt: 'long document' }, { weight: 40_000 });

const worker = new Worker<{ prompt: string }, { ok: boolean }>(
  'llm-requests',
  async (job) => {
    console.log('tokens:', job.opts.weight ?? 1);
    return { ok: true };
  },
  { connection, concurrency: 4, limiter: { max: 100_000, duration: 60_000 } }
);
worker.on('error', (err) => console.error(err));
await worker.close();
await queue.disconnect();
```

### Live job streaming (`job.stream()`, `queue.streamJob()`)

Emit incremental chunks (such as LLM tokens or progress updates) from an active worker and consume them live with bounded replay over TCP (`queue.streamJob()` / `queue.getJobStream()`) or browser HTTP SSE (`GET /jobs/:id/stream`):

```typescript
import { Queue, Worker } from 'bunqueue-client';

const connection = { host: '127.0.0.1', port: 6789 };
const queue = new Queue<{ prompt: string }>('llm-stream', { connection });

const worker = new Worker<{ prompt: string }, { text: string }>(
  'llm-stream',
  async (job) => {
    for (const delta of ['Hello', ' from', ' bunqueue']) {
      await job.stream({ delta }, { event: 'token' });
    }
    return { text: 'Hello from bunqueue' };
  },
  { connection }
);
worker.on('error', (err) => console.error(err));

const job = await queue.add('chat', { prompt: 'Greet' });
const ac = new AbortController();
try {
  for await (const ev of queue.streamJob(job.id, { afterSeq: 0, signal: ac.signal })) {
    if (ev.type === 'chunk') console.log(ev.seq, ev.event, ev.data);
    else if (ev.type === 'done') console.log('done:', ev.state, ev.result ?? ev.error);
  }
} finally {
  ac.abort();
}

const snapshot = await queue.getJobStream(job.id, { afterSeq: 0, limit: 100 });
console.log('replayed chunks:', snapshot.chunks.length, 'closed:', snapshot.closed);

await worker.close();
await queue.disconnect();
```

### Worker naming & job attribution (`name`, `job.processedBy`)

Assign a custom worker display name (trimmed, `1..256` chars, no NUL) to register readable identities in `ListWorkers` and persist `job.processedBy` across `active`, `completed`, and `failed`/DLQ states (preserving BullMQ v5 parity: `worker.name` remains the queue name while `worker.workerName` holds `opts.name ?? queueKey`):

```typescript
import { Queue, Worker } from 'bunqueue-client';

const connection = { host: '127.0.0.1', port: 6789 };
const queue = new Queue<{ task: string }>('emails', { connection });

const worker = new Worker<{ task: string }, { worker: string | undefined }>(
  'emails',
  async (job) => ({ worker: job.processedBy }),
  { connection, name: 'mailer-eu-1' }
);
worker.on('error', (err) => console.error(err));

console.log({ queue: worker.name, displayName: worker.workerName });

const pushed = await queue.add('send', { task: 'welcome' });
const fetched = await queue.getJob(pushed.id);
console.log('processedBy:', fetched?.processedBy);

await worker.close();
await queue.disconnect();
```

### Auth, TLS / mTLS & Unix sockets

```typescript
import { Queue } from 'bunqueue-client';

// TLS / mTLS (accepts file paths or inline PEM strings / Buffers)
const tlsQueue = new Queue('payments', {
  connection: {
    host: 'queue.internal',
    port: 6789,
    token: process.env.BUNQUEUE_TOKEN, // optional: falls back to BQ_TOKEN / BUNQUEUE_TOKEN
    tls: { caFile: './ca.pem', certFile: './client.pem', keyFile: './client.key' },
  },
});

// Local Unix domain socket
const unixQueue = new Queue('local', {
  connection: { socketPath: '/var/run/bunqueue.sock' },
});
```

### Broker administration (`BrokerAdmin`)

Typed broker-wide stats, Prometheus metrics, queue limits, crons, webhooks, and dashboard snapshots:

```typescript
import { BrokerAdmin } from 'bunqueue-client';

const admin = new BrokerAdmin({
  connection: { host: '127.0.0.1', port: 6789, token: process.env.BUNQUEUE_TOKEN },
});
await admin.waitUntilReady();

const stats = await admin.getStats();
const queues = await admin.listQueues();
const limits = await admin.getQueueLimits('emails');
const prometheus = await admin.getPrometheusMetrics();

console.log({ waiting: stats.waiting, queues: queues.length, limits, bytes: prometheus.length });
admin.close();
```

### Graceful shutdown & health checks

Always attach an `'error'` listener to every `Worker` / `Bunqueue` instance, drain active jobs on shutdown, and call `await queue.disconnect()` to flush pending `autoBatch` buffers:

```typescript
import { Queue, Worker } from 'bunqueue-client';

const connection = { host: '127.0.0.1', port: 6789 };
const queue = new Queue('emails', { connection });
const worker = new Worker('emails', async () => ({ ok: true }), { connection });
worker.on('error', (err) => console.error(err));

// Readiness / liveness probe
const health = queue.getHealth();
console.log({ healthy: health?.healthy, avgLatencyMs: health?.avgLatencyMs });

async function shutdown() {
  await worker.close(); // stops pulling, finishes active jobs, flushes ACKs
  await queue.disconnect(); // flushes autoBatch buffer and closes TCP pool
}

process.once('SIGTERM', () => void shutdown());
process.once('SIGINT', () => void shutdown());
```

## TCP `*Async` methods & performance tuning

- **Use `*Async` for authoritative TCP reads and control.** Synchronous helpers (`count()`, `isPaused()`, `getJobs()`, `pause()`, `drain()`, `obliterate()`, `getDlq()`) exist for embedded Bun mode. Over TCP, always await the `*Async` equivalents (`countAsync()`, `isPausedAsync()`, `getJobCountsAsync()`, `getJobsAsync()`, `pauseAsync()`, `resumeAsync()`, `drainAsync()`, `obliterateAsync()`, `getDlqAsync()`, `retryDlqAsync()`, `cleanAsync()`).
- **Tuning knobs:**

| Option | Default | When to tune |
| --- | --- | --- |
| `connection.poolSize` | `4` (`Queue`), `min(concurrency, 8)` (`Worker`) | Set `1` on Cloudflare Workers; increase up to `8` for heavy parallel producers |
| `autoBatch` | Enabled (`maxSize: 50`, `maxDelayMs: 5`) | Increase `maxSize` for bursty `queue.add()` loops, or pass `autoBatch: { enabled: false }` for strict 1:1 error isolation |
| `concurrency` / `batchSize` | `1` / `10` | Raise `concurrency` for I/O-bound workers; match `batchSize` (`1..100`) to `concurrency` |
| `lockDuration` / `heartbeatInterval` | `30_000 ms` / `10_000 ms` | Keep `lockDuration >= 3 * heartbeatInterval` for long-running jobs |
| `minWaitMs` / `minWaiting` | `0` / `0` | Spillover and backlog-gated pull predicates on `Worker`, `SandboxedWorker`, and `Bunqueue` |
| `tags` | `undefined` (unfiltered) | Capability tag routing (`job.tags @> tags`, AND containment; `[]` omitted on wire) on `Worker`, `SandboxedWorker`, and `Bunqueue` |
| `WorkerOptions.name` / `BunqueueOptions.workerName` | `undefined` (falls back to queue key) | Optional custom worker display name (trimmed, `1..256` chars, no NUL) for `RegisterWorker` and `PULL`/`PULLB` (`workerName` -> `job.processedBy`); `SandboxedWorkerOptions.name` also stamps `job.processedBy` on pulls |
| `JobOptions.weight` | `1` (omitted on wire) | Per-job rate-limit cost/weight (positive safe integer, e.g. LLM tokens per minute) |

## Full-surface certification & profiling

Every published `bunqueue-client` tarball is certified fail-closed from its unpacked `.tgz` artifact with zero mocks across **406** compiler-discovered public entries (methods, statics, functions, error classes, and constants) spanning all 7 runtime cells:

- **Bun 1.4+:** `bun-embedded` (347/347), `bun-tcp` (383/383), and `postgres-tcp` against PostgreSQL 19.0 (383/383).
- **Node.js 20 & 22:** `node-tcp` (383/383 each) plus CommonJS re-bundle verification (`cjsVerified=true`).
- **Deno 2+:** `deno-tcp` (383/383) with zero native addon install scripts.
- **Cloudflare Workers (`workerd`):** `workers-tcp` (315/315 across 32/32 routes).

Contributors can run full-surface certification and multi-runtime CPU/heap profiling (including a 5-cycle `< 5%` post-GC heap leak-proof and `--baseline` diffing) from the repository root:

```sh
bun run sdk:certify:docker
bun run sdk:profile:docker
```

See [TypeScript SDK Certification & Profiling](https://github.com/egeominotti/bunqueue/blob/main/docs/features/sdk-client-certification.md) for the applicability matrix, hardening invariants, and profiling details.

## Migrating from 0.1.x

`0.2.x` replaced the original client with the canonical `bunqueue/client` API (`connection: { host, port, token, tls }`, `*Async` TCP methods, `Job` as a TypeScript interface).

- **Full step-by-step guide & type replacement table:** [MIGRATION.md](./MIGRATION.md)
- **Zero-change compatibility entrypoint:** keep your `0.1.x` code running unchanged by importing from `bunqueue-client/legacy` (see [LEGACY.md](./LEGACY.md)):

```typescript
import { Queue, Worker } from 'bunqueue-client/legacy';
```

## License

[MIT](./LICENSE)
