<p align="center">
  <a href="https://bunqueue.dev/">
    <img src=".github/banner.svg" alt="bunqueue" width="400" />
  </a>
</p>

<p align="center">
  <a href="https://www.npmjs.com/package/bunqueue"><img src="https://img.shields.io/npm/v/bunqueue?style=flat-square" alt="npm version"></a>
  <a href="https://www.npmjs.com/package/bunqueue"><img src="https://img.shields.io/npm/dm/bunqueue?style=flat-square" alt="npm downloads"></a>
  <a href="https://github.com/egeominotti/bunqueue/actions"><img src="https://img.shields.io/github/actions/workflow/status/egeominotti/bunqueue/ci.yml?style=flat-square&label=CI" alt="CI"></a>
  <a href="https://github.com/egeominotti/bunqueue/stargazers"><img src="https://img.shields.io/github/stars/egeominotti/bunqueue?style=flat-square" alt="GitHub Stars"></a>
  <a href="https://github.com/egeominotti/bunqueue/blob/main/LICENSE"><img src="https://img.shields.io/github/license/egeominotti/bunqueue?style=flat-square" alt="License"></a>
</p>

<p align="center">
  High-performance job queue for Bun. Memory or one-file SQLite; PostgreSQL 16–18 multi-broker when you scale.<br/>
  DLQ, cron, SQLite S3 backups, and native MCP. Built for AI agents and automation. No Redis.
</p>

<p align="center">
  <a href="https://bunqueue.dev/">Documentation</a> &middot;
  <a href="https://bunqueue.dev/guide/quickstart/">Quick Start</a> &middot;
  <a href="https://bunqueue.dev/academy/">Video course</a> &middot;
  <a href="https://bunqueue.dev/guide/benchmarks/">Benchmarks</a> &middot;
  <a href="https://www.npmjs.com/package/bunqueue">npm</a>
</p>

---

## Quickstart

Your first job in about a minute. On Bun the queue runs inside your app, with no
server to start:

```bash
bun add bunqueue
```

```typescript
// jobs.ts
import { Queue, Worker } from 'bunqueue/client';

const queue = new Queue<{ to: string }>('emails', { embedded: true });

const worker = new Worker<{ to: string }>(
  'emails',
  async (job) => {
    console.log('Processing:', job.data.to);
    return { sent: true };
  },
  { embedded: true }
);

worker.on('error', (error) => console.error(error));
await queue.add('welcome', { to: 'hello@example.com' });
```

```bash
bun jobs.ts
# Processing: hello@example.com
```

That's it: no Redis, no config, no setup. The worker keeps waiting for more jobs
until you stop it with Ctrl+C. The example keeps jobs in memory; pass
`dataPath: './jobs.db'` to the queue and the worker to persist them in one
SQLite file. `msgpackr` is the only runtime dependency; cron, SQLite, S3, HTTP and
WebSocket use Bun's built-ins.

### Not on Bun? Run the server, connect from anywhere

Start the server with Docker (no Bun needed) or, if Bun is installed, with
`bunx bunqueue start --host 127.0.0.1 --data-path ./bunqueue.db`:

```bash
docker run -d --name bunqueue \
  --restart unless-stopped \
  -p 127.0.0.1:6789:6789 \
  -p 127.0.0.1:6790:6790 \
  -v bunqueue-data:/app/data \
  egeominotti/bunqueue:alpine

curl --fail http://127.0.0.1:6790/health
```

Then, in another terminal, add a job and process it from Node.js:

```bash
npm install bunqueue-client
```

```javascript
// jobs.mjs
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

```bash
node jobs.mjs
# Processing: hello@example.com
```

Deno, Python, PHP, Go, Rust and Elixir take the same three steps: see the
[Quick Start](https://bunqueue.dev/guide/quickstart/) for each language.

For multiple active brokers, the repository includes a topology pinned to
PostgreSQL 18.6:

```bash
POSTGRES_PASSWORD='replace-me' \
  BUNQUEUE_POSTGRES_URL='postgres://bunqueue:replace-me@postgres:5432/bunqueue' \
  docker compose -f docker-compose.postgres.yml up --build -d
```

It starts two brokers against one database/namespace. PostgreSQL is server-only;
embedded mode keeps using memory/SQLite. Supply both Compose values when the
password changes, percent-encoding reserved characters in the URL only. MySQL
is not supported. CI validates PostgreSQL 16, 17, and the pinned/recommended
18.6 release; PostgreSQL 15 is no longer tested and the minimum supported
version is 16. See the
[storage guide](https://bunqueue.dev/guide/databases/).

### Docker images

All four images run the same bunqueue server with the same queue features,
protocols, and persistence options. The difference is the Linux base and the
tools available inside the container.

Starting with 2.9.5, completed releases publish to both Docker Hub
(`egeominotti/bunqueue`) and GHCR (`ghcr.io/egeominotti/bunqueue`), with matching
version, `latest`, and variant tags. Build references are kept on GHCR only.
Each image supports `linux/amd64` and `linux/arm64`; Docker selects the matching
architecture automatically. You choose the distribution, not the CPU tag.
Pin a version or digest for reproducible deployments. Confirm a tag exists with
`docker buildx imagetools inspect egeominotti/bunqueue:<tag>` before using it.

Choose a Linux distribution with the same tags on either registry:

| Variant | Version tag | Moving tag | Runtime base |
|---|---|---|---|
| Alpine (default) | `2.9.24-alpine` | `alpine`, `latest` | Alpine 3.22, musl |
| Debian | `2.9.24-debian` | `debian` | Debian 13 |
| Debian slim | `2.9.24-slim` | `slim` | Debian 13 slim |
| Distroless | `2.9.24-distroless` | `distroless` | Debian 13, no shell or package manager |

**Which variant should I use?**

- **Alpine** is the default for a compact deployment. It uses musl and includes
  a shell and the `apk` package manager. Choose it when you do not need Debian
  tooling or glibc compatibility for additional software.
- **Debian** uses glibc and the standard Debian base, with a shell and `apt`.
  Choose it when familiar Debian tools and a fuller base matter more than image
  size. Additional troubleshooting tools may still need to be installed.
- **Debian slim** keeps glibc, a shell, and `apt` in a reduced Debian base.
  Choose it when you want Debian compatibility with fewer bundled utilities.
- **Distroless** contains the compiled server and its required runtime libraries,
  without a shell or package manager. Choose it when you operate through logs,
  health checks, and external debugging tools; `docker exec ... sh` is unavailable.

The distribution does not select a faster queue engine or enable extra features.
All images run as a non-root user; having a package manager does not grant that
user permission to install packages at runtime.

**Try a specific variant** by changing only the image tag:

```bash
docker run -d --name bunqueue --restart unless-stopped \
  -p 127.0.0.1:6789:6789 -p 127.0.0.1:6790:6790 \
  -v bunqueue-data:/app/data \
  egeominotti/bunqueue:2.9.24-alpine

curl --fail http://127.0.0.1:6790/health
```

This example exposes the APIs only on your machine. Replace `2.9.24-alpine` with
`2.9.24-debian`, `2.9.24-slim`, or `2.9.24-distroless` to choose another base.
Moving tags such as `alpine` follow newer releases; version tags identify a
release, while a digest pins the exact image even across base-image rebuilds.

Every variant supports both architectures, runs as UID/GID `1001:1001`, and
stores SQLite data in `/app/data`. Unsuffixed tags such as `2.9.24` stay on Alpine.
Production images contain the compiled server and required system libraries;
development dependencies and a separate Bun installation stay out of the image.
The built-in health check uses `/app/bunqueue healthcheck`, including on distroless.
See the [deployment guide](https://bunqueue.dev/guide/deployment/) for custom probes.

### Standalone executables and network clients

Prefer a standalone executable? Install the verified binary with mandatory `SHA256SUMS` checking, atomic swap, and optional Linux `--systemd` service provisioning (no Bun or Node.js installation needed):

```bash
# macOS & Linux (glibc + musl/Alpine)
curl -fsSL https://bunqueue.dev/install.sh | sh

# Hardened Linux systemd server
curl -fsSL https://bunqueue.dev/install.sh | sudo sh -s -- --systemd
```

```powershell
# Windows (x64 & arm64)
irm https://bunqueue.dev/install.ps1 | iex
```

Or download one of the eight archives manually from [GitHub releases](https://github.com/egeominotti/bunqueue/releases):

| System | Architecture | Archive |
|---|---|---|
| Linux (glibc) | x64 | `bunqueue-linux-x64.tar.gz` |
| Linux (glibc) | arm64 | `bunqueue-linux-arm64.tar.gz` |
| Linux (musl / Alpine) | x64 | `bunqueue-linux-x64-musl.tar.gz` |
| Linux (musl / Alpine) | arm64 | `bunqueue-linux-arm64-musl.tar.gz` |
| macOS | x64 / Intel | `bunqueue-darwin-x64.tar.gz` |
| macOS | arm64 / Apple Silicon | `bunqueue-darwin-arm64.tar.gz` |
| Windows | x64 | `bunqueue-windows-x64.zip` |
| Windows | arm64 | `bunqueue-windows-arm64.zip` |

Extract the archive for your operating system and architecture, and verify it
against the release's `SHA256SUMS`. See the
[installation guide](https://bunqueue.dev/guide/installation/#single-binary-no-bun-required).

Then produce and process from the language you already use:

```bash
npm install bunqueue-client    # Node.js ≥ 20, Deno ≥ 2, Bun, Cloudflare Workers
```

```typescript
import { Queue, Worker } from 'bunqueue-client';

const queue = new Queue('emails'); // localhost:6789 by default
await queue.add('welcome', { to: 'user@example.com' });

new Worker('emails', async (job) => ({ sent: true }), { concurrency: 10 });
```

Python, PHP, Go, Rust and Elixir clients speak the same protocol: see
[One Queue, Any Language](#one-queue-any-language-sdks).

> Only the server and embedded mode are **Bun-only** (`bun >= 1.4.0`,
> [bun.sh](https://bun.sh)); producers and workers can run anywhere.

[Quick Start guide →](https://bunqueue.dev/guide/quickstart/)

## Learn with bunqueue Academy

A free video course on YouTube, from your first queue to production. Each
episode follows a guide on bunqueue.dev, with chapters and English subtitles.

<p align="center">
  <a href="https://www.youtube.com/watch?v=fWrZLzElXtA&list=PLAwZF6aEnSiM">
    <img src="https://img.youtube.com/vi/fWrZLzElXtA/maxresdefault.jpg" alt="Watch the 60-second bunqueue overview on YouTube" width="640" />
  </a>
</p>

| # | Episode | Length | Guide |
|---|---|---:|---|
| 00 | [Introducing bunqueue](https://www.youtube.com/watch?v=fWrZLzElXtA&list=PLAwZF6aEnSiM) | 1:01 | [Introduction](https://bunqueue.dev/guide/introduction/) |
| 01 | [Quickstart: build your first job queue](https://www.youtube.com/watch?v=7ZyJq-ilGv0&list=PLAwZF6aEnSiM) | 19:14 | [Quick Start](https://bunqueue.dev/guide/quickstart/) |
| 02 | [Queue: add, deduplicate and control jobs](https://www.youtube.com/watch?v=zB16HOrnAUY&list=PLAwZF6aEnSiM) | 25:37 | [Queue](https://bunqueue.dev/guide/queue/) |
| 03 | [Workers: concurrency, leases and retries](https://www.youtube.com/watch?v=VIdCsEMurNY&list=PLAwZF6aEnSiM) | 24:46 | [Worker](https://bunqueue.dev/guide/worker/) |
| 04 | [Cron and scheduling that survive restarts](https://www.youtube.com/watch?v=bC1bxvOcr_I&list=PLAwZF6aEnSiM) | 19:44 | [Cron](https://bunqueue.dev/guide/cron/) |
| 05 | [Dead letter queue: retries, backoff and failed jobs](https://www.youtube.com/watch?v=Z7C5fv3nk_w&list=PLAwZF6aEnSiM) | 21:12 | [Dead Letter Queue](https://bunqueue.dev/guide/dlq/) |
| 06 | [FlowProducer: parent and child job dependencies](https://www.youtube.com/watch?v=kUaBOsXzQ-o&list=PLAwZF6aEnSiM) | 18:56 | [Flow Producer](https://bunqueue.dev/guide/flow/) |

Coming next: 07 Workflow Engine · 08 SDKs, CLI & MCP · 09 Production · 10
Framework Integrations.

[Full playlist →](https://www.youtube.com/playlist?list=PLAwZF6aEnSiM) ·
[All episodes on bunqueue.dev →](https://bunqueue.dev/academy/)

## Why bunqueue?

| Library      | Requires                                   | AI-native |
| ------------ | ------------------------------------------ | --------- |
| BullMQ       | Redis                                      | No        |
| Agenda       | MongoDB                                    | No        |
| pg-boss      | PostgreSQL                                 | No        |
| **bunqueue** | **Nothing (memory/SQLite) · PostgreSQL optional** | **Yes**   |

- **Zero external infrastructure by default**: memory by default; one SQLite
  file when local persistence is configured
- **PostgreSQL 16–18 multi-broker mode**: PostgreSQL 18.6 is recommended;
  database-authoritative claims, fenced
  leases, shared limits, cron, workers, job-state/lifecycle metrics, and failover state
  ([tested three-broker Docker example](https://bunqueue.dev/examples/postgres-multibroker/))
- **BullMQ and BullMQ Pro-compatible API**: `Queue`, `Worker`,
  `QueueEvents`, `FlowProducer`, plus `QueuePro`/`WorkerPro` aliases, fair job
  groups, native processor batches, cooperative cancellation, and Observable
  results; [migrating takes minutes](https://bunqueue.dev/guide/migration/)
- **MCP server included**: 79 primary tools (plus 3 optional workflow tools) for direct AI agent queue control
- **Everything server-side**: retries with backoff, priorities, cron, rate limits, dead letter queue
- **Measured, operation-specific performance**: 729K jobs/sec internal
  in-memory batch push, 186K jobs/sec public on-disk Embedded `addBulk`, and
  159K jobs/sec TCP `PUSHB`; [methodology and distributions](https://bunqueue.dev/guide/benchmarks/)

**Great for:** embedded and single-server deployments, PostgreSQL-backed broker
fleets, AI agents that need a scheduler, edge/serverless spooling, and teams
that don't want to operate Redis.

**Not ideal for:** multi-region consensus or deployments that require MySQL as
the queue store. If you already run Redis and BullMQ works for you, keep it.

[When to choose bunqueue →](https://bunqueue.dev/guide/comparison/)

## Two Modes

|                  | Embedded                                                       | Server (TCP)                                             |
| ---------------- | -------------------------------------------------------------- | -------------------------------------------------------- |
| **How it works** | Queue runs inside your process                                 | Standalone server, clients connect via TCP               |
| **Setup**        | `bun add bunqueue`                                             | `docker run` or `bunqueue start`                         |
| **Performance**  | 186K jobs/sec on-disk `addBulk`; 729K internal in-memory batch | SQLite: 159K TCP `PUSHB`; 17K jobs/sec worker drain      |
| **Best for**     | Single-process apps, CLIs, serverless                          | Multiple workers, separate producer/consumer             |
| **Scaling**      | Same process only                                              | Multiple clients; multiple brokers with PostgreSQL 16–18 |

### Embedded

Everything in your process. Without a data path the queue is in-memory: pass
`dataPath` (or set `BUNQUEUE_DATA_PATH`) to persist jobs.

```typescript
import { Queue, Worker } from 'bunqueue/client';

const queue = new Queue('emails', { embedded: true, dataPath: './data/app.db' });

const worker = new Worker(
  'emails',
  async (job) => {
    return { sent: true };
  },
  { embedded: true }
);

await queue.add('welcome', { to: 'user@example.com' });
```

### Server (TCP)

```bash
docker run -d -p 6789:6789 -p 6790:6790 \
  -v bunqueue-data:/app/data \
  egeominotti/bunqueue:latest
```

```typescript
import { Queue, Worker } from 'bunqueue/client';

const queue = new Queue('tasks', { connection: { host: 'localhost', port: 6789 } });

const worker = new Worker(
  'tasks',
  async (job) => {
    return { done: true };
  },
  { connection: { host: 'localhost', port: 6789 } }
);

await queue.add('process', { data: 'hello' });
```

[Running the server →](https://bunqueue.dev/guide/server/) ·
[Deployment guide →](https://bunqueue.dev/guide/deployment/)

## BullMQ Pro-compatible groups and batches

The Bun client exposes Pro-style aliases backed by the same native queue and
worker implementations. No separate runtime or license is required:

```typescript
import { QueuePro, WorkerPro } from 'bunqueue/client';

const queue = new QueuePro('webhooks', { embedded: true, dataPath: './data/app.db' });

await queue.add('deliver', payload, {
  group: { id: 'tenant-a', priority: 1, maxSize: 10_000 },
});

const worker = new WorkerPro(
  'webhooks',
  async (job, { signal } = { signal: new AbortController().signal }) => {
    const batch = job.getBatch?.() ?? [job];
    return await deliver(batch, signal);
  },
  {
    embedded: true,
    batch: { size: 100, minSize: 10, timeout: 250, groupAffinity: true },
    group: { concurrency: 2, limit: { max: 20, duration: 1000 } },
  }
);
```

Groups support atomic `maxSize` admission, priority within a group, pause and
resume, manual rate limits, per-group concurrency/rate defaults, pending-job
queries, and fair round-robin claims. Native batches support minimum size,
timeout, group affinity, and selective `job.setAsFailed(error)`. Processor
timeouts and explicit cancellation abort the second-argument `AbortSignal`;
Promise handlers remain cooperative, while structural Observable handlers are
unsubscribed. These contracts are identical with SQLite and PostgreSQL 16–18.
BullMQ Pro telemetry and NestJS integration are intentionally not included.

[Job Groups guide →](https://bunqueue.dev/guide/queue/groups/) ·
[Worker options →](https://bunqueue.dev/guide/worker/#worker-options)

## One Queue, Any Language (SDKs)

The server does all the heavy lifting. Official client SDKs share the
protocol-conformant core Queue, Worker, and Flow surface, so producers and
workers can live anywhere in your stack: add a job from TypeScript, process it
from Python. Language-specific capabilities are tracked in the
[SDK guide](https://bunqueue.dev/guide/sdks/).

| Where your code runs                                | Install                                                                                |
| --------------------------------------------------- | -------------------------------------------------------------------------------------- |
| **Node.js ≥ 20, Deno ≥ 2, Bun, Cloudflare Workers** | [`npm install bunqueue-client`](https://www.npmjs.com/package/bunqueue-client)         |
| **Python ≥ 3.10**                                   | [`pip install bunqueue-client`](https://pypi.org/project/bunqueue-client/)             |
| **PHP ≥ 8.1**                                       | [`composer require bunqueue/client`](https://packagist.org/packages/bunqueue/client)   |
| **Go ≥ 1.26.5**                                     | `go get github.com/egeominotti/bunqueue/sdk/go`                                        |
| **Rust ≥ 1.85**                                     | [`cargo add bunqueue-client`](https://crates.io/crates/bunqueue-client)                |
| **Elixir ≥ 1.15**                                   | Hex coming soon; today, use [`sdk/elixir`](./sdk/elixir) as a path dependency          |

```typescript
// Node.js / Deno / Cloudflare Workers
import { Queue, Worker } from 'bunqueue-client';

const queue = new Queue('emails', { connection: { host: 'localhost', port: 6789 } });
await queue.add('welcome', { to: 'user@example.com' });

new Worker('emails', async (job) => ({ sent: true }), { concurrency: 10 });
```

```python
# Python
from bunqueue import Queue, Worker

queue = Queue("emails", host="localhost", port=6789)
queue.add("welcome", {"to": "user@example.com"})

Worker("emails", lambda job: {"sent": True}, concurrency=10).run()
```

Every SDK is certified against the same public
[wire protocol](https://github.com/egeominotti/bunqueue/blob/main/docs/protocol.md) and conformance suite.

### Atomic flows, in every SDK

Every official `FlowProducer` resolves all job IDs and reciprocal dependency
edges locally, then sends one `PUSHF` command. The broker validates the complete
graph and commits it atomically, so a worker cannot observe a leaf from a
partially-created flow.

```typescript
import { FlowProducer } from 'bunqueue-client';

const flows = new FlowProducer({ connection: { host: 'localhost', port: 6789 } });
const root = await flows.add({
  name: 'publish-release',
  queueName: 'release',
  data: { version: 'candidate-42' },
  children: [
    { name: 'unit-tests', queueName: 'checks', data: { suite: 'unit' } },
    { name: 'sdk-tests', queueName: 'checks', data: { suite: 'sdk' } },
  ],
});

console.log(
  root.job.id,
  root.children?.map(({ job }) => job.id)
);
await flows.close();
```

The repository records the contracts and the test strategy beside each
implementation:

| SDK                                      | Runtime invariants                         | Generated tests | Mutation engine |
| ---------------------------------------- | ------------------------------------------ | --------------- | --------------- |
| [TypeScript](./sdk/typescript/README.md) | [contract](./sdk/typescript/INVARIANTS.md) | fast-check      | none¹           |
| [Python](./sdk/python/README.md)         | [contract](./sdk/python/INVARIANTS.md)     | Hypothesis      | mutmut          |
| [PHP](./sdk/php/README.md)               | [contract](./sdk/php/INVARIANTS.md)        | Eris            | Infection       |
| [Go](./sdk/go/README.md)                 | [contract](./sdk/go/INVARIANTS.md)         | Rapid           | Gremlins        |
| [Rust](./sdk/rust/README.md)             | [contract](./sdk/rust/INVARIANTS.md)       | proptest        | cargo-mutants   |
| [Elixir](./sdk/elixir/README.md)         | [contract](./sdk/elixir/INVARIANTS.md)     | StreamData      | Muex            |

¹ The TypeScript SDK has no mutation engine. StrykerJS was removed because its
dependency graph produced every advisory the weekly audit had to answer for,
none of it reachable from the published client; the planners keep their
fast-check coverage.

Property campaigns run in the ordinary SDK gate with deterministic replay
seeds. Mutation campaigns run separately against the pure planners and
snapshot validators. Contributors can reproduce the complete isolated SDK
gate with `bun run test:sandbox:sdk`; language-specific commands live in each
SDK README and `AGENTS.md`.

[SDK guide (all six languages) →](https://bunqueue.dev/guide/sdks/)

## Simple Mode

`Bunqueue` bundles Queue + Worker + routes + middleware + cron in one object:

```typescript
import { Bunqueue } from 'bunqueue/client';

const app = new Bunqueue('notifications', {
  embedded: true,
  routes: {
    'send-email': async (job) => ({ sent: true }),
    'send-sms': async (job) => ({ sent: true }),
    'daily-report': async (job) => ({ sent: true }),
  },
  concurrency: 10,
  retry: { maxAttempts: 5, strategy: 'jitter' },
  circuitBreaker: { threshold: 5, resetTimeout: 30000 },
});

// Onion middleware around every job
app.use(async (job, next) => {
  const start = Date.now();
  const result = await next();
  console.log(`${job.name}: ${Date.now() - start}ms`);
  return result;
});

app.on('completed', (job, result) => console.log(job.name, result));

await app.cron('daily-report', '0 9 * * *', { type: 'summary' });
await app.add('send-email', { to: 'alice@example.com' });

process.on('SIGINT', async () => {
  await app.close();
  process.exit(0);
});
```

Also included: batch processing, event triggers (job A completes → create job
B), job TTL, priority aging, deduplication, worker and global rate limiting
(plus per-group concurrency via `groupKey`), DLQ with auto-retry, and graceful
cancellation via `AbortController`.

[Simple Mode reference →](https://bunqueue.dev/guide/simple-mode/)

## Workflow Engine

Multi-step orchestration with saga compensation, branching, parallel steps, and
human-in-the-loop signals, built on bunqueue with no new infrastructure:

```typescript
import { Workflow, Engine } from 'bunqueue/workflow';

const orderFlow = new Workflow('order-pipeline')
  .step(
    'reserve-stock',
    async () => {
      await inventory.reserve();
      return { reserved: true };
    },
    {
      compensate: async () => await inventory.release(), // auto-rollback on failure
    }
  )
  .step(
    'charge',
    async () => {
      return { txId: await payments.charge() };
    },
    {
      compensate: async () => await payments.refund(),
    }
  )
  .waitFor('manager-approval', { timeout: 86_400_000 }) // human-in-the-loop
  .step('confirm', async (ctx) => {
    return { txId: (ctx.steps['charge'] as { txId: string }).txId };
  });

const engine = new Engine({ embedded: true });
engine.register(orderFlow);
const run = await engine.start('order-pipeline', { orderId: 'ORD-1' });
await engine.signal(run.id, 'manager-approval', { approved: true });
```

|                       | **bunqueue**    | **Temporal**            | **Inngest**           | **Trigger.dev**         |
| --------------------- | --------------- | ----------------------- | --------------------- | ----------------------- |
| **Infrastructure**    | None (embedded) | PostgreSQL + 7 services | Cloud-only            | Redis + PostgreSQL      |
| **Saga compensation** | Built-in        | Manual                  | Manual                | Manual                  |
| **Human-in-the-loop** | `.waitFor()`    | Signals API             | `step.waitForEvent()` | Waitpoint tokens        |
| **Self-hosted**       | Zero-config     | Complex                 | No                    | Complex                 |
| **Pricing**           | Free (MIT)      | Free / Cloud $$         | Per-execution         | Free tier, then $50/mo+ |

Also included: nested workflows, `doUntil`/`doWhile` loops, `forEach` over
dynamic lists, schema validation (Zod, ArkType, Valibot or any `.parse()`),
step timeouts, typed events, SQLite-persisted execution state.

[Workflow Engine guide →](https://bunqueue.dev/guide/workflow/)

## Built for AI Agents (MCP Server)

bunqueue ships a native MCP server: 79 primary tools, 5 resources, 3 prompts. Agents
schedule cron jobs, push and process jobs, retry failures, set rate limits,
and read stats with no glue code. HTTP handlers let an agent register a URL and
have a worker call it for every job. Run it over stdio or Streamable HTTP, and
use the agent preset for dynamic toolsets and destructive-call confirmation.
The 79 primary tools include bounded paging, job observation and queue diagnosis;
2 scoped resource templates limit reads to a queue. Optional workflows add up to
3 tools. Dynamic discovery tools are counted separately.

```bash
bun add bunqueue @modelcontextprotocol/sdk   # the MCP SDK is an optional peer
claude mcp add bunqueue -e BUNQUEUE_MCP_PROFILE=agent -- bunx --package=bunqueue bunqueue-mcp
```

```json
// Claude Desktop / Cursor / Windsurf
{
  "mcpServers": {
    "bunqueue": {
      "command": "bunx",
      "args": ["--package=bunqueue", "bunqueue-mcp"],
      "env": { "BUNQUEUE_MCP_PROFILE": "agent" }
    }
  }
}
```

Then just ask: _"Schedule a cleanup job every day at 3 AM"_ · _"Show me all
failed jobs and retry them"_ · _"Set rate limit to 50/sec on api-calls"_.

[MCP guide →](https://bunqueue.dev/guide/mcp/)

Check configuration before connecting:
`BUNQUEUE_MCP_PROFILE=agent bunx --package=bunqueue bunqueue-mcp --doctor --json`.
Doctor reports readiness without opening embedded databases; startup still checks
workflow schemas. Read structured outcomes and observe final job state before
claiming success. Queue-scoped pages omit payloads by default.

For durable agent turns, use [`Workflow` + `Engine`](https://bunqueue.dev/guide/workflow/)
and the optional [`bunqueue/agents`](https://bunqueue.dev/guide/workflow/agent-sdks/)
journal for sessions, redacted progress replay and uncertain external effects.
Session resume and queue retries still require provider idempotency and explicit
business-effect reconciliation. The repository [skill](skills/bunqueue/SKILL.md)
routes directly to queue, workflow, MCP and agent references.

## Dashboard

A web dashboard that drives your server: queues, jobs, DLQ, cron,
webhooks, workers, live activity, SQLite inspector and an AI copilot. Open
source, currently in beta:

```bash
bunx bunqueue-dashboard
```

https://github.com/user-attachments/assets/e8a8d38e-b4a6-4dc8-8360-876c0f24d116

[8-minute tour on YouTube](https://www.youtube.com/watch?v=1bQRFXGClcc) ·
[Live demo](https://egeominotti.github.io/bunqueue-dashboard/) ·
[Dashboard guide](https://bunqueue.dev/guide/dashboard/) ·
[User guide](https://egeominotti.github.io/bunqueue-dashboard/docs/user-guide) ·
[GitHub](https://github.com/egeominotti/bunqueue-dashboard)

## Performance

Native Ryzen 9 9950X3D, Bun 1.3.14; medians from repeated fresh processes:

| Workload                             | Mode           |                      Median | Persistence                     |
| ------------------------------------ | -------------- | --------------------------: | ------------------------------- |
| Internal batched push, 1M jobs       | Embedded       |            729,395 jobs/sec | In-memory, no `dataPath`        |
| Public sustained `addBulk`, 50K cell | Embedded       |            186,384 jobs/sec | On-disk buffered SQLite         |
| `PUSHB`, fresh 50K sample            | TCP            |            158,779 jobs/sec | On-disk buffered SQLite         |
| No-work worker drain, concurrency 50 | TCP            |             17,256 jobs/sec | Full pull/process/ACK           |
| Linear Workflow Engine               | Embedded / TCP | 2,700 / 3,187 workflows/sec | Workflow SQLite + 3 queue nodes |

These operations do different work; the internal in-memory result is not an
SQLite or public-API claim. Run `bun run bench`, `bun run bench:tcp`, or
`bun run bench:workflow` on your hardware.
[Benchmark methodology →](https://bunqueue.dev/guide/benchmarks/) ·
[full engineering report](docs/benchmarks/native-engineering-2026-07-30.md)

## Documentation

**[bunqueue.dev →](https://bunqueue.dev/)**

- [Quick Start](https://bunqueue.dev/guide/quickstart/): install to working queue in under a minute
- [bunqueue Academy](https://bunqueue.dev/academy/): free video course, one episode per guide
- [Queue API](https://bunqueue.dev/guide/queue/) · [Worker API](https://bunqueue.dev/guide/worker/): every option explained
- [Simple Mode](https://bunqueue.dev/guide/simple-mode/): routes, middleware, triggers, TTL, dedup
- [Workflow Engine](https://bunqueue.dev/guide/workflow/): sagas, branching, signals
- [SDKs](https://bunqueue.dev/guide/sdks/): TypeScript, Python, PHP, Go, Rust, Elixir
- [MCP Server](https://bunqueue.dev/guide/mcp/): AI agent integration
- [Server & Deployment](https://bunqueue.dev/guide/deployment/): Docker, TLS, auth, monitoring
- [CLI Reference](https://bunqueue.dev/guide/cli/): run and manage from the terminal
- [Migrate from BullMQ](https://bunqueue.dev/guide/migration/)

## Project & Governance

- [Contributing](CONTRIBUTING.md) · [Code of Conduct](CODE_OF_CONDUCT.md) · [Governance](GOVERNANCE.md) · [Maintainers](MAINTAINERS.md)
- [Security Policy](SECURITY.md): report vulnerabilities privately
- [Versioning & Support](VERSIONING.md): SemVer contract, support windows, deprecations
- [Disclaimer](DISCLAIMER.md): provided as is, with no liability for lost data or money

## License

MIT: provided **as is, without warranty of any kind**. The authors accept no liability
for lost data, lost money or any other damage arising from official or unofficial use
of bunqueue. See [DISCLAIMER.md](DISCLAIMER.md).
