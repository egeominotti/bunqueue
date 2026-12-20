<p align="center">
  <a href="https://bunqueue.dev/">
    <img src=".github/banner.svg" alt="bunqueue" width="380" />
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
  <strong>MIT job queue and workflow engine for background jobs, AI apps, and GPU workers.</strong><br/>
  Queues, retries, cron, LLM TPM rate limits, live SSE streaming, tag routing, workflows, and 79 MCP tools on SQLite WAL or PostgreSQL 17-19.
</p>

<p align="center">
  <a href="https://bunqueue.dev/">Docs</a> &middot;
  <a href="https://bunqueue.dev/guide/ai-gpu-queues/">AI &amp; GPU Guide</a> &middot;
  <a href="https://bunqueue.dev/guide/streaming/">SSE Streaming</a> &middot;
  <a href="https://bunqueue.dev/guide/quickstart/">Quick Start</a> &middot;
  <a href="https://bunqueue.dev/guide/sdks/">SDKs</a> &middot;
  <a href="https://bunqueue.dev/guide/benchmarks/">Benchmarks</a> &middot;
  <a href="https://www.npmjs.com/package/bunqueue">npm</a>
</p>

---

## Pick your setup

| Use case | How to run | Storage |
| --- | --- | --- |
| **Bun app (fastest start)** | `bun add bunqueue` (`embedded: true`) | In-memory or 1 SQLite file (`dataPath`) |
| **Node / Deno / Python / Go / Rust** | Docker, single binary, or `bunx bunqueue start` | SQLite (single broker) |
| **Multi-broker HA** | `docker compose -f docker-compose.postgres.yml up -d` *(from a repo clone)* | PostgreSQL 17-19 (`19.0` recommended) |

> Only the server and embedded runtime require Bun (`>= 1.4.0`). Producers and workers run from Node.js, Deno, Bun, Cloudflare Workers, Python, Go, and Rust.

---

## 1. Quickstart on Bun (in-process, zero setup)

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

Add `dataPath: './jobs.db'` to persist jobs to a single SQLite WAL file across restarts.

---

## 2. Server Mode (any language)

### Start the server

```bash
# Docker (amd64 & arm64; variants: alpine, debian, slim, distroless)
docker run -d --name bunqueue \
  --restart unless-stopped \
  -p 127.0.0.1:6789:6789 \
  -p 127.0.0.1:6790:6790 \
  -v bunqueue-data:/app/data \
  egeominotti/bunqueue:2.10.2-alpine

curl --fail http://127.0.0.1:6790/health
```

Prefer no Docker? Install the single binary or run via Bun:

```bash
curl -fsSL https://bunqueue.dev/install.sh | sh                              # macOS / Linux binary
curl -fsSL https://bunqueue.dev/install.sh | sudo sh -s -- --systemd         # Linux hardened systemd service
# irm https://bunqueue.dev/install.ps1 | iex                                 # Windows (x64 & arm64)
bunx bunqueue start --host 127.0.0.1 --data-path ./bunqueue.db               # Bun CLI
```

### Connect from Node.js (or any SDK)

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

### Official SDKs

| Runtime | Install |
| --- | --- |
| **Node.js >= 20, Deno >= 2, Bun, Cloudflare Workers** | [`npm install bunqueue-client`](https://www.npmjs.com/package/bunqueue-client) |
| **Python >= 3.10** | [`pip install bunqueue-client`](https://pypi.org/project/bunqueue-client/) |
| **Go >= 1.26.5** | `go get github.com/egeominotti/bunqueue/sdk/go` |
| **Rust >= 1.85** | [`cargo add bunqueue-client`](https://crates.io/crates/bunqueue-client) |

All four SDKs share binary MessagePack TCP v3, `Queue`/`Worker`/atomic `FlowProducer`, TPM `weight`, capability `tags`, overflow `minWaitMs`/`minWaiting`, `job.stream()`, `WorkerOptions.name`/`job.processedBy`, and 23 conformance checks (`C01-C23`) ([SDK guide ->](https://bunqueue.dev/guide/sdks/)).

### Scale out with PostgreSQL 17-19

```bash
POSTGRES_PASSWORD='replace-me' \
  BUNQUEUE_POSTGRES_URL='postgres://bunqueue:replace-me@postgres:5432/bunqueue' \
  docker compose -f docker-compose.postgres.yml up --build -d
```

Starts active-active brokers against one PostgreSQL database with `SKIP LOCKED` claims, fenced leases, and automatic failover ([storage guide ->](https://bunqueue.dev/guide/databases/) · [Kubernetes ->](https://bunqueue.dev/guide/kubernetes/)).

---

## Core features

- **Weighted TPM Rate Limiting (`weight`):** enforce 64-bit token budgets per queue, tenant group, and worker without deadlocking oversize prompts ([rate limiting ->](https://bunqueue.dev/guide/rate-limiting/#weighted-rate-limiting-tpm)).
- **Stateless GPU & Capability Routing (`tags`, `minWaitMs`, `minWaiting`):** route H100/A100, region, or warm-model workers on one queue and wake spot overflow pools only under backlog spikes ([AI & GPU guide ->](https://bunqueue.dev/guide/ai-gpu-queues/)).
- **Live Worker-to-Client SSE Streaming (`job.stream()`):** stream LLM tokens to SDKs or browsers (`GET /jobs/:id/stream`) with `Last-Event-ID` replay and multi-broker fan-out ([streaming guide ->](https://bunqueue.dev/guide/streaming/)).
- **Complete Queue & Saga Stack:** retries with jittered backoff, priorities, cron, FIFO groups & batches (`QueuePro`/`WorkerPro`), atomic parent/child flows, DLQ, S3 backups, durable workflows, **79 primary MCP tools**, and BullMQ-compatible APIs ([migrate ->](https://bunqueue.dev/guide/migration/)).

### Durable Workflows (sagas, branching, human approvals)

```typescript
import { Workflow, Engine } from 'bunqueue/workflow';

const orderFlow = new Workflow('order-pipeline')
  .step('reserve', async () => inventory.reserve(), { compensate: async () => inventory.release() })
  .step('charge', async () => ({ txId: await payments.charge() }), { compensate: async () => payments.refund() })
  .waitFor('manager-approval', { timeout: 86_400_000 })
  .step('confirm', async (ctx) => ({ txId: (ctx.steps['charge'] as { txId: string }).txId }));

const engine = new Engine({ embedded: true, dataPath: './wf.db' });
engine.register(orderFlow);
const run = await engine.start('order-pipeline', { orderId: 'ORD-1' });
await engine.signal(run.id, 'manager-approval', { approved: true });
```

### MCP Server & Live Diagnostics

```bash
# 79 primary MCP tools (+ 3 optional workflow tools) over stdio or Streamable HTTP
bun add bunqueue @modelcontextprotocol/sdk
claude mcp add bunqueue -e BUNQUEUE_MCP_PROFILE=agent -- bunx --package=bunqueue bunqueue-mcp

bunqueue top                     # live terminal TUI (queues, jobs, DLQ, workers, workflows, cluster nodes)
bunqueue doctor --deep           # check config, TCP/TLS, host limits, SQLite, PostgreSQL >=17, systemd
bunx bunqueue-dashboard          # web UI (beta): https://egeominotti.github.io/bunqueue-dashboard/
```

---

## Performance

Dedicated AMD Ryzen 9 9950X (fresh Debian 13 Proxmox KVM VM with isolated broker and client CPUs, 5 measured runs + 1 warm-up, exact-once delivery verified, December 19, 2026; [interactive report & raw data ->](https://bunqueue.dev/guide/bullmq-benchmark/)):

| Scenario (In-Memory, 5 reps) | bunqueue 2.10.2 (Bun 1.5.0) | BullMQ 6.7.12 (best Node/Bun) | Advantage |
| --- | ---: | ---: | ---: |
| Bulk add (`100/call`) | **348,008 jobs/s** | 69,345 jobs/s (Bun) | **5.02x faster** |
| Concurrent add (`64 in flight`) | **317,812 jobs/s** | 88,150 jobs/s (Node.js) | **3.61x faster** |
| Serial add (`1 at a time`) | **13,771 jobs/s** | 10,225 jobs/s (Bun) | **1.35x faster** |
| Backlog drain (`1 / 4 / 8 workers`, defaults) | **82,743 / 73,758 / 68,723 jobs/s** | 43,410 / 46,390 / 46,341 jobs/s | **1.91x / 1.59x / 1.48x faster** (`2.08x` long-poll 1w) |
| Pickup latency `p50` (`1K / 10K jobs/s`) | **0.68 / 0.90 ms** | 0.85 / 1.45 ms (Bun) | **1.25x-1.62x lower** |
| Delayed job lateness (`p50 / p99`) | **2.56 / 9.21 ms** | 41.2 / 84.5 ms (Node/Bun) | **16.09x / 9.17x tighter** |
| Retries (`fail 2x -> pass`) | **15,282 jobs/s** | 3,628 jobs/s (Bun) | **4.21x faster** |

- **Durable disk (SQLite WAL vs Redis AOF `everysec`):** bunqueue leads bulk add **2.04x** (`117,161` vs `57,367 jobs/s`), 64-in-flight concurrent add **1.62x** (`114,636` vs `70,616 jobs/s`), serial add **1.17x** (`11,184` vs `9,596 jobs/s`), `1K/s` pickup `p50` **1.13x** (`0.78` vs `0.88 ms`), and delayed accuracy **9.05x** (`4.36` vs `39.5 ms` p50), while draining `16.1K-18.1K jobs/s` (`+83%` vs `v2.9.28`) compared to Redis AOF's `37.0K-39.1K jobs/s` (`2.0x-2.3x`) ([full breakdown ->](https://bunqueue.dev/guide/bullmq-benchmark/)).
- **Tail latency, 1M-job RAM & native AOT:** bunqueue leads in-memory `p99` at `1K/s` (`1.23` vs `1.43 ms`) and `10K/s` (`3.29` vs `4.65 ms`), cuts 1M-job broker RSS to **`855 MiB`** in memory and **`973 MiB`** durable SQLite (down `22.7%` and `19.2%` vs `v2.9.28`, against Redis `624-627 MiB`), and with native Bun 1.5 AOT cuts peak server RSS by **`-30.0%`**, idle CPU by **`-66.7%`**, and boot latency **`4.2x`** (`11.7 ms`).
- **Embedded, SQLite, PostgreSQL & Workflows:** 1M in-memory batch push reaches **`1,024,590 jobs/s`** (`324,570 jobs/s` full worker drain, `1M/1M` verified) and Ryzen 9 9950X3D medians reach **186,384 jobs/s** embedded SQLite `addBulk`, **158,779 jobs/s** TCP `PUSHB`, and **3,187 wf/s** TCP linear workflows ([all benchmarks ->](https://bunqueue.dev/guide/benchmarks/)).

---

## Documentation & Links

- **[bunqueue.dev](https://bunqueue.dev/)**: [AI & GPU Queues](https://bunqueue.dev/guide/ai-gpu-queues/) · [Live SSE Streaming](https://bunqueue.dev/guide/streaming/) · [Quick Start](https://bunqueue.dev/guide/quickstart/) · [Queue](https://bunqueue.dev/guide/queue/) · [Worker](https://bunqueue.dev/guide/worker/) · [Simple Mode](https://bunqueue.dev/guide/simple-mode/) · [Workflow Engine](https://bunqueue.dev/guide/workflow/) · [MCP Server](https://bunqueue.dev/guide/mcp/) · [CLI](https://bunqueue.dev/guide/cli/) · [`top`](https://bunqueue.dev/guide/top/) · [Deployment](https://bunqueue.dev/guide/deployment/) · [BullMQ Migration](https://bunqueue.dev/guide/migration/)
- **Learn**: [bunqueue Academy (free YouTube video course)](https://bunqueue.dev/academy/) · [Dashboard tour](https://www.youtube.com/watch?v=1bQRFXGClcc) · [Agent skill](skills/bunqueue/SKILL.md)
- **Project**: [Contributing](CONTRIBUTING.md) · [Security](SECURITY.md) · [Versioning](VERSIONING.md) · [Governance](GOVERNANCE.md) · [Disclaimer](DISCLAIMER.md)

## License

MIT, provided **as is, without warranty of any kind**. See [DISCLAIMER.md](DISCLAIMER.md).
