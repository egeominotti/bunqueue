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
  <strong>The MIT job queue and workflow backbone for AI agents, LLM APIs &amp; GPU fleets.</strong><br/>
  Weighted TPM rate limits, GPU capability tag routing, overflow tiers, live SSE token streaming, durable sagas, and 79 MCP tools — on SQLite WAL or PostgreSQL 17–19.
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
| **Multi-broker HA** | `docker compose -f docker-compose.postgres.yml up -d` *(from a repo clone)* | PostgreSQL 17–19 (`19.0` recommended) |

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

Add `dataPath: './jobs.db'` to `Queue` and `Worker` to persist jobs to a single SQLite file across restarts.

---

## 2. Server Mode (any language)

### Start the server

```bash
# Docker (amd64 & arm64 — variants: alpine, debian, slim, distroless)
docker run -d --name bunqueue \
  --restart unless-stopped \
  -p 127.0.0.1:6789:6789 \
  -p 127.0.0.1:6790:6790 \
  -v bunqueue-data:/app/data \
  egeominotti/bunqueue:2.9.26-alpine

curl --fail http://127.0.0.1:6790/health
```

Prefer no Docker? Install the verified single binary or run via Bun:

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
| **Node.js ≥ 20, Deno ≥ 2, Bun, Cloudflare Workers** | [`npm install bunqueue-client`](https://www.npmjs.com/package/bunqueue-client) |
| **Python ≥ 3.10** | [`pip install bunqueue-client`](https://pypi.org/project/bunqueue-client/) |
| **Go ≥ 1.26.5** | `go get github.com/egeominotti/bunqueue/sdk/go` |
| **Rust ≥ 1.85** | [`cargo add bunqueue-client`](https://crates.io/crates/bunqueue-client) |

All four SDKs share the same binary MessagePack TCP v3 protocol, `Queue` / `Worker` / atomic `FlowProducer` APIs, weighted TPM `weight`, capability `tags`, overflow `minWaitMs`/`minWaiting`, `job.stream()`, custom `WorkerOptions.name` / `job.processedBy`, and the **23-check conformance suite (`C01-C23`)** ([SDK guide →](https://bunqueue.dev/guide/sdks/)).

### Scale out with PostgreSQL 17–19

From a clone of this repository:

```bash
POSTGRES_PASSWORD='replace-me' \
  BUNQUEUE_POSTGRES_URL='postgres://bunqueue:replace-me@postgres:5432/bunqueue' \
  docker compose -f docker-compose.postgres.yml up --build -d
```

Starts active-active brokers against one PostgreSQL database with database-authoritative claims, fenced leases, and failover ([storage guide →](https://bunqueue.dev/guide/databases/) · [Docker & deployment →](https://bunqueue.dev/guide/deployment/)).

---

## Core features

Built-in under MIT for **AI/LLM/GPU workloads and general background jobs**:

- **Weighted TPM Rate Limiting (`weight`)**: enforce 64-bit Tokens-Per-Minute budgets per queue, per tenant group, and per worker without deadlocking oversize prompts ([rate limiting →](https://bunqueue.dev/guide/rate-limiting/#weighted-rate-limiting-tpm)).
- **Stateless GPU & Capability Routing (`tags`)**: run heterogeneous H100, A100, region, and warm-model workers on a single queue via `@>` ALL matching with strict intra-group FIFO and PostgreSQL v26 partial GIN indexing ([AI & GPU guide →](https://bunqueue.dev/guide/ai-gpu-queues/)).
- **Overflow & Spot Burst Tiers (`minWaitMs`, `minWaiting`)**: wake fallback or spot pools only when primary workers saturate ([worker guide →](https://bunqueue.dev/guide/worker/#capability-routing-and-overflow-predicates)).
- **Live Worker-to-Client SSE Streaming (`job.stream()`)**: stream LLM tokens directly from workers to SDKs or browsers (`GET /jobs/:id/stream`) with `Last-Event-ID` replay, retry monotonicity, and multi-broker PostgreSQL v27 fan-out ([streaming guide →](https://bunqueue.dev/guide/streaming/)).
- **Full Queue & Orchestration Core**: retries with jittered backoff, priorities, cron, fair FIFO groups & native batches (`QueuePro`/`WorkerPro`), atomic parent/child flows, DLQ, SQLite S3 backups, durable sagas, 79-tool MCP server, and BullMQ-compatible APIs ([migrate in minutes →](https://bunqueue.dev/guide/migration/)).

### Simple Mode (`Bunqueue` — Queue + Worker + routes + cron in one object)

```typescript
import { Bunqueue } from 'bunqueue/client';

const app = new Bunqueue<{ to?: string }, { ok: boolean }>('notifications', {
  embedded: true,
  routes: {
    'send-email': async (job) => {
      console.log('Sending to:', job.data.to);
      return { ok: true };
    },
    'daily-report': async () => ({ ok: true }),
  },
  concurrency: 10,
  retry: { maxAttempts: 5, strategy: 'jitter' },
});

await app.cron('daily-report', '0 9 * * *', {});
await app.add('send-email', { to: 'alice@example.com' });
```

### Workflow Engine (sagas, branching, human-in-the-loop)

```typescript
import { Workflow, Engine } from 'bunqueue/workflow';

const orderFlow = new Workflow('order-pipeline')
  .step('reserve', async () => inventory.reserve(), {
    compensate: async () => inventory.release(), // auto-rollback on downstream failure
  })
  .step('charge', async () => ({ txId: await payments.charge() }), {
    compensate: async () => payments.refund(),
  })
  .waitFor('manager-approval', { timeout: 86_400_000 })
  .step('confirm', async (ctx) => ({ txId: (ctx.steps['charge'] as { txId: string }).txId }));

const engine = new Engine({ embedded: true });
engine.register(orderFlow);
const run = await engine.start('order-pipeline', { orderId: 'ORD-1' });
await engine.signal(run.id, 'manager-approval', { approved: true });
```

### Built-in MCP Server (AI agents)

Ships with **79 primary tools** (+ 3 optional workflow tools, 5 resources, 3 prompts) over stdio or Streamable HTTP:

```bash
bun add bunqueue @modelcontextprotocol/sdk
claude mcp add bunqueue -e BUNQUEUE_MCP_PROFILE=agent -- bunx --package=bunqueue bunqueue-mcp
```

### Live Monitoring & Diagnostics

```bash
bunqueue top                     # live terminal TUI (queues, jobs, DLQ, workers, workflows)
bunqueue doctor --deep           # check config, TCP, host limits, SQLite, PostgreSQL >=17, systemd
bunx bunqueue-dashboard          # web UI (beta) — live demo: https://egeominotti.github.io/bunqueue-dashboard/
```

---

## Performance

Medians on native Ryzen 9 9950X3D (Bun 1.3.14, repeated fresh processes — [methodology & full report →](https://bunqueue.dev/guide/benchmarks/)):

| Workload | Mode | Median | Persistence |
| --- | --- | ---: | --- |
| Internal batched push (1M jobs) | Embedded | 729,395 jobs/sec | In-memory |
| Public `addBulk` (50K cell) | Embedded | 186,384 jobs/sec | On-disk SQLite |
| TCP `PUSHB` (50K sample) | Server | 158,779 jobs/sec | On-disk SQLite |
| No-work worker drain (concurrency 50) | Server | 17,256 jobs/sec | Full pull/process/ACK |
| Linear Workflow Engine (3 nodes) | Embedded / TCP | 2,700 / 3,187 wf/sec | SQLite |

*These operations do different work; the internal in-memory push result is not an SQLite or public-API claim.*

### Head-to-Head vs BullMQ 6.7.12 + Redis 8.10.2

Dedicated AMD Ryzen 9 9950X (1:1 pinned Zen 5 CCDs, 5 measured runs + 1 warm-up, exact-once delivery verified; [interactive isometric report & raw data →](https://bunqueue.dev/guide/bullmq-benchmark/)):

| Scenario (In-Memory, 5 reps) | bunqueue 2.9.26 | BullMQ 6.7.12 (best Node/Bun) | Advantage |
| --- | ---: | ---: | ---: |
| Bulk add (`100/call`) | **250,857 jobs/s** | 64,887 jobs/s (Bun) | **3.87x faster** |
| Concurrent add (`64 in flight`) | **265,062 jobs/s** | 92,213 jobs/s (Bun) | **2.87x faster** |
| Backlog drain (`4 / 8 workers`) | **82,910 / 82,906 jobs/s** | 48,585 / 46,356 jobs/s | **1.71x–1.79x faster** |
| Pickup latency `p50` (`1K / 10K jobs/s`) | **0.66 / 0.87 ms** | 0.73 / 1.07 ms (Bun) | **1.11x–1.24x lower** |
| Delayed job lateness (`p50 / p99`) | **3.56 / 13.1 ms** | 42.5 / 85.8 ms | **11.95x / 6.53x tighter** |
| Retries (`fail 2x -> pass`) | **13,279 jobs/s** | 7,115 jobs/s (Bun) | **1.87x faster** |

*Honest trade-offs (measured on `v2.9.26`):* in durable disk mode (SQLite WAL vs Redis AOF `appendfsync everysec`), Redis AOF drains backlogs 11.5x–13.1x faster (37.0K–38.4K vs 2.9K–3.3K jobs/s) because it syncs sequentially once per second rather than committing SQLite rows; BullMQ led `p99` pickup tails at 5K–10K/s; and Redis used less RAM at 1M queued jobs (`578–586 MiB` vs `v2.9.26` `2,392–2,473 MiB`). **Post-`v2.9.26` RAM & GC update (`main`, commit `0def20f6`, native macOS Bun 1.4.5 before vs after):** `CompactJob`, parallel-column `PriorityHeapStorage`, 128-entry `Float64Array` `TemporalIndex` chunks, and frozen `JobLocation` flyweights cut 1M-job RSS by **-60.5%** (`1,965.5 -> 775.9 MiB`, **`784 B/job`**), heap objects by **-79.7%** (`25.04 -> 5.08/job`), TCP 10k/s `p99` pickup latency by **-64.6%** (`70.73 -> 25.02 ms`), and boosted 1M bulk push **+24.7%** (`1.19M -> 1.48M jobs/s`) with zero logic changes ([full isometric deep dive →](https://bunqueue.dev/blog/cutting-memory-footprint-60-percent/)). Scale bunqueue horizontally on [PostgreSQL 17–19](https://bunqueue.dev/guide/databases/) when you outgrow single-file SQLite.

---

## Documentation & Links

- **[bunqueue.dev](https://bunqueue.dev/)**: [AI & GPU Queues](https://bunqueue.dev/guide/ai-gpu-queues/) · [Live SSE Streaming](https://bunqueue.dev/guide/streaming/) · [Quick Start](https://bunqueue.dev/guide/quickstart/) · [Queue](https://bunqueue.dev/guide/queue/) · [Worker](https://bunqueue.dev/guide/worker/) · [Simple Mode](https://bunqueue.dev/guide/simple-mode/) · [Workflow Engine](https://bunqueue.dev/guide/workflow/) · [MCP Server](https://bunqueue.dev/guide/mcp/) · [CLI](https://bunqueue.dev/guide/cli/) · [`top`](https://bunqueue.dev/guide/top/) · [Deployment](https://bunqueue.dev/guide/deployment/) · [BullMQ Migration](https://bunqueue.dev/guide/migration/)
- **Learn**: [bunqueue Academy (free YouTube video course)](https://bunqueue.dev/academy/) · [Dashboard tour](https://www.youtube.com/watch?v=1bQRFXGClcc) · [Agent skill](skills/bunqueue/SKILL.md)
- **Project**: [Contributing](CONTRIBUTING.md) · [Security](SECURITY.md) · [Versioning](VERSIONING.md) · [Governance](GOVERNANCE.md) · [Disclaimer](DISCLAIMER.md)

## License

MIT — provided **as is, without warranty of any kind**. See [DISCLAIMER.md](DISCLAIMER.md).
