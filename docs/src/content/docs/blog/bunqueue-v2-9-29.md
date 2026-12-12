---
title: "bunqueue v2.9.29"
description: "SandboxedWorker process isolation GA, 100% BullMQ v5 parity across 4 SDKs, zero-decode MessagePack, +44.5% SQLite WAL drain, and Omega Certification."
head:
  - tag: meta
    attrs:
      property: og:image
      content: https://bunqueue.dev/og/blog/bunqueue-v2-9-29.png
  - tag: meta
    attrs:
      property: og:type
      content: article
  - tag: meta
    attrs:
      property: article:published_time
      content: "2026-12-12"
---

<div class="bq-wrap bq-hero">
  <span class="bq-eyebrow">blog · release</span>
  <h1 class="bq-hero-h1 bq-bench-h1">bunqueue <em>v2.9.29</em></h1>
  <p class="bq-hero-sub">SandboxedWorker promoted to GA with OS child-process isolation and hard RSS watchdogs, 100% BullMQ v5 parity across Core, PostgreSQL HA, and all 4 official SDKs (C24-C26), +44.5% SQLite WAL drain, zero-decode TCP job.data pass-through cutting broker RSS by 48.6%, and the 8-Act Omega Certification Suite.</p>
</div>

<p class="bq-release-byline"><img src="https://github.com/egeominotti.png?size=64" alt="" width="28" height="28" loading="lazy" /> <a class="bq-release-author" href="https://github.com/egeominotti">egeominotti</a></p>

bunqueue v2.9.29 includes 15 commits since v2.9.28 with zero breaking API changes and zero schema migrations. Every observable behavior change and rollback caveat is listed in [Before you upgrade](#before-you-upgrade).

#### To install bunqueue v2.9.29

```bash title="curl"
curl -fsSL https://bunqueue.dev/install.sh | sh -s -- --version 2.9.29
```

```powershell title="powershell"
$env:BUNQUEUE_VERSION="2.9.29"; irm https://bunqueue.dev/install.ps1 | iex
```

```bash title="bun"
bun add bunqueue@2.9.29
```

```bash title="npm"
npm install bunqueue@2.9.29
```

```bash title="docker"
TAG=2.9.29
docker run -p 6789:6789 -p 6790:6790 ghcr.io/egeominotti/bunqueue:$TAG
```

#### To upgrade bunqueue

```bash
bun add bunqueue@latest
```

## Production-grade SandboxedWorker GA and 100% BullMQ v5 parity

### OS child-process isolation, hard RSS watchdogs, and full IPC RPC

`SandboxedWorker` is now generally available and no longer marked Experimental. Default `isolation` stays `'thread'`, while opt-in `isolation: 'process'` (`SandboxedIsolationMode = 'thread' | 'process'`) spawns OS child processes via lazy `node:child_process` `fork()` (`serialization: 'advanced'`), strips `--inspect*`, `--debug-port*`, and `--input-type` from `execArgv`, enforces hard OS RSS `maxMemory` watchdogs via Linux `/proc/<pid>/status` `VmRSS:` and macOS async `ps` (`SIGKILL` on breach), escalates `SIGTERM -> SIGKILL` after `killGraceMs`, and cleans up all child processes on `process.once('exit')` with zero orphans.

On the hot path, `SandboxedWorker` removes the `pollInterval` throughput ceiling by waking the pull loop immediately on slot release and `onReady`, pulls multi-slot batches with `PULLB`, coalesces completions through TCP `AckBatcher` (`ACKB`), registers with the broker via `RegisterWorker`/`Heartbeat`/`UnregisterWorker`, and subscribes to `stalled` events. Bidirectional IPC RPC now exposes the full BullMQ `Job` surface inside isolated processors (`updateProgress`, `stream`, `updateData`, `extendLock`, `getState`, `getChildrenValues`, `moveTo*`, `discard`, `changeDelay`, `changePriority`, `promote`, `remove`, `retry`, `clearLogs`), supports `{ signal: AbortSignal }` with `cancelJob()`/`cancelAllJobs()` and `ObservableLike` return values, routes `UnrecoverableError`/`DelayedError`/`RateLimitError`/`WaitingError`/`WaitingChildrenError` across IPC without calling `FAIL`, and supports dynamic `concurrency`, `pause`/`resume`, `limiter`, and `group` control.

```ts title="sandboxed-process-worker.ts"
import { SandboxedWorker } from 'bunqueue/client';

const worker = new SandboxedWorker('media-pipeline', {
  processor: new URL('./transcode.processor.ts', import.meta.url),
  isolation: 'process',
  concurrency: 4,
  maxMemory: 256,
  killGraceMs: 5000,
  lockDuration: 30_000,
});

worker.on('lockRenewalFailed', (jobIds) => {
  console.warn('Lost lease for jobs:', jobIds);
});

await worker.start();
```

### Complete BullMQ v5 parity across Core, PostgreSQL HA, and all 4 SDKs (`C24-C26`)

Every BullMQ v5 API gap across `Queue`, `Job`, `Worker`, `FlowProducer`, and `QueueEvents` is now closed with zero breaking changes across Memory, SQLite, PostgreSQL HA, TCP, HTTP, MCP, and all four official SDKs:

- **Lease-loss and control-flow parity (`#223`, `C24`):** Added optional `stale?: string[]` on `JobHeartbeatB`, delivery-generation-fenced `lockRenewalFailed(jobIds)` (TLA+/TLC verified in `WorkerLockRenewalFailed.tla`), `locksRenewed({ count, jobIds })`, `WorkerOptions.lockRenewTime`, `readonly id`, `paused`/`resumed`/`closing` events, and `WaitingError`/`WaitingChildrenError`/`Worker.RateLimitError()` interception across all 4 SDKs.
- **`KeepJobs` retention (`C25`):** Added `boolean | number | { age?, count?, limit? }` (`age` in seconds, default `limit = 1000`) for `removeOnComplete` and `removeOnFail` across Core, SQLite, PostgreSQL HA (with peer convergence outbox events), TCP, HTTP, Cron, MCP, Cloud, and all 4 SDKs.
- **Custom `backoffStrategy` and `BackoffOptions.jitter` (`C26`):** Added sync/async `WorkerOptions.settings.backoffStrategy(attemptsMade, type, err, job)` (`-1` unrecoverable, `0` immediate, positive ms via `FAIL.retryDelay`), `BackoffOptions.jitter` in `[0, 1]`, and custom `backoff.type` names across Core, PostgreSQL HA, TCP/HTTP/MCP, and all 4 SDKs.
- **Runtime `class Job`, 3 generics, `Queue extends EventEmitter`, and `Worker` overloads:** Exported runtime `class Job<T, R, N>` (`instanceof Job === true`, `Job.PRIORITY_LIMIT`, `fromId`, `fromJSON`, `create`, `createBulk`, `addJobLog`), added optional 3rd generic `<T, R, N>` across client classes, made `Queue` extend `EventEmitter`, and added `Worker(name, null | string | URL, opts)` manual and pooled-sandbox overloads.
- **Dynamic active-parent children, `keepLastIfActive`, `FlowProducer` root dedup, and `QueueEventsProducer`:** Exported `MetricsTime`, `Backoffs`, and `QueueEventsProducer`; added variadic `getJobCounts`/`getJobCountsAsync`, `getJobCountByTypes`, positional `getJobs`/`getJobsAsync`, `exportPrometheusMetrics`, active-parent `{ parent: { id, queue } }` + atomic `moveToWaitingChildren`, durable `DeduplicationOptions.keepLastIfActive`, `FlowProducerOptions` + atomic root deduplication/debounce, and `QueueEvents` `autorun`/`run`/`${event}:${jobId}`/custom events.

```ts title="bullmq-parity.ts"
import { Job, Queue, Worker } from 'bunqueue/client';

const queue = new Queue<{ url: string }, { ok: boolean }, 'webhook'>('webhooks', {
  defaultJobOptions: {
    attempts: 5,
    backoff: { type: 'rate-limit-aware', delay: 1000, jitter: 0.25 },
    removeOnComplete: { age: 3600, count: 1000 },
    removeOnFail: { age: 86_400, count: 5000 },
  },
});

const worker = new Worker<{ url: string }, { ok: boolean }, 'webhook'>(
  'webhooks',
  async (job) => {
    console.assert(job instanceof Job);
    return { ok: true };
  },
  {
    lockRenewTime: 10_000,
    settings: {
      backoffStrategy: (attemptsMade, type) =>
        type === 'rate-limit-aware' ? attemptsMade * 2000 : 1000,
    },
  }
);
```

<figure class="bqd not-content k8s-iso">
<div class="k8s-iso-head">
<span class="k8s-iso-eyebrow">Sandboxed GA, Zero-Decode &amp; 4-SDK Throughput</span>
<p class="k8s-iso-title">SQLite WAL ACKB Batching, RawMsgpack Pass-Through &amp; Polyglot SDK Drain Gains</p>
</div>
<div class="k8s-iso-body">
<svg class="k8s-iso-svg" viewBox="0 0 760 340" role="img" aria-labelledby="v2929-iso-perf-title">
<title id="v2929-iso-perf-title">2.5D isometric architecture of SandboxedWorker process isolation, zero-decode MessagePack pass-through, batched SQLite WAL ACKB commits, and 4-SDK drain gains in bunqueue v2.9.29</title>
<rect x="12" y="12" width="362" height="316" rx="12" fill="var(--bqd-panel)" stroke="var(--bqd-line)" stroke-width="1.2" />
<text x="28" y="34" fill="var(--bqd-tone-emerald)" font-size="9.4" font-weight="740" class="k8s-iso-mono">A · ZERO-DECODE &amp; BATCHED SQLITE WAL</text>
<g stroke-width="1.2">
<polygon points="88,76 134,92 88,108 42,92" class="iso-top-teal" />
<polygon points="42,92 88,108 88,126 42,110" class="iso-left-teal" />
<polygon points="88,108 134,92 134,110 88,126" class="iso-right-teal" />
<text x="88" y="95" text-anchor="middle" fill="var(--bqd-ink)" font-size="8.2" font-weight="740">RawMsgpack</text>
<polygon points="193,76 239,92 193,108 147,92" class="iso-top-indigo" />
<polygon points="147,92 193,108 193,126 147,110" class="iso-left-indigo" />
<polygon points="193,108 239,92 239,110 193,126" class="iso-right-indigo" />
<text x="193" y="95" text-anchor="middle" fill="var(--bqd-ink)" font-size="8.2" font-weight="740">Batch ACKB</text>
<polygon points="298,76 344,92 298,108 252,92" class="iso-top-pink" />
<polygon points="252,92 298,108 298,126 252,110" class="iso-left-pink" />
<polygon points="298,108 344,92 344,110 298,126" class="iso-right-pink" />
<text x="298" y="95" text-anchor="middle" fill="var(--bqd-ink)" font-size="8.2" font-weight="740">Process GA</text>
<path d="M 136 94 L 145 94" class="iso-flow" stroke="var(--bqd-tone-emerald)" />
<path d="M 241 94 L 250 94" class="iso-flow" stroke="var(--bqd-tone-indigo)" />
</g>
<text x="28" y="154" fill="var(--bqd-ink)" font-size="10" font-weight="660">SQLite WAL 20K Drain (19,343 -&gt; 27,956 /s)</text>
<text x="358" y="154" text-anchor="end" fill="var(--bqd-tone-emerald)" font-size="10" font-weight="740" class="k8s-iso-mono">+44.5%</text>
<rect x="28" y="161" width="330" height="8" rx="4" fill="var(--bqd-line)" />
<rect x="28" y="161" width="278" height="8" rx="4" fill="var(--bqd-tone-emerald)" />
<text x="28" y="192" fill="var(--bqd-ink)" font-size="10" font-weight="660">2KB JSON addBulk (92,080 -&gt; 155,464 /s)</text>
<text x="358" y="192" text-anchor="end" fill="var(--bqd-tone-emerald)" font-size="10" font-weight="740" class="k8s-iso-mono">+68.8%</text>
<rect x="28" y="199" width="330" height="8" rx="4" fill="var(--bqd-line)" />
<rect x="28" y="199" width="302" height="8" rx="4" fill="var(--bqd-tone-emerald)" />
<text x="28" y="230" fill="var(--bqd-ink)" font-size="10" font-weight="660">100K 2KB Broker RSS (598.81 -&gt; 307.91 MiB)</text>
<text x="358" y="230" text-anchor="end" fill="var(--bqd-tone-indigo)" font-size="10" font-weight="740" class="k8s-iso-mono">-48.6%</text>
<rect x="28" y="237" width="330" height="8" rx="4" fill="var(--bqd-line)" />
<rect x="28" y="237" width="170" height="8" rx="4" fill="var(--bqd-tone-indigo)" />
<text x="28" y="268" fill="var(--bqd-ink)" font-size="10" font-weight="660">Live JSC Objects (10,135,574 -&gt; 435,595)</text>
<text x="358" y="268" text-anchor="end" fill="var(--bqd-tone-pink)" font-size="10" font-weight="740" class="k8s-iso-mono">-95.7%</text>
<rect x="28" y="275" width="330" height="8" rx="4" fill="var(--bqd-line)" />
<rect x="28" y="275" width="320" height="8" rx="4" fill="var(--bqd-tone-pink)" />
<text x="28" y="308" fill="var(--bqd-muted)" font-size="8.6" class="k8s-iso-mono">0 schema migrations · 0 breaking API changes</text>
<rect x="386" y="12" width="362" height="316" rx="12" fill="var(--bqd-panel)" stroke="var(--bqd-line)" stroke-width="1.2" />
<text x="402" y="34" fill="var(--bqd-tone-indigo)" font-size="9.4" font-weight="740" class="k8s-iso-mono">B · 4-SDK DRAIN &amp; OMEGA CERTIFICATION</text>
<g stroke-width="1.2">
<polygon points="462,76 508,92 462,108 416,92" class="iso-top-teal" />
<polygon points="416,92 462,108 462,126 416,110" class="iso-left-teal" />
<polygon points="462,108 508,92 508,110 462,126" class="iso-right-teal" />
<text x="462" y="95" text-anchor="middle" fill="var(--bqd-ink)" font-size="8.4" font-weight="740">C24-C26</text>
<polygon points="567,76 613,92 567,108 521,92" class="iso-top-indigo" />
<polygon points="521,92 567,108 567,126 521,110" class="iso-left-indigo" />
<polygon points="567,108 613,92 613,110 567,126" class="iso-right-indigo" />
<text x="567" y="95" text-anchor="middle" fill="var(--bqd-ink)" font-size="8.4" font-weight="740">4 SDKs</text>
<polygon points="672,76 718,92 672,108 626,92" class="iso-top-pink" />
<polygon points="626,92 672,108 672,126 626,110" class="iso-left-pink" />
<polygon points="672,108 718,92 718,110 672,126" class="iso-right-pink" />
<text x="672" y="95" text-anchor="middle" fill="var(--bqd-ink)" font-size="8.4" font-weight="740">Omega 8/8</text>
<path d="M 510 94 L 519 94" class="iso-flow" stroke="var(--bqd-tone-emerald)" />
<path d="M 615 94 L 624 94" class="iso-flow" stroke="var(--bqd-tone-indigo)" />
</g>
<text x="402" y="154" fill="var(--bqd-ink)" font-size="10" font-weight="660">Node.js SDK Drain (13,833 -&gt; 18,807 /s)</text>
<text x="732" y="154" text-anchor="end" fill="var(--bqd-tone-emerald)" font-size="10" font-weight="740" class="k8s-iso-mono">+36.0%</text>
<rect x="402" y="161" width="330" height="8" rx="4" fill="var(--bqd-line)" />
<rect x="402" y="161" width="286" height="8" rx="4" fill="var(--bqd-tone-emerald)" />
<text x="402" y="192" fill="var(--bqd-ink)" font-size="10" font-weight="660">Go SDK Drain (13,467 -&gt; 18,275 /s)</text>
<text x="732" y="192" text-anchor="end" fill="var(--bqd-tone-emerald)" font-size="10" font-weight="740" class="k8s-iso-mono">+35.7%</text>
<rect x="402" y="199" width="330" height="8" rx="4" fill="var(--bqd-line)" />
<rect x="402" y="199" width="282" height="8" rx="4" fill="var(--bqd-tone-emerald)" />
<text x="402" y="230" fill="var(--bqd-ink)" font-size="10" font-weight="660">Rust --release Drain (6,806 -&gt; 8,986 /s)</text>
<text x="732" y="230" text-anchor="end" fill="var(--bqd-tone-indigo)" font-size="10" font-weight="740" class="k8s-iso-mono">+32.0%</text>
<rect x="402" y="237" width="330" height="8" rx="4" fill="var(--bqd-line)" />
<rect x="402" y="237" width="256" height="8" rx="4" fill="var(--bqd-tone-indigo)" />
<text x="402" y="268" fill="var(--bqd-ink)" font-size="10" font-weight="660">Python ack_batch Drain (5,709 -&gt; 7,159 /s)</text>
<text x="732" y="268" text-anchor="end" fill="var(--bqd-tone-pink)" font-size="10" font-weight="740" class="k8s-iso-mono">+25.4%</text>
<rect x="402" y="275" width="330" height="8" rx="4" fill="var(--bqd-line)" />
<rect x="402" y="275" width="218" height="8" rx="4" fill="var(--bqd-tone-pink)" />
<text x="402" y="308" fill="var(--bqd-muted)" font-size="8.6" class="k8s-iso-mono">8/8 Proxmox Omega PASS · 0 orphan processes</text>
</svg>
</div>
<figcaption class="k8s-iso-caption"><strong>Faster storage, lighter memory, faster SDKs:</strong> batched SQLite WAL ACKB commits, zero-decode MessagePack pass-through, and targeted Rust, Go, Python, and TypeScript SDK fixes lift end-to-end throughput together.</figcaption>
</figure>

## Performance: +44.5% SQLite WAL drain and zero-decode MessagePack pass-through

### Batched SQLite WAL `ACKB` commits, lazy Worker aborts, and 4-SDK hot-path fixes

`DependencyCompletionStore` now pre-compiles `db.transaction()` wrappers and exposes `commitRemovedCompletionsBatch()` so `ACKB` immediate-removal and `KeepJobs` pruned batches commit in one SQLite WAL transaction with a single `pruneThrough` pass. `markActiveBatch` and `markCompletedBatch` also pre-compile their transactions with a cached `UPDATE_JOB_STATE_WITH_OPTIONS_SQL` prepared statement. On the TypeScript client, `LazyAbortHandle` and `DeliveryAbortRegistry` avoid allocating native `AbortController` and per-job `Set` instances whenever `ctx.signal` is unused.

Across the polyglot SDKs, three profiling-driven hot-path fixes landed in the same pass: the Rust SDK `AckBatcher` removes its condvar thundering herd (`-41.8%` kernel sys time, `-37.2%` context switches), the Go SDK `jsSafeFast` eliminates redundant safe-integer map cloning (`jsSafeMapStringAny` `13.0 MB -> 0 MB`, `-13.8%` total allocations), and the Python SDK `decode_frame()` delegates UTF-8 validation directly to C `msgpack.unpackb(raw=False)` (`-1.31M` calls, `-39.6%` validator CPU).

On Proxmox Debian 13 KVM (Bun `1.4.5`, same host BEFORE vs AFTER):

| Proxmox Debian 13 Workload | Before | After | Delta |
| --- | ---: | ---: | ---: |
| SQLite WAL 20k drain | `19,343 jobs/s` | **`27,956 jobs/s`** | **`+44.5%`** |
| TypeScript native drain | `15,677 jobs/s` | **`21,027 jobs/s`** | **`+34.1%`** |
| `bunqueue-client` Bun drain | `15,913 jobs/s` | **`21,345 jobs/s`** | **`+34.1%`** |
| `bunqueue-client` Node.js drain | `13,833 jobs/s` | **`18,807 jobs/s`** | **`+36.0%`** (`-16.3%` RSS) |
| Go SDK drain | `13,467 jobs/s` | **`18,275 jobs/s`** | **`+35.7%`** |
| Python `ack_batch` drain | `5,709 jobs/s` | **`7,159 jobs/s`** | **`+25.4%`** |
| Rust `--release` drain | `6,806 jobs/s` | **`8,986 jobs/s`** | **`+32.0%`** (bulk `+16.8%` to `162,550 jobs/s`) |

### Zero-decode TCP `job.data` pass-through and zero-copy framing

The native MessagePack codec removes `DataView` from encoder slabs, raises the initial slab to `64 KiB` with module-cached `Buffer.prototype.utf8Write`, extends inline ASCII encoding to `<= 64` chars (`str8`), replaces per-frame decoder `new DataView` with native `Buffer.read*BE`, upgrades the fixstr key cache to 2048x2-way set-associative with inline `fixstr` map keys and `latin1` `5..64`-byte ASCII decode, and switches inbound TCP reads to zero-copy `FrameParser.forEachFrame`.

For pure JSON-safe TCP `PUSH` and `PUSHB` payloads up to `1.4 MB`, a flat iterative scanner (`tryScanJsonSafeMsgpack`) validates raw MessagePack bytes and passes them through via lazy `CompactJob._rawData`, writing bytes straight to SQLite BLOBs and outgoing wire frames without allocating intermediate JS object graphs.

On native macOS (Bun `1.4.5`, 5-run median, base `be1ca7cf`):

| Native macOS Workload | Before | After | Delta |
| --- | ---: | ---: | ---: |
| TCP in-memory 2KB nested JSON `addBulk` | `92,080 jobs/s` | **`155,464 jobs/s`** | **`+68.8%`** |
| TCP in-memory 2KB 64-concurrent | `105,221 jobs/s` | **`168,550 jobs/s`** | **`+60.2%`** |
| TCP in-memory 2KB 4-worker drain | `67,341 jobs/s` | **`79,142 jobs/s`** | **`+17.5%`** |
| TCP in-memory 100B `addBulk` | `328,579 jobs/s` | **`369,239 jobs/s`** | **`+12.4%`** |
| TCP in-memory 100B 4-worker drain | `118,587 jobs/s` | **`123,266 jobs/s`** | **`+3.9%`** |
| SQLite WAL 2KB `addBulk` | `47,310 jobs/s` | **`68,819 jobs/s`** | **`+45.5%`** |
| SQLite WAL 100B `addBulk` | `108,811 jobs/s` | **`115,758 jobs/s`** | **`+6.4%`** |
| SQLite WAL 2KB 4-worker drain | `10,203 jobs/s` | **`10,679 jobs/s`** | **`+4.7%`** |
| SDK 2KB `PUSHB` micro-encode | `481,020 jobs/s` | **`595,882 jobs/s`** | **`+23.9%`** |
| 100K queued 2KB JSON push rate | `114,101 jobs/s` | **`209,119 jobs/s`** | **`+83.3%`** |
| 100K queued 2KB JSON broker RSS | `598.81 MiB` | **`307.91 MiB`** | **`-48.6%`** |
| 100K queued 2KB JSON JSC Heap | `401.66 MiB` | **`225.27 MiB`** | **`-43.9%`** |
| 100K queued 2KB JSON live JSC objects | `10,135,574` | **`435,595`** | **`-95.7%` (`23.3x` fewer)** |
| 250K queued 100B push rate | `618,480 jobs/s` | **`776,863 jobs/s`** | **`+25.6%`** |
| 250K queued 100B broker RSS | `284.67 MiB` | **`247.78 MiB`** | **`-13.0%`** |

## Other improvements

- **8-Act Bunqueue Omega Certification Suite (`scripts/omega/`, `scripts/proxmox-omega.sh`, `bun run test:omega`, `bun run test:omega:proxmox`, `.agents/skills/bunqueue-omega-certification/`):** Added a modular zero-mock end-to-end certification suite and companion Agent Skill covering a 4-language cryptographic polyglot relay (`Go` + `Node.js` -> `Python` -> `Rust --release` -> `Bun SandboxedWorker(process)` verifying `300/300` SHA-256+FNV-1a chains and `10/10` untouched decoys on dynamic ports and isolated temp crates), mid-flight broker `SIGKILL` + cold SQLite WAL restart with exact 1,000-tx ledger sum conservation (`499,500`), hostile `SandboxedWorker(process)` chaos (OOM RSS kill, hang timeout, `SIGKILL`, zero-retry `DataCloneError`/`UnrecoverableError`, zero-attempt-burn `DelayedError`, live `Observable` `cancelJob()`), full BullMQ parity, HTTP/SSE/WS/HMAC-SHA256 webhooks/Prometheus/Dashboard/live zero-drop TLS certificate rotation/Edge `Forwarder`, Workflow DSL + Saga + `AgentJournal` exact-once + MCP Streamable HTTP + CLI, 2-broker active-active PostgreSQL `19.0` HA with live Broker A `SIGKILL` failover (`300/300` jobs + `10/10` flows + `10/10` PG workflows), and zero-leak collection (all 15 counters) + `ORPHAN_PROCS=0` verification. Verified 8/8 PASS on a clean disposable Debian 13 Proxmox KVM VM (`DESTROY_CODES=0`).
- **Updated `bunqueue vs BullMQ` showcase and homepage hero proof cards:** Exported the Debian 13 Proxmox KVM `v2.9.28` zero-dep benchmark suite into `docs/src/data/benchmark-vs-bullmq.json`, fixed the inverted `BenchScorecard.astro` conditional copy when bunqueue leads `latency-10k-p99`, updated benchmark guides and `README.md`, and rewrote the four homepage hero proof cards in plain developer language (`308.9K/s` bulk queuing `4.9x faster`, `0.69 ms` worker pickup delay `1.3x faster`, `2.9 ms vs 41 ms` delayed job accuracy `14x closer`, and `0 lost` across `345,990` crash-test jobs).
- **Prepared `bunqueue-client@0.2.6` TypeScript SDK release (`sdk/typescript/`):** Bumped `bunqueue-client` to `0.2.6`, dated `sdk/typescript/CHANGELOG.md` (`2026-12-11`), and refreshed `sdk/typescript/README.md` with zero-dep positioning, AI/LLM/GPU links, and live streaming examples.
- **Post-release `v2.9.28` metadata refresh:** Refreshed `docs/src/data/releaseMeta.json` after live npm, Docker, and GitHub Release publication of `v2.9.28`.

## Bugfixes

### Worker & PostgreSQL

- Fixed: `executeAckBatchRequest()` (`src/client/worker/ackOutcome.ts`) now omits `tokens` on lockless `ACKB` flushes (`useLocks: false`) when no delivery in the batch holds a non-empty lock token, preventing PostgreSQL brokers (`PostgresQueueManager.tokenFor`) from rejecting solo lockless `ACKB` batches with `Lock token required for job <id>`.
- Fixed: `SandboxedWorker` `sendHeartbeat()` now fences against `outcomeInFlight` and manual transitions so heartbeats racing an in-flight `ACK` or `moveTo*` transition no longer emit false `lockRenewalFailed` events while real lease loss during IPC drain is still detected.

### Logs & Retention

- Fixed: TCP `jobParser.ts` now parses structured `removeOnFail` policies returned from the broker alongside `removeOnComplete`, and `addPostgresJobLog` (`src/infrastructure/persistence/postgres/logs.ts`) deletes all job logs when `keepLogs: 0` instead of retaining 1 row.

## Before you upgrade

- **Zero breaking API changes, zero schema migrations, and zero new environment variables or CLI flags:** Core SQLite stays on `SCHEMA_VERSION = 38`, PostgreSQL stays on `POSTGRES_SCHEMA_VERSION = 28` (`POSTGRES_MIN_COMPATIBLE_SCHEMA_VERSION = 28`), Workflow SQLite stays on `v3`, and Workflow PostgreSQL stays on `v2`. Upgrading from `v2.9.28` requires no DDL migrations and works in place.
- **Downgrade caveat for new structured `KeepJobs`, `keepLastIfActive`, and `backoff` options:** Structured `removeOnComplete`/`removeOnFail` policies, `deduplication.keepLastIfActive` buffered successors (`deduplicationNextJob`), `backoff.jitter`, and custom `backoff.type` names are persisted inside existing SQLite `extended_options` BLOBs and PostgreSQL `bunqueue_jobs.payload` blobs. If you downgrade to `v2.9.28` while jobs using those options are still in flight: on PostgreSQL, `v2.9.28` checks JS truthiness on `payload.removeOnComplete`/`removeOnFail` (positive numbers and objects delete immediately on finish; `0` keeps forever); on SQLite, `v2.9.28` ignores structured `extended_options` retention fields (degrading to `false` / keep forever); and on both backends, buffered `keepLastIfActive` successors are not enqueued after downgrade, `backoff.jitter` reverts to default jitter, and custom `backoff.type` names fall back to exponential backoff. Drain queues using the new options before rolling back to `v2.9.28`.
- **Stricter validation and BullMQ semantics for `removeOnComplete`, `removeOnFail`, `backoff`, and `FAIL.retryDelay`:** `removeOnComplete` and `removeOnFail` now validate `boolean | integer >= -1 | { age?, count?, limit? }` (`age` in seconds, default `limit = 1000`) across TCP (`PUSH`/`PUSHB`/`ACK`/`ACKB.removeOnCompletes`/`FAIL`), HTTP (`/queues/:q/jobs`, `/jobs/:id/ack`, `/jobs/ack-batch`, `/jobs/:id/fail`), Cron, MCP, `Worker`, and `SandboxedWorker`, rejecting invalid values (such as `-2`, floats, strings, or arrays) instead of coercing via `Boolean(...)`. Non-boolean values follow BullMQ v5 semantics (`0` and `{ count: 0 }` remove immediately; positive `N` keeps newest `N`; `-1` and `{}` keep all), and terminal stall-exhausted or lock-expired recoveries now honor `removeOnFail` instead of unconditionally moving jobs to the DLQ. `BackoffOptions` rejects array `backoff`, missing/empty `type`, and out-of-range `jitter` outside `[0, 1]` (omitted `jitter` keeps `v2.9.28` default jitter; `jitter: 0` is exact delay). `WorkerOptions.settings` throws `TypeError` for non-objects or non-function `backoffStrategy`, and `FAIL.retryDelay` rejects negative or non-finite values.
- **`SandboxedWorker` promoted to GA with upfront validation, wrapper hardening, and unrecoverable `DataCloneError`:** Default `isolation` remains `'thread'`; opt-in `isolation: 'process'` spawns OS child processes via lazy `node:child_process` `fork()` (stripping `--inspect*`/`--debug-port*`/`--input-type` from `execArgv`), enforces hard OS RSS `maxMemory` watchdogs (`SIGKILL` on breach), and escalates `SIGTERM -> SIGKILL` after `killGraceMs`. `new SandboxedWorker()` now validates `processor` (`string | file: URL`), `isolation`, `maxMemory`, `maxRestarts`, `memoryCheckInterval`, `killGraceMs`, `lockDuration`, and `KeepJobs` synchronously; wrapper files use `0o700` directories and atomic `O_EXCL` (`'wx'`, `0o600`) paths and verify `typeof default === 'function'` before `'ready'`; non-cloneable processor return values (`DataCloneError`) fail immediately as `unrecoverable` without retrying side effects; `maxRestarts` counts consecutive crashes (resets on healthy completion; timeouts respawn without burning crash budget); and `SandboxedWorker` now uses `PULLB`, TCP `AckBatcher` (`ACKB`), and broker `RegisterWorker`/`Heartbeat`/`UnregisterWorker`.
- **Job log trimming (`addJobLog`), inclusive `getJobLogs`, and control-flow/protocol refinements:** `addJobLog(..., keepLogs)` and TCP `AddLog` now reject negative or non-finite `keepLogs` and delete all logs when `keepLogs: 0` (including on PostgreSQL, which previously kept at least 1 entry). `Queue.getJobLogs(id, start = 0, end = -1, asc = true)` changes default `end` from `100` to `-1`, makes `end` inclusive in both embedded and TCP modes, honors negative `end` and `asc: false`, and returns total log `count` on TCP. `MoveToWaitingChildren` distinguishes `{ moved: false }` (children already completed) from `'Invalid lock token'` and `'Job is not active'`; `jobHeartbeat` rejects `token: ""` for tracked locks; `QueueEvents.waitUntilReady()` rejects with `'QueueEvents is closed'` after `close()`; `JobHeartbeatB` adds optional `stale?: string[]` only when renewals fail; `PublishEvent` is added for `QueueEventsProducer`; and pure JSON-safe TCP `PUSH`/`PUSHB` `job.data` `<= 1.4 MB` passes through via `RawMsgpackData` with transparent fallback for `> 1.4 MB` or non-JSON-safe types (`BigInt`, `bin`, `Date`/ext, non-string keys).

## Thanks to 1 contributor!

- [@egeominotti](https://github.com/egeominotti)

---

[← bunqueue v2.9.28](/blog/bunqueue-v2-9-28/) · [Release on GitHub](https://github.com/egeominotti/bunqueue/releases/tag/v2.9.29) · [Commits since v2.9.28](https://github.com/egeominotti/bunqueue/compare/v2.9.28...v2.9.29) · [Full changelog](/changelog/) · [All posts](/blog/)
