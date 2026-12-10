---
title: "bunqueue v2.9.27"
description: "60.5% less 1M-job RAM, 81.5% fewer npm files, weighted TPM rate limits, tag routing, live SSE streaming, worker names, and PostgreSQL HA v27."
head:
  - tag: meta
    attrs:
      property: og:image
      content: https://bunqueue.dev/og/blog/bunqueue-v2-9-27.png
  - tag: meta
    attrs:
      property: og:type
      content: article
  - tag: meta
    attrs:
      property: article:published_time
      content: "2026-12-10"
---

<div class="bq-wrap bq-hero">
  <span class="bq-eyebrow">blog · release</span>
  <h1 class="bq-hero-h1 bq-bench-h1">bunqueue <em>v2.9.27</em></h1>
  <p class="bq-hero-sub">60.5% less memory for 1M queued jobs, 81.5% fewer files in the npm package, faster SQLite WAL, TCP, Workflows, MCP HTTP, and 4-language SDK workers, plus weighted TPM rate limits, capability tag routing, live SSE streaming, overflow pull predicates, worker names, and PostgreSQL 17-19 HA schema v27.</p>
</div>

<p class="bq-release-byline"><img src="https://github.com/egeominotti.png?size=64" alt="" width="28" height="28" loading="lazy" /> <a class="bq-release-author" href="https://github.com/egeominotti">egeominotti</a></p>

bunqueue v2.9.27 includes 39 commits since v2.9.26 with zero breaking API changes. Every behavior change and the PostgreSQL `v22 -> v27` upgrade steps are listed in [Before you upgrade](#before-you-upgrade).

#### To install bunqueue v2.9.27

```bash title="curl"
curl -fsSL https://bunqueue.dev/install.sh | sh -s -- --version 2.9.27
```

```powershell title="powershell"
$env:BUNQUEUE_VERSION="2.9.27"; irm https://bunqueue.dev/install.ps1 | iex
```

```bash title="bun"
bun add bunqueue@2.9.27
```

```bash title="npm"
npm install bunqueue@2.9.27
```

```bash title="docker"
TAG=2.9.27
docker run -p 6789:6789 -p 6790:6790 ghcr.io/egeominotti/bunqueue:$TAG
```

#### To upgrade bunqueue

```bash
bun add bunqueue@latest
```

## 60.5% less memory for 1M queued jobs

Four internal data structures were redesigned without changing queue semantics: `CompactJob` keeps hot scheduling fields inline and shares unchanged defaults on its prototype, `PriorityHeapStorage` replaces per-job wrapper objects with parallel column arrays, `TemporalIndex` stores timestamps in 128-entry `Float64Array` chunks, and `JobLocation` reuses frozen flyweights for queue and DLQ entries.

With 1,000,000 queued jobs on native macOS (Bun 1.4.5), process RSS drops from `1,965.5 MiB` to `775.9 MiB` (`784 B/job`, `2.53x` less RAM), JS heap drops from `1,403.3 MiB` to `536.0 MiB` (`-61.8%`), and heap objects per job drop from `25.04` to `5.08` (`-79.7%`).

### 64.6% lower TCP p99 pickup latency

Fewer heap objects also cut GC pause pressure under load. At `10,000 jobs/s` over TCP, pickup `p95` drops from `36.30 ms` to `14.28 ms` (`-60.7%`), `p99` drops from `70.73 ms` to `25.02 ms` (`-64.6%`), and `p99.9` drops from `74.85 ms` to `39.30 ms` (`-47.5%`). 1M bulk push climbs from `1,188,427` to `1,482,418 jobs/s` (`+24.7%`), and draining 100K jobs from a 1M backlog climbs from `563,142` to `610,479 jobs/s` (`+8.4%`).

### 81.5% fewer files in the npm package

`build:lib` now bundles the public Bun entrypoints with code-split `Bun.build` and prunes internal `.d.ts` files unreachable from `package.json` `exports`, while keeping `dist/require-bun.js` hoisted first for the Node ESM guard and preserving readable stack traces.

Packed files drop from `1,924` to `355` (`39 .js`, `312 .d.ts`, plus 4 root files: `-81.5%`), on-disk `dist/` shrinks from `10.0 MB` to `3.8 MB` (`-62.0%`), unpacked size drops from `5.4 MB` to `3.01 MB` (`-44.3%`), and the `.tgz` tarball drops from `1.4 MB` to `711.1 kB` (`-49.2%`).

<figure class="bqd not-content k8s-iso">
<div class="k8s-iso-head">
<span class="k8s-iso-eyebrow">Memory, Latency &amp; Distribution Footprint</span>
<p class="k8s-iso-title">CompactJob 4-Pillar Memory Redesign &amp; Code-Split npm Package Compression</p>
</div>
<div class="k8s-iso-body">
<svg class="k8s-iso-svg" viewBox="0 0 760 364" role="img" aria-labelledby="v2927-iso-perf-title">
<title id="v2927-iso-perf-title">2.5D isometric comparison of bunqueue v2.9.27 1M-job memory, GC, pickup latency, leak elimination, and npm package footprint reductions</title>
<rect x="12" y="12" width="362" height="340" rx="12" fill="var(--bqd-panel)" stroke="var(--bqd-line)" stroke-width="1.2" />
<text x="28" y="34" fill="var(--bqd-tone-emerald)" font-size="9.4" font-weight="740" class="k8s-iso-mono">A · 1M QUEUED JOBS &amp; GC (NATIVE MACOS, BUN 1.4.5)</text>
<g stroke-width="1.2">
<polygon points="88,78 134,94 88,110 42,94" class="iso-top-teal" />
<polygon points="42,94 88,110 88,128 42,112" class="iso-left-teal" />
<polygon points="88,110 134,94 134,112 88,128" class="iso-right-teal" />
<text x="88" y="97" text-anchor="middle" fill="var(--bqd-ink)" font-size="8.8" font-weight="740">CompactJob</text>
<polygon points="193,78 239,94 193,110 147,94" class="iso-top-indigo" />
<polygon points="147,94 193,110 193,128 147,112" class="iso-left-indigo" />
<polygon points="193,110 239,94 239,112 193,128" class="iso-right-indigo" />
<text x="193" y="97" text-anchor="middle" fill="var(--bqd-ink)" font-size="8.6" font-weight="740">Col Heap</text>
<polygon points="298,78 344,94 298,110 252,94" class="iso-top-pink" />
<polygon points="252,94 298,110 298,128 252,112" class="iso-left-pink" />
<polygon points="298,110 344,94 344,112 298,128" class="iso-right-pink" />
<text x="298" y="97" text-anchor="middle" fill="var(--bqd-ink)" font-size="8.4" font-weight="740">F64 Chunk</text>
<path d="M 136 96 L 145 96" class="iso-flow" stroke="var(--bqd-tone-emerald)" />
<path d="M 241 96 L 250 96" class="iso-flow" stroke="var(--bqd-tone-indigo)" />
</g>
<text x="28" y="156" fill="var(--bqd-ink)" font-size="10" font-weight="660">1M Jobs RSS (1,965.5 -&gt; 775.9 MiB)</text>
<text x="358" y="156" text-anchor="end" fill="var(--bqd-tone-emerald)" font-size="10" font-weight="740" class="k8s-iso-mono">-60.5%</text>
<rect x="28" y="163" width="330" height="8" rx="4" fill="var(--bqd-line)" />
<rect x="28" y="163" width="130" height="8" rx="4" fill="var(--bqd-tone-emerald)" />
<text x="28" y="196" fill="var(--bqd-ink)" font-size="10" font-weight="660">JS Heap (1,403.3 -&gt; 536.0 MiB)</text>
<text x="358" y="196" text-anchor="end" fill="var(--bqd-tone-emerald)" font-size="10" font-weight="740" class="k8s-iso-mono">-61.8%</text>
<rect x="28" y="203" width="330" height="8" rx="4" fill="var(--bqd-line)" />
<rect x="28" y="203" width="126" height="8" rx="4" fill="var(--bqd-tone-emerald)" />
<text x="28" y="236" fill="var(--bqd-ink)" font-size="10" font-weight="660">Heap Objects / Job (25.04 -&gt; 5.08)</text>
<text x="358" y="236" text-anchor="end" fill="var(--bqd-tone-indigo)" font-size="10" font-weight="740" class="k8s-iso-mono">-79.7%</text>
<rect x="28" y="243" width="330" height="8" rx="4" fill="var(--bqd-line)" />
<rect x="28" y="243" width="67" height="8" rx="4" fill="var(--bqd-tone-indigo)" />
<text x="28" y="276" fill="var(--bqd-ink)" font-size="10" font-weight="660">TCP 10k/s p99 Pickup (70.73 -&gt; 25.02 ms)</text>
<text x="358" y="276" text-anchor="end" fill="var(--bqd-tone-pink)" font-size="10" font-weight="740" class="k8s-iso-mono">-64.6%</text>
<rect x="28" y="283" width="330" height="8" rx="4" fill="var(--bqd-line)" />
<rect x="28" y="283" width="117" height="8" rx="4" fill="var(--bqd-tone-pink)" />
<text x="28" y="316" fill="var(--bqd-tone-emerald)" font-size="9.4" font-weight="720" class="k8s-iso-mono">784 B/job RSS · 1.48M bulk push/s (+24.7%)</text>
<text x="28" y="334" fill="var(--bqd-muted)" font-size="8.6" class="k8s-iso-mono">Frozen JobLocation flyweights · 100K drain +8.4%</text>
<rect x="386" y="12" width="362" height="340" rx="12" fill="var(--bqd-panel)" stroke="var(--bqd-line)" stroke-width="1.2" />
<text x="402" y="34" fill="var(--bqd-tone-indigo)" font-size="9.4" font-weight="740" class="k8s-iso-mono">B · NPM BUNDLE &amp; WAVE-4 LEAK HARDENING</text>
<g stroke-width="1.2">
<polygon points="462,78 510,94 462,110 414,94" class="iso-top-rose" opacity="0.82" />
<polygon points="414,94 462,110 462,128 414,112" class="iso-left-rose" opacity="0.82" />
<polygon points="462,110 510,94 510,112 462,128" class="iso-right-rose" opacity="0.82" />
<text x="462" y="97" text-anchor="middle" fill="var(--bqd-tone-rose)" font-size="8.6" font-weight="740" class="k8s-iso-mono">1,924 files</text>
<path d="M 514 96 L 610 96" class="iso-flow" stroke="var(--bqd-tone-indigo)" />
<circle r="3" fill="var(--bqd-tone-indigo)">
<animateMotion dur="1.4s" repeatCount="indefinite" path="M 514 96 L 610 96" />
</circle>
<text x="562" y="86" text-anchor="middle" fill="var(--bqd-tone-indigo)" font-size="8.2" font-weight="700" class="k8s-iso-mono">Bun.build + prune</text>
<polygon points="668,78 720,94 668,110 616,94" class="iso-top-teal" />
<polygon points="616,94 668,110 668,128 616,112" class="iso-left-teal" />
<polygon points="668,110 720,94 720,112 668,128" class="iso-right-teal" />
<text x="668" y="97" text-anchor="middle" fill="var(--bqd-ink)" font-size="8.8" font-weight="740" class="k8s-iso-mono">355 files</text>
</g>
<text x="402" y="156" fill="var(--bqd-ink)" font-size="10" font-weight="660">Packed Files (1,924 -&gt; 355)</text>
<text x="732" y="156" text-anchor="end" fill="var(--bqd-tone-indigo)" font-size="10" font-weight="740" class="k8s-iso-mono">-81.5%</text>
<rect x="402" y="163" width="330" height="8" rx="4" fill="var(--bqd-line)" />
<rect x="402" y="163" width="61" height="8" rx="4" fill="var(--bqd-tone-indigo)" />
<text x="402" y="196" fill="var(--bqd-ink)" font-size="10" font-weight="660">On-disk dist/ (10.0 -&gt; 3.8 MB)</text>
<text x="732" y="196" text-anchor="end" fill="var(--bqd-tone-indigo)" font-size="10" font-weight="740" class="k8s-iso-mono">-62.0%</text>
<rect x="402" y="203" width="330" height="8" rx="4" fill="var(--bqd-line)" />
<rect x="402" y="203" width="125" height="8" rx="4" fill="var(--bqd-tone-indigo)" />
<text x="402" y="236" fill="var(--bqd-ink)" font-size="10" font-weight="660">Tarball .tgz (1.4 MB -&gt; 711.1 kB)</text>
<text x="732" y="236" text-anchor="end" fill="var(--bqd-tone-emerald)" font-size="10" font-weight="740" class="k8s-iso-mono">-49.2%</text>
<rect x="402" y="243" width="330" height="8" rx="4" fill="var(--bqd-line)" />
<rect x="402" y="243" width="168" height="8" rx="4" fill="var(--bqd-tone-emerald)" />
<text x="402" y="276" fill="var(--bqd-ink)" font-size="10" font-weight="660">Wave-4 Leak Heap (225.35 -&gt; 119.47 MiB)</text>
<text x="732" y="276" text-anchor="end" fill="var(--bqd-tone-amber)" font-size="10" font-weight="740" class="k8s-iso-mono">-47.0%</text>
<rect x="402" y="283" width="330" height="8" rx="4" fill="var(--bqd-line)" />
<rect x="402" y="283" width="175" height="8" rx="4" fill="var(--bqd-tone-amber)" />
<text x="402" y="316" fill="var(--bqd-tone-emerald)" font-size="9.4" font-weight="720" class="k8s-iso-mono">Leaked refs: 199,380 -&gt; 0 · Slab: 48 MiB -&gt; 750 B</text>
<text x="402" y="334" fill="var(--bqd-muted)" font-size="8.6" class="k8s-iso-mono">Unpacked: 5.4 -&gt; 3.01 MB (-44.3%) · #93 guard ok</text>
</svg>
</div>
<figcaption class="k8s-iso-caption"><strong>Left:</strong> <code>CompactJob</code>, parallel-column <code>PriorityHeapStorage</code>, 128-entry <code>Float64Array</code> <code>TemporalIndex</code>, and frozen <code>JobLocation</code> flyweights cut 1M-job RSS by <strong>60.5%</strong> and TCP 10k/s <code>p99</code> latency by <strong>64.6%</strong>. <strong>Right:</strong> code-split <code>dist/</code> bundling and reachable <code>.d.ts</code> pruning cut npm packed files by <strong>81.5%</strong>, paired with zero-leak memory hardening.</figcaption>
</figure>

| Benchmark / Metric | v2.9.26 | v2.9.27 | Change |
| --- | --- | --- | --- |
| 1M queued jobs RSS (macOS, Bun `1.4.5`) | `1,965.5 MiB` (`2,032 B/job`) | **`775.9 MiB`** (`784 B/job`) | **`-60.5%`** |
| 1M queued jobs JS Heap | `1,403.3 MiB` (`1,471 B/job`) | **`536.0 MiB`** (`562 B/job`) | **`-61.8%`** |
| Heap objects per queued job | `25.04` | **`5.08`** | **`-79.7%`** |
| 1M bulk push throughput | `1,188,427 jobs/s` | **`1,482,418 jobs/s`** | **`+24.7%`** |
| 100K drain from 1M backlog | `563,142 jobs/s` | **`610,479 jobs/s`** | **`+8.4%`** |
| TCP 10k/s pickup latency (`p95` / `p99`) | `36.30 ms` / `70.73 ms` | **`14.28 ms` / `25.02 ms`** | **`-60.7%` / `-64.6%`** |
| Wave-4 leak benchmark (refs / slab) | `199,380` / `48.00 MiB` | **`0` / `750 B`** (`-47.0%` Heap) | **Zero leaks** |
| Published npm files (`bun pm pack`) | `1,924` files | **`355` files** (`39 .js` + `312 .d.ts` + `4`) | **`-81.5%`** |
| Package size (`dist/` / unpacked / `.tgz`) | `10.0 MB` / `5.4 MB` / `1.4 MB` | **`3.8 MB` / `3.01 MB` / `711.1 kB`** | **`-62.0%` / `-44.3%` / `-49.2%`** |

### Faster SQLite WAL, TCP, Workflows, and MCP HTTP

Full-surface profiling across SQLite WAL, TCP/TLS, Workflow Engine, `AgentJournal`, and `bunqueue-mcp` Streamable HTTP landed further hot-path gains on native macOS (Apple M5 Max, Bun `1.4.5`, fresh-process medians comparing `v2.9.26` and `v2.9.27`):

| Native macOS A/B Workload (Apple M5 Max, Bun `1.4.5`) | v2.9.26 | v2.9.27 | Change |
| --- | --- | --- | --- |
| Embedded SQLite `addBulk` (`20K` jobs, WAL) | `92,199 jobs/s` | **`119,223 jobs/s`** | **`+29.3%`** |
| Embedded SQLite `Worker` drain (`20K` jobs, concurrency `32`) | `4,521 jobs/s` | **`7,269 jobs/s`** | **`+60.8%`** |
| Embedded `durable: true` sequential `add` (`2K` commits) | `9,867 ops/s` (`p99` `1,855.9 us`) | **`14,350 ops/s`** (`p99` **`149.8 us`**) | **`+45.4%` (`-91.9%` `p99`)** |
| Embedded SQLite `retryDlq()` (`1K` failed jobs) | `9,619 jobs/s` | **`45,276 jobs/s`** | **`4.71x`** |
| TCP SQLite `PUSHB` `addBulk` (`20K` jobs) | `79,686 jobs/s` | **`108,571 jobs/s`** | **`+36.2%`** |
| TCP raw single `add` (`autoBatch: false`, `32` in flight) | `21,088 ops/s` | **`25,922 ops/s`** | **`+22.9%`** |
| TCP SQLite `10K/s` pickup latency (`p50` / `p95` / `p99`) | `147.15` / `232.24` / `236.36 ms` | **`72.97` / `96.19` / `99.00 ms`** | **`-50.4%` / `-58.6%` / `-58.1%`** |
| Workflow Engine TCP (`linear` / `parallel` / `compensation`) | `758` / `639` / `617 wf/s` | **`1,084` / `881` / `743 wf/s`** | **`+43.0%` / `+37.9%` / `+20.4%`** |
| Workflow Engine Embedded (`linear` / `parallel` / `signal` resume) | `637` / `523` / `1,142 wf/s` | **`729` / `711` / `1,524 wf/s`** | **`+14.4%` / `+35.9%` / `+33.5%`** |
| `bunqueue-mcp` HTTP (`25` sessions RSS / connect / `callTool`) | `316.83 MiB` / `112.21 ms` / `7,583/s` | **`97.05 MiB` / `29.72 ms` / `9,192/s`** | **`-69.4%` / `3.78x` / `+21.2%`** |
| HTTP SSE `/jobs/:id/stream` (`100` clients x `100` chunks) | new in `v2.9.27` | **`200,691 frames/s`** (`49.83 ms`, `10,000/10,000`) | **`0` drops** |

Read the [memory deep dive](/blog/cutting-memory-footprint-60-percent/) for the full writeup and benchmark script.

## New in queues & workers

### Weighted rate limiting (weight)

Pass `weight` (`1..Number.MAX_SAFE_INTEGER`, default `1`) when adding jobs to charge token or cost budgets instead of counting every job as `1`. It works across queue token buckets, per-tenant group windows, client-side `WorkerRateLimiter` (refactored to O(1) space), SQLite (`SCHEMA_VERSION` stays `37`), PostgreSQL schema `v25` (`BIGINT` columns), HTTP, and all 4 SDKs (`C20`).

```ts
const llm = new Queue('openai-gpt', { embedded: true });
await llm.setGlobalRateLimitAsync(100_000, 60_000); // 100K TPM

await llm.add('classify', { prompt: 'Tag sentiment' }, { weight: 600 });
await llm.add('summarize', { prompt: longReport }, { weight: 48_000 });
```

If a single job's `weight` exceeds the bucket limit, bunqueue admits it solo once the bucket is full or the window is empty so large requests never deadlock the queue head. When omitted or `1`, `weight` is left off wire frames and `CompactJob` slots.

### Capability tag routing (tags)

Workers can pass up to `64` capability tags (`1..256` chars, no `\0`, deduplicated) on `PULL`, `PULLB`, or HTTP `?tags=a,b` to claim only jobs whose `tags` contain every requested tag (`@>` containment). This lets H100, A100, region, or model pools share one queue while keeping strict per-group FIFO ordering.

```ts
await inference.add('chat', { prompt }, { tags: ['gpu:h100', 'region:eu', 'model:llama3'] });

new Worker('inference', runModel, {
  tags: ['gpu:h100', 'region:eu'],
  concurrency: 4,
});
```

PostgreSQL schema `v26` adds a `tags TEXT[]` column, a partial GIN index (`bunqueue_jobs_tags_gin_idx`) on ready jobs, and an automatic backfill for existing rows; SQLite needs zero DDL changes. Covered by `C21` across all 4 SDKs.

### Live job streaming and SSE (job.stream())

Active workers can stream incremental chunks to callers via `job.stream(data, { event? })`, including ordered IPC flushing before `ACK`/`FAIL` in `SandboxedWorker`. Consumers read chunks through `queue.streamJob(id)`, `queue.getJobStream(id)`, TCP `SubscribeJobStream`, or HTTP `GET /jobs/:id/stream` (`text/event-stream` with `Last-Event-ID` replay, `X-Accel-Buffering: no`, `:heartbeat`, and `?mode=json`).

```ts
// Worker emits chunks while running
new Worker('llm-chat', async (job) => {
  for (const token of ['Revenue ', 'grew ', '34% YoY.']) {
    await job.stream({ token }, { event: 'token' });
  }
  return { ok: true };
});

// Consumer reads live chunks (or connects via EventSource to /jobs/:id/stream)
for await (const ev of queue.streamJob(job.id)) {
  if (ev.type === 'chunk') process.stdout.write((ev.data as { token: string }).token);
}
```

Streams are lease-fenced across retries with monotonic `seq` numbers, capped at `64 KiB` per chunk, `1,024` chunks / `2 MiB` per job, `10,000` jobs LRU, and `5 min` post-terminal TTL, and fan out across brokers on PostgreSQL schema `v27` (`bunqueue_job_streams` + `NOTIFY`). Covered by `C22` across all 4 SDKs.

### Overflow pull predicates (minWaitMs and minWaiting)

Backup and spot workers can pass `minWaitMs` (only claim jobs waiting at least `N` ms) and `minWaiting` (only claim when at least `N` matching ready jobs are queued), composed in `AND` with `tags` (#219, `C19`). `WaiterManager` separates `immediate` and `deferred` waiter lanes with a monotonic `notifyEpoch` so unfiltered primary workers always wake ahead of overflow pools without missed wakeups.

```ts
new Worker('inference', runOnSpotGpu, {
  tags: ['gpu:h100'],
  minWaitMs: 2_000,
  minWaiting: 10,
});
```

### Worker names and job.processedBy (#220, #221)

Pass an optional display name via `WorkerOptions.name`, `SandboxedWorkerOptions.name`, or `BunqueueOptions.workerName` (trimmed `1..256` UTF-16 code units, no `\0`). In the TypeScript client, `worker.name` stays the queue name for BullMQ v5 parity, while the display name lives on `worker.opts.name` and `worker.workerName`.

```ts
const worker = new Worker('billing', processInvoice, { name: 'eu-west-01' });
// After claim, completion, or DLQ:
const job = await queue.getJob(id);
console.log(job?.processedBy); // 'eu-west-01'
```

The broker stamps `job.processedBy` at the `active` transition, preserves it across `completed` and `failed`/DLQ (`getJob`, `getJobs`, `getDlqJobsAsync`), overwrites it on retries, clears it on anonymous lockless re-claims, and adds zero schema migrations on SQLite (`extended_options` BLOB) or PostgreSQL (`payload_base64`). Covered by `C23` across all 4 SDKs.

<figure class="bqd not-content k8s-iso">
<div class="k8s-iso-head">
<span class="k8s-iso-eyebrow">AI / LLM / GPU Execution Architecture</span>
<p class="k8s-iso-title">Weighted TPM Admission, Capability Tag Routing, Overflow Tiers &amp; Live SSE Token Streaming</p>
</div>
<div class="k8s-iso-body">
<svg class="k8s-iso-svg" viewBox="0 0 760 404" role="img" aria-labelledby="v2927-iso-ai-gpu-title">
<title id="v2927-iso-ai-gpu-title">2.5D isometric AI, LLM, and GPU queue pipeline in bunqueue v2.9.27 showing weighted TPM rate limits, capability tag routing, minWaitMs overflow tiers, worker processedBy attribution, and live SSE/TCP token streaming</title>
<polygon points="380,34 734,128 380,224 26,128" class="iso-platform" stroke-width="1.2" />
<text x="40" y="30" fill="var(--bqd-muted)" font-size="9" font-weight="700" class="k8s-iso-mono">ONE QUEUE · WEIGHTED TPM · @&gt; CAPABILITY ROUTING · OVERFLOW TIERS · LIVE SSE/TCP STREAMING</text>
<g stroke-width="1.25">
<polygon points="94,92 150,112 94,132 38,112" class="iso-top-amber" />
<polygon points="38,112 94,132 94,158 38,138" class="iso-left-amber" />
<polygon points="94,132 150,112 150,138 94,158" class="iso-right-amber" />
<text x="94" y="115" text-anchor="middle" fill="var(--bqd-ink)" font-size="10.2" font-weight="740">LLM API</text>
<text x="94" y="176" text-anchor="middle" fill="var(--bqd-tone-amber)" font-size="8.6" font-weight="720" class="k8s-iso-mono">weight: TPM</text>
<path d="M 152 118 L 222 118" class="iso-flow" stroke="var(--bqd-tone-amber)" />
<circle r="3" fill="var(--bqd-tone-amber)">
<animateMotion dur="1.4s" repeatCount="indefinite" path="M 152 118 L 222 118" />
</circle>
<text x="187" y="107" text-anchor="middle" fill="var(--bqd-tone-amber)" font-size="8.2" font-weight="700" class="k8s-iso-mono">PUSH + tags</text>
<polygon points="312,84 402,118 312,152 222,118" class="iso-top-indigo" />
<polygon points="222,118 312,152 312,184 222,150" class="iso-left-indigo" />
<polygon points="312,152 402,118 402,150 312,184" class="iso-right-indigo" />
<text x="312" y="114" text-anchor="middle" fill="var(--bqd-ink)" font-size="11.2" font-weight="760">bunqueue v2.9.27</text>
<text x="312" y="129" text-anchor="middle" fill="var(--bqd-tone-indigo)" font-size="8.6" font-weight="720" class="k8s-iso-mono">TPM · GIN @&gt; · Waiters</text>
<path d="M 404 108 C 436 86, 462 72, 494 72" class="iso-flow" stroke="var(--bqd-tone-emerald)" />
<circle r="3" fill="var(--bqd-tone-emerald)">
<animateMotion dur="1.3s" repeatCount="indefinite" path="M 404 108 C 436 86, 462 72, 494 72" />
</circle>
<text x="448" y="68" text-anchor="middle" fill="var(--bqd-tone-emerald)" font-size="8" font-weight="700" class="k8s-iso-mono">gpu:h100</text>
<polygon points="552,52 608,70 552,88 496,70" class="iso-top-teal" />
<polygon points="496,70 552,88 552,106 496,88" class="iso-left-teal" />
<polygon points="552,88 608,70 608,88 552,106" class="iso-right-teal" />
<text x="552" y="73" text-anchor="middle" fill="var(--bqd-ink)" font-size="9.8" font-weight="740">H100 Pool</text>
<text x="552" y="121" text-anchor="middle" fill="var(--bqd-tone-emerald)" font-size="8.2" font-weight="720" class="k8s-iso-mono">immediate lane</text>
<path d="M 404 134 C 436 154, 462 166, 494 166" class="iso-flow" stroke="var(--bqd-tone-pink)" />
<circle r="3" fill="var(--bqd-tone-pink)">
<animateMotion dur="1.8s" begin="0.3s" repeatCount="indefinite" path="M 404 134 C 436 154, 462 166, 494 166" />
</circle>
<text x="448" y="172" text-anchor="middle" fill="var(--bqd-tone-pink)" font-size="8" font-weight="700" class="k8s-iso-mono">minWaitMs</text>
<polygon points="552,144 608,162 552,180 496,162" class="iso-top-pink" />
<polygon points="496,162 552,180 552,198 496,180" class="iso-left-pink" />
<polygon points="552,180 608,162 608,180 552,198" class="iso-right-pink" />
<text x="552" y="165" text-anchor="middle" fill="var(--bqd-ink)" font-size="9.8" font-weight="740">Spot Burst</text>
<text x="552" y="213" text-anchor="middle" fill="var(--bqd-tone-pink)" font-size="8.2" font-weight="720" class="k8s-iso-mono">deferred lane</text>
<path d="M 610 76 C 634 84, 646 98, 656 108" class="iso-flow-up" stroke="var(--bqd-tone-emerald)" />
<circle r="2.8" fill="var(--bqd-tone-emerald)">
<animateMotion dur="1.2s" repeatCount="indefinite" path="M 610 76 C 634 84, 646 98, 656 108" />
</circle>
<path d="M 610 162 C 634 152, 646 138, 656 126" class="iso-flow-up" stroke="var(--bqd-tone-pink)" />
<circle r="2.8" fill="var(--bqd-tone-pink)">
<animateMotion dur="1.5s" begin="0.4s" repeatCount="indefinite" path="M 610 162 C 634 152, 646 138, 656 126" />
</circle>
<polygon points="694,96 742,114 694,132 646,114" class="iso-top-teal" />
<polygon points="646,114 694,132 694,154 646,136" class="iso-left-teal" />
<polygon points="694,132 742,114 742,136 694,154" class="iso-right-teal" />
<text x="694" y="117" text-anchor="middle" fill="var(--bqd-ink)" font-size="9.6" font-weight="740">SSE / TCP</text>
<text x="694" y="172" text-anchor="middle" fill="var(--bqd-tone-emerald)" font-size="8.2" font-weight="720" class="k8s-iso-mono">job.stream()</text>
</g>
<g stroke-width="1.2">
<rect x="16" y="236" width="176" height="152" rx="10" fill="var(--bqd-panel)" stroke="var(--bqd-tone-amber)" stroke-opacity="0.55" />
<text x="28" y="257" fill="var(--bqd-tone-amber)" font-size="9" font-weight="740" class="k8s-iso-mono">1 · WEIGHTED TPM (C20)</text>
<text x="28" y="279" fill="var(--bqd-ink)" font-size="13.5" font-weight="760">weight: 1..2^53-1</text>
<text x="28" y="299" fill="var(--bqd-body)" font-size="9" class="k8s-iso-mono">Oversize solo admit</text>
<text x="28" y="317" fill="var(--bqd-body)" font-size="9" class="k8s-iso-mono">PG v25 BIGINT budget</text>
<text x="28" y="335" fill="var(--bqd-body)" font-size="9" class="k8s-iso-mono">SQLite v37 (0 DDL)</text>
<text x="28" y="357" fill="var(--bqd-tone-amber)" font-size="8.6" font-weight="700" class="k8s-iso-mono">TLC: 3,415 + 173 states</text>
<text x="28" y="374" fill="var(--bqd-muted)" font-size="8.4" class="k8s-iso-mono">0 errors · 4/4 mutants</text>
<rect x="200" y="236" width="176" height="152" rx="10" fill="var(--bqd-panel)" stroke="var(--bqd-tone-indigo)" stroke-opacity="0.55" />
<text x="212" y="257" fill="var(--bqd-tone-indigo)" font-size="9" font-weight="740" class="k8s-iso-mono">2 · TAGS &amp; TIERS (C19/21)</text>
<text x="212" y="279" fill="var(--bqd-ink)" font-size="13.5" font-weight="760">@&gt; + minWaitMs</text>
<text x="212" y="299" fill="var(--bqd-body)" font-size="9" class="k8s-iso-mono">Max 64 tags · PG v26 GIN</text>
<text x="212" y="317" fill="var(--bqd-body)" font-size="9" class="k8s-iso-mono">minWaiting AND depth</text>
<text x="212" y="335" fill="var(--bqd-body)" font-size="9" class="k8s-iso-mono">Immediate &gt; deferred</text>
<text x="212" y="357" fill="var(--bqd-tone-indigo)" font-size="8.6" font-weight="700" class="k8s-iso-mono">TLC: 87,965 + 3,024</text>
<text x="212" y="374" fill="var(--bqd-muted)" font-size="8.4" class="k8s-iso-mono">0 errors · 4/4 mutants</text>
<rect x="384" y="236" width="176" height="152" rx="10" fill="var(--bqd-panel)" stroke="var(--bqd-tone-emerald)" stroke-opacity="0.55" />
<text x="396" y="257" fill="var(--bqd-tone-emerald)" font-size="9" font-weight="740" class="k8s-iso-mono">3 · STREAMING (C22)</text>
<text x="396" y="279" fill="var(--bqd-ink)" font-size="13.5" font-weight="760">job.stream() SSE</text>
<text x="396" y="299" fill="var(--bqd-body)" font-size="9" class="k8s-iso-mono">64 KiB chunk · 2 MiB ring</text>
<text x="396" y="317" fill="var(--bqd-body)" font-size="9" class="k8s-iso-mono">Last-Event-ID replay</text>
<text x="396" y="335" fill="var(--bqd-body)" font-size="9" class="k8s-iso-mono">PG v27 NOTIFY cross-node</text>
<text x="396" y="357" fill="var(--bqd-tone-emerald)" font-size="8.6" font-weight="700" class="k8s-iso-mono">TLC: 824 + 1,618 states</text>
<text x="396" y="374" fill="var(--bqd-muted)" font-size="8.4" class="k8s-iso-mono">0 errors · lease-fenced</text>
<rect x="568" y="236" width="176" height="152" rx="10" fill="var(--bqd-panel)" stroke="var(--bqd-tone-pink)" stroke-opacity="0.55" />
<text x="580" y="257" fill="var(--bqd-tone-pink)" font-size="9" font-weight="740" class="k8s-iso-mono">4 · IDENTITY (C23)</text>
<text x="580" y="279" fill="var(--bqd-ink)" font-size="13.5" font-weight="760">job.processedBy</text>
<text x="580" y="299" fill="var(--bqd-body)" font-size="9" class="k8s-iso-mono">WorkerOptions.name</text>
<text x="580" y="317" fill="var(--bqd-body)" font-size="9" class="k8s-iso-mono">worker.name unchanged</text>
<text x="580" y="335" fill="var(--bqd-body)" font-size="9" class="k8s-iso-mono">0 DDL (SQLite &amp; PG)</text>
<text x="580" y="357" fill="var(--bqd-tone-pink)" font-size="8.6" font-weight="700" class="k8s-iso-mono">Issues #220 &amp; #221</text>
<text x="580" y="374" fill="var(--bqd-muted)" font-size="8.4" class="k8s-iso-mono">0 RAM on unclaimed jobs</text>
</g>
</svg>
</div>
<figcaption class="k8s-iso-caption"><strong>One queue from push to streamed chunk:</strong> producers enqueue weighted, tagged jobs; brokers route across worker pools and overflow tiers without extra queues; workers stream lease-fenced chunks over TCP or HTTP SSE while stamping persisted <code>job.processedBy</code> attribution.</figcaption>
</figure>

## New in PostgreSQL 17-19 HA

Every PostgreSQL HA fix in v2.9.27 was reproduced and verified against a continuous 5-VM Proxmox chaos soak running PostgreSQL 19.0 synchronous HA, PgBouncer, live primary `SIGKILL` failovers, `tc netem` packet loss (`120 ms +-80 ms, 1.5% loss`), and asymmetric broker partitions.

### Deferred metric commits (schema v23)

Metric bucket/total writes and expired-bucket pruning now stage into transaction-private `bunqueue_metric_pending` and apply via a `DEFERRABLE INITIALLY DEFERRED` constraint trigger at `COMMIT` after `event-commit(ns)`. A partitioned broker sitting `idle in transaction` for up to `30 s` can no longer hold global metric row locks or `40P01`-deadlock healthy peers.

### Exact lease span renewals (schema v24)

PostgreSQL now stores each claimed job's `lease_duration_ms`. Durationless `JobHeartbeat` and `JobHeartbeatB` renewals preserve `Math.max(stored.leaseDurationMs, remainingSpan)` without inflating short leases (`lockDuration: 4_000 ms` now recovers in `~4 s` instead of `39.5 s`) and without shrinking after `updateProgress()`.

### Critical operation gate lane and bounded /health

`PostgresOperationGate` adds an independent `'critical'` priority lane for active-work settlement, heartbeats, and disconnect cleanup so heavy `PUSH`/`PULL` intake never starves in-flight completions. `GET /health` adds a degraded `503` fast-path, single-flight coalescing per `QueueManager`, and a `500 ms` `AbortSignal` fallback to snapshot counts, cutting saturated `/health` latency from `4.88-7.07 s` to `0.504 s` with zero timeouts.

### Partition-resilient broker heartbeats and batched crons

`PostgresBrokerHeartbeatController` bounds broker heartbeats client-side and falls back to a fresh `max: 1` connection when a pooled socket wedges during a partition. If `purgeStalePostgresBrokers` removed the broker row during a longer partition, a non-draining broker reclaims a fresh UUIDv7 session automatically while genuine `brokerId` takeovers stay fenced. Single-job PostgreSQL admissions coalesce into `<= 5` SQL statements, fenced/unleased workflow step updates run as single SQL statements without `sql.begin`, and `claimDuePostgresCrons()` now claims up to `1,000` due crons per tick in `100`-cron `unnest` chunks (`105x` fewer SQL queries per cron, paired with a `4,096`-entry `cronParser` LRU).

<figure class="bqd not-content k8s-iso">
<div class="k8s-iso-head">
<span class="k8s-iso-eyebrow">PostgreSQL 17-19 Active-Active HA (Schema v23 -&gt; v27)</span>
<p class="k8s-iso-title">Deferred Metric Commits, Exact Lease Spans, Bounded /health &amp; Partition Self-Healing</p>
</div>
<div class="k8s-iso-body">
<svg class="k8s-iso-svg" viewBox="0 0 760 368" role="img" aria-labelledby="v2927-iso-pg-ha-title">
<title id="v2927-iso-pg-ha-title">2.5D isometric PostgreSQL 17-19 active-active multi-broker cluster in bunqueue v2.9.27 showing schema layers v23 through v27, critical operation gate lane, bounded 500 ms health probes, and self-healing heartbeats</title>
<polygon points="380,32 728,118 380,206 32,118" class="iso-platform" stroke-width="1.2" />
<text x="44" y="28" fill="var(--bqd-muted)" font-size="9" font-weight="700" class="k8s-iso-mono">ACTIVE-ACTIVE BROKERS · CRITICAL GATE LANE · HEARTBEAT CATCH-UP · POSTGRESQL 17-19 SCHEMA v27</text>
<g stroke-width="1.25">
<polygon points="150,64 198,80 150,96 102,80" class="iso-top-teal" />
<polygon points="102,80 150,96 150,116 102,100" class="iso-left-teal" />
<polygon points="150,96 198,80 198,100 150,116" class="iso-right-teal" />
<text x="150" y="83" text-anchor="middle" fill="var(--bqd-ink)" font-size="9.4" font-weight="740" class="k8s-iso-mono">broker-1</text>
<polygon points="380,46 432,62 380,78 328,62" class="iso-top-pink" />
<polygon points="328,62 380,78 380,98 328,82" class="iso-left-pink" />
<polygon points="380,78 432,62 432,82 380,98" class="iso-right-pink" />
<text x="380" y="65" text-anchor="middle" fill="var(--bqd-ink)" font-size="9.4" font-weight="740" class="k8s-iso-mono">broker-2</text>
<polygon points="610,64 658,80 610,96 562,80" class="iso-top-teal" />
<polygon points="562,80 610,96 610,116 562,100" class="iso-left-teal" />
<polygon points="610,96 658,80 658,100 610,116" class="iso-right-teal" />
<text x="610" y="83" text-anchor="middle" fill="var(--bqd-ink)" font-size="9.4" font-weight="740" class="k8s-iso-mono">broker-3</text>
<path d="M 196 104 C 236 124, 266 132, 294 138" class="iso-flow" stroke="var(--bqd-tone-emerald)" />
<circle r="3" fill="var(--bqd-tone-emerald)">
<animateMotion dur="1.5s" repeatCount="indefinite" path="M 196 104 C 236 124, 266 132, 294 138" />
</circle>
<path d="M 380 98 L 380 128" class="iso-flow" stroke="var(--bqd-tone-pink)" />
<circle r="3" fill="var(--bqd-tone-pink)">
<animateMotion dur="1.3s" begin="0.2s" repeatCount="indefinite" path="M 380 98 L 380 128" />
</circle>
<path d="M 564 104 C 524 124, 494 132, 466 138" class="iso-flow" stroke="var(--bqd-tone-emerald)" />
<circle r="3" fill="var(--bqd-tone-emerald)">
<animateMotion dur="1.6s" begin="0.4s" repeatCount="indefinite" path="M 564 104 C 524 124, 494 132, 466 138" />
</circle>
<path d="M 284 142 L 284 190 A 96 20 0 0 0 476 190 L 476 142 Z" class="iso-left-indigo" />
<ellipse cx="380" cy="142" rx="96" ry="20" class="iso-top-indigo" />
<path d="M 284 158 A 96 20 0 0 0 476 158" fill="none" stroke="var(--bqd-tone-indigo)" stroke-width="1" opacity="0.45" />
<text x="380" y="146" text-anchor="middle" fill="var(--bqd-ink)" font-size="11.2" font-weight="760">PostgreSQL 17-19 HA</text>
<text x="380" y="191" text-anchor="middle" fill="var(--bqd-tone-indigo)" font-size="8.6" font-weight="720" class="k8s-iso-mono">v23 · v24 · v25 · v26 · v27</text>
</g>
<g stroke-width="1.2">
<rect x="16" y="226" width="176" height="126" rx="10" fill="var(--bqd-panel)" stroke="var(--bqd-tone-indigo)" stroke-opacity="0.55" />
<text x="28" y="247" fill="var(--bqd-tone-indigo)" font-size="9" font-weight="740" class="k8s-iso-mono">SCHEMA v23 + v24</text>
<text x="28" y="271" fill="var(--bqd-ink)" font-size="15" font-weight="780">0 Deadlocks</text>
<text x="28" y="292" fill="var(--bqd-body)" font-size="8.8" class="k8s-iso-mono">Deferred metric COMMIT</text>
<text x="28" y="310" fill="var(--bqd-body)" font-size="8.8" class="k8s-iso-mono">lease_duration_ms BIGINT</text>
<text x="28" y="334" fill="var(--bqd-tone-indigo)" font-size="8.8" font-weight="700" class="k8s-iso-mono">Stall heal: 39.5 s -&gt; ~4 s</text>
<rect x="200" y="226" width="176" height="126" rx="10" fill="var(--bqd-panel)" stroke="var(--bqd-tone-emerald)" stroke-opacity="0.55" />
<text x="212" y="247" fill="var(--bqd-tone-emerald)" font-size="9" font-weight="740" class="k8s-iso-mono">BOUNDED /HEALTH</text>
<text x="212" y="271" fill="var(--bqd-ink)" font-size="15" font-weight="780">0.504 s</text>
<text x="212" y="292" fill="var(--bqd-body)" font-size="8.8" class="k8s-iso-mono">Was 4.88-7.07 s under load</text>
<text x="212" y="310" fill="var(--bqd-body)" font-size="8.8" class="k8s-iso-mono">Single-flight + 500 ms abort</text>
<text x="212" y="334" fill="var(--bqd-tone-emerald)" font-size="8.8" font-weight="700" class="k8s-iso-mono">0 TimeoutErrors live</text>
<rect x="384" y="226" width="176" height="126" rx="10" fill="var(--bqd-panel)" stroke="var(--bqd-tone-pink)" stroke-opacity="0.55" />
<text x="396" y="247" fill="var(--bqd-tone-pink)" font-size="9" font-weight="740" class="k8s-iso-mono">GATE &amp; HEARTBEATS</text>
<text x="396" y="271" fill="var(--bqd-ink)" font-size="15" font-weight="780">Critical Lane</text>
<text x="396" y="292" fill="var(--bqd-body)" font-size="8.8" class="k8s-iso-mono">ACK/FAIL/HB never starved</text>
<text x="396" y="310" fill="var(--bqd-body)" font-size="8.8" class="k8s-iso-mono">Shed PUSH pre-COMMIT abort</text>
<text x="396" y="334" fill="var(--bqd-tone-pink)" font-size="8.8" font-weight="700" class="k8s-iso-mono">Zero tick-drop gaps</text>
<rect x="568" y="226" width="176" height="126" rx="10" fill="var(--bqd-panel)" stroke="var(--bqd-tone-amber)" stroke-opacity="0.55" />
<text x="580" y="247" fill="var(--bqd-tone-amber)" font-size="9" font-weight="740" class="k8s-iso-mono">PARTITION SELF-HEAL</text>
<text x="580" y="271" fill="var(--bqd-ink)" font-size="15" font-weight="780">Auto Reclaim</text>
<text x="580" y="292" fill="var(--bqd-body)" font-size="8.8" class="k8s-iso-mono">Fresh max:1 HB fallback</text>
<text x="580" y="310" fill="var(--bqd-body)" font-size="8.8" class="k8s-iso-mono">8-try boot failover retry</text>
<text x="580" y="334" fill="var(--bqd-tone-amber)" font-size="8.8" font-weight="700" class="k8s-iso-mono">Non-blocking prune sweeps</text>
</g>
</svg>
</div>
<figcaption class="k8s-iso-caption"><strong>PostgreSQL 17-19 HA:</strong> schema versions <code>v23-v27</code> move metric locking to <code>COMMIT</code>, store exact <code>lease_duration_ms</code>, add <code>BIGINT</code> TPM weights, GIN-indexed <code>tags</code>, and cross-broker <code>bunqueue_job_streams</code>, while critical-lane gating, bounded <code>500 ms</code> <code>/health</code> probes, and partition session reclaim keep brokers healthy across faults.</figcaption>
</figure>

## New in the CLI & HTTP API

### Structured bunqueue start banner

`bunqueue start` now prints four structured sections: `LISTENERS` (with IPv6 host bracketing), `ENDPOINTS` (`/health`, `/ready`, `/live`, `/prometheus`, `/events`, `/ws`, `/jobs/:id/stream`), `RUNTIME` (redacted PostgreSQL URL, schema `v27`, broker ID, SQLite WAL, TLS `SIGHUP`, auth token count, S3 schedule, and amber warnings for misconfigured S3 or unprotected `/prometheus`), and context-aware `QUICK TOOLS` (`bunqueue top`, `bunqueue doctor --deep`, `bunx bunqueue-dashboard`, `bunqueue-mcp`). Output adapts across 24-bit SGR truecolor, 16-color fallback, and strict `NO_COLOR`/pipe plain text.

### HTTP job list sort order (?asc=true|false, #222)

`GET /queues/:queue/jobs/list` now accepts `asc=true` (oldest-first, default) and `asc=false` (newest-first) across Memory, SQLite, and PostgreSQL with deterministic `(createdAt, id)` tie-breakers. Invalid or duplicate values return HTTP `400`, and TCP/WS `GetJobs` rejects non-boolean `asc`.

```bash
curl "http://127.0.0.1:6790/queues/emails/jobs/list?state=completed&asc=false&limit=20"
```

## New in SDKs (TypeScript, Python, Go, Rust)

### 23/23 cross-SDK conformance and faster worker loops (C01-C23)

All four official SDKs implement `minWaitMs`/`minWaiting` (`C19`), weighted rate limits (`C20`), capability `tags` (`C21`), live job streaming (`C22`), and `WorkerOptions.name` / `job.processedBy` (`C23`), passing `23/23 CONFORMANT` on both SQLite and PostgreSQL `19.0`. In addition, TypeScript enables `TCP_NODELAY`, portable Node `< 64 KiB` `cork()`/`uncork()` batching, pure-JS 4-byte ASCII `msgpackValidate`, and lazy `PublicJob.opts`; Python adds dynamic-frontier `AckBatcher` flushing, fast recursive `_js_safe`, and `memoryview` frame parsing; Go adds immediate `activeChanged` slot wakeups, Leader-Follower `ACKB` batching, reflection-free `jsSafeFast`, and `32 KiB` `bufio.Reader`; and Rust adds a fixed `concurrency`-sized `WorkerPool`, streaming `PULLB` + Leader-Follower `ACKB`, `16 KiB` `BufReader`, sparse default `JobOptions`, and `DeadlineTcpStream` timeout caching (`44,020 -> 12` `setsockopt` syscalls across a 10K-job drain).

### Formal TLA+ / TLC verification

Every new concurrent state machine in v2.9.27 was model-checked with TLC 2.19 (0 errors, 0 deadlocks): `PullMinWaitAndWaiters.tla` (`87,965` / `22,867` states), `WeightedRateLimit.tla` (`3,415` / `646`), `WeightedGroupScheduler.tla` (`173` / `98`), `PullTagRouting.tla` (`3,024` / `719` + `MC_HeteroOnly` `247` / `83`), `JobStreamReplayAndTermination.tla` (`824` / `462` + ring-wrap `1,618` / `897`), `PostgresCronBatchClaim.tla` (`347,663` / `150,216`), plus six SDK specs (`SdkConnectionAuthBarrier.tla` `23,850` / `4,872`, `SdkWorkerLifecycleDrain.tla` `1,050` / `490`, `SdkWorkerRegistrationAndClose.tla` `4,680` / `1,645`, `PythonWorkerAckFrontier.tla` `8,530` / `2,824`, `GoWorkerWakeAndAckBatch.tla` `275,656` / `82,388`, and `RustWorkerPoolAndAckBatch.tla` `290,287` / `72,382`).

<figure class="bqd not-content k8s-iso">
<div class="k8s-iso-head">
<span class="k8s-iso-eyebrow">Polyglot SDKs &amp; Operator Experience</span>
<p class="k8s-iso-title">23/23 Cross-SDK Conformance (SQLite &amp; PG 19.0), Structured Startup Banner &amp; HTTP Sorting</p>
</div>
<div class="k8s-iso-body">
<svg class="k8s-iso-svg" viewBox="0 0 760 288" role="img" aria-labelledby="v2927-iso-sdks-title">
<title id="v2927-iso-sdks-title">2.5D isometric polyglot SDK conformance hub across TypeScript, Python, Go, and Rust with upgraded bunqueue start CLI banner and HTTP asc sorting in v2.9.27</title>
<rect x="12" y="12" width="444" height="264" rx="12" fill="var(--bqd-panel)" stroke="var(--bqd-line)" stroke-width="1.2" />
<text x="28" y="34" fill="var(--bqd-tone-emerald)" font-size="9.2" font-weight="740" class="k8s-iso-mono">4 OFFICIAL SDKS · 23/23 CONFORMANT (C01-C23) · ACKB + POOLS</text>
<g stroke-width="1.2">
<polygon points="88,78 136,94 88,110 40,94" class="iso-top-indigo" />
<polygon points="40,94 88,110 88,126 40,110" class="iso-left-indigo" />
<polygon points="88,110 136,94 136,110 88,126" class="iso-right-indigo" />
<text x="88" y="97" text-anchor="middle" fill="var(--bqd-ink)" font-size="9" font-weight="740">TypeScript</text>
<polygon points="88,162 136,178 88,194 40,178" class="iso-top-teal" />
<polygon points="40,178 88,194 88,210 40,194" class="iso-left-teal" />
<polygon points="88,194 136,178 136,194 88,210" class="iso-right-teal" />
<text x="88" y="181" text-anchor="middle" fill="var(--bqd-ink)" font-size="9" font-weight="740">Python 3.10+</text>
<polygon points="380,78 428,94 380,110 332,94" class="iso-top-amber" />
<polygon points="332,94 380,110 380,126 332,110" class="iso-left-amber" />
<polygon points="380,110 428,94 428,110 380,126" class="iso-right-amber" />
<text x="380" y="97" text-anchor="middle" fill="var(--bqd-ink)" font-size="9" font-weight="740">Go 1.26+</text>
<polygon points="380,162 428,178 380,194 332,178" class="iso-top-pink" />
<polygon points="332,178 380,194 380,210 332,194" class="iso-left-pink" />
<polygon points="380,194 428,178 428,194 380,210" class="iso-right-pink" />
<text x="380" y="181" text-anchor="middle" fill="var(--bqd-ink)" font-size="9" font-weight="740">Rust 1.85+</text>
<path d="M 138 100 L 182 126" class="iso-flow" stroke="var(--bqd-tone-indigo)" />
<circle r="2.6" fill="var(--bqd-tone-indigo)"><animateMotion dur="1.4s" repeatCount="indefinite" path="M 138 100 L 182 126" /></circle>
<path d="M 138 176 L 182 150" class="iso-flow" stroke="var(--bqd-tone-emerald)" />
<circle r="2.6" fill="var(--bqd-tone-emerald)"><animateMotion dur="1.5s" begin="0.2s" repeatCount="indefinite" path="M 138 176 L 182 150" /></circle>
<path d="M 330 100 L 286 126" class="iso-flow" stroke="var(--bqd-tone-amber)" />
<circle r="2.6" fill="var(--bqd-tone-amber)"><animateMotion dur="1.6s" begin="0.3s" repeatCount="indefinite" path="M 330 100 L 286 126" /></circle>
<path d="M 330 176 L 286 150" class="iso-flow" stroke="var(--bqd-tone-pink)" />
<circle r="2.6" fill="var(--bqd-tone-pink)"><animateMotion dur="1.4s" begin="0.5s" repeatCount="indefinite" path="M 330 176 L 286 150" /></circle>
<polygon points="234,114 290,136 234,158 178,136" class="iso-top-teal" />
<polygon points="178,136 234,158 234,180 178,158" class="iso-left-teal" />
<polygon points="234,158 290,136 290,158 234,180" class="iso-right-teal" />
<text x="234" y="139" text-anchor="middle" fill="var(--bqd-ink)" font-size="10.2" font-weight="760">TCP v3</text>
<text x="234" y="199" text-anchor="middle" fill="var(--bqd-tone-emerald)" font-size="8.6" font-weight="720" class="k8s-iso-mono">C01-C23 · 23/23</text>
</g>
<text x="28" y="242" fill="var(--bqd-body)" font-size="8.8" class="k8s-iso-mono">Iterative MessagePack DoS pre-validator · TLSv1.2+ · 0 leaks</text>
<text x="28" y="260" fill="var(--bqd-tone-emerald)" font-size="8.8" font-weight="700" class="k8s-iso-mono">6 SDK TLA+/TLC specs (0 errors) · SQLite + PG 19.0</text>
<rect x="470" y="12" width="278" height="264" rx="12" fill="var(--bqd-panel)" stroke="var(--bqd-line)" stroke-width="1.2" />
<text x="486" y="34" fill="var(--bqd-tone-pink)" font-size="9.2" font-weight="740" class="k8s-iso-mono">CLI BANNER &amp; HTTP DX (#222)</text>
<rect x="486" y="48" width="246" height="142" rx="8" fill="var(--bqd-canvas)" stroke="var(--bqd-line-strong)" stroke-width="1" />
<text x="498" y="68" fill="var(--bqd-tone-pink)" font-size="9.2" font-weight="740" class="k8s-iso-mono">bunqueue v2.9.27</text>
<text x="498" y="86" fill="var(--bqd-tone-emerald)" font-size="8.4" class="k8s-iso-mono">LISTENERS  TCP :6789 · HTTP :6790</text>
<text x="498" y="103" fill="var(--bqd-body)" font-size="8.4" class="k8s-iso-mono">ENDPOINTS  /health /ready /stream</text>
<text x="498" y="120" fill="var(--bqd-body)" font-size="8.4" class="k8s-iso-mono">RUNTIME    PG v27 · TLS SIGHUP</text>
<text x="498" y="137" fill="var(--bqd-tone-amber)" font-size="8.4" class="k8s-iso-mono">WARNINGS   redacted S3 / auth</text>
<text x="498" y="154" fill="var(--bqd-tone-indigo)" font-size="8.4" class="k8s-iso-mono">TOOLS      top · doctor --deep</text>
<text x="498" y="176" fill="var(--bqd-muted)" font-size="8" class="k8s-iso-mono">Truecolor SGR · 16-color · NO_COLOR</text>
<text x="486" y="216" fill="var(--bqd-ink)" font-size="9.8" font-weight="700">HTTP Job List Ordering (#222)</text>
<text x="486" y="236" fill="var(--bqd-body)" font-size="8.6" class="k8s-iso-mono">GET /queues/:q/jobs/list?asc=false</text>
<text x="486" y="256" fill="var(--bqd-tone-emerald)" font-size="8.6" font-weight="700" class="k8s-iso-mono">Strict HTTP 400 · deterministic ties</text>
</svg>
</div>
<figcaption class="k8s-iso-caption"><strong>Left:</strong> all four official SDKs pass <code>23/23</code> conformance checks (<code>C01-C23</code>) on SQLite and PostgreSQL <code>19.0</code> with iterative MessagePack validation and TLC proofs. <strong>Right:</strong> structured <code>bunqueue start</code> diagnostics and <code>?asc=true|false</code> HTTP job sorting.</figcaption>
</figure>

## Other improvements

- Faster CI pipelines: 3-mode change detection, batched TypeScript declaration checks in `check-client-parity` (`12 -> 3` parses, `~2.6x` faster), SHA-pinned Go/Python/Rust CI caches, parallel release archiving, and `~45 s` saved per PostgreSQL 17/18/19 CI leg without dropping any tests.
- Published `/guide/ai-gpu-queues/`, `/guide/streaming/`, `/guide/bun-background-jobs/`, `/blog/cutting-memory-footprint-60-percent/`, and the pinned-CCD Ryzen 9 9950X `bunqueue 2.9.27` vs `BullMQ 6.7.12` + `Redis 8.10.2` benchmark showcase (`302,888` bulk add `4.59x`, `318,322` concurrent `3.48x`, `86,428` 4-worker drain `1.82x`, `3.25 ms` delayed p50 `13.04x`, `15,279` retries `2.15x`, and `1,180 MiB` 1M-job Linux RSS `-50.7%` vs `v2.9.26` in memory; `60,506` bulk add `1.16x`, `11.9 ms` pickup p50 at `5K/s` down from `8,364 ms` in `v2.9.26`, `7,654` 4-worker drain, and `1,319 MiB` 1M-job RSS `-46.7%` vs `v2.9.26` on SQLite WAL).
- Added site-wide click-to-zoom vector lightboxes (`75%-300%`) across `.k8s-iso` diagrams, cut `llms-full.txt` size by `47%`, added `/openapi.json` (`84` REST + `5` live channels = `89` routes) and `/skill.md`, and enforced automated SEO metadata hygiene checks in CI.

## Bugfixes

### Core & memory

- Fixed: 11 memory-pinning leaks across `WaiterManager`, `GroupScheduler`, `SocketWriteQueue`, `CronRuntime`, `CloudAgent`, `SqliteTelemetryStore`, client TCP caches, and `WorkerBuffer` (`199,380 -> 0` leaked refs, `48.00 MiB -> 750 B` pinned slab, `-47.0%` heap in the wave-4 benchmark).
- Fixed: flow-failure maps (`failedChildrenValues`, `ignoredChildrenFailures`), SQLite `flow_failures` rows, `dependencyResults` locks, and monitoring maps could remain pinned across batch ACKs, cancellations, stall/lock-expiry DLQ moves, and ephemeral queues.
- Fixed: retries, stall/lease recoveries with `backoff: 0`, and `moveActiveToWait` now preserve `Math.min(job.runAt, now)` so newer waiting jobs cannot leapfrog the returned head job.
- Fixed: `TemporalIndex` removes entries in O(1) on `PULL` and orphaned-cron cleanup, pooled TCP `ACK`/`ACKB`/`FAIL` detaches ended client ownership in O(1) across sockets, and HTTP `GET /jobs/:id/stream` flushes `:connected` on open and disables idle timeouts on `200` SSE streams (`Bun.serve` `idleTimeout: 120`) so quiet SSE subscribers never drop after `10 s`.

### PostgreSQL HA

- Fixed: `PostgresQueueSnapshot` and `decodePostgresJob` no longer pin evicted completion results in `this.jobs` or duplicate `job.data` inside `dlqEntry.job`, and `workerRegistrationSeq`, `clientReleaseSessions`, and `PostgresEventCatchupCursors` now reclaim entries on close or obliterate.
- Fixed: broker startup now retries transient failover/connection drops (`up to 8` attempts within `min(statementTimeoutMs, 15_000) ms`) and `40001`/`40P01`/`55P03` lock timeouts (`5` attempts) instead of crashing during rolling restarts or primary failovers.
- Fixed: shed TCP `PUSH`/`PUSHB`/`PUSHF` admissions now abort via `AbortSignal` before `COMMIT` so disconnected clients cannot leave ghost jobs behind during partitions.
- Fixed: `PostgresEventStream` refreshes storage health per completed SQL step (`touchFlight()`) and completion pruning uses non-blocking `pg_try_advisory_xact_lock`, preventing healthy peers from tripping `55P03` or `503` under WAN latency or lock contention.
- Fixed: PostgreSQL queue and group concurrency now count all `state = 'active'` rows until recovery runs, closing the crash window where surviving brokers drained past an unrecovered expired head job.
- Fixed: superseded `renewLeaseBatch()` projection refreshes now run asynchronously, and `renewPostgresLeases()` retries transient `40001`/`40P01`/`55P03` rollbacks.

### Workers & TCP client

- Fixed: worker TCP heartbeats switched from `safeInterval` tick-dropping to a single-flight monotonic `performance.now()` catch-up loop, eliminating idle gaps after slow replies.
- Fixed: Worker TCP `FAIL` and `DelayedError` `MoveToDelayed` outcomes now retry up to `10` times (`100..2,000 ms`) on transient transport failures.
- Fixed: TCP `Queue.getJob()`, `getJobState()`, async queue control methods (`pauseAsync`, `resumeAsync`, `drainAsync`, `obliterateAsync`, `isPausedAsync`, `waitUntilReady`), job logs, and flow child methods now throw on broker/storage rejections instead of silently returning `null`, `0`, `false`, or `{}`. Completed `getJob()` lookups also fall back to `getResultAsync()` on cache misses.

### Workflows

- Fixed: internal `__wf:steps` jobs now commit with `durable: true` so a hard SQLite broker `SIGKILL` cannot leave orphaned `running` executions.
- Fixed: Workflow Engine now classifies Bun PostgreSQL connection-refused, handshake, and pool-timeout codes plus transient TCP connect errors as transient instead of triggering spurious Saga rollbacks.

### TypeScript SDK

- Fixed: prevented permanent `120 MiB` `msgpackr` slab retention after large frames and added iterative MessagePack decode DoS validation (`MAX_MSGPACK_DEPTH = 128`, allowlisted extensions, strict UTF-8, no trailing bytes).
- Fixed: stopped re-entrant `Worker.close(false)` deadlocks via `AsyncLocalStorage`, kept active job heartbeats running during graceful close, suppressed auto-ACK after `Job.changeDelay()`, and added jittered backoff on `RegisterWorker`/`AuthError` failures.

### Python SDK

- Fixed: eliminated re-entrant `Worker.close()`/`Bunqueue.close()` AB-BA deadlocks, closed a `_poll_once` check-then-act race during `Worker.close()`, replaced `select.select()` with `select.poll()` for FDs `>= 1024`, serialized `SSLSocket` read/write, and added iterative MessagePack pre-validation.
- Fixed: decoded MessagePack `ext 0` (`undefined`) to `None`, preserved explicit `None` payloads/results, keyed active deliveries by sequence, added dynamic-frontier `AckBatcher` flushing (`50 ms` tail wait eliminated), and added bounded transient retries on `ACK`/`ACKB`/`FAIL`/`MoveToDelayed`.

### Go SDK

- Fixed: replaced upfront `64 MiB` frame allocation with incremental chunked reads and iterative MessagePack pre-validation (`msgpack_validate.go`), blocking `Map32`/`Array32`/`Bin32` OOM bombs and deep-nesting crashes.
- Fixed: aligned `RegisterWorker`/`Heartbeat`/`UnregisterWorker` onto the heartbeat connection for `clientId` fencing, replaced the `20 ms` post-batch worker poll sleep with immediate `activeChanged` wakeups and `ACKB` batching, suppressed auto-ACK on lease-bound transitions, fixed `Stop()`-before-`Run()` and concurrent `Close()` races, and preserved explicit `nil` data/results.

### Rust SDK

- Fixed: replaced `rustls::ClientConfig::builder()` with explicit `builder_with_provider(...)` (fixing Cargo `ring` feature unification), added `DeadlineTcpStream` closing TLS slow-drip bypasses while caching `SO_RCVTIMEO`/`SO_SNDTIMEO` deadlines (`44,020 -> 12` `setsockopt` syscalls per 10K drain), replaced per-job thread spawns with a fixed `WorkerPool` and `ACKB` batching, and switched to batched `JobHeartbeatB`.
- Fixed: wrapped processor execution in `catch_unwind` with an RAII heartbeat guard and immediate `FAIL`, prevented re-entrant `Connection::close()` stack overflow, enforced `MAX_MSGPACK_DEPTH = 128`, and preserved explicit `Value::Nil`.

## Before you upgrade

- **PostgreSQL HA schema advances `v22 -> v27` (`POSTGRES_MIN_COMPATIBLE_SCHEMA_VERSION = 27`, non-rolling from `v2.9.26`):** Drain and stop `v2.9.26` brokers first (`strategy: Recreate` or scale to `0`) before starting `v2.9.27` brokers. Mixed `v2.9.26` + `v2.9.27` pods fail closed (`PostgreSQL schema version 27 is newer than supported version 22`) because `v23` changes the metric commit lock order and `v25` widens `bunqueue_queue_state.{rate_limit,rate_count}` to `BIGINT`. Take a PostgreSQL backup before upgrading if downgrade rollback is required, and make sure `statementTimeoutMs` (default `30_000 ms`) covers the one-time `v26` partial GIN index build (`bunqueue_jobs_tags_gin_idx`) and `backfillPostgresJobTags()` pass on large tables. SQLite (`v37`), Workflow SQLite (`v2`), and Workflow PostgreSQL (`v2`) require zero schema migrations.
- **Exact short-lease PostgreSQL heartbeats (`v24` `lease_duration_ms`):** Durationless PostgreSQL `JobHeartbeat` / `JobHeartbeatB` renewals now preserve each job's persisted `lease_duration_ms` (`Math.max(stored.leaseDurationMs, remainingSpan)`) without inflating short `lockDuration < leaseDurationMs` leases up to the broker default. Workers using short `lockDuration` values (for example `4_000 ms`) now stall-recover at their configured `lockDuration`.
- **Zero breaking API, wire, CLI, or dependency changes:** `worker.name` stays the queue name (BullMQ v5 parity); optional display names live on `worker.opts.name` and `worker.workerName`. New wire fields (`weight`, `tags`, `minWaitMs`, `minWaiting`, `workerName`, `processedBy`) are omitted when unset or default, and `PublicJob.opts` stays an enumerable own property via a lazy self-promoting getter. Zero runtime dependencies added.
- **Strict HTTP/TCP validation, SSE timeouts, and error propagation:** `GET /queues/:queue/jobs/list?asc=` rejects duplicate or non-`"true"`/`"false"` values with HTTP `400`; TCP/WS `GetJobs` rejects non-boolean `asc`. `Bun.serve` HTTP listener `idleTimeout` increases from `10 s` to `120 s`, `200` `/events*` and `text/event-stream` SSE responses disable per-request idle timeouts, `GET /jobs/:id/stream` flushes `:connected` on open when no chunks or `done` frame are queued, and internal TCP `PUSH`/`PUSHB` errors emit structured broker `tcpLog.error` diagnostics. TCP `Queue.getJob()` / `getJobState()`, async queue controls, job logs, and flow child methods now throw on `{ ok: false }` broker/storage rejections instead of silently returning `null`/`0`/`false`/`{}`.
- **Bounded `/health`, CORS `Last-Event-ID`, and new protocol bounds:** `GET /health` fast-paths `503` on degraded storage and falls back to snapshot counts after `500 ms`; CORS `Access-Control-Allow-Headers` now includes `Last-Event-ID`. Invalid `weight`, `tags` (`> 64` or `> 256` chars or `\0`), `minWaitMs`/`minWaiting`, `workerName`/`RegisterWorker.name` (`> 256` UTF-16 code units or `\0`), or `job.stream()` arguments (`> 64 KiB` chunk, `event` `> 64` chars or `'done'`) fail closed before I/O.
- **SQLite WAL tuning, transaction atomicity, PostgreSQL cron batching, `TCP_NODELAY`, and separate SDK publication:** Core SQLite adds `PRAGMA wal_autocheckpoint = 8000` (32 MiB) and `journal_size_limit = 67108864` (64 MiB). SQLite `WorkflowStore` sets `PRAGMA synchronous = NORMAL` only when WAL mode activates (alongside `wal_autocheckpoint = 8000`, `journal_size_limit = 67108864`, `cache_size = -64000`, `temp_store = MEMORY`, and `mmap_size = 268435456`), trading OS power-loss durability (an up to ~32 MiB WAL checkpoint window) compared to previous `FULL` while preserving process `SIGKILL` crash-safety. `AgentJournal` now sets `cache_size = -16000` (~16 MiB) and `mmap_size = 67108864` (64 MiB) per open journal while keeping `PRAGMA synchronous = FULL`. Homogeneous durable SQLite `pushBatch` and multi-job `retryDlq` now commit all-or-nothing in a single SQLite transaction instead of leaving partial prefixes on mid-batch disk or constraint errors. PostgreSQL `claimDuePostgresCrons()` drains up to `1,000` due crons per tick (`100`-cron `unnest` chunks), canonical TypeScript TCP sockets set `TCP_NODELAY`, `bunqueue-mcp` HTTP skips the unused startup stdio `McpServer`, Workflow Engine marks internal `__wf:steps` jobs `durable: true`, `bunqueue start` reads standard `COLORTERM`/`TERM_PROGRAM` (zero new `BUNQUEUE_*` env vars), and official SDK packages (`bunqueue-client` `0.2.5`, Python `0.2.1`, Go, Rust `0.2.0`) continue to publish separately via `sdk-release.yml`.

## Thanks to 1 contributor!

- [@egeominotti](https://github.com/egeominotti)

---

[← bunqueue v2.9.26](/blog/bunqueue-v2-9-26/) · [Release on GitHub](https://github.com/egeominotti/bunqueue/releases/tag/v2.9.27) · [Commits since v2.9.26](https://github.com/egeominotti/bunqueue/compare/v2.9.26...v2.9.27) · [Full changelog](/changelog/) · [All posts](/blog/)
