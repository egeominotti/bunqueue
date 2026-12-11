---
title: "bunqueue v2.9.28"
description: "Zero runtime dependencies with a native MessagePack codec, -40.7% SQLite WAL writes, PostgreSQL v28 index cleanup, and a 16-lesson interactive tutorial."
head:
  - tag: meta
    attrs:
      property: og:image
      content: https://bunqueue.dev/og/blog/bunqueue-v2-9-28.png
  - tag: meta
    attrs:
      property: og:type
      content: article
  - tag: meta
    attrs:
      property: article:published_time
      content: "2026-12-11"
---

<div class="bq-wrap bq-hero">
  <span class="bq-eyebrow">blog · release</span>
  <h1 class="bq-hero-h1 bq-bench-h1">bunqueue <em>v2.9.28</em></h1>
  <p class="bq-hero-sub">Zero runtime dependencies in both bunqueue and bunqueue-client via a faster native MessagePack codec and direct CompactJob serialization, 40.7% less SQLite WAL write amplification, PostgreSQL v28 and SQLite v38 redundant index removal, lazy SSE/WS broadcast timers, and a redesigned documentation site with a 16-lesson in-browser interactive tutorial.</p>
</div>

<p class="bq-release-byline"><img src="https://github.com/egeominotti.png?size=64" alt="" width="28" height="28" loading="lazy" /> <a class="bq-release-author" href="https://github.com/egeominotti">egeominotti</a></p>

bunqueue v2.9.28 includes 3 commits since v2.9.27 with zero breaking API changes. Every observable behavior change and the PostgreSQL `v27 -> v28` upgrade steps are listed in [Before you upgrade](#before-you-upgrade).

#### To install bunqueue v2.9.28

```bash title="curl"
curl -fsSL https://bunqueue.dev/install.sh | sh -s -- --version 2.9.28
```

```powershell title="powershell"
$env:BUNQUEUE_VERSION="2.9.28"; irm https://bunqueue.dev/install.ps1 | iex
```

```bash title="bun"
bun add bunqueue@2.9.28
```

```bash title="npm"
npm install bunqueue@2.9.28
```

```bash title="docker"
TAG=2.9.28
docker run -p 6789:6789 -p 6790:6790 ghcr.io/egeominotti/bunqueue:$TAG
```

#### To upgrade bunqueue

```bash
bun add bunqueue@latest
```

## Zero runtime dependencies with a native MessagePack codec

`msgpackr` has been removed completely from `package.json` and `sdk/typescript/package.json`. Both `bunqueue` and `bunqueue-client` now ship with an empty `dependencies` block, backed by a portable pure-TypeScript MessagePack codec (`src/shared/msgpack/` and `sdk/typescript/src/msgpack-*.ts`) and a native `structuredClone` Workflow Engine codec (`src/client/workflow/storeCodec*.ts`).

Wire frames, SQLite and PostgreSQL job blobs, all four official SDKs (`C01-C23`), and pre-existing `msgpackr { structuredClone: true }` Workflow blobs remain 100% backward compatible with zero migrations.

### Single-pass decoding, bounded slabs, and direct `CompactJob` serialization

Previously, every incoming TCP frame ran two passes: `validateMessagePackFrame`, `msgpackr` decoding, and a separate `__proto__` scan, plus binary view rewrites on encode. The native codec folds framing, validation, and decoding into one pass with a reusable zero-allocation decoder state, a 4-byte ASCII fast-path covering 36-byte UUIDv7 strings, a 4096-slot `Math.imul` fixstr key cache, and a bounded encoder slab (`<= 512 KiB`) using 1-byte `fixmap` headers for `<= 15`-key objects.

`CompactJob` also implements a zero-allocation `MSGPACK_ENCODE` direct-write hook (`src/domain/job/compactJobMsgpack.ts`) using pre-encoded keys and 3 single-`memcpy` default blocks. It skips allocating a 47-field `toJSON()` object and avoids materializing the lazy `_tl` timeline while producing byte-for-byte identical standard MessagePack (`2.85x` / `+184.6%` faster 100-job `PULLB` encoding: `10,941 -> 31,133 batches/s`, `3.11M jobs/s`).

<figure class="bqd not-content k8s-iso">
<div class="k8s-iso-head">
<span class="k8s-iso-eyebrow">Zero-Dependency Serialization &amp; Storage</span>
<p class="k8s-iso-title">Native MessagePack Pipeline, Direct CompactJob Encoding &amp; SQLite WAL Write Reduction</p>
</div>
<div class="k8s-iso-body">
<svg class="k8s-iso-svg" viewBox="0 0 760 340" role="img" aria-labelledby="v2928-iso-codec-title">
<title id="v2928-iso-codec-title">2.5D isometric architecture of the zero-dependency native MessagePack codec, direct CompactJob serializer, and SQLite v38 write-amplification reduction in bunqueue v2.9.28</title>
<rect x="12" y="12" width="362" height="316" rx="12" fill="var(--bqd-panel)" stroke="var(--bqd-line)" stroke-width="1.2" />
<text x="28" y="34" fill="var(--bqd-tone-emerald)" font-size="9.4" font-weight="740" class="k8s-iso-mono">A · ZERO-DEP NATIVE MSGPACK (0 RUNTIME DEPS)</text>
<g stroke-width="1.2">
<polygon points="88,76 134,92 88,108 42,92" class="iso-top-teal" />
<polygon points="42,92 88,108 88,126 42,110" class="iso-left-teal" />
<polygon points="88,108 134,92 134,110 88,126" class="iso-right-teal" />
<text x="88" y="95" text-anchor="middle" fill="var(--bqd-ink)" font-size="8.6" font-weight="740">CompactJob</text>
<polygon points="193,76 239,92 193,108 147,92" class="iso-top-indigo" />
<polygon points="147,92 193,108 193,126 147,110" class="iso-left-indigo" />
<polygon points="193,108 239,92 239,110 193,126" class="iso-right-indigo" />
<text x="193" y="95" text-anchor="middle" fill="var(--bqd-ink)" font-size="8.4" font-weight="740">Slab 512K</text>
<polygon points="298,76 344,92 298,108 252,92" class="iso-top-pink" />
<polygon points="252,92 298,108 298,126 252,110" class="iso-left-pink" />
<polygon points="298,108 344,92 344,110 298,126" class="iso-right-pink" />
<text x="298" y="95" text-anchor="middle" fill="var(--bqd-ink)" font-size="8.4" font-weight="740">1-Pass Dec</text>
<path d="M 136 94 L 145 94" class="iso-flow" stroke="var(--bqd-tone-emerald)" />
<path d="M 241 94 L 250 94" class="iso-flow" stroke="var(--bqd-tone-indigo)" />
</g>
<text x="28" y="154" fill="var(--bqd-ink)" font-size="10" font-weight="660">100-Job PULLB Direct Encode (3.11M jobs/s)</text>
<text x="358" y="154" text-anchor="end" fill="var(--bqd-tone-emerald)" font-size="10" font-weight="740" class="k8s-iso-mono">2.85x</text>
<rect x="28" y="161" width="330" height="8" rx="4" fill="var(--bqd-line)" />
<rect x="28" y="161" width="286" height="8" rx="4" fill="var(--bqd-tone-emerald)" />
<text x="28" y="192" fill="var(--bqd-ink)" font-size="10" font-weight="660">Core Small Decode (2.11M -&gt; 5.36M ops/s)</text>
<text x="358" y="192" text-anchor="end" fill="var(--bqd-tone-emerald)" font-size="10" font-weight="740" class="k8s-iso-mono">2.54x</text>
<rect x="28" y="199" width="330" height="8" rx="4" fill="var(--bqd-line)" />
<rect x="28" y="199" width="254" height="8" rx="4" fill="var(--bqd-tone-emerald)" />
<text x="28" y="230" fill="var(--bqd-ink)" font-size="10" font-weight="660">Workflow Unpack (594K -&gt; 2.71M ops/s)</text>
<text x="358" y="230" text-anchor="end" fill="var(--bqd-tone-indigo)" font-size="10" font-weight="740" class="k8s-iso-mono">4.57x</text>
<rect x="28" y="237" width="330" height="8" rx="4" fill="var(--bqd-line)" />
<rect x="28" y="237" width="318" height="8" rx="4" fill="var(--bqd-tone-indigo)" />
<text x="28" y="268" fill="var(--bqd-ink)" font-size="10" font-weight="660">Node 24 TS SDK Drain 4x50 (88.6K -&gt; 111.1K)</text>
<text x="358" y="268" text-anchor="end" fill="var(--bqd-tone-pink)" font-size="10" font-weight="740" class="k8s-iso-mono">+25.4%</text>
<rect x="28" y="275" width="330" height="8" rx="4" fill="var(--bqd-line)" />
<rect x="28" y="275" width="220" height="8" rx="4" fill="var(--bqd-tone-pink)" />
<text x="28" y="308" fill="var(--bqd-muted)" font-size="8.6" class="k8s-iso-mono">10/10 codec wins vs msgpackr 1.11.8 · 0 runtime deps</text>
<rect x="386" y="12" width="362" height="316" rx="12" fill="var(--bqd-panel)" stroke="var(--bqd-line)" stroke-width="1.2" />
<text x="402" y="34" fill="var(--bqd-tone-indigo)" font-size="9.4" font-weight="740" class="k8s-iso-mono">B · SQLITE v38 &amp; PG v28 STORAGE EFFICIENCY</text>
<g stroke-width="1.2">
<polygon points="462,76 508,92 462,108 416,92" class="iso-top-teal" />
<polygon points="416,92 462,108 462,126 416,110" class="iso-left-teal" />
<polygon points="462,108 508,92 508,110 462,126" class="iso-right-teal" />
<text x="462" y="95" text-anchor="middle" fill="var(--bqd-ink)" font-size="8.6" font-weight="740">SQLite v38</text>
<polygon points="567,76 613,92 567,108 521,92" class="iso-top-indigo" />
<polygon points="521,92 567,108 567,126 521,110" class="iso-left-indigo" />
<polygon points="567,108 613,92 613,110 567,126" class="iso-right-indigo" />
<text x="567" y="95" text-anchor="middle" fill="var(--bqd-ink)" font-size="8.6" font-weight="740">PG v28</text>
<polygon points="672,76 718,92 672,108 626,92" class="iso-top-pink" />
<polygon points="626,92 672,108 672,126 626,110" class="iso-left-pink" />
<polygon points="672,108 718,92 718,110 672,126" class="iso-right-pink" />
<text x="672" y="95" text-anchor="middle" fill="var(--bqd-ink)" font-size="8.2" font-weight="740">Lazy Timers</text>
<path d="M 510 94 L 519 94" class="iso-flow" stroke="var(--bqd-tone-emerald)" />
<path d="M 615 94 L 624 94" class="iso-flow" stroke="var(--bqd-tone-indigo)" />
</g>
<text x="402" y="154" fill="var(--bqd-ink)" font-size="10" font-weight="660">SQLite WAL Bytes Written (1.49 GB -&gt; 883.5 MB)</text>
<text x="732" y="154" text-anchor="end" fill="var(--bqd-tone-emerald)" font-size="10" font-weight="740" class="k8s-iso-mono">-40.7%</text>
<rect x="402" y="161" width="330" height="8" rx="4" fill="var(--bqd-line)" />
<rect x="402" y="161" width="196" height="8" rx="4" fill="var(--bqd-tone-emerald)" />
<text x="402" y="192" fill="var(--bqd-ink)" font-size="10" font-weight="660">eBPF pwrite64 / fsync Syscalls</text>
<text x="732" y="192" text-anchor="end" fill="var(--bqd-tone-emerald)" font-size="10" font-weight="740" class="k8s-iso-mono">-41.5%</text>
<rect x="402" y="199" width="330" height="8" rx="4" fill="var(--bqd-line)" />
<rect x="402" y="199" width="193" height="8" rx="4" fill="var(--bqd-tone-emerald)" />
<text x="402" y="230" fill="var(--bqd-ink)" font-size="10" font-weight="660">SQLite WAL Drain 20K (12,464 -&gt; 17,442 /s)</text>
<text x="732" y="230" text-anchor="end" fill="var(--bqd-tone-indigo)" font-size="10" font-weight="740" class="k8s-iso-mono">+39.9%</text>
<rect x="402" y="237" width="330" height="8" rx="4" fill="var(--bqd-line)" />
<rect x="402" y="237" width="275" height="8" rx="4" fill="var(--bqd-tone-indigo)" />
<text x="402" y="268" fill="var(--bqd-ink)" font-size="10" font-weight="660">Proxmox Durable Bulk (vs BullMQ 52,935 /s)</text>
<text x="732" y="268" text-anchor="end" fill="var(--bqd-tone-pink)" font-size="10" font-weight="740" class="k8s-iso-mono">101,142 /s</text>
<rect x="402" y="275" width="330" height="8" rx="4" fill="var(--bqd-line)" />
<rect x="402" y="275" width="310" height="8" rx="4" fill="var(--bqd-tone-pink)" />
<text x="402" y="308" fill="var(--bqd-muted)" font-size="8.6" class="k8s-iso-mono">16 redundant indexes dropped · 0 idle SSE/WS timers</text>
</svg>
</div>
<figcaption class="k8s-iso-caption"><strong>Zero dependencies, higher throughput:</strong> single-pass decoding, direct CompactJob serialization, and dropping 16 redundant indexes cut serialization overhead and SQLite WAL writes together.</figcaption>
</figure>

On native macOS (Bun `1.4.5`, same-host median of 5 runs), the native codec wins 10/10 micro-benchmarks against `msgpackr 1.11.8`:

| Codec Micro-Benchmark | `msgpackr 1.11.8` | Native zero-dep | Speedup |
| --- | ---: | ---: | ---: |
| Core small encode | `3.28M ops/s` | **`6.84M ops/s`** | **`+108.7%` (`2.09x`)** |
| Framed small encode | `4.48M ops/s` | **`6.85M ops/s`** | **`+53.1%`** |
| Core small decode | `2.11M ops/s` | **`5.36M ops/s`** | **`+154.0%` (`2.54x`)** |
| 100-job batch encode | `84.6K ops/s` | **`108.3K ops/s`** | **`+28.0%`** |
| 100-job batch decode | `35.5K ops/s` | **`70.9K ops/s`** | **`+99.6%` (`2.00x`)** |
| SDK small serialize | `1.52M ops/s` | **`3.74M ops/s`** | **`+145.9%` (`2.46x`)** |
| SDK small decode | `2.25M ops/s` | **`5.49M ops/s`** | **`+144.4%` (`2.44x`)** |
| SDK 100-job decode | `35.5K ops/s` | **`72.5K ops/s`** | **`+104.4%` (`2.04x`)** |
| Workflow `pack` | `1.05M ops/s` | **`2.72M ops/s`** | **`+160.6%` (`2.61x`)** |
| Workflow `unpack` | `594K ops/s` | **`2.71M ops/s`** | **`+356.6%` (`4.57x`)** |

End-to-end A/B results on native macOS Apple M5 Max (5-run median, base `67392eeb` with `msgpackr` vs native codec + `CompactJob[MSGPACK_ENCODE]`):

| End-to-End Workload | `msgpackr` | Native zero-dep | Delta |
| --- | ---: | ---: | ---: |
| Node 24 `bunqueue-client` `Worker` drain (`4x50`) | `88,576 jobs/s` | **`111,053 jobs/s`** | **`+25.4%`** |
| Node 24 `bunqueue-client` `addBulk` | `310,768 jobs/s` | **`352,646 jobs/s`** | **`+13.5%`** |
| Node 24 `bunqueue-client` single `add` (`p99`) | `27,076 ops/s` (`72.2 us`) | **`28,208 ops/s` (`69.0 us`)** | **`+4.2%`** |
| TCP in-memory `addBulk` | `300,144 jobs/s` | **`346,580 jobs/s`** | **`+15.5%`** |
| TCP in-memory `Worker` drain | `99,509 jobs/s` | **`111,300 jobs/s`** | **`+11.8%`** |
| TCP in-memory pipelined `add` | `130,759 ops/s` | **`141,113 ops/s`** | **`+7.9%`** |
| TCP SQLite WAL single `add` (`p99`) | `16,681 ops/s` (`489.2 us`) | **`18,913 ops/s` (`436.9 us`)** | **`+13.4%` (`-10.7%` p99)** |
| `bench/tcp-bench.ts` `PUSHB` (`p99` RTT) | `130,436 ops/s` (`527 us`) | **`149,461 ops/s` (`457 us`)** | **`+14.6%` (`-13.3%` p99)** |
| `bench/workflow-engine.ts` TCP signal | `854 wf/s` | **`906 wf/s`** | **`+6.1%`** |
| `bench/workflow-engine.ts` Embedded linear | `1,040 wf/s` | **`1,094 wf/s`** | **`+5.2%`** |

### SQLite WAL write-amplification cuts, PostgreSQL `v28`, and lazy timers

SQLite migration `v38` replaces per-event `queue_events` row and MessagePack BLOB inserts/deletes with exact persisted per-queue `queue_event_counts` (0 SQLite writes on non-terminal batches once a queue reaches `maxEvents`), drops 9 redundant or zero-query core indexes, and routes `loadCompletedJobs` onto `idx_jobs_completed_retention_global`. Workflow SQLite `v3` drops 2 prefix-redundant indexes (`idx_wf_name`, `idx_wf_state`).

PostgreSQL `v28` drops 5 unused, redundant, or HOT-blocking indexes, splits `prunePostgresGroupStates()` so policyless groups delete without an intermediate `UPDATE`, moves `sweepPostgresEventRetention()` off `bunqueue_events` scans onto `bunqueue_event_retention_state` + `bunqueue_event_retention_deltas`, and inlines `clock_timestamp()` in `drainDuePostgresCrons()` to halve idle 4 Hz cron polling round-trips. `SseHandler` and `WsHandler` now share `LazyBroadcastTimers` so 0 periodic `setInterval` timers run when 0 clients are connected.

On Proxmox Debian 13 SQLite WAL A/B (3-run median):

| SQLite WAL Metric | Before | After (`v38`) | Delta |
| --- | ---: | ---: | ---: |
| `drain20k` throughput | `12,464 jobs/s` | **`17,442 jobs/s`** | **`+39.9%`** |
| `bulk20k` throughput | `73,436 jobs/s` | **`95,329 jobs/s`** | **`+29.8%`** |
| `concurrent64` throughput | `79,464 jobs/s` | **`101,850 jobs/s`** | **`+28.2%`** |
| `durableSingle1k` throughput | baseline | faster | **`+12.9%`** |
| Broker RSS | `196 MB` | **`171 MB`** | **`-12.8%`** |
| WAL bytes written | `1.49 GB` | **`883.5 MB`** | **`-40.7%`** |
| eBPF `pwrite64` / `fsync` syscalls | baseline | reduced | **`-41.5%` / `-41.0%`** |

On a fresh Debian 13 Proxmox KVM VM (22 vCPU AMD Ryzen 9 9950X, 5-rep `bench/vs-bullmq` side-by-side against `BullMQ 6.7.12` + `Redis 8.10.2`), durable SQLite WAL reached `104,740 jobs/s` concurrent enqueue (`1.47x` vs BullMQ `71,178`), `101,142 jobs/s` bulk enqueue (`1.91x` vs `52,935`), `10,493 jobs/s` serial enqueue (`1.14x` vs `9,166`), `0.80 ms` `1k/s` pickup `p50` (`1.11x` vs `0.89 ms`), `7.35 ms` delayed `p50` (`5.29x` vs `38.92 ms`), `10,185 jobs/s` drain `1x50`, `2,295 jobs/s` retry, and `1,204.2 MiB` 1M-job RSS (`49.2 MiB` idle). In memory, bunqueue reached `308,864 jobs/s` bulk enqueue (`4.88x` vs `63,309`), `291,331 jobs/s` concurrent (`3.32x`), `76,458 jobs/s` drain `1x50` (`1.76x`), `0.69-0.93 ms` pickup `p50` up to `10k/s` (`1.26x-1.58x`), `2.88 ms` delayed `p50` (`14.23x`), `15,280 jobs/s` retry (`4.21x`), and `1,105.8 MiB` 1M-job RSS (`45.8 MiB` idle).

## New in docs: Elysia-style editorial layout and 16-lesson Interactive Tutorial

All public guides, API references, examples, `README.md`, and internal engineering docs have been rewritten into a concise, code-first editorial format with soft dark-slate surfaces (`#0d0f14`), elevated code blocks (`#141822`), sky-blue prose links (`#7dd3fc` dark / `#0369a1` light), a flat 2-level sidebar (`103 -> 60` links), a scannable [`/table-of-content/`](/table-of-content/) hub, and `21` zero-chain `301` redirects in `docs/vercel.json`.

A new 3-pane in-browser [Interactive Tutorial](/tutorial/) ships with `16` executable TypeScript lessons across `5` chapters and live job-state pipeline lanes:

| Chapter | Lessons Covered |
| --- | --- |
| **1. Basics** | `Queue` + `Worker`, job priorities, delayed jobs, progress and logs |
| **2. Reliability** | Retries and `UnrecoverableError`, Dead Letter Queue (DLQ), deduplication |
| **3. Scheduling & Control** | Cron/repeating jobs, FIFO groups, weighted TPM rate limits, `pause`/`resume`/`minWaiting` |
| **4. Modes & AI/GPU** | Simple Mode `Bunqueue`, GPU capability tag routing, live token streaming (`job.stream()`) |
| **5. Orchestration** | `FlowProducer` parent-child trees, `Workflow` + Saga `.compensate()` + `.waitFor()`/`engine.signal()` |

## Other improvements

- **Proxmox clean Debian 13 KVM VM validation gate:** Retired OrbStack macOS virtualization across repository rules, docs, and skills in favor of `scripts/proxmox-gate.sh` and `scripts/proxmox-vm.sh` (configured strictly via `BUNQUEUE_PROXMOX_HOST` with zero hardcoded private IPs), provisioning a fresh disposable Debian 13 KVM VM (`--cpu host`, `--balloon 0`) for candidate and release validation and destroying and purging it (`qm destroy --purge`) on every exit path.
- **Post-release `v2.9.27` metadata refresh:** Refreshed `docs/src/data/releaseMeta.json` after live npm, Docker, and GitHub Release publication of `v2.9.27` and aligned `bunqueue-v2-9-27.md` commit count (`40` commits since `v2.9.26`).

## Bugfixes

### Storage & SSE

- Fixed: SQLite `writeQueueEvents`, `applyQueueEvents`, `trimQueueEvents`, and `clearQueueTelemetry` now report whether a write ran (`wrote: boolean`) so zero-write batches cannot falsely clear `diskFull` state, and `SseHandler` cleans up enqueue-before-register streams while normalizing non-finite limits.

### Serialization & Workflow

- Fixed: core, TypeScript SDK, and Workflow native MessagePack codecs reserve exact `2 + len * 3` slab bytes for multi-byte `< 32`-char strings, enforce `MAX_WF_DEPTH` and upfront byte bounds across all legacy/v1 opcodes, use `Array.isArray` and `Object.hasOwn` against shadowed keys, preserve cyclic `Error` identity, and reject `new Date(NaN)` with `RangeError('Invalid Date')`.

## Before you upgrade

- **Zero runtime dependencies and Workflow v1 blob header:** Both `bunqueue` and `bunqueue-client` drop `msgpackr` completely (`dependencies` is empty). Upgrading is seamless with zero migrations: wire frames, SQLite/PostgreSQL job blobs, all four SDKs (`C01-C23`), and pre-existing `msgpackr { structuredClone: true }` Workflow blobs decode automatically. New Workflow blobs carry a disjoint `0xd4 0x76 0x01` v1 header, so downgrading requires stopping writes or draining before rolling back to a pre-native-codec broker.
- **PostgreSQL `v27 -> v28` (non-rolling), SQLite `v37 -> v38`, and Workflow SQLite `v2 -> v3`:** For PostgreSQL HA deployments, drain and stop `v2.9.27` brokers first (`strategy: Recreate` or scale to `0`) before starting `v2.9.28` brokers because `POSTGRES_MIN_COMPATIBLE_SCHEMA_VERSION = 28` rejects mixed `v27`/`v28` brokers. SQLite migration `38` backfills per-queue event counts into `queue_event_counts`, drops `queue_events` and `idx_queue_events_queue_id`, and drops 9 redundant indexes; Workflow SQLite `v3` (`WORKFLOW_SQLITE_MIN_COMPATIBLE_SCHEMA_VERSION = 3`) drops `idx_wf_name` and `idx_wf_state`; PostgreSQL `v28` drops 5 redundant or HOT-blocking indexes.

## Thanks to 1 contributor!

- [@egeominotti](https://github.com/egeominotti)

---

[← bunqueue v2.9.27](/blog/bunqueue-v2-9-27/) · [Release on GitHub](https://github.com/egeominotti/bunqueue/releases/tag/v2.9.28) · [Commits since v2.9.27](https://github.com/egeominotti/bunqueue/compare/v2.9.27...v2.9.28) · [Full changelog](/changelog/) · [All posts](/blog/)
