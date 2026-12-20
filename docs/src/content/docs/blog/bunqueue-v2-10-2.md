---
title: "bunqueue v2.10.2"
description: "Bun 1.5.0 upgrade, native AOT Docker builds (-30.0% peak RSS, 4.2x boot), built-in bun lint, workflow error fix, and 5.02x vs-BullMQ benchmarks."
head:
  - tag: meta
    attrs:
      property: og:image
      content: https://bunqueue.dev/og/blog/bunqueue-v2-10-2.png
  - tag: meta
    attrs:
      property: og:type
      content: article
  - tag: meta
    attrs:
      property: article:published_time
      content: "2026-12-20"
---

<div class="bq-wrap bq-hero">
  <span class="bq-eyebrow">blog · release</span>
  <h1 class="bq-hero-h1 bq-bench-h1">bunqueue <em>v2.10.2</em></h1>
  <p class="bq-hero-sub">Upgraded to Bun 1.5.0 with native AOT Docker images and binaries (<code>-30.0%</code> peak RSS, <code>4.2x</code> faster boot, <code>3.84x</code> faster S3 gzip backups), built-in <code>bun lint</code>, workflow lease-release and error-precedence fix, and refreshed Ryzen 9 9950X benchmarks hitting <code>348,008 jobs/s</code> in-memory bulk add (<code>5.02x</code> vs BullMQ), <code>16,782 jobs/s</code> durable SQLite WAL drain (<code>+83.2%</code>), and <code>855 MiB</code> 1M-job broker RSS (<code>-22.7%</code>).</p>
</div>

<p class="bq-release-byline"><img src="https://github.com/egeominotti.png?size=64" alt="" width="28" height="28" loading="lazy" /> <a class="bq-release-author" href="https://github.com/egeominotti">egeominotti</a></p>

bunqueue v2.10.2 ships 4 commits since v2.10.1 with zero database schema migrations (Core SQLite stays on `v41`, PostgreSQL stays on `v31`, Workflow SQLite stays on `v3`, Workflow PostgreSQL stays on `v2`) and full TCP wire compatibility with `bunqueue-client@0.3.0` and `0.3.1`. Every packaging, tooling, and workflow change is listed in [Before you upgrade](#before-you-upgrade).

#### To install bunqueue v2.10.2

```bash title="curl"
curl -fsSL https://bunqueue.dev/install.sh | sh -s -- --version 2.10.2
```

```powershell title="powershell"
$env:BUNQUEUE_VERSION="2.10.2"; irm https://bunqueue.dev/install.ps1 | iex
```

```bash title="bun"
bun add bunqueue@2.10.2
```

```bash title="npm"
npm install bunqueue@2.10.2
```

```bash title="docker"
TAG=2.10.2
docker run -p 6789:6789 -p 6790:6790 ghcr.io/egeominotti/bunqueue:$TAG
```

#### To upgrade bunqueue

```bash
bunqueue update
```

## Bun 1.5.0, native AOT Docker images, and Ryzen 9 9950X benchmarks

### Native AOT compilation for Docker images and local builds

`Dockerfile` now builds each official variant (`alpine`, `debian`, `slim`, `distroless`) on native host architectures using Bun 1.5's Ahead-of-Time compiler (`bun compile --no-script --aot-allow-code-from-disk --compile-autoload-dotenv`) via per-variant builder stages (`oven/bun:1.5.0-alpine` for musl and `oven/bun:1.5.0` for glibc) instead of `$BUILDPLATFORM` JIT cross-compilation. `--aot-allow-code-from-disk` keeps dynamic `bunqueue.config.*` imports and `SandboxedWorker` scripts working, and `--compile-autoload-dotenv` preserves pre-AOT `.env` autoloading.

```bash
# Build a native AOT standalone binary locally
bun run build

# Fallback to JIT compilation (or cross-target builds)
bun run build:jit
```

Measured on a fresh Debian 13 Proxmox KVM VM (`AMD Ryzen 9 9950X`, `--cpu host --balloon 0`, 5 rounds x 50,000 TCP + SQLite WAL jobs, `addBulk` batch 100, `Worker` concurrency 32 / batch 50):

| Metric (Ryzen 9 9950X KVM, 5 rounds x 50K TCP+SQLite WAL) | Bun 1.4.5 (JIT) | Bun 1.5.0 (JIT) | Bun 1.5.0 AOT (`bun compile`) | Delta AOT vs 1.4.5 |
| --- | ---: | ---: | ---: | ---: |
| Binary size (`x86_64` Linux) | `106 MB` | `156 MB` | **`88 MB`** | **`-17.0%`** (`-43.6%` vs 1.5 JIT) |
| CLI `--version` startup (20 runs/round) | `39.84 ms` | `34.19 ms` | **`4.67 ms`** | **`8.5x` faster** |
| Server boot to `/health` | `49.3 ms` | `43.4 ms` | **`11.7 ms`** | **`4.2x` faster** |
| Idle RSS / Idle CPU (3s sample) | `52.7 MiB` / `10.00 ms/s` | `42.7 MiB` / `13.33 ms/s` | **`41.5 MiB` / `3.33 ms/s`** | **`-21.3%` / `-66.7%`** |
| HTTP `/health` (1,000 sequential req) | `8,916 req/s` | `9,102 req/s` | **`9,110 req/s`** | **`+2.2%`** |
| TCP `addBulk` (50K jobs, batch 100) | `140,864 jobs/s` | `141,662 jobs/s` | **`153,397 jobs/s`** | **`+8.9%`** |
| TCP `Worker` drain (50K, `c=32`, batch 50) | `27,232 jobs/s` | `27,390 jobs/s` | **`28,058 jobs/s`** | **`+3.0%`** |
| Post-bench RSS / Peak RSS (`VmHWM`) | `281.2` / `283.1 MiB` | `265.8` / `266.5 MiB` | **`198.3` / `198.3 MiB`** | **`-29.5%` / `-30.0%`** |
| S3 backup `gzipAsync` (`50 MB` payload, 3 runs) | `91.4 ms` (`1,069 KB`) | **`23.8 ms` (`381 KB`)** | **`23.8 ms` (`381 KB`)** | **`3.84x` faster (`-64.4%` size)** |

Offline `scripts/test-docker-image.ts` production checks passed on `alpine` (`147.98 MB`), `distroless` (`187.08 MB`), and `slim` (`278.59 MB`).

<figure class="bqd not-content k8s-iso">
<div class="k8s-iso-head">
<span class="k8s-iso-eyebrow">v2.10.2 Runtime &amp; AOT Pipeline</span>
<p class="k8s-iso-title">Native Per-Variant AOT Docker Builds &amp; Bun 1.5.0 Runtime Gains</p>
</div>
<div class="k8s-iso-body">
<svg class="k8s-iso-svg" viewBox="0 0 760 320" role="img" aria-labelledby="v2102-iso-aot-title">
<title id="v2102-iso-aot-title">2.5D isometric diagram of native per-variant Bun 1.5.0 AOT compilation and measured Ryzen 9 9950X memory, boot, and throughput gains in bunqueue v2.10.2</title>
<rect x="12" y="12" width="362" height="296" rx="12" fill="var(--bqd-panel)" stroke="var(--bqd-line)" stroke-width="1.2" />
<text x="28" y="35" fill="var(--bqd-tone-emerald)" font-size="10.5" font-weight="740" class="k8s-iso-mono">A · NATIVE AOT BUILD PIPELINE</text>
<g stroke-width="1.2">
<polygon points="88,76 134,92 88,108 42,92" class="iso-top-teal" />
<polygon points="42,92 88,108 88,126 42,110" class="iso-left-teal" />
<polygon points="88,108 134,92 134,110 88,126" class="iso-right-teal" />
<text x="88" y="96" text-anchor="middle" fill="var(--bqd-ink)" font-size="9.5" font-weight="740">bun check</text>
<polygon points="193,76 239,92 193,108 147,92" class="iso-top-indigo" />
<polygon points="147,92 193,108 193,126 147,110" class="iso-left-indigo" />
<polygon points="193,108 239,92 239,110 193,126" class="iso-right-indigo" />
<text x="193" y="96" text-anchor="middle" fill="var(--bqd-ink)" font-size="9.5" font-weight="740">bun compile</text>
<polygon points="298,76 344,92 298,108 252,92" class="iso-top-pink" />
<polygon points="252,92 298,108 298,126 252,110" class="iso-left-pink" />
<polygon points="298,108 344,92 344,110 298,126" class="iso-right-pink" />
<text x="298" y="96" text-anchor="middle" fill="var(--bqd-ink)" font-size="9.5" font-weight="740">4 Images</text>
<path d="M 136 94 L 145 94" class="iso-flow" stroke="var(--bqd-tone-emerald)" />
<path d="M 241 94 L 250 94" class="iso-flow" stroke="var(--bqd-tone-indigo)" />
</g>
<text x="28" y="156" fill="var(--bqd-ink)" font-size="10" font-weight="660">1. oven/bun:1.5.0-alpine (musl) + glibc</text>
<text x="28" y="182" fill="var(--bqd-ink)" font-size="10" font-weight="660">2. --aot-allow-code-from-disk for configs</text>
<text x="28" y="208" fill="var(--bqd-ink)" font-size="10" font-weight="660">3. --compile-autoload-dotenv for .env</text>
<text x="28" y="234" fill="var(--bqd-ink)" font-size="10" font-weight="660">4. Native amd64 &amp; arm64 CI runners</text>
<text x="28" y="260" fill="var(--bqd-ink)" font-size="10" font-weight="660">5. 88 MB x86_64 binary (-17.0% vs 1.4.5)</text>
<text x="28" y="290" fill="var(--bqd-muted)" font-size="9.5" class="k8s-iso-mono">bun run lint --quiet · 0 errors / 2,960 files</text>
<rect x="386" y="12" width="362" height="296" rx="12" fill="var(--bqd-panel)" stroke="var(--bqd-line)" stroke-width="1.2" />
<text x="402" y="35" fill="var(--bqd-tone-indigo)" font-size="10.5" font-weight="740" class="k8s-iso-mono">B · RYZEN 9 9950X KVM RESULTS</text>
<g stroke-width="1.2">
<polygon points="462,76 508,92 462,108 416,92" class="iso-top-teal" />
<polygon points="416,92 462,108 462,126 416,110" class="iso-left-teal" />
<polygon points="462,108 508,92 508,110 462,126" class="iso-right-teal" />
<text x="462" y="96" text-anchor="middle" fill="var(--bqd-ink)" font-size="9.5" font-weight="740">5.02x</text>
<polygon points="567,76 613,92 567,108 521,92" class="iso-top-indigo" />
<polygon points="521,92 567,108 567,126 521,110" class="iso-left-indigo" />
<polygon points="567,108 613,92 613,110 567,126" class="iso-right-indigo" />
<text x="567" y="96" text-anchor="middle" fill="var(--bqd-ink)" font-size="9.5" font-weight="740">-30.0% RAM</text>
<polygon points="672,76 718,92 672,108 626,92" class="iso-top-pink" />
<polygon points="626,92 672,108 672,126 626,110" class="iso-left-pink" />
<polygon points="672,108 718,92 718,110 672,126" class="iso-right-pink" />
<text x="672" y="96" text-anchor="middle" fill="var(--bqd-ink)" font-size="9.5" font-weight="740">4.2x Boot</text>
<path d="M 510 94 L 519 94" class="iso-flow" stroke="var(--bqd-tone-emerald)" />
<path d="M 615 94 L 624 94" class="iso-flow" stroke="var(--bqd-tone-indigo)" />
</g>
<text x="402" y="156" fill="var(--bqd-ink)" font-size="10" font-weight="660">1. Bulk add: 348,008/s (5.02x vs BullMQ)</text>
<text x="402" y="182" fill="var(--bqd-ink)" font-size="10" font-weight="660">2. WAL 4-worker drain: 16,782/s (+83.2%)</text>
<text x="402" y="208" fill="var(--bqd-ink)" font-size="10" font-weight="660">3. 1M RSS: 855 MiB RAM / 973 MiB WAL</text>
<text x="402" y="234" fill="var(--bqd-ink)" font-size="10" font-weight="660">4. AOT boot 11.7 ms · idle CPU 3.33 ms/s</text>
<text x="402" y="260" fill="var(--bqd-ink)" font-size="10" font-weight="660">5. S3 gzipAsync 50 MB: 23.8 ms (3.84x)</text>
<text x="402" y="290" fill="var(--bqd-muted)" font-size="9.5" class="k8s-iso-mono">0 schema migrations · 1,024,590/s 1M push</text>
</svg>
</div>
<figcaption class="k8s-iso-caption"><strong>bunqueue v2.10.2 runtime and AOT architecture:</strong> per-variant native Bun 1.5.0 AOT compilation pairs with lower 1M-job memory, faster SQLite WAL drains, and 3.84x faster S3 gzip backups without changing any wire protocol or schema version.</figcaption>
</figure>

### Refreshed `v2.10.2` vs BullMQ & core benchmarks

We re-ran the complete 5-rep isolated-CPU `bench/vs-bullmq` suite (`BROKER_CPUS=2-5`, `CLIENT_CPUS=6-21`, `22` vCPU Debian 13 Proxmox KVM VM on AMD Ryzen 9 9950X, `BullMQ 6.7.12` + `Redis 8.10.2` on Node `24.24.0` and Bun `1.5.0`) alongside native core queue and Workflow Engine runs on `bunqueue 2.10.2`:

| Scenario (`bench/vs-bullmq`, 5 reps, Ryzen 9 9950X KVM) | bunqueue 2.10.2 (Bun 1.5.0) | BullMQ 6.7.12 (best Node/Bun) | Ratio |
| --- | ---: | ---: | ---: |
| In-memory `addBulk` (100/call) | **`348,008 jobs/s`** | `69,345 jobs/s` | **`5.02x`** |
| In-memory concurrent add (`64` in flight) | **`317,812 jobs/s`** | `88,150 jobs/s` | **`3.61x`** |
| In-memory serial add (`1` at a time) | **`13,771 jobs/s`** | `10,225 jobs/s` | **`1.35x`** |
| In-memory drain (`1 / 4 / 8` workers, defaults) | **`82,743` / `73,758` / `68,723 jobs/s`** (`90,107` long-poll 1w) | `43,410` / `46,390` / `46,341 jobs/s` | **`1.91x` / `1.59x` / `1.48x`** (`2.08x` long-poll 1w) |
| In-memory pickup `p50` (`1K` to `10K/s`) | **`0.68-0.90 ms`** | `0.85-1.45 ms` | **`1.25x-1.62x`** |
| In-memory delayed lateness (`p50`) | **`2.56 ms`** | `41.2 ms` | **`16.09x`** |
| In-memory retries (`3` attempts) | **`15,282 jobs/s`** | `3,628 jobs/s` | **`4.21x`** |
| In-memory 1M-job RSS (`idle`) | **`855 MiB`** (`38 MiB`) | `627 MiB` (`29 MiB`) | **`-22.7%` vs v2.9.28** |
| Durable SQLite WAL `addBulk` (100/call) | **`117,161 jobs/s`** | `57,367 jobs/s` | **`2.04x`** |
| Durable SQLite WAL concurrent add (`64` in flight) | **`114,636 jobs/s`** | `70,616 jobs/s` | **`1.62x`** |
| Durable SQLite WAL drain (`1 / 4 / 8` workers) | **`18,137` / `16,782` / `16,105 jobs/s`** | `36,958` / `39,086` / `37,582 jobs/s` | **`+83.2%` vs v2.9.28** |
| Durable delayed lateness (`p50`) | **`4.36 ms`** | `39.5 ms` | **`9.05x`** |
| Durable 1M-job RSS (`idle`) | **`973 MiB`** (`42 MiB`) | `624 MiB` (`29 MiB`) | **`-19.2%` vs v2.9.28** |

Native non-Docker runs on the same VM hit `1,024,590 jobs/s` 1M in-memory batch push (`976 ms`) and `324,570 jobs/s` 1M worker drain (`1,000,000/1,000,000` verified), `148,392 ops/s` TCP `PUSHB` (`p50 87 us`), `138,004 jobs/s` embedded SQLite `addBulk`, `23,053 / 7,706 ops/s` embedded / TCP-AOT `durable: true`, and `2,414 / 1,797 / 1,244 / 1,274 wf/s` TCP Workflow Engine throughput (`1,576 / 1,263 / 860 / 845 wf/s` embedded). Full tables and raw JSONL artifacts are on [Benchmarks](/guide/benchmarks/) and [bunqueue vs BullMQ](/guide/bullmq-benchmark/).

## New in developer tooling

- **Built-in `bun lint` across the repository:** Added `[lint]` `ignorePatterns` in `bunfig.toml`, added `"lint": "bun lint --no-script src test scripts bench examples sdk/conformance"` in `package.json`, wired `bun run lint --quiet` into `bun run check` and GitHub Actions CI, and updated `CONTRIBUTING.md`, `docs/testing.md`, and `docs/src/content/docs/contributing.mdx`. `bun run lint --quiet` passes with zero errors across `2,960` files with zero external lint packages.
- **Bun `1.5.0` and `@types/bun@^1.5.0` alignment:** Updated all active `1.4.5` pins across CI workflows, Dockerfiles, `docker-compose.yml`, `scripts/proxmox-omega.sh`, docs, and `bun.lock`, and updated `12` test files for tightened `@types/bun@1.5.0` types (`exitCode: number | null`, `signalCode: number | Signals | null`, and `Bun.SQL` `ResultMetadata` array comparisons).

```bash
# Run Bun's built-in type checker, linter, formatter, and docs checks
bun run check

# Run the native linter directly
bun run lint --quiet
```

## Other improvements

- **Clarified `v2.10.1` HTTP `415` browser `Content-Type` documentation:** Clarified that non-empty JSON endpoints return HTTP `415` on any browser-initiated non-JSON `Content-Type` (such as `text/plain`) when `Origin`, `Sec-Fetch-Site`, or `Referer` is present.
- **`v2.10.1` release metadata refresh:** Refreshed `docs/src/data/releaseMeta.json` (`271` versions, `202` tagged) after `bunqueue@2.10.1` and `bunqueue-client@0.3.1` publication across GitHub Releases, GHCR, Docker Hub, and npm.

## Bugfixes

### Workflow Engine & Test Reliability

- Fixed: Prevented `claimed.lease.release()` errors inside `finally` from masking errors thrown by `runClaimedWorkflowNode()` in `src/client/workflow/executorNodeRunner.ts` by moving lease release out of `finally`, inverting the post-claim abort/deactivation guard so acquired leases are always released, and rethrowing the original body error when both fail (covered by `5` cases in `test/repro-workflow-lease-release-on-abort.test.ts`).
- Fixed: Resolved `bun lint` errors across `7` test files by awaiting missing async `.rejects.toThrow()` assertions (`client-queue-operations`, `docs-llms-full`, `semaphore`, `tls`), replacing `=== -0` with `Object.is(..., -0)` (`data-integrity`), moving `AggregateError` throw out of `finally` while preserving `primaryError` (`repro-postgres-public-progress-retry`), and rewriting the synthetic `async-throws-in-finally` hook in `v7-telemetry` without throwing inside `finally`.
- Fixed: Eliminated a pull-order race in `test/audit-flow-maps-leak.test.ts` (`shutdown() clears failedChildrenValues and ignoredChildrenFailures`) by pulling both children before failing either so a promoted parent cannot be dequeued ahead of the remaining child from the shared queue.

## Before you upgrade

- **Zero database schema migrations and drop-in patch upgrade (`4` commits since `v2.10.1`):** Core SQLite stays on `v41`, PostgreSQL stays on `v31`, Workflow SQLite stays on `v3`, and Workflow PostgreSQL stays on `v2`. No TCP commands, wire frames, or public TypeScript APIs changed, and `bunqueue` `v2.10.2` brokers remain wire-compatible with `bunqueue-client@0.3.0` and `0.3.1`.
- **Docker images and `bun run build` now compile with native Bun 1.5 AOT (`bun compile --no-script --aot-allow-code-from-disk --compile-autoload-dotenv`):** Official Docker variants (`alpine`, `debian`, `slim`, `distroless`) now build on native host runners (`oven/bun:1.5.0-alpine` for musl and `oven/bun:1.5.0` for glibc) using Bun 1.5's Ahead-of-Time compiler instead of `$BUILDPLATFORM` JIT cross-compilation. `--aot-allow-code-from-disk` preserves dynamic `bunqueue.config.*` imports and `SandboxedWorker` scripts, and `--compile-autoload-dotenv` preserves pre-AOT `.env` autoloading. Because `--aot` cannot cross-compile, `package.json` keeps `build:jit` as a fallback and cross-compiled GitHub Release archives continue using `bun build --compile --minify --target=...`.
- **Bun `1.5.0` runtime pin and built-in `bun lint`:** CI workflows, Dockerfiles, `@types/bun` (`^1.5.0`), and contributor docs now pin Bun `1.5.0` and run `bun run lint --quiet` (`bun lint --no-script --quiet`) alongside `bun check` and `bun fmt`. `package.json` `engines.bun` remains `>=1.4.0`.
- **Workflow `executeWorkflowStepJob` error precedence (with preserved lease release):** Moving `claimed.lease.release()` out of `finally` prevents non-transient release errors from masking errors thrown by a claimed node execution, while inverting the post-claim guard preserves lease release on early abort or executor deactivation immediately after `acquireNodeClaim`.

## Thanks to 1 contributor!

- [@egeominotti](https://github.com/egeominotti)

---

[← bunqueue v2.10.1](/blog/bunqueue-v2-10-1/) · [Release on GitHub](https://github.com/egeominotti/bunqueue/releases/tag/v2.10.2) · [Commits since v2.10.1](https://github.com/egeominotti/bunqueue/compare/v2.10.1...v2.10.2) · [Full changelog](/changelog/) · [All posts](/blog/)
