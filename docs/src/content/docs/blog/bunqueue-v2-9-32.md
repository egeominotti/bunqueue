---
title: "bunqueue v2.9.32"
description: "Packed-tarball bunqueue-client certification across 7 runtimes, unified errors, canonical client hardening, and -22.1% Node / -15.7% Deno client CPU."
head:
  - tag: meta
    attrs:
      property: og:image
      content: https://bunqueue.dev/og/blog/bunqueue-v2-9-32.png
  - tag: meta
    attrs:
      property: og:type
      content: article
  - tag: meta
    attrs:
      property: article:published_time
      content: "2026-12-14"
---

<div class="bq-wrap bq-hero">
  <span class="bq-eyebrow">blog · release</span>
  <h1 class="bq-hero-h1 bq-bench-h1">bunqueue <em>v2.9.32</em></h1>
  <p class="bq-hero-sub">Full-surface packed-tarball <code>bunqueue-client</code> certification across 7 runtime cells (406 public entries, 0 mocks), unified error classes, canonical client transport and lifecycle hardening, six profiler-driven hot-path optimizations (-22.1% Node 22 and -15.7% Deno 2.9.6 active CPU), and 20-runner Wave-1/Wave-2 CI scheduling.</p>
</div>

<p class="bq-release-byline"><img src="https://github.com/egeominotti.png?size=64" alt="" width="28" height="28" loading="lazy" /> <a class="bq-release-author" href="https://github.com/egeominotti">egeominotti</a></p>

bunqueue v2.9.32 ships 7 commits since v2.9.31 (paired with `bunqueue-client@0.2.8`) with zero database schema migrations and zero CLI or wire-protocol breaking changes. Every observable client validation, error-class, and shutdown change is listed in [Before you upgrade](#before-you-upgrade).

#### To install bunqueue v2.9.32

```bash title="curl"
curl -fsSL https://bunqueue.dev/install.sh | sh -s -- --version 2.9.32
```

```powershell title="powershell"
$env:BUNQUEUE_VERSION="2.9.32"; irm https://bunqueue.dev/install.ps1 | iex
```

```bash title="bun"
bun add bunqueue@2.9.32
```

```bash title="npm"
npm install bunqueue@2.9.32
```

```bash title="docker"
TAG=2.9.32
docker run -p 6789:6789 -p 6790:6790 ghcr.io/egeominotti/bunqueue:$TAG
```

#### To upgrade bunqueue

```bash
bunqueue update
```

## Packed-tarball `bunqueue-client` certification, hardening, and hot-path speedups

### 100% compiler-discovered coverage across 7 runtime cells

v2.9.32 adds a fail-closed, zero-mock certification engine (`bun run sdk:certify`, `bun run sdk:certify:docker`) that packs the real `bunqueue-client-*.tgz` npm artifact, unpacks it into an isolated consumer directory with CJS re-bundle verification, and uses the TypeScript compiler API to discover all `406` public entries (`371` methods, `8` static methods, `7` functions, `11` error classes, `9` values) from `dist/index.d.ts`.

Every cell executes real brokers (in-memory/SQLite WAL and PostgreSQL 19.0) and fails closed on any missing entry, unexpected key, error, or test double: `bun-embedded` (`347/347`), `bun-tcp` (`383/383`), `node-tcp` Node 22 and Node 20 (`383/383`), `deno-tcp` Deno 2.9.6 (`383/383`), `postgres-tcp` PostgreSQL 19.0 (`383/383`), and Cloudflare Workers `workers-tcp` (`315/315` across `32/32` `workerd` routes). The paired multi-runtime profiler (`bun run sdk:profile`, `bun run sdk:profile:docker`) captures `.cpuprofile` and `.heapprofile` hotspots plus a `5`-cycle post-GC leak-proof failing closed at `>= 5%` heap drift.

| Metric (Linux Docker `sdk:profile:docker --baseline`) | `bun-tcp` | `bun-embedded` | `node-tcp` (Node 22) | `deno-tcp` (Deno 2.9.6) |
| --- | ---: | ---: | ---: | ---: |
| Active CPU delta | +1.0% | -1.6% | **-22.1%** | **-15.7%** |
| `micro-job-fromjson` ops/s (p95) | **+163.0%** (-41.2%) | **+185.5%** (-64.0%) | **+200.5%** (-47.8%) | **+145.2%** (-62.4%) |
| `connection-pool-4-pipelined` ops/s (p95) | **+13.3%** (-43.5%) | N/A | **+23.8%** (-27.7%) | **+52.3%** (-41.1%) |
| `micro-connection-msgpack` ops/s (p95) | -1.7% (+12.0%) | N/A | **+20.7%** (-48.7%) | **+7.8%** (-5.5%) |
| `flow-chain` ops/s (p95) | -0.2% (-0.6%) | **+12.7%** (-10.4%) | **+9.0%** (-19.8%) | **+16.6%** (-30.6%) |
| `5`-cycle post-GC heap drift | 2.16% PASS | 0.50% PASS | 0.86% PASS | 1.07% PASS |

<figure class="bqd not-content k8s-iso">
<div class="k8s-iso-head">
<span class="k8s-iso-eyebrow">SDK Certification &amp; Client Hotpaths</span>
<p class="k8s-iso-title">406-Entry Tarball Certification &amp; Single-Pass Client Pipeline</p>
</div>
<div class="k8s-iso-body">
<svg class="k8s-iso-svg" viewBox="0 0 760 320" role="img" aria-labelledby="v2932-iso-client-title">
<title id="v2932-iso-client-title">2.5D isometric diagram of packed-tarball 7-cell SDK certification and single-pass client MessagePack, CoalescedTimeoutPool, and SocketCork hotpaths in bunqueue v2.9.32</title>
<rect x="12" y="12" width="362" height="296" rx="12" fill="var(--bqd-panel)" stroke="var(--bqd-line)" stroke-width="1.2" />
<text x="28" y="34" fill="var(--bqd-tone-emerald)" font-size="9.4" font-weight="740" class="k8s-iso-mono">A · PACKED TARBALL CERTIFICATION</text>
<g stroke-width="1.2">
<polygon points="88,76 134,92 88,108 42,92" class="iso-top-teal" />
<polygon points="42,92 88,108 88,126 42,110" class="iso-left-teal" />
<polygon points="88,108 134,92 134,110 88,126" class="iso-right-teal" />
<text x="88" y="95" text-anchor="middle" fill="var(--bqd-ink)" font-size="8.2" font-weight="740">Pack .tgz</text>
<polygon points="193,76 239,92 193,108 147,92" class="iso-top-indigo" />
<polygon points="147,92 193,108 193,126 147,110" class="iso-left-indigo" />
<polygon points="193,108 239,92 239,110 193,126" class="iso-right-indigo" />
<text x="193" y="95" text-anchor="middle" fill="var(--bqd-ink)" font-size="8.2" font-weight="740">406 APIs</text>
<polygon points="298,76 344,92 298,108 252,92" class="iso-top-pink" />
<polygon points="252,92 298,108 298,126 252,110" class="iso-left-pink" />
<polygon points="298,108 344,92 344,110 298,126" class="iso-right-pink" />
<text x="298" y="95" text-anchor="middle" fill="var(--bqd-ink)" font-size="8.2" font-weight="740">7 Cells</text>
<path d="M 136 94 L 145 94" class="iso-flow" stroke="var(--bqd-tone-emerald)" />
<path d="M 241 94 L 250 94" class="iso-flow" stroke="var(--bqd-tone-indigo)" />
</g>
<text x="28" y="156" fill="var(--bqd-ink)" font-size="10" font-weight="660">1. bun pm pack + CJS re-bundle check</text>
<text x="28" y="182" fill="var(--bqd-ink)" font-size="10" font-weight="660">2. TS compiler API reads dist/index.d.ts</text>
<text x="28" y="208" fill="var(--bqd-ink)" font-size="10" font-weight="660">3. Bun, Node 20/22, Deno 2.9.6, PG 19.0</text>
<text x="28" y="234" fill="var(--bqd-ink)" font-size="10" font-weight="660">4. Cloudflare workerd: 315/315 (32 routes)</text>
<text x="28" y="260" fill="var(--bqd-ink)" font-size="10" font-weight="660">5. 5-cycle post-GC leak-proof (&lt; 5% drift)</text>
<text x="28" y="290" fill="var(--bqd-muted)" font-size="8.6" class="k8s-iso-mono">0 mocks · 0 missing · 0 unexpected · CI gated</text>
<rect x="386" y="12" width="362" height="296" rx="12" fill="var(--bqd-panel)" stroke="var(--bqd-line)" stroke-width="1.2" />
<text x="402" y="34" fill="var(--bqd-tone-indigo)" font-size="9.4" font-weight="740" class="k8s-iso-mono">B · CLIENT HOTPATH &amp; HARDENING</text>
<g stroke-width="1.2">
<polygon points="462,76 508,92 462,108 416,92" class="iso-top-teal" />
<polygon points="416,92 462,108 462,126 416,110" class="iso-left-teal" />
<polygon points="462,108 508,92 508,110 462,126" class="iso-right-teal" />
<text x="462" y="95" text-anchor="middle" fill="var(--bqd-ink)" font-size="8.2" font-weight="740">1-Pass TX</text>
<polygon points="567,76 613,92 567,108 521,92" class="iso-top-indigo" />
<polygon points="521,92 567,108 567,126 521,110" class="iso-left-indigo" />
<polygon points="567,108 613,92 613,110 567,126" class="iso-right-indigo" />
<text x="567" y="95" text-anchor="middle" fill="var(--bqd-ink)" font-size="8.2" font-weight="740">O(1) Timer</text>
<polygon points="672,76 718,92 672,108 626,92" class="iso-top-pink" />
<polygon points="626,92 672,108 672,126 626,110" class="iso-left-pink" />
<polygon points="672,108 718,92 718,110 672,126" class="iso-right-pink" />
<text x="672" y="95" text-anchor="middle" fill="var(--bqd-ink)" font-size="8.2" font-weight="740">SocketCork</text>
<path d="M 510 94 L 519 94" class="iso-flow" stroke="var(--bqd-tone-emerald)" />
<path d="M 615 94 L 624 94" class="iso-flow" stroke="var(--bqd-tone-indigo)" />
</g>
<text x="402" y="156" fill="var(--bqd-ink)" font-size="10" font-weight="660">1. Single-pass BigInt/Symbol/64 MiB frame</text>
<text x="402" y="182" fill="var(--bqd-ink)" font-size="10" font-weight="660">2. CoalescedTimeoutPool: 1 timer / socket</text>
<text x="402" y="208" fill="var(--bqd-ink)" font-size="10" font-weight="660">3. Microtask SocketCork + 8B ASCII decode</text>
<text x="402" y="234" fill="var(--bqd-ink)" font-size="10" font-weight="660">4. Fast tryParseJson + hydrateJobFromJson</text>
<text x="402" y="260" fill="var(--bqd-ink)" font-size="10" font-weight="660">5. TLA+/TLC: 5 configs, 5,974 states, 0 err</text>
<text x="402" y="290" fill="var(--bqd-muted)" font-size="8.6" class="k8s-iso-mono">Node 22 -22.1% CPU · Deno -15.7% CPU · 0 schema DDL</text>
</svg>
</div>
<figcaption class="k8s-iso-caption"><strong>Packed-tarball certification and client hotpath pipeline:</strong> every public symbol in <code>bunqueue-client@0.2.8</code> is exercised against real SQLite WAL and PostgreSQL 19.0 brokers across 7 runtime cells, paired with profiler-driven framing, timer, JSON, and corking optimizations.</figcaption>
</figure>

### Single-pass client framing, O(1) coalesced timers, and fast JSON hydration

Profiling the unpacked client exposed six concrete CPU bottlenecks across Bun, Node.js, and Deno:

- **Clean-JSON fast path (`src/client/jobJson.ts`):** `tryParseJson` skips `stripProtoReviver` when the input contains neither `__proto__` nor `\u`, and `Job.fromJSON` hydrates directly via `hydrateJobFromJson`.
- **Single-pass validated framing (`src/client/tcp/runtime/encodeCommand.ts`, `src/shared/msgpack/`):** `encodeFramedClientMessagePack` fuses `BigInt`/`Symbol`/depth (`<= 256`)/`64 MiB` validation directly into encoding with inline `reqId` and upfront container/slab bounds checks, eliminating the two-pass `validateValue` hotspot.
- **O(1) `CoalescedTimeoutPool` (`src/shared/deadlineTimer.ts`):** replaces per-RPC `setTimeout` churn with an intrusive doubly-linked list backed by at most one active timer per connection.
- **Portable `Connection` `SocketCork` (`sdk/typescript/src/`):** coalesces pipelined writes on a microtask boundary, adds a fast path to `Connection.call()`, and fuses command encoding into single-pass `serializeCommand`.
- **MessagePack short-ASCII and 1-byte decode unrolling (`src/shared/msgpack/`, `sdk/typescript/src/`):** unrolls `<= 8`-byte short-ASCII strings and 1-byte map-value reads in MessagePack decode, eliminating the `op_node_encoding_slice` hotspot.
- **Prototype-backed `SimpleJob` class:** replaces per-job closure allocation in embedded `createSimpleJob` with a prototype-backed `SimpleJob` class.

## Other improvements

- **Exact-20-runner Wave-1/Wave-2 CI scheduling and full-pipeline sharding:** Split `typescript-node20` into Wave 1 (`needs: [typescript-node20]` on `typescript-runtimes`) and staged `typecheck`, `test-tcp`, `test-core-e2e`, `docs`, `test-embedded`, and `test-websocket` so Wave 1 launches exactly `20` jobs without hitting 70-second runner queue delays. Sharded CI PostgreSQL `17`, `18.6`, and `19.0` jobs across `cluster` (`parallel=2`), `parallel` (`parallel=4`), and `serial`, expanded unit tests to `4` shards, prioritized TCP suites with `BUNQUEUE_TCP_CONCURRENCY=6`, parallelized WebSocket/SSE and SDK conformance runs, and skipped redundant binary and Docker rebuilds on `npm_version` dispatches when all `4` multi-arch (`linux/amd64` + `linux/arm64`) GHCR indexes already exist for `source_sha`.
- **`v2.9.31` release metadata refresh:** Updated `docs/src/data/releaseMeta.json` (`268` versions, `199` tagged) after `v2.9.31` publication.

## Bugfixes

### TypeScript client & SDK

- Fixed: Unified `BunqueueError`, `AuthError`, `SerializationError`, `CommandError`, `CommandTimeoutError`, `ConnectionClosedError`, `isUnrecoverableError`, and `UNRECOVERABLE_ERROR_BRAND` in `src/client/errors.ts` (re-exported by `sdk/typescript/src/errors.ts`) with explicit literal `.name` properties, eliminating bundled `BunqueueError2` name mangling and cross-entrypoint `instanceof` and brand mismatches (including `failWire.ts`).
- Fixed: Enforced client-side `BigInt`, `Symbol`, nesting-depth (`<= 256`), and `64 MiB` `MAX_FRAME_SIZE` checks before socket writes or oversized slab allocation, throwing `SerializationError` instead of leaking invalid frames or tearing down the connection.
- Fixed: Stopped `TcpClient` automatic reconnect loops after `AuthError`, fenced TLS handshake `onClose()` races with `closedBeforeEstablished` and `released` guards (TLA+/TLC verified across `5` configs, `5,974` generated / `2,049` distinct states, `0` errors), aligned `CLIENT_MAX_WRITE_QUEUE_BYTES` (`64 MiB + 4`), stripped IPv6 host brackets, evicted closed clients in `getSharedTcpClient()` (added `releaseSharedTcpClient()`), prevented `TcpConnectionPool.release()` ref-count underflow, and redacted `token`, `tls.key`, and `tls.passphrase` via non-enumerable getters and custom `toJSON`/`util.inspect`.
- Fixed: Propagated `{ ok: false }` and malformed broker replies across `Queue`, `Worker`, `Job`, heartbeat, and ACK paths (throwing `ConnectionClosedError` when TCP is unavailable), clamped `AckBatcher.batchSize` to resolved `opts.batchSize`, forwarded `opts.group` in `Worker.getNextJob()`, normalized `repeat.startDate`/`endDate` to epoch ms, validated `PUSHB` ID counts, scoped DLQ/stall config caches per broker endpoint, guarded `flowPlan.ts` `queuesOptions` with `Object.hasOwn`, stopped retrying `UnrecoverableError` and control-flow errors in `Bunqueue`, marked expired TTL jobs as `UnrecoverableError`, preserved `null` batch results, and drained `BatchAccumulator` cleanly on `close(false)` while rejecting on `close(true)`.
- Fixed: Switched relative client timers (`WorkerRateLimiter`, `HealthTracker`, `TcpClient`, `TcpConnectionPool`, `WorkerPolling`, `WorkerExecution`, and `jobWait`) from wall-clock `Date.now()` to monotonic `performance.now()` so NTP clock steps cannot stall timeouts or prematurely fire rate/poll windows.
- Fixed: Hardened `test/core-e2e/contracts/{bunqueue,queue-limits-worker,sandboxed-worker,worker}-contract.ts` and `scripts/sdk-certify/contracts/broker-admin-contract.ts` against PostgreSQL TCP async ordering races and ran `SDK client certification (bun + postgres)` as a dedicated step in `.github/workflows/sdk.yml` to prevent 4-way 2-vCPU/PostgreSQL contention during `Protocol conformance`.

## Before you upgrade

- **Unified `BunqueueError` hierarchy, `UnrecoverableError` inheritance, and fixed bundled `.name` values (ships with `bunqueue-client@0.2.8`):** `BunqueueError` and all `6` subclasses (`AuthError`, `CommandError`, `CommandTimeoutError`, `ConnectionClosedError`, `SerializationError`, `UnrecoverableError`) now share one class identity across all entrypoints with explicit literal `.name` properties (`'BunqueueError'`, `'AuthError'`, etc.) instead of bundler-mangled `'BunqueueError2'` names. `UnrecoverableError` now extends `BunqueueError`, `isUnrecoverableError()` now rejects unbranded plain non-Error objects, and `bunqueue/client` newly exports all `8` error and brand symbols (`BunqueueError`, `AuthError`, `CommandError`, `CommandTimeoutError`, `ConnectionClosedError`, `SerializationError`, `isUnrecoverableError`, `UNRECOVERABLE_ERROR_BRAND`). Any code that worked around `'BunqueueError2'` must check `'BunqueueError'` or `instanceof BunqueueError`.
- **Client-side MessagePack payload validation before socket writes:** `TcpClient.send()` and `Connection.call()` now reject `BigInt`, `Symbol`, cyclic objects, nesting depth `> 256`, and frame payloads `> 64 MiB` with `SerializationError` before allocating oversized slabs or writing to the socket. Internal server and workflow `BigInt` MessagePack encoding is unchanged.
- **TCP auth failures stop reconnect loops and `{ ok: false }` / malformed replies propagate:** `TcpClient` now throws `AuthError` and stops automatic reconnect loops after authentication failure (keeping `state === 'disconnected'` so an explicit `connect()` still works). Canonical `Queue`, `Worker`, `Job`, heartbeat, and ACK TCP helpers now throw on broker `{ ok: false }` or malformed replies (including `Queue.addBulk()` validating `PUSHB` `response.ids.length === jobs.length`, and `ackOutcome.ts` throwing `ConnectionClosedError` when `!embedded && !tcp`) instead of silently returning `false`/`0`/`undefined`, while preserving intentional backward-compatibility paths (`upsertJobScheduler` 2.9.10 compat, `JOB_NOT_DELAYED_ERROR`, `Cron job not found`, and `PROGRESS_NOT_ACTIVE_ERROR`).
- **Worker group/batchSize forwarding, TCP repeat dates, broker-scoped config caches, and pool guards:** `Worker.getNextJob()` now forwards `this.opts.group` in embedded and TCP modes; `Worker` `AckBatcher` now uses the resolved and clamped `this.opts.batchSize`; TCP `PUSH`/`PUSHB` now normalize `repeat.startDate` and `repeat.endDate` to epoch milliseconds; TCP DLQ and stall config caches are now scoped per broker endpoint and update only after `SetDlqConfig`/`SetStallConfig` returns `ok: true`; `getSharedTcpClient()` now evicts closed clients and tracks reference counts (`releaseSharedTcpClient()`); and `TcpConnectionPool.addRef()`/`release()` now guard against post-close reuse and zero underflow.
- **`Bunqueue` Simple Mode retry, TTL, and `close()` semantics:** `Bunqueue` no longer retries `UnrecoverableError` or control-flow errors (`DelayedError`, `RateLimitError`, `WaitingError`, `WaitingChildrenError`), fails expired TTL jobs with `UnrecoverableError`, preserves `null` results in batch outputs instead of coercing to `undefined`, drains `BatchAccumulator` cleanly on `close(false)`, and rejects pending batch items on `close(true)`.
- **Secret option redaction, write-queue bound, and monotonic client timers:** `token`, `tls.key`, and `tls.passphrase` on `TcpClientState.options` and `TcpConnectionPool` are now non-enumerable getters redacted from `JSON.stringify` and `util.inspect`; `CLIENT_MAX_WRITE_QUEUE_BYTES` is aligned to `64 MiB + 4` (`67,108,868` bytes); IPv6 `[::1]` host brackets are stripped before connecting; relative client timers now use monotonic `performance.now()` instead of wall-clock `Date.now()`.
- **Zero database schema migrations and zero CLI or protocol breaking changes:** Core SQLite stays on `v39`, PostgreSQL stays on `v28`, Workflow SQLite stays on `v3`, and Workflow PostgreSQL stays on `v2`.

## Thanks to 1 contributor!

- [@egeominotti](https://github.com/egeominotti)

---

[← bunqueue v2.9.31](/blog/bunqueue-v2-9-31/) · [Release on GitHub](https://github.com/egeominotti/bunqueue/releases/tag/v2.9.32) · [Commits since v2.9.31](https://github.com/egeominotti/bunqueue/compare/v2.9.31...v2.9.32) · [Full changelog](/changelog/) · [All posts](/blog/)
