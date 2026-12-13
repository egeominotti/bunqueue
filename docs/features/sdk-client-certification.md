# bunqueue-client Full-Surface Certification and Multi-Runtime Profiling

> **Category:** Verification | **Source:** `scripts/certify-sdk-client.ts`, `scripts/certify-sdk-docker.ts`, `scripts/profile-sdk-client.ts`, `scripts/profile-sdk-docker.ts`, `scripts/sdk-certify/`, `scripts/sdk-profile/`, `scripts/sdk-sandbox-suites.ts`, `.github/workflows/sdk.yml`

## Purpose

Fail-closed, zero-mock end-to-end certification proving every callable export, instance method, static method, error class, and runtime constant of the packed `bunqueue-client-*.tgz` npm artifact executes real broker operations across every supported JavaScript runtime and storage backend. Paired with a multi-runtime CPU/heap profiler and 5-cycle post-GC leak-proof suite running against the same unpacked consumer tarball.

## Compiler-Discovered Surface (406 Entries) and Packed Consumer Sandbox

`scripts/sdk-certify/pack-consumer.ts` packs `sdk/typescript` via `bun pm pack --ignore-scripts`, extracts the resulting tarball into a fresh temporary `node_modules/bunqueue-client` directory with zero workspace source imports, verifies CommonJS re-bundling (`cjsVerified=true`, no top-level `await`), and bundles the worker entry with `bunqueue-client` kept external (failing if any `bun:*` import leaks).

`scripts/sdk-certify/discover-surface.ts` walks the unpacked `dist/index.d.ts` via the TypeScript compiler API and discovers **406** public entries (`371` instance methods, `8` static methods, `7` standalone functions, `11` error classes, `9` exported values). Any newly exported public member fails certification until covered by a real execution scenario.

| Surface | Entries | Surface | Entries |
| --- | ---: | --- | ---: |
| `Queue` | 143 | `QueueEvents` | 8 |
| `Bunqueue` | 51 | `Connection` | 7 |
| `Job` | 40 | `ConnectionPool` | 5 |
| `BrokerAdmin` | 32 | `Forwarder` | 3 |
| `Worker` | 25 | `QueueEventsProducer` | 3 |
| `SandboxedWorker` | 21 | `Backoffs` | 2 |
| `TcpConnectionPool` | 15 | Error classes | 11 |
| `FlowProducer` | 12 | Standalone functions | 7 |
| `QueueGroup` | 12 | Exported values | 9 |
| **Total** | | | **406** |

Zero test doubles are allowed: `scanForTestDoubles` rejects mocks, spies, and stubs across `test/core-e2e/contracts`, `scripts/sdk-certify`, and `sdk/typescript/tests/workers`.

## Runtime Applicability Matrix (7 Verified Cells)

Each runtime cell spawns fresh dynamic-port brokers (`port: 0`, `HTTP_PORT: '0'`) with isolated temporary SQLite databases or unique PostgreSQL namespaces (`cert_<ts>_<rand>`), then checks exact coverage (`missing=0`, `unexpected=0`, `errors=0`) against `scripts/sdk-certify/applicability.ts`:

| Runtime Cell | Runtime / Backend | Applicable | Covered | Missing | Errors | Status |
| --- | --- | ---: | ---: | ---: | ---: | --- |
| `bun-embedded` | Bun 1.4.5 (SQLite embedded) | 347 | 347 | 0 | 0 | PASS |
| `bun-tcp` | Bun 1.4.5 (SQLite TCP) | 383 | 383 | 0 | 0 | PASS |
| `node-tcp` | Node.js 22 (SQLite TCP) | 383 | 383 | 0 | 0 | PASS |
| `node-tcp` (`--node-bin node20`) | Node.js 20 (SQLite TCP) | 383 | 383 | 0 | 0 | PASS |
| `deno-tcp` | Deno 2.9.6 (SQLite TCP) | 383 | 383 | 0 | 0 | PASS |
| `postgres-tcp` | Bun 1.4.5 + PostgreSQL 19.0 | 383 | 383 | 0 | 0 | PASS |
| `workers-tcp` | Cloudflare Workers (`workerd`, 32/32 routes) | 315 | 315 | 0 | 0 | PASS |

Boundary rules enforced by `scripts/sdk-certify/applicability.ts`:

- **`bun-embedded` (347 entries):** excludes TCP-only surfaces (`TcpConnectionPool`, `BrokerAdmin`, `Connection`, `ConnectionPool`: 59 entries).
- **TCP cells (383 entries):** exclude the 23 embedded-only synchronous snapshot and queue-control helpers (`EMBEDDED_SYNC_BOUNDARIES`), whose authoritative `*Async` counterparts run in every TCP cell.
- **`workers-tcp` (315 entries):** runs `sdk/typescript/tests/workers/run.mjs` inside `workerd` via `wrangler` (`unstable_dev`) with `BUNQUEUE_WORKERS_COVERAGE_OUT` and excludes long-lived consumer/streaming surfaces incompatible with Workers isolates (`SandboxedWorker`, `Worker`, `Forwarder`, `QueueEvents`, plus 11 worker/streaming methods on `Queue`, `QueueGroup`, `Job`, and `Bunqueue`: 68 entries).

Reports are written to `artifacts/sdk-certify/<timestamp>/certification-matrix.md` and `certification-matrix.json` (plus `node20/` under `sdk:certify:docker`).

## Multi-Runtime Profiler and 5-Cycle Leak-Proof

`scripts/profile-sdk-client.ts` (`bun run sdk:profile`) and `scripts/profile-sdk-docker.ts` (`bun run sdk:profile:docker`) execute the unpacked `.tgz` consumer across `bun-tcp`, `bun-embedded`, `node-tcp`, `deno-tcp`, and `workers` (`workerd`, 6 routes / 7 metrics):

- **Workloads:** 20 TCP, advanced, and micro workloads per TCP runtime (16 on `bun-embedded`; 76 total workloads across the 4 Linux Docker runtimes) measuring throughput (`ops/s`) and latency (`p50`/`p95`/`p99` ms).
- **CPU and heap profiles:** captures `.cpuprofile` and `.heapprofile` artifacts (Bun `--cpu-prof`/`--heap-prof`, Node `--cpu-prof`/`--heap-prof`, Deno `node:inspector/promises`), parses Top-20 self/total CPU hotspots, and supports `--baseline <summary.json>` regression diffs.
- **5-cycle post-GC leak-proof (`scripts/sdk-profile/leak-proof.ts`):** runs 5 full lifecycle cycles (`Queue`, `Worker`, `QueueEvents`, `FlowProducer`, `BrokerAdmin`, `ConnectionPool`, `Connection`: enqueue, token streaming, wait, flow DAG, obliterate, close, shared-pool reset) with forced full GC (`Bun.gc(true)` / `--expose-gc`), failing closed if GC is unavailable or Cycle 2 -> Cycle 5 heap drift reaches `>= 5%`.

## Verified Hardening Fixes and TLA+/TLC Models

Certification and audits surfaced client edge cases across transport, operations, Simple Mode, and timer monotonicity. Every fix landed via RED -> GREEN regression tests (`test/repro-client-hardening-{transport,ops,bunqueue,monotonic}.test.ts`, `test/repro-client-hotpath-primitives.test.ts`):

- **Unified canonical error hierarchy (`src/client/errors.ts`, `sdk/typescript/src/errors.ts`):** single class identity for `BunqueueError`, `AuthError`, `SerializationError`, `CommandError`, `CommandTimeoutError`, `ConnectionClosedError`, `isUnrecoverableError`, and `UNRECOVERABLE_ERROR_BRAND` across `index`, `legacy`, `Connection`, `BrokerAdmin`, `Queue`, `Worker`, and `TcpClient`, with explicit literal `.name` assignments preventing bundler name mangling (`BunqueueError2`).
- **Single-pass client framing and payload bounds (`src/client/tcp/runtime/encodeCommand.ts`, `src/shared/msgpack/{encode,slab}.ts`):** rejects `BigInt`, `Symbol`, depth `> 256`, and `>= 64 MiB` frames with `SerializationError` before socket writes or oversized slab allocations, while preserving server/workflow `BigInt` support.
- **Transport, auth, pool, and secret hardening (`src/client/tcp/`):** stops reconnect loops on `AuthError`, fences TLS handshake close races (`closedBeforeEstablished` + `released`), aligns `CLIENT_MAX_WRITE_QUEUE_BYTES = 64 MiB + 4`, strips IPv6 brackets, evicts closed clients in `getSharedTcpClient()` (`releaseSharedTcpClient()`), prevents `TcpConnectionPool.release()` ref-count underflow, and protects `token`, `tls.key`, and `tls.passphrase` via non-enumerable getters and redacted `toJSON`/`util.inspect`.
- **Operation, Worker, and Simple Mode propagation (`src/client/{queue,worker,bunqueue}/`, `src/client/flowPlan.ts`):** fails closed on `{ ok: false }` and malformed replies across Queue, Worker, Job, heartbeat, and ACK paths (`ConnectionClosedError` when TCP is unavailable), clamps `AckBatcher.batchSize` to resolved `opts.batchSize`, forwards `opts.group` in `Worker.getNextJob()`, normalizes `repeat.startDate`/`endDate` to epoch ms, validates `PUSHB` ID counts, scopes DLQ/stall caches per broker endpoint, guards `queuesOptions` with `Object.hasOwn`, stops retrying `UnrecoverableError` and control-flow errors in `Bunqueue`, fails expired TTL jobs as `UnrecoverableError`, drains `BatchAccumulator` gracefully on `close(false)` while rejecting on `close(true)`, and preserves `null` results in batch outputs.
- **Monotonic relative timers (`performance.now()`):** switched rate-limit windows, uptime, reconnect warm-cooldown, command/ping latencies, drained-event throttle, batch-wait/poll deadlines, and `jobWait` (`session.ts`, `brokerWait.ts`) off wall-clock `Date.now()` so NTP jumps cannot stall or prematurely trigger timers.
- **TLA+/TLC verification (`TLC 2.19`, `eclipse-temurin:21-jre`):** verified 5 model configs (`TcpClientConnectivity` with and without token, `SharedPoolRefCount`, `WorkerAckBatcher`, `JobWaitMonotonicLifecycle`) across **5,974** generated / **2,049** distinct states with **0 errors** and 3/3 semantic mutants caught.

## Linux Docker Profiling Highlights (Before vs After)

The measurements below are **Linux Docker profiling comparisons** (diagnostic Before vs After inside identical `bunqueue-sdk-test:typescript` containers, not native publishable benchmarks; see [Benchmarking & Evidence](./benchmarks.md)). Baseline: `artifacts/sdk-profile/docker-2026-12-13T18-04-35.797Z/summary.json`; After: `artifacts/sdk-profile/docker-2026-12-13T19-53-26.693Z/summary.json`.

Key profiler-driven optimizations: clean-JSON fast path in `tryParseJson` plus direct `hydrateJobFromJson`, fused single-pass `encodeFramedClientMessagePack` with inline `reqId`, O(1) intrusive doubly-linked `CoalescedTimeoutPool` (1 timer per connection), microtask `SocketCork` plus write-queue fast path and single-pass `serializeCommand` in `Connection`, `<= 8`-byte short-ASCII unrolling and 1-byte map-value inlining in MessagePack decode, and prototype-backed `SimpleJob`.

| Metric (Linux Docker) | `bun-tcp` | `bun-embedded` | `node-tcp` (Node 22) | `deno-tcp` (Deno 2.9.6) |
| --- | ---: | ---: | ---: | ---: |
| Active CPU delta | +1.0% | -1.6% | **-22.1%** | **-15.7%** |
| `micro-job-fromjson` ops/s (p95) | **+163.0%** (-41.2%) | **+185.5%** (-64.0%) | **+200.5%** (-47.8%) | **+145.2%** (-62.4%) |
| `connection-pool-4-pipelined` ops/s (p95) | **+13.3%** (-43.5%) | N/A | **+23.8%** (-27.7%) | **+52.3%** (-41.1%) |
| `micro-connection-msgpack` ops/s (p95) | -1.7% (+12.0%) | N/A | **+20.7%** (-48.7%) | **+7.8%** (-5.5%) |
| `flow-chain` ops/s (p95) | -0.2% (-0.6%) | **+12.7%** (-10.4%) | **+9.0%** (-19.8%) | **+16.6%** (-30.6%) |
| 5-cycle post-GC drift (handles) | 2.16% (0) PASS | 0.50% (0) PASS | 0.86% (2 stdio) PASS | 1.07% (0) PASS |

Eliminated or sharply reduced CPU hotspots in Linux Docker profiles: `validateValue` (two-pass Task 8A validator eliminated from Top-20 by single-pass framing), `tryParseJson` (`-74.4%` Node 22, `-79.2%` Deno 2.9.6), `writeBuffer` (`-77.3%` Node 22, `-39.7%` Deno 2.9.6), Deno timer churn (`-67.1%`, `Timeout` and `decRefCount` gone), `op_node_encoding_slice` (eliminated), and `createSimpleJob` (eliminated).

## Commands, Sandbox, and CI Integration

```bash
# Local diagnostic certification and profiling
bun run sdk:certify
bun run sdk:profile

# Full Linux container certification (all 7 cells including Node 20, Deno, PG 19, workerd)
bun run sdk:certify:docker

# Linux container profiling with baseline regression comparison
bun run sdk:profile:docker --baseline artifacts/sdk-profile/<baseline>/summary.json
```

- **SDK Sandbox (`bun run test:sandbox:sdk`):** `scripts/sdk-sandbox-suites.ts` executes `certify-sdk-client.ts --skip-build` inside the `typescript` container across `bun-embedded`, `bun-tcp`, `node-tcp` (Node 22 and Node 20), `deno-tcp`, `postgres-tcp`, and `workers-tcp`, writing outputs to `/tmp` and cleaning them before quiescent cgroup checkpoints.
- **GitHub Actions (`.github/workflows/sdk.yml`):** runs `certify-sdk-client.ts --skip-build` inside the existing `typescript` (`bun-embedded`, `bun-tcp`, `postgres-tcp`), `typescript-node20` (`node-tcp` Node 20), and Wave-2 `typescript-runtimes` (`node` Node 22, `deno`, `bun-e2e` `workers-tcp`) jobs in parallel with existing checks, preserving the exact 20-runner Wave-1 schedule with zero new jobs.

## Related Docs

- [Core Public API End-to-End Matrix](./core-public-api-e2e.md) | [Canonical Client Parity](./client-runtime-parity.md) | [Polyglot SDK Quality Contract](./polyglot-sdks.md) | [Test Isolation](../testing.md)
