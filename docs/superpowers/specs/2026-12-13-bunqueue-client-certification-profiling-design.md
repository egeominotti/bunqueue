# bunqueue-client Full-Surface Certification, Multi-Runtime Profiling, and Hardening Design

**Date:** 2026-12-13
**Status:** Ready for Approval (Builder Check resolved)
**Branch target:** Single feature branch off `main` (e.g. `feat/bunqueue-client-certify-profile`)

---

## 1. Intent and Why

`bunqueue-client` (`sdk/typescript`) is the cross-runtime TypeScript client for `bunqueue`, targeting Bun, Node.js 20+, Deno 2+, and Cloudflare Workers (`workerd`). Its default entrypoint re-exports the canonical client from `src/client/index.ts` compiled with portable `node:*` I/O adapters (`sdk/typescript/src/canonical-transport/`), plus additive transport and administration exports (`BrokerAdmin`, `Connection`, `ConnectionPool`, typed error hierarchy, observability helpers, and protocol constants).

Today, verification and performance measurement have three major gaps:

1. **Cross-runtime method blind spot:** `test/core-e2e/` discovers 327 public methods via the TypeScript Compiler API with zero mocks, but runs only under Bun against raw `src/client/` source files. It never executes against the packed npm tarball (`bunqueue-client-*.tgz`), never runs on Node.js 20/22+, Deno 2, or Cloudflare Workers, and never discovers or verifies the additive exports in `sdk/typescript/src/index.ts` (`BrokerAdmin`, `Connection`, `ConnectionPool`, errors, observability, standalone exported functions).
2. **Shallow cross-runtime coverage:** On Node.js and Deno, `sdk/typescript/tests/canonical-{queue,worker,e2e}.mjs` only exercises ~20 hand-picked scenarios. On Cloudflare Workers (`workerd`), `sdk/typescript/tests/workers/routes-canonical.ts` covers only 4 routes. Any method added to `src/client/` or `BrokerAdmin` can regress silently on V8, `node:net`, `node:tls`, or `workerd`.
3. **No multi-runtime client profiler:** No reproducible profiling suite measures the packed `bunqueue-client` tarball across Bun (JSC), Node.js (V8), Deno 2 (V8), and Cloudflare Workers (`workerd`) across every major client hot path (push, `addBulk`, `autoBatch`, `Worker` + `ACKB`, `FlowProducer`, streaming, `BrokerAdmin`, `ConnectionPool`, codec/framing/corking, and 5-cycle post-GC leak-proof).

The goal of this project is to make `bunqueue-client` provably complete, fast, and rock-solid: build an automated, compiler-discovered certification engine that proves every shipped functionality end-to-end from the packed `.tgz` across all supported runtimes and backends, build a multi-runtime profiler that exposes real CPU/memory/latency bottlenecks, and verify and fix every confirmed real defect or bottleneck uncovered by certification, profiling, and an audit of historical canonical-client findings.

---

## 2. Goals, Non-Goals, and Anti-Goals

### Goals

- **100% compiler-discovered public API certification on the packed tarball:** Pack `bunqueue-client` with `bun pm pack`, unpack the `.tgz` into a clean isolated consumer directory (zero workspace `src/` imports), inspect the shipped `dist/index.d.ts` via the TypeScript Compiler API, and fail closed if even one exported class method, static method, interface method (`Job`), standalone exported function, or error constructor lacks real end-to-end execution evidence.
- **Zero-duplication portable contract architecture:** Refactor the 15 canonical contracts in `test/core-e2e/contracts/` to accept an injected client module and portable broker harness (`node:*` only) so the same contracts execute unchanged for `bun run test:core-e2e` (Bun vs `src/client`) AND for `bunqueue-client` certification (unpacked `.tgz` across Bun, Node.js, Deno 2, SQLite WAL, and PostgreSQL 19).
- **Additive SDK and chaos certification:** Add zero-mock contracts covering every additive export (`BrokerAdmin` all 28+ methods, `Connection`, `ConnectionPool`, error classes, `isUnrecoverableError`, `consoleLogger`/`noopLogger`, `Backoffs`, `MetricsTime`, top-level helpers, `QueuePro`/`WorkerPro`/`QueueEventsPro`) plus transport resilience scenarios (TLS/mTLS/SNI, Auth rejection/acceptance, broker restart/reconnect, lease fencing, write-queue backpressure, malformed/oversized frame rejection).
- **Cloudflare Workers (`workerd`) fail-closed per-method certification:** Expand `sdk/typescript/tests/workers/` against the packed `.tgz` into modular `<= 250`-line route modules covering **every** `workerd`-applicable method (~250+ request-scoped methods across `Queue`, `FlowProducer`, `QueueGroup`, `QueueEventsProducer`, `Job`, `BrokerAdmin`, `Connection`, `ConnectionPool`, `TcpConnectionPool`, `Bunqueue` request-scoped ops, `Backoffs`, `MetricsTime`, errors, and constants) with fail-closed discovery and an explicit method-level `N/A` list strictly for runtime-impossible surfaces.
- **Multi-runtime deep profiler (`sdk:profile`):** Profile the exact packed `.tgz` across Bun (JSC `--cpu-prof`, `--heap-prof`, `bun:jsc` `heapStats()`), Node.js (V8 `--cpu-prof`, `--heap-prof`, `v8.getHeapStatistics()`), and Deno 2 (V8 CPU profile in Docker), plus a Cloudflare Workers latency/throughput probe, including a 5-cycle post-GC leak-proof and Before/After comparison artifacts.
- **Verified hardening and optimization campaign:** Audit and fix every confirmed real bug or measurable bottleneck from (a) certification failures, (b) profiler hotspots/leaks, and (c) the 14 historical candidate items in `feature_list.json` (`client-canonical-sdk-hardening`), proving every bug RED -> GREEN with regression tests and every optimization with Before/After profiling data.

### Non-Goals

- Publishing a new npm version or bumping `package.json` / `sdk/typescript/package.json` versions (version bumps and releases require separate explicit user authorization).
- Redesigning or expanding `bunqueue-client/legacy` beyond keeping its existing parity/compatibility suites green.
- Replacing `bun run test:sandbox` or `bun run test:sandbox:sdk` (certification and profiling integrate with and complement existing gates).
- Producing publishable macOS benchmark tables for `docs/features/benchmarks.md` (macOS numbers are diagnostic; Linux/Proxmox Debian 13 KVM is required for publishable Linux numbers).
- Adding runtime dependencies to `bunqueue-client` (zero runtime dependencies is non-negotiable).

### Anti-Goals (Failure Modes Even If Tests Pass)

- **Silent surface drift:** A manually maintained list of "certified methods" that passes when a new method is added to `src/client/` or `sdk/typescript/src/admin.ts`. Discovery MUST be fail-closed from the emitted `dist/index.d.ts` of the unpacked tarball.
- **Fake consumer imports:** Tests importing `sdk/typescript/src/` or `src/client/` directly instead of `import ... from 'bunqueue-client'` resolved from the unpacked `.tgz` tarball.
- **Mocked transport or stubbed broker:** Any `mock()`, `spyOn()`, or `stub()` inside certification contracts. Every cell must execute against a real broker process (SQLite WAL or PostgreSQL 19).
- **Unverified bug claims:** Treating historical notes (such as `client-canonical-sdk-hardening`) or profiler stack frames as confirmed defects without verifying exact `file:line`, callers, invariants, and reproducing the failure first.
- **Regressing existing suites or violating repo constraints:** Breaking `bun run test:core-e2e`, `bun run check:client-parity`, file line limits (`<= 250` lines in `sdk/typescript/{src,tests}/`, `<= 300` lines in `src/`), or introducing `tsc --noEmit` / ESLint / Prettier / Biome / lint-suppression comments.

---

## 3. Constraints

1. **Canonical single source of truth (`sdk/typescript/CLAUDE.md` & `INVARIANTS.md`):** Canonical client behavior lives in `src/client/`; portable I/O boundaries live in `sdk/typescript/src/canonical-transport/`; additive/legacy TCP code lives in `sdk/typescript/src/`. Never implement a second default `Queue`/`Worker`/`FlowProducer`/`Bunqueue`.
2. **Portable `node:*` boundary only:** Published JS must use only `node:*` builtins, contain zero `Bun.*` globals or `bun:`/`deno:` imports, have no top-level `await`, remain CJS-rebundleable, and ship self-contained `.d.ts` declarations without `bun-types` or DOM globals.
3. **File size limits:** Max `250` lines per file in `sdk/typescript/src/` and `sdk/typescript/tests/`; max `300` lines per file in `src/` (and keep new scripts/harnesses modular and compact).
4. **Bun-native tooling only:** Type-check only with `bun check` (`bun run typecheck`); format only with `bun fmt` (`bun run format:check`). Keep relative `.js` extensions in `sdk/typescript/` ESM files (NodeNext).
5. **Mandatory verification gates:**
   - Any `src/` change triggers `bun run test:sandbox`; any `sdk/` change triggers `bun run test:sandbox:sdk`; both are required when both trees change.
   - Changes to lifecycle, persistence/recovery, scheduling, dependencies, dedup, leases, limits, counters, temporal indexes, or `jobIndex` require `bun run test:model`.
   - Concurrent state-machine changes (transport, backpressure, `AddBatcher`, `AckBatcher`, worker settlement, circuit breaker, reconnect) require TLA+ / TLC verification (`docs/testing.md#tla-formal-verification-rules`).
   - `bun run check:client-parity`, `bun run test:core-e2e`, `./init.sh`, and Pre-Commit / Pre-Push Skeptic `PASS` are mandatory before any authorized commit or push.
6. **Verify Findings Before Reporting:** Every bug, leak, or bottleneck reported or fixed must be verified in exact `file:line`, real callers, tests/invariants, and raw logs first.
7. **Environment constraints:**
   - Local macOS host has `bun 1.4.5`, `node v26.13.0`, and Docker `29.8.2` (OrbStack Docker, NEVER OrbStack Machines).
   - `Dockerfile.sdk-test` (`typescript-sdk` target) already provides `bun 1.4.5`, `node` (Node 22), `node20` (Node 20), `deno` (Deno 2.9.6), `openssl`, and `wrangler`/`workerd`, and `scripts/test-sdk-sandbox.ts` provides live PostgreSQL 19.
   - Final Linux validation / Linux profiling (if run) uses Proxmox Debian 13 KVM (`BUNQUEUE_PROXMOX_HOST`), never OrbStack Machines.
8. **All repository files in English; zero em/en dashes in public docs and changelogs.**

---

## 4. Approaches Considered

### Approach A (Chosen): Unified Packed-Tarball Certification Engine (Portable Core Contracts + Compiler-Discovered SDK Surface) + Multi-Runtime Profiler + Verify-and-Fix Campaign

- **How it works:** Abstract `test/core-e2e/` support (`ClientModule` + `BrokerControl` + portable `node:*` harness) so the 15 existing core contracts run unchanged both on Bun against `src/client` (`test:core-e2e`) and against an unpacked `bunqueue-client-*.tgz` across Bun (Embedded + TCP), Node.js (ESM + CJS, Node 20/22/26), Deno 2, and PostgreSQL 19. Add compiler-API discovery over the unpacked `dist/index.d.ts` (including all additive exports), add zero-mock contracts for `BrokerAdmin`, `Connection`, `ConnectionPool`, errors/observability/standalone exports, and chaos/TLS/auth/reconnect, expand `workerd` canonical routes, build a multi-runtime profiler (`sdk:profile`) over the same unpacked tarball, and run a Verify-and-Fix campaign.
- **Trade-offs:** Requires a clean, bounded refactor of `test/core-e2e/support/` and 4 contract call sites (`bunqueue-contract.ts`, `job-contract.ts`, `queue-flow-contract.ts`, `queue-forward-contract.ts`, plus `.mjs` sandbox processor fixture). Eliminates all contract duplication and guarantees future API additions fail closed across every runtime.

### Approach B (Rejected): Standalone Certification Suite Under `sdk/typescript/tests/certify/`

- **How it works:** Leave `test/core-e2e/` untouched and rewrite ~300+ contract assertions from scratch under `sdk/typescript/tests/certify/` in pure ESM, plus profiler and verify-and-fix.
- **Trade-offs:** Zero edits to `test/core-e2e/`, but duplicates hundreds of methods of contract logic across two separate trees, doubling maintenance cost and risking divergence between core and SDK contracts.

### Approach C (Rejected): `bun --preload` Expansion on `test/core-e2e/` + Manual `canonical-*.mjs` Expansion + Profiler

- **How it works:** Run `test/core-e2e/` against `dist/index.js` via `scripts/client-parity/preload.ts` (Bun only) and manually add more cases to `canonical-*.mjs` and `workers/routes-canonical.ts`.
- **Trade-offs:** Lowest initial effort, but fails the core objective: Node.js and Deno remain manually curated (silent drift across ~300 methods on V8/`node:net`), and `mock.module` preloading does not validate the real unpacked npm tarball.

**Decision:** User explicitly selected **Approach A**.

---

## 5. Architecture and Detailed Design

### Pillar 1: Compiler-Discovered Full-Surface Certification Engine (`sdk:certify`)

#### 1.1 Unpacked Tarball Consumer Sandbox

A dedicated orchestrator (`scripts/certify-sdk-client.ts`, split into helper modules `<= 250-300` lines under `scripts/sdk-certify/`) runs the exact consumer flow:

1. Builds `bunqueue-client` (`cd sdk/typescript && bun run build`) and verifies `check-client-parity`.
2. Packs `bun pm pack --ignore-scripts --destination <tmp-pack-dir>` producing `bunqueue-client-<version>.tgz`.
3. Unpacks the tarball into an isolated consumer workspace `<tmp-consumer>/node_modules/bunqueue-client` with a minimal `package.json` (`"type": "module"`). **No relative imports into repo `src/` or `sdk/typescript/src/` are permitted from runtime test drivers.**
4. Runs TypeScript declaration discovery directly on `<tmp-consumer>/node_modules/bunqueue-client/dist/index.d.ts` and additionally runs a CommonJS `require()` / CJS-bundle smoke check via `Bun.build({ format: 'cjs' })` to preserve the CJS invariant.

#### 1.2 Compiler-API Full-Surface Discovery (`scripts/sdk-certify/discover-surface.ts`)

Using the TypeScript Compiler API against the unpacked `dist/index.d.ts`:

- **Classes and interfaces:** Discovers every public instance method, public static method (e.g., `Backoffs.normalize`, `Backoffs.calculate`, `Worker.RateLimitError`), and public interface method (e.g., `Job.*`) across every exported class/object type from `dist/index.d.ts`, including BOTH canonical exports (`Queue`, `Worker`, `FlowProducer`, `Bunqueue`, `QueueEvents`, `QueueEventsProducer`, `QueueGroup`, `SandboxedWorker`, `Forwarder`, `Job`, `TcpConnectionPool`, `Backoffs`) AND additive exports (`BrokerAdmin`, `Connection`, `ConnectionPool`).
- **Inherited `EventEmitter` / `ConnectionBase` methods:** Only counts methods declared in bunqueue/SDK declaration files (filtering out Node `EventEmitter` internals except explicitly declared typed event methods `on`/`once`/`off` where the class overrides them, matching `test/core-e2e/support/public-surface.ts` semantics while capturing `ConnectionBase` methods inherited by `Connection`!).
- **Top-level exported functions, error classes, aliases, enums, and constants:** Discovers every exported value symbol from `dist/index.d.ts`:
  - Standalone functions: `defineConfig`, `shutdownManager`, `closeSharedTcpClient`, `getSharedPool`, `closeAllSharedPools`, `isUnrecoverableError`, `consoleLogger`, `noopLogger`
  - Error classes: `UnrecoverableError`, `DelayedError`, `RateLimitError`, `WaitingError`, `WaitingChildrenError`, `BunqueueError`, `AuthError`, `CommandError`, `CommandTimeoutError`, `ConnectionClosedError`, `SerializationError`
  - Aliases / enums / constants: `QueuePro`, `WorkerPro`, `QueueEventsPro`, `MetricsTime`, `UNRECOVERABLE_ERROR_BRAND`, `MAX_FRAME_SIZE`, `PROTOCOL_VERSION`, `__version__`
- **Fail-closed applicability matrix (Designer call):** Instead of skipping methods silently, every discovered key has an explicit, auditable applicability predicate per target cell:
  - `bun-embedded`: all canonical embedded-applicable methods + top-level symbols (`TcpConnectionPool`, `BrokerAdmin`, `Connection`, `ConnectionPool` marked `N/A` because they are TCP-only).
  - `bun-tcp`, `node-tcp` (Node 20/22/26), `deno-tcp`: all non-embedded-sync methods (excluding the existing 23 `EMBEDDED_SYNC_BOUNDARIES` sync methods that intentionally require embedded synchronous access) + all additive exports (`BrokerAdmin`, `Connection`, `ConnectionPool`, errors, observability, constants, functions) + `SandboxedWorker` (using portable `.mjs` processor via `ThreadWorker`!).
  - `postgres-tcp` (Bun + Node against live PostgreSQL 19 broker): full TCP surface proving SQLite/PG wire parity on the client.
  - `workers-tcp` (Cloudflare Workers `workerd`, **user-approved per-method fail-closed**): explicitly marks `N/A` ONLY runtime-impossible surfaces and background-dependent methods (`SandboxedWorker`, `Worker`, `Forwarder`, `QueueEvents`, `embedded` sync APIs, `Queue.forward`, `Queue.streamJob`, `Bunqueue.streamJob`, `Queue.waitJobUntilFinished`, `Job.waitUntilFinished`, and `Bunqueue` worker-loop/cancellation methods such as `use`/`trigger`/`cancel`/`getSignal`/`isCancelled`) and requires real `workerd` per-method execution evidence across every remaining ~250+ applicable method on `Queue`, `FlowProducer`, `QueueGroup`, `QueueEventsProducer`, `Job`, `BrokerAdmin`, `Connection`, `ConnectionPool`, `TcpConnectionPool`, `Bunqueue` (request-scoped ops), `Backoffs`, `MetricsTime`, errors, and constants.
  - Any discovered export or method missing from applicable cells causes exit code `1` with an explicit list of missing keys.

#### 1.3 Portable Contract Abstraction (Unifying `test/core-e2e/` and `sdk:certify`)

To run the 15 canonical contracts in `test/core-e2e/contracts/` unchanged across Bun (`src/client`), Bun Embedded (`.tgz`), Bun TCP (`.tgz`), Node.js (`.tgz`), Deno 2 (`.tgz`), PostgreSQL 19 (`.tgz`), and Cloudflare Workers (`workerd` `.tgz` for request-scoped contracts):

1. **Portable `test/core-e2e/support/tracker.ts`:** Replace `Bun.sleep(20)` with portable `new Promise((r) => setTimeout(r, 20))`; replace `Bun.write` in `matrix-report.ts` with `node:fs/promises` `writeFile`. Normalize stack-trace source matching for `test/core-e2e/contracts/`, `scripts/sdk-certify/contracts/`, and `sdk/typescript/tests/workers/`.
2. **Public-API-only contract fixtures (Designer call - zero escape hatches):** Rewrite the 4 contract fixture helpers currently calling `harness.brokerManager()` (`test/core-e2e/support/job-fixtures.ts`, `contracts/job-contract.ts:146-191`, `contracts/bunqueue-contract.ts:244-303`, and `contracts/queue-flow-contract.ts:21-27`) to use **only public `bunqueue-client` APIs** (`Worker({ autorun: false }).getNextJob()`, `Queue.moveJobToFailed`, `Queue.moveJobToCompleted`, `Queue.retryDlqAsync`, `FlowProducer.add`). This eliminates all 7 internal `BrokerControl` data-mutation methods, keeps `bun-embedded` on the unpacked `.tgz` 100% pure (zero `src/` imports, zero `dist/embedded.js` bypasses), and works identically across embedded, SQLite TCP, and PostgreSQL 19 TCP!
3. **Injectable `ClientModule` + lightweight `BrokerLifecycle` (`test/core-e2e/support/runtime-context.ts`):**
   - `ClientModule` provides constructors/helpers (`Queue`, `Worker`, `FlowProducer`, `Bunqueue`, `QueueEvents`, `QueueEventsProducer`, `QueueGroup`, `SandboxedWorker`, `Forwarder`, `TcpConnectionPool`, `closeAllSharedPools`, `shutdownManager`, etc.). Default for `bun run test:core-e2e` stays `../../../src/client`; `sdk:certify` injects the unpacked `bunqueue-client` module.
   - `BrokerLifecycle` manages ONLY broker process lifecycle (`connection()`, `startSecondaryBroker()` for `queue-forward-contract.ts`, and `restartBroker()` for persistence/reconnect verification) - zero direct `QueueManager` data mutations.
   - **Shared broker per runtime cell (Designer call for speed & 4 GiB telemetry KPIs):** Within `sdk:certify`, contracts run against one shared real broker process per runtime cell isolated by unique UUID queue names (avoiding 60+ redundant process spawns inside a 4 GiB Docker container), except for dedicated broker-restart, TLS/mTLS, Auth, and short-`stallCheckMs` chaos scenarios which spin up their own isolated broker instances. `bun run test:core-e2e` retains its exact existing per-contract in-process isolation.
4. **Portable SandboxedWorker fixture:** Add `test/core-e2e/fixtures/sandbox-processor.mjs` (valid plain ESM JS with zero TS syntax) so `runSandboxedWorkerContract` executes identically on Bun, Node 20, Node 22, Node 26, and Deno 2.
5. **Zero-mock static guard:** Run a static AST/regex scan across all certification contracts (`test/core-e2e/contracts/`, `scripts/sdk-certify/`, `sdk/typescript/tests/workers/`) asserting zero `mock(`, `spyOn(`, `stub(` calls.

#### 1.4 New Additive & Resilience Certification Contracts (`scripts/sdk-certify/contracts/`)

- `broker-admin-contract.ts`: exercises every single method of `BrokerAdmin` (all 31 methods: `connect`, `waitUntilReady`, `ping`, `hello`, `getStats`, `getMetrics`, `getQueueMetrics`, `getPrometheusMetrics`, `getStorageStatus`, `compactMemory`, `listQueues`, `getQueueLimits`, `listWorkers`, `listCrons`, `getCron`, `addCron`, `deleteCron`, `addWebhook`, `removeWebhook`, `listWebhooks`, `setWebhookEnabled`, `getDashboardOverview`, `getDashboardQueues`, `getDashboardQueue`, `getJob`, `getJobByCustomId`, `getJobState`, `getJobLogs`, `clearJobLogs`, `getProgress`, `disconnect`, `close`) against a real broker, verifying real shapes and not-found `null`/`false` mappings.
- `connection-pool-contract.ts`: exercises every method & getter of `Connection` and `ConnectionPool` (`connect`, `disconnect`, `call`, `ping`, `hello`, `clone`, `close`, `isConnected`, `hasToken`, `useTls`, `inFlightCount`, `isBackedOff`, `isClosed`, `generation`, `size`), pipelining out-of-order response ownership, health-aware selection, backpressure queueing, and clean teardown.
- `exports-and-errors-contract.ts`: verifies every error class (`instanceof`, `cause`, `UNRECOVERABLE_ERROR_BRAND`, `isUnrecoverableError` cross-realm symbol recognition), `Backoffs` (`normalize`, `calculate`, `builtinStrategies.fixed`, `builtinStrategies.exponential` + jitter bounds), `MetricsTime`, `QueuePro`/`WorkerPro`/`QueueEventsPro`, `defineConfig`, `consoleLogger`/`noopLogger`, `getSharedPool`, `closeSharedTcpClient`, `closeAllSharedPools`, `shutdownManager`, `MAX_FRAME_SIZE`, `PROTOCOL_VERSION`, `__version__`.
- `resilience-chaos-contract.ts`: exercises real-broker security and failure boundaries on every TCP runtime:
  - **TLS & mTLS (Designer call - zero server feature creep):** Generate ephemeral self-signed CA + server/client certs via `openssl`. Test server TLS (`TLS_CERT_FILE`/`TLS_KEY_FILE` directly on `bun src/main.ts`) with custom CA, untrusted cert rejection, and IPv6 `[::1]` bracket stripping. Because `src/main.ts` currently implements server-only TLS (no server-side `requestCert`/`TLS_CA_FILE`), test client mTLS end-to-end through a real `node:tls.createServer({ requestCert: true, rejectUnauthorized: true, ca })` TCP proxy forwarding raw frames directly to a real `bun src/main.ts` broker (verifying both rejected missing/bad client certs and accepted client certs completing real broker RPCs).
  - **Auth token enforcement:** Wrong token rejected with typed `AuthError` without infinite reconnect storm; valid token succeeds; token never leaks into logs/telemetry/`JSON.stringify`.
  - **Broker restart & reconnect:** Kill (`SIGTERM`) + restart broker on same SQLite file: reconnect recovery without hung promises or corrupted `reqId` ownership.
  - **v2.9.24 lease fencing & fast reclaim (Designer call):** Spawn a thin Bun broker launcher (mirroring existing `test/fixtures/stall-sweep-broker.ts` constructing a real `QueueManager({ dataPath, stallCheckMs: 100 })` + `createTcpServer`) so lease expiry, reclaim, `ExtendLock`, `JobHeartbeat`, and stale `ACK` fencing execute end-to-end against a real broker in milliseconds without waiting out the 5-second default sweep.
  - **Frame/payload boundary guards:** `BigInt` rejection at the client TCP send boundary (preserving `BigInt` support inside server/workflow internal msgpack codec), oversized `> 64 MiB` frame guard before pending allocation, write-queue backpressure.
- **Cloudflare Workers (`workerd`) fail-closed per-method suite:** Organize `sdk/typescript/tests/workers/` into modular route files (`<= 250` lines each, invoking portable request-scoped contract helpers bundled cleanly for `workerd` with zero `node:child_process`) covering every applicable method across `Queue`, `FlowProducer`, `QueueGroup`, `QueueEventsProducer`, `Job`, `BrokerAdmin`, `Connection`, `ConnectionPool`, `TcpConnectionPool`, `Bunqueue`, `Backoffs`, `MetricsTime`, errors, and constants, emitting a machine-readable JSON coverage tracker consumed by `discover-surface.ts` for fail-closed verification.

#### 1.5 Execution Modes, Sandbox, and GitHub Actions CI Integration

- **Local host fast command:** `bun run sdk:certify` runs Bun (Embedded + TCP), local Node.js (ESM + CJS), and `workerd` against SQLite WAL, emitting `artifacts/sdk-certify/<run-id>/certification-matrix.{md,json}`.
- **Full container matrix command:** `bun run sdk:certify:docker` runs inside the `bunqueue-sdk-test:typescript` Docker image (with live PostgreSQL 19 container) executing **Bun + Node 22 + Node 20 + Deno 2 + Cloudflare Workers (`workerd`) + SQLite WAL + PostgreSQL 19**, producing one merged cross-runtime certification report.
- **`test:sandbox:sdk` integration (`scripts/sdk-sandbox-suites.ts`):** Run `sdk:certify` additively inside the `typescript` sandbox container alongside existing parity/property/legacy suites (using shared-broker-per-runtime-cell isolation so total wall time and peak/end-minus-start memory stay comfortably under the 4 GiB / 80% / 128 MiB telemetry thresholds).
- **GitHub Actions CI integration (`.github/workflows/sdk.yml`, user-approved):** Wire `sdk:certify` into `.github/workflows/sdk.yml` while strictly preserving the exact 20-runner Wave-1 / Wave-2 schedule (~3m total wall time):
  - Run PostgreSQL 19 + Bun/Node certification inside the existing `typescript` job (which already provisions `postgres:19.0-alpine`).
  - Run SQLite WAL certification inside the matching runtime jobs (`typescript-node20`, `typescript-runtimes` `[bun-e2e, node, deno]`) without adding extra PostgreSQL containers or jobs to Wave 1.
  - Validate every workflow change with Docker `rhysd/actionlint:1.7.12` and `koalaman/shellcheck:v0.9.0`.

---

### Pillar 2: Multi-Runtime Deep Profiler (`sdk:profile`)

A dedicated profiling harness (`scripts/profile-sdk-client.ts` + modular scenario drivers under `scripts/sdk-profile/`) benchmarks and profiles the **exact unpacked `bunqueue-client-*.tgz`** across runtimes against a real broker (preventing server noise from skewing client attribution by measuring both end-to-end client+broker throughput/p50/p95/p99 and isolated pure-client CPU micro-workloads).

#### 2.1 Runtime Profiling Matrix

| Runtime | CPU Profiler | Heap / Leak-Proof | Notes |
| --- | --- | --- | --- |
| **Bun (JSC)** | `bun --cpu-prof --cpu-prof-md` | `bun --heap-prof` + `bun:jsc` `heapStats()` + `Bun.gc(true)` + RSS (5 cycles) | Profiles both TCP and Embedded client paths |
| **Node.js (V8)** | `node --cpu-prof` (`.cpuprofile` parsed into Top-25 self-time & total-time tables) | `node --heap-prof` + `--expose-gc` + `v8.getHeapStatistics()` + RSS + active handles (5 cycles) | Runs on local Node and Docker Node 22 |
| **Deno 2 (V8)** | `deno run -A --v8-flags=--cpu-prof` (in Docker `typescript-sdk` image) | V8 heap stats + RSS (5 cycles) | Runs cleanly inside Docker |
| **Cloudflare Workers (`workerd`)** | Wall/request latency p50/p95/p99 per route | Subrequest/connection teardown stability across burst rounds | Via packed `.tgz` in `wrangler` |

#### 2.2 Workload Scenarios (All Real Client Hot Paths)

1. **`push-seq` & `push-pipelined`:** Single `Queue.add` sequential vs concurrent pipelined (`concurrency=64`) vs `autoBatch` enabled (`maxSize=50, maxDelayMs=5`).
2. **`push-bulk`:** `Queue.addBulk` batches of 100 and 1,000 jobs across small JSON, deep nested objects, and binary `Uint8Array` / `Float32Array` payloads.
3. **`worker-throughput`:** `Worker` draining 5,000-20,000 jobs at `concurrency: 1`, `16`, and `64` with `ACKB` batching, lock renewal/heartbeat enabled (`useLocks: true`), and `useLocks: false`.
4. **`flow-dag`:** `FlowProducer.add` (fan-out/fan-in trees), `addBulk`, `addChain`, and `addBulkThen` throughput and client-side planner overhead.
5. **`events-and-stream`:** `QueueEvents` + `waitJobUntilFinished` + `job.stream` / `queue.streamJob` high-frequency token chunks.
6. **`admin-and-pool`:** `BrokerAdmin` telemetry/query RPC bursts + `ConnectionPool(4)` pipelined throughput vs `TcpConnectionPool(4)`.
7. **`pure-client-hotpaths` (isolated CPU attribution):** Direct micro-benchmarks + CPU profile on `msgpack` encode/decode (`src/shared/msgpack` vs `sdk/typescript/src/msgpack-*`), `FrameParser` multi-frame and split-chunk feeds, `canonical-transport` cork/uncork batching, `runtime.ts` `uuid()` / `hash()`, `wireJobOptions` / `compact`, and `AckBatcher`.
8. **`leak-proof-5cycle`:** 5 consecutive full workload cycles (`Queue` + `Worker` + `FlowProducer` + `QueueEvents` + `BrokerAdmin` + `ConnectionPool` + streaming + `close()`), forcing full GC after each cycle and asserting bounded JS heap growth (`< 5%` cycle-2-to-cycle-5 drift), bounded RSS, and zero leaked sockets/timers/pending maps.

#### 2.3 Profiling Outputs

All runs write structured outputs to `artifacts/sdk-profile/<run-id>/`:
- `summary.md` & `summary.json`: side-by-side Bun vs Node.js vs Deno 2 throughput (`ops/sec`), latency (`p50`, `p95`, `p99`), Top-20 CPU self-time hotspots parsed from `.cpuprofile`, and 5-cycle GC memory/handle tables.
- Raw `.cpuprofile` / `.heapprofile` files for drill-down.
- Support for `--baseline <prior-summary.json>` to automatically emit a Before/After delta table proving real speedups and zero regressions!

---

### Pillar 3: Verify-Findings-First Hardening & Optimization Campaign

Execution follows a strict evidence-first pipeline:

1. **Baseline Run:** Execute `sdk:certify` (local + Docker) and `sdk:profile` (baseline) to capture concrete failures, edge-case divergences across runtimes, and real CPU/allocation hotspots.
2. **Code Verification of Historical Candidates (`client-canonical-sdk-hardening`):** Inspect every single one of the 14 historical items recorded on 2026-12-06 in `feature_list.json` against TODAY's `src/client/`, `src/shared/`, and `sdk/typescript/src/` (`file:line` + tests + callers). Classify each strictly into:
   - **Already fixed on `main`** (with exact `file:line` proof, do not touch)
   - **Intentional invariant / not a bug** (with exact proof, do not touch)
   - **Confirmed real bug** (reproduce with a failing regression test FIRST!)
3. **Verify Profiler Hotspots:** Every candidate optimization from Pillar 2 must be verified against `file:line`, invariants (`sdk/typescript/INVARIANTS.md`), lock/security rules, and wire protocol compatibility before coding.
4. **Fix & Optimize (Strict RED -> GREEN, user-approved behavioral alignment):**
   - **Authorized canonical `src/client/` hardening boundary:** Where a confirmed defect from `client-canonical-sdk-hardening` or certification swallows broker `{ ok: false }` errors silently, drops typed auth/serialization errors, or permits `BigInt` over the client TCP wire, `src/client/` is authorized to propagate real typed errors (`AuthError`, `SerializationError`, `CommandError` - unified across `src/client/errors.ts` and `sdk/typescript/src/errors.ts` without duplicate identities!), stop swallowing `{ ok: false }` (preserving explicit not-found `null` mappings per `INVARIANTS.md`), and reject `BigInt` strictly at the client TCP send boundary (keeping `BigInt` support intact inside `src/shared/msgpack/` for server/workflow internals). Existing tests asserting old silent failures are updated alongside new RED -> GREEN regressions.
   - For each confirmed defect: write the failing regression test first (proving it fails for the exact expected reason), apply the minimal clean fix in `src/client/` or `sdk/typescript/src/`, rebuild portable dist (`bun run build`), verify test turns GREEN.
   - If any fix touches concurrent state machines (transport, backpressure, `AddBatcher`, `AckBatcher`, worker settlement, reconnect, circuit breaker), run/update the corresponding TLA+ spec under `tla/` with TLC (`0` errors, recording exact state counts).
   - For each confirmed optimization: implement cleanly (keeping files within line limits), re-run `sdk:profile --baseline <before>` to prove statistically significant improvement on both Bun and Node.js without memory or correctness regression.
5. **Final Proof & Repo Gates (Single-Branch Delivery):**
   - Pillars 1, 2, and 3 ship together on one clean feature branch. To obey the harness contract (`test/agent-harness-state.test.ts` allows at most one `in-progress` item per branch), only the new certification/profiling/hardening item is set `in-progress` during execution; once all 14 items of `client-canonical-sdk-hardening` are verified and resolved with full evidence, `client-canonical-sdk-hardening` transitions cleanly `not-started -> done` in the final completion update.
   - Re-run full `sdk:certify:docker` -> 100% PASS across all applicable cells (Bun Embedded/TCP, Node 20/22, Deno 2, Cloudflare Workers, SQLite WAL, PostgreSQL 19).
   - Re-run `sdk:profile --baseline <before>` -> verified Before/After speedup & 5-cycle leak-proof PASS.
   - Run mandatory repo gates: `bun run check:client-parity`, `bun run typecheck`, `bun run format:check`, `bun run test:core-e2e`, `bun run test:model` (if triggered), `bun run test:sandbox`, `bun run test:sandbox:sdk`, Docker `rhysd/actionlint:1.7.12` + `koalaman/shellcheck:v0.9.0`, `./init.sh`.
   - Update internal `/docs` (`docs/features/`, `docs/testing.md`, `docs/README.md`), `sdk/typescript/README.md`, and `docs/src/content/docs/changelog.md` (`[Unreleased]`).
   - Run Pre-Commit Skeptic until `PASS` (only committing/pushing if/when explicitly authorized by the user).

---

## 6. Explicit Designer Calls and User Decisions Summary

### User-Decided Calls (Confirmed)

1. **Approach A:** Unified packed-tarball certification engine reusing portable `test/core-e2e/` contracts + compiler discovery on `dist/index.d.ts` + multi-runtime profiler + Verify-and-Fix campaign.
2. **Canonical `src/client/` hardening alignment:** Authorized to replace silent `{ ok: false }` swallowing with thrown errors (preserving explicit not-found `null` semantics), unify/propagate typed `AuthError`/`SerializationError`, and reject `BigInt` at the client TCP send boundary while preserving `BigInt` in server/workflow internals.
3. **Single-branch delivery:** Pillars 1, 2, and 3 execute and land together on one feature branch.
4. **Cloudflare Workers (`workerd`) depth:** Per-method fail-closed coverage across all ~250+ applicable request-scoped methods inside `workerd` (modular `<= 250`-line route modules).
5. **GitHub Actions CI integration:** Wire `sdk:certify` into `.github/workflows/sdk.yml` (PG 19 only on the existing `typescript` job; SQLite WAL on the existing runtime jobs) keeping the 20-runner Wave-1 schedule and ~3m wall time intact.

### Designer Calls (Defaults Chosen for Clean Architecture - Overridable Before Approval)

1. **Public-API-only contract fixtures (no `BrokerControl` data mutations):** Rewriting the 4 contract fixtures that called `harness.brokerManager()` to use public `bunqueue-client` APIs (`Worker.getNextJob`, `Queue.moveJobToFailed`/`moveJobToCompleted`/`retryDlqAsync`, `FlowProducer.add`) keeps `bun-embedded` on the unpacked `.tgz` 100% pure with zero `src/` or `dist/embedded.js` escape hatches.
2. **Real `node:tls` mTLS proxy + stall-sweep launcher:** Client mTLS is tested end-to-end via a real `node:tls` proxy (`requestCert: true`) forwarding raw frames to a real `bun src/main.ts` broker (zero server feature creep), and fast lease reclaim uses a thin Bun broker launcher with `stallCheckMs: 100` (matching `test/fixtures/stall-sweep-broker.ts`).
3. **Shared broker per runtime cell inside `sdk:certify`:** One real broker process per runtime cell (isolated by unique UUID queue names), with dedicated isolated brokers only for restart/TLS/mTLS/Auth/stall chaos tests, keeping `test:sandbox:sdk` well within its 4 GiB / 80% / 128 MiB memory and wall-time KPIs.
4. **Docker for Deno 2, Node 20/22, and PostgreSQL 19:** `bun run sdk:certify` runs fast locally (Bun + local Node + Workers); `bun run sdk:certify:docker` runs the full 4-runtime + dual-storage matrix inside `bunqueue-sdk-test:typescript` + PG 19.
5. **Harness single `in-progress` rule:** Only the new certification/profiling work item is `in-progress` on the branch; `client-canonical-sdk-hardening` transitions directly `not-started -> done` with full per-item evidence at completion so `test/agent-harness-state.test.ts` stays green throughout.

---

## 7. What Is Left to the Builder

- Exact directory/file decomposition inside `scripts/sdk-certify/` and `scripts/sdk-profile/` (respecting modular file size limits `<= 250-300` lines).
- Exact CLI flags (`--runtime`, `--filter`, `--baseline`, `--keep-temp`) and Markdown/JSON report formatting details.
- Exact implementation details of the portable `BrokerControl` TCP helper and `openssl` ephemeral cert generator (reusing existing repo TLS test helpers where appropriate).
- Choosing concrete optimization implementations based strictly on what the baseline multi-runtime profiler actually identifies (no speculative optimizations decided ahead of profiling data).
- Exact verification batching order for the 14 historical `client-canonical-sdk-hardening` items and any newly discovered bugs.
