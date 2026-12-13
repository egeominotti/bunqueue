# bunqueue-client Full-Surface Certification, Multi-Runtime Profiling, and Hardening Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Certify 100% of the packed `bunqueue-client` npm tarball (`dist/index.d.ts`) end-to-end with zero mocks across Bun, Node.js 20/22/26, Deno 2, Cloudflare Workers (`workerd`), SQLite WAL, and PostgreSQL 19, profile every client hot path across runtimes with 5-cycle post-GC leak-proofs, and verify and fix every confirmed bug and bottleneck.

**Architecture:** Refactor `test/core-e2e/` support to inject the client module and replace internal `brokerManager()` fixture calls with pure public client APIs so the 15 canonical contracts execute unchanged against both `src/client` and unpacked `bunqueue-client-*.tgz`. Pair them with TypeScript Compiler API discovery over unpacked `dist/index.d.ts`, new additive/chaos contracts, modular fail-closed `workerd` routes, a multi-runtime profiler, and a strict Verify-Findings-First RED -> GREEN hardening and optimization campaign on one feature branch.

**Tech Stack:** Bun 1.4.5 (`bun check`, `bun fmt`, `Bun.build`, `bun pm pack`), TypeScript 5.7+ Compiler API, Node.js 20/22/26 (`node:*` builtins only), Deno 2.9.6, Cloudflare Workers (`wrangler` / `workerd`), Docker (`Dockerfile.sdk-test` `typescript-sdk` + `postgres:19.0-alpine`), `openssl`, TLA+/TLC (`tla/`).

**Spec:** [docs/superpowers/specs/2026-12-13-bunqueue-client-certification-profiling-design.md](../specs/2026-12-13-bunqueue-client-certification-profiling-design.md)

## Global Constraints

- Canonical client logic lives in `src/client/`; portable I/O adapters live in `sdk/typescript/src/canonical-transport/`; additive/legacy TCP modules live in `sdk/typescript/src/`. Never implement a second default `Queue`/`Worker`/`FlowProducer`/`Bunqueue`.
- Published JS uses only `node:*` builtins, zero `Bun.*` globals, zero `bun:`/`deno:` imports, zero top-level `await`, zero runtime dependencies, remains CJS-rebundleable, and ships self-contained `.d.ts` declarations without `bun-types` or DOM globals.
- File size caps: `<= 250` lines in `sdk/typescript/src/` and `sdk/typescript/tests/`; `<= 300` lines in `src/` and `scripts/` modules. Relative `.js` extensions required in `sdk/typescript/` ESM imports.
- Tooling: type-check only with `bun check` (`bun run typecheck`); format only with `bun fmt` (`bun run format:check`). Never introduce `tsc --noEmit`, ESLint, Prettier, Biome, oxlint, oxfmt, or lint-suppression comments.
- Zero mocks (`mock(`, `spyOn(`, `stub(`) inside certification contracts. Runtime test drivers import ONLY `'bunqueue-client'` resolved from the unpacked `.tgz` tarball.
- Verify Findings Before Reporting: confirm exact `file:line`, production callers, tests/invariants, and raw logs before reporting or fixing any bug or optimization.
- Repository rules supersede generic plan defaults: do NOT run `git commit`, `git push`, version bumps, or npm publish without explicit user authorization; preserve unstaged `feature_list.json` and `progress.md` updates and never touch `.claude/worktrees/`; keep all repository content in English with zero em/en dashes in public docs/changelogs; never use OrbStack Machines.

## Review Focus

- **Unpacked `.tgz` embedded boundary:** Under Bun, `import { Queue } from 'bunqueue-client'` with `embedded: true` loads `dist/embedded.js` from inside the unpacked tarball without workspace `src/` imports; under Node/Deno/Workers, `embedded: true` throws the documented Bun-only error without evaluating `bun:sqlite`. (Pinned in Task 5.)
- **Compiler discovery completeness & fail-closed behavior:** Discovery over unpacked `dist/index.d.ts` captures inherited `ConnectionBase` methods on `Connection`, static methods on `Backoffs`/`Worker`, interface methods on `Job`, and standalone exported functions/errors/constants, and fails with exit code `1` naming exact missing keys when any applicable entry is omitted. (Pinned in Task 2.)
- **Node 20 plain-JS execution without `--experimental-strip-types`:** The certification worker bundle (`Bun.build({ target: 'node', external: ['bunqueue-client'] })`) and `test/core-e2e/fixtures/sandbox-processor.mjs` contain zero TypeScript syntax so Node 20 executes the full TCP matrix including `SandboxedWorker` cleanly. (Pinned in Task 5.)
- **Cloudflare Workers (`workerd`) per-request resource bounds:** Splitting ~250+ request-scoped methods across modular `<= 250`-line route modules closes every `Queue`/`FlowProducer`/`BrokerAdmin`/`Connection`/`ConnectionPool`/`TcpConnectionPool` in `finally` blocks so `workerd` never leaks sockets or hits per-request CPU/IO caps. (Pinned in Task 6.)
- **Client vs server `BigInt` and Auth-reconnect boundaries:** Rejecting `BigInt` at the `TcpClient` wire send boundary leaves `test/native-msgpack-codec.test.ts` server/workflow `BigInt` roundtrips green, and stopping reconnect on `AuthError` still reconnects cleanly after transient TCP drops / broker restarts. (Pinned in Task 8.)

---

## File Structure

### Modified Existing Files
- `test/core-e2e/support/tracker.ts` - Portable `setTimeout` sleep, multi-root contract source matcher.
- `test/core-e2e/support/matrix-report.ts` - Portable `node:fs/promises` `writeFile`.
- `test/core-e2e/support/harness.ts` - Accepts optional `ClientModule` + `BrokerLifecycle` injection; default remains in-process Bun + `src/client`.
- `test/core-e2e/support/job-fixtures.ts` - Pure public `bunqueue-client` API fixtures (`Worker.getNextJob`, `Queue.moveJobToFailed`, `Queue.retryDlqAsync`).
- `test/core-e2e/contracts/bunqueue-contract.ts`, `job-contract.ts`, `queue-flow-contract.ts`, `queue-forward-contract.ts`, `sandboxed-worker-contract.ts`, `queue-events-contract.ts`, `queue-group-contract.ts`, `tcp-connection-pool-contract.ts`, `worker-contract.ts` - Read client constructors from `harness.client` (no static `../../../src/client` value imports), use portable sleep, use `harness.startSecondaryBroker()`, and use `.mjs` sandbox processor fixture.
- `sdk/typescript/tests/workers/worker-app.ts`, `run.mjs` - Register modular per-method certification routes and emit machine-readable JSON coverage evidence.
- `package.json` - Add `sdk:certify`, `sdk:certify:docker`, `sdk:profile`, `sdk:profile:docker`.
- `scripts/sdk-sandbox-suites.ts` - Wire `sdk:certify` into the `typescript` Docker sandbox suite.
- `.github/workflows/sdk.yml` - Wire `sdk:certify` into `typescript` (with PG 19), `typescript-node20`, and `typescript-runtimes` (`bun-e2e`, `node`, `deno`) without adding Wave-1 jobs.
- `src/client/**`, `sdk/typescript/src/**` - Only verified bug fixes (Task 8) and profiler-proven optimizations (Task 9), followed by `cd sdk/typescript && bun run build`.
- `docs/testing.md`, `docs/README.md`, `sdk/typescript/README.md`, `docs/src/content/docs/changelog.md`, `feature_list.json`, `progress.md`.

### New Files
- `test/core-e2e/support/runtime-context.ts` - `ClientModule`, `BrokerLifecycle`, and default in-process Bun context (`<= 120` lines).
- `test/core-e2e/fixtures/sandbox-processor.mjs` - Plain ESM JS sandbox processor compatible with Bun, Node 20/22/26, Deno 2 (`<= 20` lines).
- `scripts/sdk-certify/discover-surface.ts` - Compiler-API extractor over unpacked `dist/index.d.ts` (`<= 220` lines).
- `scripts/sdk-certify/applicability.ts` - Explicit fail-closed per-cell applicability matrix (`bun-embedded`, `bun-tcp`, `node-tcp`, `deno-tcp`, `postgres-tcp`, `workers-tcp`) (`<= 180` lines).
- `scripts/sdk-certify/report.ts` - Matrix builder + Markdown/JSON writer + zero-mock static scanner (`<= 200` lines).
- `scripts/sdk-certify/pack-consumer.ts` - `bun pm pack`, isolated tarball unpacker, CJS rebundle verifier, portable runner bundler (`<= 180` lines).
- `scripts/sdk-certify/broker-process.ts` - Shared broker per runtime cell, secondary broker spawner, TLS/mTLS proxy, stall-sweep launcher (`<= 240` lines).
- `scripts/sdk-certify/contracts/broker-admin-contract.ts` - All 31 `BrokerAdmin` methods (`<= 240` lines).
- `scripts/sdk-certify/contracts/connection-pool-contract.ts` - `Connection` & `ConnectionPool` methods, getters, pipelining, backpressure (`<= 240` lines).
- `scripts/sdk-certify/contracts/exports-and-errors-contract.ts` - Errors, `Backoffs`, `MetricsTime`, Pro aliases, observability, constants, top-level functions (`<= 220` lines).
- `scripts/sdk-certify/contracts/resilience-chaos-contract.ts` - TLS, mTLS proxy, Auth, broker restart, lease fencing, `BigInt`/64 MiB frame guards (`<= 250` lines).
- `scripts/sdk-certify/runtime-worker.ts` - Portable entry bundled to JS (`external: ['bunqueue-client']`) executed by Bun, Node 20/22/26, and Deno 2 (`<= 220` lines).
- `scripts/certify-sdk-client.ts` - CLI orchestrator (`--runtime`, `--postgres-url`, `--skip-workers`, `--out-dir`) (`<= 220` lines).
- `scripts/certify-sdk-docker.ts` - Docker orchestrator running full 4-runtime + PG 19 matrix inside `bunqueue-sdk-test:typescript` (`<= 180` lines).
- `sdk/typescript/tests/workers/cert-tracker.ts` + 7 modular route files (`routes-cert-queue-query.ts`, `routes-cert-queue-control.ts`, `routes-cert-queue-dlq-cron.ts`, `routes-cert-queue-groups-limits.ts`, `routes-cert-flow-job.ts`, `routes-cert-admin-conn.ts`, `routes-cert-bunqueue-exports.ts`, each `<= 250` lines).
- `scripts/sdk-profile/workloads-tcp.ts`, `workloads-advanced.ts`, `workloads-micro.ts`, `leak-proof.ts`, `cpuprofile-parse.ts`, `report.ts`, `runner.ts` (each `<= 250` lines).
- `scripts/profile-sdk-client.ts` & `scripts/profile-sdk-docker.ts` (`<= 220` lines each).
- `test/sdk-certify-discovery.test.ts` - Unit tests pinning compiler discovery & fail-closed matrix behavior.
- `test/repro-client-hardening-*.test.ts` - RED -> GREEN regressions for every confirmed defect from Task 8.
- `docs/features/sdk-client-certification.md` - Engineering doc covering certification, profiling, and CI architecture.

---

### Task 1: Branch Setup and Harness State Registration

**Files:**
- Modify: `feature_list.json` (insert new `in-progress` item in alphabetical `id` order; preserve existing unstaged `perf-ci-20-runner-wave-scheduling` `done` update)
- Modify: `progress.md` (update Current State & prepend session start note; preserve existing unstaged updates)

**Interfaces:**
- Consumes: Clean `main` working tree with unstaged `feature_list.json` & `progress.md` updates.
- Produces: Feature branch `feat/bunqueue-client-certify-profile` with exactly one `in-progress` item (`bunqueue-client-full-certification-profiling`) passing `./init.sh`.

- [ ] **Step 1: Create feature branch off `main` without discarding local state edits**

Run: `git checkout -b feat/bunqueue-client-certify-profile && git branch --show-current && git status --short`
Expected: Current branch is `feat/bunqueue-client-certify-profile`, `feature_list.json` and `progress.md` modifications preserved, `.claude/worktrees/` untouched.

- [ ] **Step 2: Register `bunqueue-client-full-certification-profiling` in `feature_list.json` and update `progress.md`**

Add item in alphabetical `id` order in `feature_list.json` with `"status": "in-progress"`, `"branch": "feat/bunqueue-client-certify-profile"`, `"dependencies": []`, `"issue": null`. Verify no other item on this branch is `in-progress` (`client-canonical-sdk-hardening` remains `"not-started"` until Task 11).

- [ ] **Step 3: Run startup health check**

Run: `./init.sh`
Expected: PASS (`agent-harness-state` 14/0, baseline checks green).

---

### Task 2: Compiler-API Surface Discovery and Fail-Closed Applicability Engine

**Files:**
- Create: `scripts/sdk-certify/discover-surface.ts`
- Create: `scripts/sdk-certify/applicability.ts`
- Create: `scripts/sdk-certify/report.ts`
- Test: `test/sdk-certify-discovery.test.ts`

**Interfaces:**
- Consumes: TypeScript Compiler API (`typescript` package), `CoverageRecord` from `test/core-e2e/support/tracker.ts`.
- Produces:
  - `export type CertCell = 'bun-embedded' | 'bun-tcp' | 'node-tcp' | 'deno-tcp' | 'postgres-tcp' | 'workers-tcp';`
  - `export type SurfaceKind = 'method' | 'static-method' | 'function' | 'error-class' | 'value';`
  - `export interface DiscoveredEntry { key: string; surface: string; member?: string; kind: SurfaceKind; sourceFile: string; }`
  - `export function discoverSdkSurface(declarationEntryPath: string): DiscoveredEntry[];`
  - `export function isCellApplicable(entry: DiscoveredEntry, cell: CertCell): boolean;`
  - `export function expectedKeysForCell(entries: readonly DiscoveredEntry[], cell: CertCell): string[];`
  - `export function verifyCellCoverage(entries: readonly DiscoveredEntry[], cell: CertCell, coveredKeys: ReadonlySet<string>): { missing: string[]; unexpected: string[]; ok: boolean };`
  - `export function scanForTestDoubles(directories: readonly string[]): Promise<string[]>;`
  - `export function writeCertificationReport(outDir: string, entries: readonly DiscoveredEntry[], cellRecords: Partial<Record<CertCell, Record<string, CoverageRecord[]>>>): Promise<{ mdPath: string; jsonPath: string }>;`

- [ ] **Step 1: Write failing unit tests in `test/sdk-certify-discovery.test.ts`**

```ts
import { describe, expect, test } from 'bun:test';
import { resolve } from 'node:path';
import { discoverSdkSurface } from '../scripts/sdk-certify/discover-surface';
import { expectedKeysForCell, verifyCellCoverage } from '../scripts/sdk-certify/applicability';

describe('sdk-certify compiler discovery', () => {
  const entry = resolve(import.meta.dir, '../sdk/typescript/dist/index.d.ts');

  test('discovers canonical classes, additive classes, inherited ConnectionBase, static methods, and values', () => {
    const entries = discoverSdkSurface(entry);
    const keys = new Set(entries.map((e) => e.key));
    for (const required of [
      'Queue.add',
      'Worker.getNextJob',
      'Job.updateProgress',
      'BrokerAdmin.getDashboardOverview',
      'BrokerAdmin.waitUntilReady',
      'Connection.connect',
      'Connection.call',
      'Connection.disconnect',
      'ConnectionPool.call',
      'Backoffs.normalize',
      'Backoffs.calculate',
      'AuthError',
      'UnrecoverableError',
      'isUnrecoverableError',
      'defineConfig',
      'consoleLogger',
      'MetricsTime',
      'QueuePro',
      'MAX_FRAME_SIZE',
      '__version__',
    ]) {
      expect(keys.has(required)).toBe(true);
    }
    expect([...keys].some((k) => k.startsWith('Workflow.'))).toBe(false);
  });

  test('fails closed when any applicable key is missing for a cell', () => {
    const entries = discoverSdkSurface(entry);
    const expected = expectedKeysForCell(entries, 'node-tcp');
    expect(expected).toContain('BrokerAdmin.getStats');
    expect(expected).not.toContain('Queue.getJobs');
    const partial = new Set(expected.slice(1));
    const check = verifyCellCoverage(entries, 'node-tcp', partial);
    expect(check.ok).toBe(false);
    expect(check.missing).toEqual([expected[0]]);
  });

  test('workers-tcp enforces per-method coverage and excludes only runtime-impossible methods', () => {
    const entries = discoverSdkSurface(entry);
    const expected = expectedKeysForCell(entries, 'workers-tcp');
    expect(expected).toContain('Queue.add');
    expect(expected).toContain('BrokerAdmin.getStats');
    expect(expected).toContain('Job.updateData');
    expect(expected).toContain('Connection.call');
    expect(expected).not.toContain('SandboxedWorker.start');
    expect(expected).not.toContain('Worker.run');
    expect(expected).not.toContain('Queue.forward');
    expect(expected).not.toContain('Queue.streamJob');
  });
});
```

- [ ] **Step 2: Run test to verify it fails**

Run: `bun test test/sdk-certify-discovery.test.ts`
Expected: FAIL (`Cannot find module '../scripts/sdk-certify/discover-surface'`).

- [ ] **Step 3: Implement `discover-surface.ts`, `applicability.ts`, and `report.ts`**

- `discover-surface.ts`: Build `ts.createProgram([declarationEntryPath], { moduleResolution: NodeNext, skipLibCheck: true, strict: true })`; iterate `checker.getExportsOfModule(entrySymbol)`.
  - For classes and `Job` interface: collect public instance methods AND static methods whose declaration file resides inside the package `dist/types/` directory (excluding Node `EventEmitter` internals except class-declared `on`/`once`/`off` overrides; including `ConnectionBase` inherited methods on `Connection`).
  - For error classes (`extends Error` or `*Error`), emit `kind: 'error-class'`; for callable functions, `kind: 'function'`; for exported aliases/enums/constants (`QueuePro`, `WorkerPro`, `QueueEventsPro`, `MetricsTime`, `UNRECOVERABLE_ERROR_BRAND`, `MAX_FRAME_SIZE`, `PROTOCOL_VERSION`, `__version__`), `kind: 'value'`.
  - Skip type-only exports (`SymbolFlags.TypeAlias` / non-`Job` `Interface`). Sort deterministically by `key`.
- `applicability.ts`: Define exact `TCP_ONLY_SURFACES` (`TcpConnectionPool`, `BrokerAdmin`, `Connection`, `ConnectionPool`), `EMBEDDED_SYNC_BOUNDARIES` (same 23 sync methods as `test/core-e2e/support/public-surface.ts`), and `WORKERS_UNSUPPORTED_SURFACES` / `WORKERS_UNSUPPORTED_KEYS` (strictly matching Spec Section 1.2).
- `report.ts`: Implement `scanForTestDoubles` (portable `readdir` recursive scan rejecting `\b(?:mock|spyOn|stub)\s*\(`) and `writeCertificationReport` writing `certification-matrix.md` and `certification-matrix.json`.

- [ ] **Step 4: Run tests and typecheck to verify pass**

Run: `bun test test/sdk-certify-discovery.test.ts && bun run typecheck`
Expected: PASS (3/3 tests, 0 type errors).

---

### Task 3: Portable `test/core-e2e/` Support and Public-API-Only Contract Fixtures

**Files:**
- Create: `test/core-e2e/support/runtime-context.ts`
- Create: `test/core-e2e/fixtures/sandbox-processor.mjs`
- Modify: `test/core-e2e/support/tracker.ts`, `matrix-report.ts`, `harness.ts`, `job-fixtures.ts`
- Modify: `test/core-e2e/contracts/bunqueue-contract.ts`, `job-contract.ts`, `queue-flow-contract.ts`, `queue-forward-contract.ts`, `sandboxed-worker-contract.ts`, `queue-events-contract.ts`, `queue-group-contract.ts`, `tcp-connection-pool-contract.ts`, `worker-contract.ts`

**Interfaces:**
- Consumes: Default `src/client` (when run via `test:core-e2e`) OR unpacked `bunqueue-client` module injected via `setCoreE2eRuntimeContext`.
- Produces:
  - `export interface ClientModule { Queue: ...; Worker: ...; FlowProducer: ...; Bunqueue: ...; QueueEvents: ...; QueueEventsProducer: ...; QueueGroup: ...; SandboxedWorker: ...; Forwarder: ...; TcpConnectionPool: ...; closeAllSharedPools: ...; shutdownManager: ...; }`
  - `export interface SecondaryBrokerHandle { connection: { host: string; port: number; poolSize: number }; stop(): Promise<void>; }`
  - `export interface ExternalBrokerProvider { start(prefix: string, timers?: SharedManagerTimers): Promise<{ connection: { host: string; port: number; poolSize: number }; dataDir: string; restart(): Promise<void>; startSecondary(): Promise<SecondaryBrokerHandle>; close(): Promise<void> }>; }`
  - `export function setCoreE2eRuntimeContext(ctx: { client?: ClientModule; externalBroker?: ExternalBrokerProvider; sandboxProcessorPath?: string } | null): void;`

- [ ] **Step 1: Implement `runtime-context.ts` and `sandbox-processor.mjs`**

- `runtime-context.ts` holds optional active override (`client`, `externalBroker`, `sandboxProcessorPath`); when `null`, `CoreE2eHarness` lazily loads in-process `src/client` + `QueueManager` + `createTcpServer` (preserving 100% existing `bun run test:core-e2e` semantics without static Node-incompatible imports in contract files!).
- `sandbox-processor.mjs` is plain ESM JS matching `sandbox-processor.ts` (`await job.progress(50); await job.log('sandbox processor completed'); return { doubled: job.data.value * 2 };`).

- [ ] **Step 2: Make `tracker.ts`, `matrix-report.ts`, and `harness.ts` portable (`node:*` only)**

- Replace `Bun.sleep(20)` in `tracker.ts` and `Bun.sleep(50)` in `queue-flow-contract.ts` with portable `setTimeout` helper `sleep(ms)`.
- Replace `Bun.write` in `matrix-report.ts` with `writeFile` from `node:fs/promises`.
- Expose `harness.client`, `harness.startSecondaryBroker()`, and `harness.sandboxProcessorPath()` on `CoreE2eHarness`. When `externalBroker` is injected and `mode === 'tcp'`, `CoreE2eHarness.start` delegates broker lifecycle to `externalBroker` and NEVER imports `QueueManager` or `createTcpServer`. When `client` is injected and `mode === 'embedded'`, `CoreE2eHarness` uses ONLY `client` constructors + `client.shutdownManager()` (never `src/client/manager.ts`).

- [ ] **Step 3: Rewrite the 4 `brokerManager()` fixture call sites to pure public `bunqueue-client` APIs**

- `job-fixtures.ts`:
  - `createFailedJob`: add job with `attempts: 1, backoff: 0, durable: true`; pull via ephemeral `Worker(queue.name, async () => {}, { autorun: false, useLocks: true })` -> `getNextJob()`, call `queue.moveJobToFailed(pulled.id, new Error('fixture failure'), pulled.token)`, close worker, return `queue.getJob(added.id)`.
  - `retryFailedJob`: `await queue.retryDlqAsync(id)` (update callers to `await`).
  - `activateFailedJob`: `await retryFailedJob(...)`, then pull with lock via `Worker({ autorun: false, useLocks: true, lockDuration: 30_000 }).getNextJob()` and return `pulled.token` (closing worker cleanly without auto-acking).
- `bunqueue-contract.ts:244-303`: replace `harness.brokerManager().pull` + `.fail` with `createFailedJob` / public `Worker({ autorun: false }).getNextJob()` + `queue.moveJobToFailed`.
- `job-contract.ts:146-191`: replace `manager.push({ childrenIds })` + `manager.ack` + `manager.updateJobParent` with `FlowProducer.add` (2 children: pull & complete first child via `Worker.getNextJob()` + `queue.moveJobToCompleted`, keep second unprocessed; second flow with 1 child for `childJob.removeChildDependency()`).
- `queue-flow-contract.ts:18-28`: replace `brokerManager().pullWithLock` with `Worker({ autorun: false, useLocks: true, lockDuration: 30_000 }).getNextJob()`.
- `queue-forward-contract.ts`: replace direct `QueueManager` + `createTcpServer` with `await harness.startSecondaryBroker()`.
- Update all remaining contract files (`bunqueue-contract.ts`, `queue-events-contract.ts`, `queue-group-contract.ts`, `sandboxed-worker-contract.ts`, `tcp-connection-pool-contract.ts`, `worker-contract.ts`) to instantiate classes from `harness.client` rather than static `../../../src/client` value imports (type-only imports remain erased at build time).

- [ ] **Step 4: Verify `test:core-e2e` passes 100% unchanged**

Run: `bun run test:core-e2e && bun run typecheck`
Expected: PASS (all 327 methods / 617+ applicable cells green, zero test doubles, zero type errors).

---

### Task 4: Additive SDK and Resilience/Chaos Certification Contracts

**Files:**
- Create: `scripts/sdk-certify/contracts/broker-admin-contract.ts`
- Create: `scripts/sdk-certify/contracts/connection-pool-contract.ts`
- Create: `scripts/sdk-certify/contracts/exports-and-errors-contract.ts`
- Create: `scripts/sdk-certify/contracts/resilience-chaos-contract.ts`
- Create: `scripts/sdk-certify/broker-process.ts`

**Interfaces:**
- Consumes: `CoverageTracker`, `ensure`, `eventually` from `test/core-e2e/support/tracker.ts`; unpacked `bunqueue-client` module; `BrokerProcessManager` from `broker-process.ts`.
- Produces:
  - `export async function runBrokerAdminContract(client: SdkClientModule, conn: TcpConn, mode: CoverageMode): Promise<CoverageTracker>;`
  - `export async function runConnectionPoolContract(client: SdkClientModule, conn: TcpConn, mode: CoverageMode): Promise<CoverageTracker>;`
  - `export async function runExportsAndErrorsContract(client: SdkClientModule, conn: TcpConn | null, mode: CoverageMode): Promise<CoverageTracker>;`
  - `export async function runResilienceChaosContract(client: SdkClientModule, brokers: BrokerProcessManager, mode: CoverageMode): Promise<CoverageTracker>;`
  - `export class BrokerProcessManager { startBroker(opts?: BrokerStartOpts): Promise<RunningBroker>; startMtlsProxy(targetPort: number, certs: EphemeralCerts): Promise<{ port: number; close(): Promise<void> }>; startStallSweepBroker(stallCheckMs?: number): Promise<RunningBroker>; generateCerts(): Promise<EphemeralCerts>; }`

- [ ] **Step 1: Implement `scripts/sdk-certify/broker-process.ts`**

- Spawns real `bun src/main.ts` subprocesses (dynamic port, temp SQLite dir OR `DATABASE_URL` when PostgreSQL 19 URL provided, optional `AUTH_TOKENS`, `TLS_CERT_FILE`, `TLS_KEY_FILE`), waits for TCP ready, captures stdout/stderr on failure, cleanly terminates via `SIGTERM`/`SIGKILL` and cleans temp dirs.
- `generateCerts()` uses `openssl` to generate ephemeral CA, server cert (with SAN `DNS:localhost,IP:127.0.0.1,IP:::1`), and client cert in a temp directory.
- `startMtlsProxy()` opens a real `node:tls.createServer({ cert, key, ca, requestCert: true, rejectUnauthorized: true })` piping raw bidirectional bytes to a real `bun src/main.ts` TCP port.
- `startStallSweepBroker(100)` spawns a real Bun broker using `test/fixtures/stall-sweep-broker.ts` (or equivalent thin launcher setting `stallCheckMs: 100` on `QueueManager` + `createTcpServer`).

- [ ] **Step 2: Implement `broker-admin-contract.ts`**

Exercise and assert real return shapes for all 31 `BrokerAdmin` methods (`connect`, `waitUntilReady`, `ping`, `hello`, `getStats`, `getMetrics`, `getQueueMetrics`, `getPrometheusMetrics`, `getStorageStatus`, `compactMemory`, `listQueues`, `getQueueLimits`, `listWorkers`, `listCrons`, `getCron`, `addCron`, `deleteCron`, `addWebhook`, `removeWebhook`, `listWebhooks`, `setWebhookEnabled`, `getDashboardOverview`, `getDashboardQueues`, `getDashboardQueue`, `getJob`, `getJobByCustomId`, `getJobState`, `getJobLogs`, `clearJobLogs`, `getProgress`, `disconnect`, `close`), including not-found `null`/`false` mappings and SSRF-safe public webhook URL (`https://example.com/hook`).

- [ ] **Step 3: Implement `connection-pool-contract.ts`**

Exercise all `Connection` and `ConnectionPool` methods (`connect`, `disconnect`, `call`, `ping`, `hello`, `clone`, `close`) and getters (`isConnected`, `hasToken`, `useTls`, `inFlightCount`, `isBackedOff`, `isClosed`, `generation`, `size`), 50-way pipelined `Ping`/`Stats` requests verifying strict `reqId` ownership, health-aware selection after one member disconnects, and clean teardown.

- [ ] **Step 4: Implement `exports-and-errors-contract.ts`**

Record and verify every remaining exported symbol from `dist/index.d.ts`:
- Error classes (`UnrecoverableError`, `DelayedError`, `RateLimitError`, `WaitingError`, `WaitingChildrenError`, `BunqueueError`, `AuthError`, `CommandError`, `CommandTimeoutError`, `ConnectionClosedError`, `SerializationError`), verifying `instanceof`, `{ cause }`, `UNRECOVERABLE_ERROR_BRAND`, and `isUnrecoverableError` (both native instance and cross-realm branded object).
- `Backoffs.normalize`, `Backoffs.calculate`, `Backoffs.builtinStrategies.fixed` & `.exponential` (including jitter range and invalid jitter `RangeError`).
- `MetricsTime` enum values, `QueuePro === Queue`, `WorkerPro === Worker`, `QueueEventsPro === QueueEvents`, `defineConfig`, `consoleLogger`, `noopLogger`, `MAX_FRAME_SIZE === 64 * 1024 * 1024`, `PROTOCOL_VERSION >= 1`, `__version__` matching `package.json`, `getSharedPool`, `closeSharedTcpClient`, `closeAllSharedPools`, `shutdownManager`.

- [ ] **Step 5: Implement `resilience-chaos-contract.ts`**

Verify end-to-end against real brokers:
1. Server TLS (`TLS_CERT_FILE`/`TLS_KEY_FILE`) with custom CA succeeds; untrusted CA fails handshake; IPv6 `[::1]` bracket stripping connects cleanly when IPv6 loopback is available.
2. Client mTLS through `startMtlsProxy` rejects missing/bad client cert and completes real `Queue.add` + `BrokerAdmin.ping` with valid client cert.
3. Auth (`AUTH_TOKENS`): wrong token rejects promptly without reconnect loop; valid token succeeds; token absent from telemetry/logs/`JSON.stringify`.
4. Broker kill (`SIGTERM`) + restart on same SQLite path: `Queue` reconnects and reads persisted job without hung promises.
5. Fast lease fencing (`startStallSweepBroker(100)`): `ExtendLock`/`JobHeartbeat` token enforcement + stale `ACK` rejected after lease reclaim + live token `ACK` succeeds.
6. Boundary guards: `Connection.call` / `Queue.add` reject `BigInt` payloads cleanly, reject `> 64 MiB` oversized frame before allocating pending entries, and honor write-queue backpressure.

- [ ] **Step 6: Typecheck new modules**

Run: `bun run typecheck`
Expected: PASS (0 type errors).

---

### Task 5: Packed `.tgz` Consumer Sandbox, Portable Multi-Runtime Runner, and Orchestrators

**Files:**
- Create: `scripts/sdk-certify/pack-consumer.ts`
- Create: `scripts/sdk-certify/runtime-worker.ts`
- Create: `scripts/certify-sdk-client.ts`
- Create: `scripts/certify-sdk-docker.ts`
- Modify: `package.json` (add `sdk:certify` and `sdk:certify:docker`)

**Interfaces:**
- Consumes: Task 2 (`discoverSdkSurface`, `verifyCellCoverage`, `scanForTestDoubles`, `writeCertificationReport`), Task 3 (15 portable contracts + `setCoreE2eRuntimeContext`), Task 4 (4 additive/chaos contracts + `BrokerProcessManager`).
- Produces:
  - CLI `bun run sdk:certify [--runtimes bun-embedded,bun-tcp,node-tcp,deno-tcp,postgres-tcp,workers-tcp] [--node-bin <path>] [--postgres-url <url>] [--out-dir <dir>]`
  - CLI `bun run sdk:certify:docker` (runs inside `bunqueue-sdk-test:typescript` container with live PostgreSQL 19 container, running both `node` (22) and `node20` via `--node-bin node20`).

- [ ] **Step 1: Implement `scripts/sdk-certify/pack-consumer.ts`**

- Runs `bun pm pack --ignore-scripts` in `sdk/typescript` into a temp dir.
- Unpacks `bunqueue-client-*.tgz` into `<tmpConsumer>/node_modules/bunqueue-client` with `{ "name": "cert-consumer", "type": "module" }`.
- Verifies CJS re-bundling (`Bun.build({ entrypoints: [cjsProbe], format: 'cjs', target: 'node' })` succeeds with zero top-level `await`).
- Bundles `scripts/sdk-certify/runtime-worker.ts` into `<tmpConsumer>/cert-worker.mjs` with `Bun.build({ target: 'node', format: 'esm', external: ['bunqueue-client'] })` so Node 20 (no TS stripping), Node 22, Node 26, Deno 2, and Bun ALL execute plain ESM JS importing ONLY `'bunqueue-client'` from `<tmpConsumer>/node_modules/bunqueue-client`!
- Copies `test/core-e2e/fixtures/sandbox-processor.mjs` into `<tmpConsumer>/sandbox-processor.mjs`.

- [ ] **Step 2: Implement `scripts/sdk-certify/runtime-worker.ts`**

- Accepts CLI args `--cell <cell> --host <h> --port <p> --out <jsonPath> [--pg-url <url>] [--run-chaos]`.
- Dynamically imports `'bunqueue-client'` via standard ESM `import * as sdk from 'bunqueue-client'`.
- For `bun-embedded`: verifies `sdk.Queue({ embedded: true })` loads the tarball's `dist/embedded.js`, executes all embedded-applicable canonical contracts + `runExportsAndErrorsContract`, and verifies non-Bun runtimes throw `Embedded mode requires Bun` when `embedded: true` is passed on `node-tcp`/`deno-tcp`!
- For TCP cells (`bun-tcp`, `node-tcp`, `deno-tcp`, `postgres-tcp`): injects shared broker connection into `CoreE2eHarness` via `setCoreE2eRuntimeContext` (with `startSecondary()` spawning an external broker via `BrokerProcessManager`), executes all 15 canonical contracts + `broker-admin`, `connection-pool`, `exports-and-errors`, and (when `--run-chaos`) `resilience-chaos`.
- Writes serialized `CoverageRecord[]` map to `--out <jsonPath>`.

- [ ] **Step 3: Implement `scripts/certify-sdk-client.ts` and `scripts/certify-sdk-docker.ts` and add scripts to `package.json`**

- `certify-sdk-client.ts`: runs `scanForTestDoubles`, builds/packs tarball via `pack-consumer.ts`, runs `discoverSdkSurface` on unpacked `dist/index.d.ts`, boots one shared broker per TCP runtime cell (plus PG 19 broker if `--postgres-url` is provided), executes each requested runtime (`bun`, `node`, `node20`, `deno`, `workers`), verifies `verifyCellCoverage` fail-closed for every executed cell, writes `artifacts/sdk-certify/<run-id>/certification-matrix.{md,json}`, and exits `1` on any missing key or contract failure.
- `certify-sdk-docker.ts`: reuses `scripts/sdk-sandbox-postgres.ts` + `bunqueue-sdk-test:typescript` Docker image to run the full matrix (**Bun Embedded + Bun TCP + Node 22 + Node 20 + Deno 2 + Cloudflare Workers + PostgreSQL 19**) and copies the merged report back into `artifacts/sdk-certify/<run-id>/`.

- [ ] **Step 4: Run local `bun run sdk:certify --runtimes bun-embedded,bun-tcp,node-tcp` and observe results**

Run: `bun run sdk:certify --runtimes bun-embedded,bun-tcp,node-tcp`
Expected: Executes packed `.tgz` across Bun Embedded, Bun TCP, and local Node.js, prints per-cell discovery coverage count, and either passes 100% or surfaces real bugs/gaps to feed into Task 8!

---

### Task 6: Cloudflare Workers (`workerd`) Fail-Closed Per-Method Certification

**Files:**
- Create: `sdk/typescript/tests/workers/cert-tracker.ts`
- Create: `sdk/typescript/tests/workers/routes-cert-queue-query.ts`
- Create: `sdk/typescript/tests/workers/routes-cert-queue-control.ts`
- Create: `sdk/typescript/tests/workers/routes-cert-queue-dlq-cron.ts`
- Create: `sdk/typescript/tests/workers/routes-cert-queue-groups-limits.ts`
- Create: `sdk/typescript/tests/workers/routes-cert-flow-job.ts`
- Create: `sdk/typescript/tests/workers/routes-cert-admin-conn.ts`
- Create: `sdk/typescript/tests/workers/routes-cert-bunqueue-exports.ts`
- Modify: `sdk/typescript/tests/workers/worker-app.ts`, `sdk/typescript/tests/workers/run.mjs`

**Interfaces:**
- Consumes: Packed `bunqueue-client` installed in `sdk/typescript/tests/workers/node_modules/bunqueue-client`; `expectedKeysForCell(entries, 'workers-tcp')` from Task 2.
- Produces:
  - `run.mjs` supports `BUNQUEUE_WORKERS_COVERAGE_OUT=<path>` writing `{ covered: Record<string, CoverageRecord[]> }` gathered from all 7 `/cert-*` routes inside `workerd`.
  - Every file in `sdk/typescript/tests/workers/` strictly `<= 250` lines.

- [ ] **Step 1: Implement `cert-tracker.ts` (`<= 80` lines)**

Lightweight `workerd`-native tracker (`invoke`, `call`, `recordValue`, `toJSON`) with zero `node:fs` or `node:child_process` imports, recording `{ contract, key, method, mode: 'tcp', operation, source, surface, durationMs }`.

- [ ] **Step 2: Implement the 7 modular `<= 250`-line route modules**

Each route creates uniquely named queues, invokes every applicable method on the packed `'bunqueue-client'` inside `workerd`, asserts real broker state/results, and closes every `Queue`/`FlowProducer`/`BrokerAdmin`/`Connection`/`ConnectionPool`/`TcpConnectionPool`/`Bunqueue` inside `finally`:
1. `routes-cert-queue-query.ts`: `Queue` add/addBulk/query/counts/prioritized/debounce/dedup/prometheus/getJobStream.
2. `routes-cert-queue-control.ts`: `Queue` pause/resume/drain/clean/obliterate/promote/remove/trimEvents/waitUntilReady/disconnect/close/events.
3. `routes-cert-queue-dlq-cron.ts`: `Queue` DLQ CRUD/filter/retry/purge/config/stats, stall config, job schedulers (`upsertJobScheduler`/`getJobScheduler`/`getJobSchedulers`/`removeJobScheduler`/`getJobSchedulersCount`), repeatables, `QueueEventsProducer`.
4. `routes-cert-queue-groups-limits.ts`: `Queue` group concurrency/rateLimit/pause/resume/getGroups, global concurrency/rateLimit/limits, worker registration/metrics queries, `QueueGroup` all async methods.
5. `routes-cert-flow-job.ts`: `FlowProducer` all methods (`add`, `addBulk`, `addChain`, `addBulkThen`, `getFlow`, `waitUntilReady`, `close`, etc.) + `Job` all applicable instance & static methods (`updateData`, `updateProgress`, `log`, `changePriority`, `changeDelay`, `promote`, `remove`, `retry`, `discard`, `getState`, `isWaiting`, `isDelayed`, `isActive`, `isCompleted`, `isFailed`, `isWaitingChildren`, `getChildrenValues`, `getDependencies`, `getDependenciesCount`, `removeUnprocessedChildren`, `removeChildDependency`, `removeDeduplicationKey`, `moveToCompleted`, `moveToFailed`, `moveToDelayed`, `moveToWait`, `moveToWaitingChildren`, `extendLock`, `heartbeat`, `stream`, `toJSON`, `asJSON`, `Job.fromId`, `Job.fromJSON`, etc.).
6. `routes-cert-admin-conn.ts`: All 31 `BrokerAdmin` methods + all `Connection`, `ConnectionPool`, and `TcpConnectionPool` methods.
7. `routes-cert-bunqueue-exports.ts`: `Bunqueue` request-scoped queue/DLQ/cron/group/limit/query methods + all errors, `Backoffs`, `MetricsTime`, Pro aliases, `defineConfig`, observability helpers, constants, and `embedded: true` non-Bun rejection proof.

- [ ] **Step 3: Wire routes into `worker-app.ts`, `run.mjs`, and `scripts/certify-sdk-client.ts`**

- Register all 7 `/cert-*` routes in `worker-app.ts` and `run.mjs` alongside all 20 existing routes.
- Merge returned `records` maps in `run.mjs`, write `BUNQUEUE_WORKERS_COVERAGE_OUT` when set, and have `certify-sdk-client.ts` execute `cd sdk/typescript && BUNQUEUE_WORKERS_COVERAGE_OUT=<tmp> bun run test:workers` for the `workers-tcp` cell so `workerd` always tests the freshly packed `.tgz`, then verify fail-closed against `expectedKeysForCell(entries, 'workers-tcp')`.

- [ ] **Step 4: Run `bun run test:workers` and `bun run sdk:certify --runtimes workers-tcp`**

Run: `cd sdk/typescript && bun run test:workers && cd ../.. && bun run sdk:certify --runtimes workers-tcp`
Expected: PASS (27/27 `workerd` routes green + 0 missing keys in `workers-tcp` fail-closed matrix, all files `<= 250` lines).

---

### Task 7: Multi-Runtime Deep Profiler (`sdk:profile`) and Baseline Capture

**Files:**
- Create: `scripts/sdk-profile/workloads-tcp.ts`
- Create: `scripts/sdk-profile/workloads-advanced.ts`
- Create: `scripts/sdk-profile/workloads-micro.ts`
- Create: `scripts/sdk-profile/leak-proof.ts`
- Create: `scripts/sdk-profile/cpuprofile-parse.ts`
- Create: `scripts/sdk-profile/report.ts`
- Create: `scripts/sdk-profile/runner.ts`
- Create: `scripts/profile-sdk-client.ts`
- Create: `scripts/profile-sdk-docker.ts`
- Modify: `package.json` (add `sdk:profile` and `sdk:profile:docker`)

**Interfaces:**
- Consumes: `packConsumer` from `scripts/sdk-certify/pack-consumer.ts`, `BrokerProcessManager` from `scripts/sdk-certify/broker-process.ts`.
- Produces:
  - CLI `bun run sdk:profile [--runtimes bun-tcp,bun-embedded,node-tcp,workers] [--baseline <summary.json>] [--out-dir <dir>]`
  - CLI `bun run sdk:profile:docker [--baseline <summary.json>]` (Bun + Node 22 + Deno 2 inside Docker).
  - Artifacts: `artifacts/sdk-profile/<run-id>/{summary.md,summary.json,*.cpuprofile,*.heapprofile}`.

- [ ] **Step 1: Implement workload modules (`workloads-tcp.ts`, `workloads-advanced.ts`, `workloads-micro.ts`, `leak-proof.ts`)**

All modules import ONLY `'bunqueue-client'` (bundled with `external: ['bunqueue-client']`) and return structured `{ name, ops, wallMs, opsPerSec, p50Ms, p95Ms, p99Ms }`:
- `workloads-tcp.ts`: `push-seq` (1,000 jobs), `push-pipelined-64` (5,000 jobs), `push-autobatch` (5,000 jobs), `push-bulk-100` (50×100 JSON), `push-bulk-1000-binary` (5×1000 `Uint8Array`/`Float32Array`), `worker-c1`, `worker-c16-locks`, `worker-c64-nolocks`.
- `workloads-advanced.ts`: `flow-dag-tree`, `flow-chain`, `events-wait-finished`, `job-stream-tokens`, `broker-admin-burst`, `connection-pool-4-pipelined`, `tcp-pool-4-pipelined`.
- `workloads-micro.ts`: isolated pure-client CPU benchmarks (msgpack/framing roundtrip via packed client, `Backoffs.calculate`, `Queue.add` option normalization / serialization stress, `FrameParser` multi-frame & split-chunk feed, `uuid()` burst).
- `leak-proof.ts`: 5 consecutive full lifecycle cycles (`Queue`, `Worker`, `FlowProducer`, `QueueEvents`, `BrokerAdmin`, `ConnectionPool`, streaming, `close()`), forcing full GC (`Bun.gc(true)` on Bun; `globalThis.gc?.()` on Node `--expose-gc`), recording per-cycle `{ cycle, rssMiB, heapUsedMiB, activeHandles }` and computing cycle-2-to-cycle-5 drift (`< 5%` JS heap drift criterion).

- [ ] **Step 2: Implement `cpuprofile-parse.ts`, `report.ts`, `runner.ts`, `profile-sdk-client.ts`, and `profile-sdk-docker.ts`**

- `cpuprofile-parse.ts`: Parses V8/JSC `.cpuprofile` JSON (`nodes`, `samples`, `timeDeltas`) into Top-20 self-time and total-time function rows (`fn`, `file:line`, `selfMs`, `selfPct`).
- `profile-sdk-client.ts`: Spawns each runtime with native profiling flags:
  - Bun: `bun --cpu-prof --cpu-prof-dir <dir> --heap-prof --heap-prof-dir <dir> <bundled-runner.mjs>`
  - Node: `node --expose-gc --cpu-prof --cpu-prof-dir <dir> --heap-prof --heap-prof-dir <dir> <bundled-runner.mjs>`
  - Deno (in Docker): `deno run -A --v8-flags=--expose-gc,--cpu-prof,--cpu-prof-dir=<dir> <bundled-runner.mjs>`
  - Workers: hits packed `workerd` routes measuring burst p50/p95/p99 latency and connection stability.
- `report.ts`: Writes side-by-side multi-runtime tables, Top-20 CPU hotspots per runtime, 5-cycle leak-proof table, and (when `--baseline` is passed) percentage deltas (`+X%` / `-X%`).

- [ ] **Step 3: Run full baseline certification + profiling and archive baseline paths**

Run: `bun run sdk:certify:docker && bun run sdk:profile` (and `bun run sdk:profile:docker` for Deno 2 V8 profile).
Expected: Baseline certification report + baseline `artifacts/sdk-profile/<baseline-id>/summary.json` saved with concrete numbers and Top-20 hotspots for Bun, Node, and Deno.

---

### Task 8: Verify-Findings-First Audit and RED -> GREEN Hardening Campaign

**Files:**
- Audit & selectively modify (ONLY confirmed real defects): `src/client/**`, `sdk/typescript/src/**`
- Rebuild: `sdk/typescript/dist/**` (`cd sdk/typescript && bun run build`)
- Create: `test/repro-client-hardening-*.test.ts` (one focused regression file per confirmed bug group)
- Update (if concurrent state machine modified): `tla/*.tla` (verify with TLC 0 errors)

**Interfaces:**
- Consumes: Baseline certification failures (Tasks 5-7) + the 14 historical items in `feature_list.json` (`client-canonical-sdk-hardening`).
- Produces: Complete verified audit disposition for all 14 historical items + any new certification bugs, RED -> GREEN regression tests for every confirmed defect, unified typed error hierarchy (`AuthError`, `SerializationError`, `CommandError`) across `src/client/errors.ts` and `sdk/typescript/src/errors.ts` without duplicate identities, and `bun run check:client-parity` green.

- [ ] **Step 1: Verify every single one of the 14 `client-canonical-sdk-hardening` items + baseline failures in real `file:line` source**

Inspect today's `HEAD` for items (1)-(14) in `feature_list.json:252`:
1. `src/shared/msgpack/` & `src/client/tcp/runtime/commands.ts` (`BigInt` client wire guard, 64 MiB `MAX_FRAME_SIZE` guard, slab reset after large frame).
2. `src/client/worker/workerHeartbeat.ts` & `execution.ts` (`response.ok` handling on `JobHeartbeat`/`JobHeartbeatB`/`Heartbeat`).
3. `src/client/worker/runtime/state.ts` (clamped `this.opts.batchSize` passed to `AckBatcher`).
4. Silent `{ ok: false }` swallowing across `src/client/queue/` & `src/client/worker/` (`control.ts`, `deduplication.ts`, `rateLimit.ts` incl. `ttl`, `dlq.ts`, `stall.ts`, `counts.ts`, `query.ts`, `queryTcpPages.ts`, `management.ts`, `scheduler.ts`, `workers.ts`, `manual.ts`, `processorOutcome.ts`, `job-proxy/tcp.ts`).
5. `src/client/worker/ackOutcome.ts` (`tcp === null` behavior).
6. `src/client/queue/operations/add/payload.ts` (`buildRepeatOptions`) & `bulk.ts` (`response.ids.length`).
7. `src/client/worker/runtime/manual.ts` (`getNextJob` `this.opts.group`).
8. `src/client/bunqueue/` (`retry.ts`, `runtime.ts`, `bunqueue.ts` `close(false)`, `batch.ts`).
9. `src/client/tcp/runtime/connectivity.ts` (stop reconnect loop on `Authentication failed` + propagate typed `AuthError`).
10. `src/client/errors.ts` (`UNRECOVERABLE_BRAND` symbol check in `processorOutcome`/`completion`/`failWire`, unified with `sdk/typescript/src/errors.ts`).
11. `src/client/tcp/transport.ts` (`CLIENT_MAX_WRITE_QUEUE_BYTES` +4 framing bytes, IPv6 `[::1]` bracket stripping, TLS handshake failure `onClose`).
12. `Date.now()` vs monotonic `performance.now()` timers in `workerRateLimiter`/`polling`/`execution`/`commands`/`health`/`tcpPool`/`jobWait`.
13. `src/client/flowPlan.ts` (`Object.hasOwn` on `queuesOptions`).
14. Bounded `tcpDlqConfigCache`/`tcpConfigCache`, ref-counted `sharedClients`, guarded `tcpPool.release()`, non-leaking secret storage on `TcpClientState.options` / `describeValue`.

Classify each strictly as **Already fixed** (`file:line`), **Intentional invariant** (`file:line`), or **Confirmed defect** (`file:line`).

- [ ] **Step 2: Write RED regression tests for every confirmed defect first**

Create `test/repro-client-hardening-*.test.ts` (exercising real public + TCP/embedded paths and asserting returned results, thrown error types, and server counters/state), including pinning Review Focus #5 (`BigInt` rejected at `TcpClient` send while `test/native-msgpack-codec.test.ts` stays green; `AuthError` stops reconnect while transient TCP drop still reconnects).
Run: `bun test test/repro-client-hardening-*.test.ts`
Expected: FAIL on every confirmed bug for the exact expected reason.

- [ ] **Step 3: Fix each confirmed defect minimally, rebuild portable dist, and verify RED -> GREEN**

- Apply minimal, clean fixes respecting `<= 300` lines in `src/` and `<= 250` lines in `sdk/typescript/src/`.
- Update existing tests ONLY where they asserted the old silent `{ ok: false }` behavior authorized in Spec Section 5 Pillar 3.
- If any fix modifies transport/batcher/worker/reconnect concurrent state machines, run TLC on the matching `tla/*.tla` model (`0` errors, recording exact state counts).
- Rebuild portable SDK: `cd sdk/typescript && bun run build && cd ../..`
- Run: `bun test test/repro-client-hardening-*.test.ts test/native-msgpack-codec.test.ts && bun run check:client-parity && bun run test:core-e2e && bun run typecheck`
Expected: PASS (all new regressions GREEN, parity 0 differences, `test:core-e2e` 100% green).

---

### Task 9: Profiler-Driven Client Optimizations and Before/After Proof

**Files:**
- Modify (strictly driven by Task 7 Top-20 hotspots): Hot-path modules in `src/client/**`, `src/shared/msgpack/**`, or `sdk/typescript/src/**`
- Rebuild: `sdk/typescript/dist/**`

**Interfaces:**
- Consumes: Task 7 baseline `artifacts/sdk-profile/<baseline-id>/summary.json` + `.cpuprofile` Top-20 self-time tables across Bun (JSC), Node.js (V8), and Deno 2 (V8).
- Produces: Verified optimizations with `artifacts/sdk-profile/<after-id>/summary.md` showing Before/After delta table and passing 5-cycle post-GC leak-proof.

- [ ] **Step 1: Inspect Task 7 `.cpuprofile` Top-20 self-time hotspots & 5-cycle GC traces**

Verify every candidate hotspot in exact `file:line` against `sdk/typescript/INVARIANTS.md`, lock hierarchy, and security guards (zero unverified or speculative optimizations).

- [ ] **Step 2: Implement verified optimizations cleanly**

Keep all modified files within line limits (`<= 300` in `src/`, `<= 250` in `sdk/typescript/src/`), zero runtime dependencies, zero `Bun.*` leakage in portable paths, zero wire-protocol breakage. Rebuild `cd sdk/typescript && bun run build`.

- [ ] **Step 3: Re-run multi-runtime profiler with `--baseline` and verify real speedup + leak-proof**

Run: `bun run sdk:profile --baseline artifacts/sdk-profile/<baseline-id>/summary.json` and `bun run sdk:profile:docker --baseline artifacts/sdk-profile/<baseline-docker-id>/summary.json`
Expected: Measurable throughput/latency improvement on targeted hot paths with zero regression on other workloads and `< 5%` JS heap drift across 5 post-GC cycles on Bun, Node.js, and Deno 2.

---

### Task 10: Sandbox, GitHub Actions CI, and Documentation Integration

**Files:**
- Modify: `scripts/sdk-sandbox-suites.ts`
- Modify: `.github/workflows/sdk.yml:150-224`, `396-414`, `458-532`
- Create: `docs/features/sdk-client-certification.md`
- Modify: `docs/testing.md`, `docs/README.md`, `sdk/typescript/README.md`, `docs/src/content/docs/changelog.md`

**Interfaces:**
- Consumes: `bun run sdk:certify` (Tasks 5-6) and verified `sdk:profile` results (Task 9).
- Produces: Integrated sandbox & CI certification steps passing `actionlint` + `shellcheck`, plus updated engineering/user docs and `[Unreleased]` changelog.

- [ ] **Step 1: Wire `sdk:certify` into `scripts/sdk-sandbox-suites.ts`**

Add `bun ../../scripts/certify-sdk-client.ts --runtimes bun-embedded,bun-tcp,node-tcp,deno-tcp,postgres-tcp,workers-tcp` (using `BUNQUEUE_CONFORMANCE_POSTGRES_URL` when set) plus `bun ../../scripts/certify-sdk-client.ts --runtimes node-tcp --node-bin node20` to the `typescript` suite command, keeping shared-broker-per-runtime-cell isolation so container peak memory stays `< 80%` and growth stays `< 128 MiB`.

- [ ] **Step 2: Wire `sdk:certify` into `.github/workflows/sdk.yml` preserving the exact 20-runner Wave-1 schedule**

- `typescript` job (lines 200-223, already has `postgres:19.0-alpine`): run `bun scripts/certify-sdk-client.ts --runtimes bun-embedded,bun-tcp,postgres-tcp --postgres-url "$SDK_POSTGRES_URL"` inside the existing parallel shell block.
- `typescript-node20` job (lines 396-413): run `bun scripts/certify-sdk-client.ts --runtimes node-tcp` (using Node 20 on `PATH`) in parallel with canonical checks.
- `typescript-runtimes` job (lines 458-532):
  - `node`: run `bun scripts/certify-sdk-client.ts --runtimes node-tcp` in parallel.
  - `deno`: run `bun scripts/certify-sdk-client.ts --runtimes deno-tcp` in parallel.
  - `bun-e2e`: run `bun scripts/certify-sdk-client.ts --runtimes workers-tcp` in parallel (reusing installed `wrangler` cache).

- [ ] **Step 3: Validate workflow edits with Docker `actionlint` and `shellcheck`**

Run:
```bash
docker run --rm -v "$PWD:/repo" -w /repo rhysd/actionlint:1.7.12 -color
docker run --rm -v "$PWD:/repo" -w /repo koalaman/shellcheck:v0.9.0 scripts/*.sh
```
Expected: Exit code `0`, `0` errors across all workflows and scripts.

- [ ] **Step 4: Update internal docs, SDK README, and changelog (`[Unreleased]`)**

- Create `docs/features/sdk-client-certification.md` documenting compiler discovery, unpacked `.tgz` consumer sandbox, runtime applicability matrix, multi-runtime profiler, and Before/After findings (zero em/en dashes).
- Link from `docs/README.md` and `docs/testing.md`; document `sdk:certify` / `sdk:profile` in `sdk/typescript/README.md`; add `[Unreleased]` entry in `docs/src/content/docs/changelog.md`.

---

### Task 11: Full Verification Gates, Harness State Update, and Pre-Commit Skeptic

**Files:**
- Modify: `feature_list.json` (mark `bunqueue-client-full-certification-profiling` AND `client-canonical-sdk-hardening` `done` with complete command/total/artifact evidence)
- Modify: `progress.md` (update Current State + prepend dated Session Log entry)

**Interfaces:**
- Consumes: Complete changes from Tasks 1-10.
- Produces: Green verification across all mandatory gates + Pre-Commit Skeptic `PASS` verdict, ready for user review and explicit commit/push authorization.

- [ ] **Step 1: Run format, typecheck, parity, core-e2e, and full Docker certification**

Run:
```bash
bun run format:check
bun run typecheck
cd sdk/typescript && bun run check && cd ../..
bun run check:client-parity
bun run test:core-e2e
bun run sdk:certify:docker
git diff --check
```
Expected: All exit `0`; `sdk:certify:docker` reports 100% PASS / 0 missing keys across Bun Embedded, Bun TCP, Node 20, Node 22, Deno 2, Cloudflare Workers, SQLite WAL, and PostgreSQL 19.

- [ ] **Step 2: Run mandatory model campaign and both full Docker sandboxes**

Run:
```bash
bun run test:model
bun run test:sandbox
bun run test:sandbox:sdk
```
Expected: All exit `0`, zero failures, zero memory/telemetry anomalies.

- [ ] **Step 3: Update `feature_list.json`, `progress.md`, and run `./init.sh`**

Record exact totals, artifact paths, Before/After profiler metrics, and disposition of all 14 `client-canonical-sdk-hardening` items.
Run: `./init.sh`
Expected: PASS (`agent-harness-state` 14/0).

- [ ] **Step 4: Invoke Pre-Commit Skeptic subagent until `PASS`**

Dispatch a fresh `self` subagent with the repository Skeptic profile (`.claude/agents/skeptic.md` / `.codex/agents/skeptic.toml`) inspecting the complete diff, identifying `>= 3` potential failure points per changed file, verifying error handling, races, idempotency, line limits, and gate evidence. Fix any `FAIL` findings RED -> GREEN and re-run required gates + Skeptic until `PASS`. Do NOT commit or push without explicit user authorization.
