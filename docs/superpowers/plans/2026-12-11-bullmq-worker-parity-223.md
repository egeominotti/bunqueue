# BullMQ Worker Parity Block 1 (`#223`) Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:executing-plans to implement this plan task-by-task in strict TDD. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Ship `lockRenewalFailed` (`#223`), `locksRenewed`, `JobHeartbeatB` `stale?: string[]`, `paused`/`resumed`/`closing`, `worker.id`, `lockRenewTime`, and `RateLimitError`/`WaitingError`/`WaitingChildrenError` interception across Core, Embedded, TCP, PostgreSQL HA, `SandboxedWorker`, `Bunqueue`, all 4 official SDKs, and Conformance `C24` with zero breaking changes.

**Architecture:** Broker `JobHeartbeatB` reports rejected IDs via optional `data.stale` (omitted when empty). Workers snapshot `(jobId, deliveryGeneration, token)` per tick, mark definitively rejected deliveries `lockLost = true` only while the exact same delivery generation is still current, emit `lockRenewalFailed` once per lost delivery and `locksRenewed` on successful renewals, and ignore transient network errors.

**Tech Stack:** TypeScript (Bun 1.4.5), SQLite WAL, PostgreSQL 17-19, Python 3, Go, Rust, TLA+/TLC (`eclipse-temurin:21-jre`).

**Spec:** `docs/superpowers/specs/2026-12-11-bullmq-worker-parity-223-design.md`

## Global Constraints

- Zero breaking changes: `maxStalledCount` untouched, `pause()` stays sync, default `heartbeatInterval = 10_000`, `extendJobLocks` returns `number`, no `'error'` emitted on definitive lock loss.
- Every runtime file under `src/` stays `<= 300` lines; `sdk/typescript/src/` stays `<= 250` lines.
- Type-check only with `bun check` (`bun run typecheck`), format only with `bun fmt` (`bun run format:check`).
- Zero em/en dashes in public docs and changelogs (`docs/src/content/docs/changelog.md`, `sdk/*/CHANGELOG.md`).
- Strict TDD: write failing tests first, watch RED, implement minimal code, watch GREEN.

## Review Focus

1. **ACK/completion vs in-flight heartbeat race:** Delivery completes locally between snapshot and broker response -> broker returns `stale: [id]` -> worker MUST NOT emit `lockRenewalFailed` for that finished delivery.
2. **Same-`jobId` redelivery race:** Delivery `gen=1` loses lock, finishes or is superseded by redelivery `gen=2` for the same `jobId` -> stale response for `gen=1` MUST NOT mark `gen=2` lost or suppress `gen=2` renewals.
3. **Duplicate-ID batch & older-broker fallback:** When an older broker replies `{ ok: true, count: 1 }` for a 2-ID batch without `stale`, client probes individually and still emits `lockRenewalFailed` for the rejected ID without failing on transient probe errors.
4. **Transient network failure vs definitive rejection:** Socket close / command timeout during `JobHeartbeat`/`JobHeartbeatB` emits `error` (`context: 'heartbeat'`), NEVER `lockRenewalFailed`, and allows later ticks to renew once reconnected.
5. **Control-flow error after manual move vs direct throw:** Throwing `RateLimitError` after `worker.rateLimitGroup()` (manual move already applied) vs throwing `Worker.RateLimitError()` after `worker.rateLimit(ms)` (no prior manual move) both requeue cleanly without burning an attempt or emitting `failed`.

---

### Task 1: TLA+ Formal Verification (`WorkerLockRenewalFailed.tla`)

**Files:**

- Scratch: `<artifactDir>/scratch/tla-lock-renewal/WorkerLockRenewalFailed.tla` and `.cfg`

- [ ] **Step 1:** Model broker lease table (`active`, `expired/reassigned`, `acked`), worker deliveries (`jobId`, `gen`, `token`, `lockLost`), async heartbeat snapshot/response interleavings, transient network failures, and local completion/redelivery.
- [ ] **Step 2:** Verify safety invariants with TLC in `eclipse-temurin:21-jre`:
  - `NoSpuriousEmissionOnLocalComplete`
  - `NoEmissionOnTransientError`
  - `AtMostOncePerDelivery`
  - `NoCrossGenerationContamination`
  - `EventualDetectionWhenStillActive` (liveness under weak fairness)
- [ ] **Step 3:** Record exact generated/distinct states and 0 errors for `feature_list.json` evidence.

---

### Task 2: Broker `JobHeartbeatB` `stale?: string[]` (Core + TCP + PostgreSQL HA)

**Files:**

- Modify: `src/application/queue-manager/locks.ts`
- Modify: `src/application/postgres-queue-manager/lease.ts`
- Modify: `src/infrastructure/server/handlers/monitoring/health.ts`
- Test: `test/issue-223-lock-renewal-failed.test.ts` (core/TCP), `test/repro-postgres-lock-renewal-failed.test.ts` (PG HA)

**Interfaces:**

- Produces:
  - `QueueManagerLocks.jobHeartbeatBatchWithStale(jobIds: JobId[], tokens?: string[]): { count: number; stale: string[] }` (keeps `jobHeartbeatBatch` returning `number` unchanged!)
  - `PostgresQueueManagerLease.heartbeatBatchDetailedDurable(ids: JobId[], tokens?: string[]): Promise<{ count: number; stale: string[] }>` (keeps `heartbeatBatchDurable` returning `number` unchanged!)
  - Wire response for `JobHeartbeatB`: `{ ok: true, data: { ok: true, count } }` when `stale.length === 0`, `{ ok: true, data: { ok: true, count, stale } }` when `stale.length > 0`.

- [ ] **Step 1:** Write failing tests in `test/issue-223-lock-renewal-failed.test.ts` verifying `JobHeartbeatB` omits `stale` when all renew, includes exact rejected `stale` IDs on partial/full rejection, and preserves `count`.
- [ ] **Step 2:** Run `BUNQUEUE_EMBEDDED=1 bun test test/issue-223-lock-renewal-failed.test.ts` -> verify RED.
- [ ] **Step 3:** Implement `jobHeartbeatBatchWithStale`, `heartbeatBatchDetailedDurable`, and wire `handleJobHeartbeatBatch`.
- [ ] **Step 4:** Run test + `test/repro-model-job-heartbeat-batch-envelope.test.ts` -> verify GREEN.

---

### Task 3: Core `Worker` `lockRenewalFailed`, `locksRenewed`, Lifecycle Events, `id`, `lockRenewTime`

**Files:**

- Modify: `src/client/types/worker.ts`
- Modify: `src/client/worker/types/options.ts`
- Modify: `src/client/worker/runtime/options.ts`
- Modify: `src/client/worker/runtime/state.ts`
- Modify: `src/client/worker/workerHeartbeat.ts`
- Modify: `src/client/worker/runtime/control.ts`
- Modify: `src/client/worker/runtime/lifecycle.ts`
- Modify: `src/client/worker/runtime/execution.ts`
- Test: `test/issue-223-lock-renewal-failed.test.ts`

**Interfaces:**

- Produces:
  - `WorkerDelivery.lockLost?: boolean`
  - `WorkerState`: `readonly id: string` getter; typed `on`/`once`/`off` overloads for `lockRenewalFailed`, `locksRenewed`, `paused`, `resumed`, `closing`
  - `WorkerOptions.lockRenewTime?: number` (fallback for `heartbeatInterval` when `heartbeatInterval === undefined`)
  - `HeartbeatDeps`: optional delivery-fencing callbacks (`snapshotDeliveries`, `onLocksRenewed`, `onLockRenewalFailed`) so both `Worker` and direct `sendHeartbeat` callers work seamlessly.

- [ ] **Step 1:** Add failing tests in `test/issue-223-lock-renewal-failed.test.ts` covering:
  - Embedded + TCP single-job & multi-job (`JobHeartbeatB`) `lockRenewalFailed` emission exactly once per lost delivery
  - `locksRenewed({ count, jobIds })` on successful renewals
  - No `lockRenewalFailed` when job finishes between snapshot and response (race test with mock/slow broker)
  - No `lockRenewalFailed` on transient network error / timeout
  - Older-broker fallback when `JobHeartbeatB` omits `stale` with `count < ids.length`
  - `worker.id`, `lockRenewTime`, `paused`, `resumed`, `closing` events (and verifying `pause()` stays sync and `errors` stays empty on lock loss).
- [ ] **Step 2:** Run tests -> verify RED.
- [ ] **Step 3:** Implement cleanly across the worker files (keeping every file `<= 300L`, extracting a small helper if any file nears 295L).
- [ ] **Step 4:** Run tests + `test/docs-worker-guide/options.test.ts` + `test/docs-worker-guide/lifecycle.test.ts` + `test/repro-worker-*.test.ts` -> verify GREEN.

---

### Task 4: `RateLimitError`, `WaitingChildrenError`, `WaitingError` Interception

**Files:**

- Modify: `src/client/errors.ts`
- Modify: `src/client/index.ts`
- Modify: `src/client/worker/processorOutcome.ts`
- Test: `test/issue-223-worker-errors-parity.test.ts`

**Interfaces:**

- Produces:
  - `WaitingChildrenError`, `WaitingError` exported from `src/client/errors.ts` and `src/client/index.ts`
  - `handleJobFailure` intercepts `RateLimitError`, `WaitingError`, and `WaitingChildrenError` (both `instanceof` and `.name` match for cross-realm safety) without calling `FAIL`, incrementing `failedCount`, or emitting `failed`.

- [ ] **Step 1:** Write failing tests in `test/issue-223-worker-errors-parity.test.ts` (Embedded + TCP) proving `worker.rateLimit(ms); throw Worker.RateLimitError()`, `throw new WaitingError()`, and `throw new WaitingChildrenError()` (both after manual move and direct throw) do not fail the job, burn attempts, or emit `failed`.
- [ ] **Step 2:** Run test -> verify RED (especially confirming `Worker.RateLimitError()` currently FAILS the job!).
- [ ] **Step 3:** Implement `WaitingChildrenError`, `WaitingError`, and `processorOutcome.ts` handlers.
- [ ] **Step 4:** Run test + `test/bullmq-pro-advanced.test.ts` -> verify GREEN.

---

### Task 5: `SandboxedWorker` & `Bunqueue` Forwarding

**Files:**

- Modify: `src/client/sandboxed/queueOps.ts`
- Modify: `src/client/sandboxed/types/state.ts` (or `src/client/sandboxed/types/options.ts` / `workerProcess`)
- Modify: `src/client/sandboxed/runtime/state.ts`
- Modify: `src/client/sandboxed/runtime/recovery.ts`
- Modify: `src/client/sandboxed/runtime/lifecycle.ts`
- Modify: `src/client/bunqueue.ts`
- Modify: `src/client/bunqueue/runtime.ts`
- Modify: `src/client/bunqueue/types.ts`
- Test: `test/issue-223-lock-renewal-failed.test.ts`

- [ ] **Step 1:** Add failing tests for `SandboxedWorker` (`lockRenewalFailed`, `locksRenewed`, `id`, `closing`) and `Bunqueue` (`on`/`once`/`off` forwarding for `lockRenewalFailed`, `locksRenewed`, `paused`, `resumed`, `closing`, plus `lockRenewTime`).
- [ ] **Step 2:** Run tests -> verify RED.
- [ ] **Step 3:** Implement `sendHeartbeat` returning `{ renewed, stale }`, per-slot delivery `lockLost` fencing on `WorkerProcess`, and `Bunqueue` event/option forwarding.
- [ ] **Step 4:** Run tests -> verify GREEN.

---

### Task 6: All 4 Official SDKs + Conformance `C24`

**Files:**

- TypeScript SDK (`sdk/typescript/`):
  - Rebuild canonical via `bun run build:client` (`check:client-parity`)
  - Modify legacy: `sdk/typescript/src/worker-types.ts`, `sdk/typescript/src/worker-base.ts`, `sdk/typescript/src/worker-heartbeat.ts`, `sdk/typescript/src/worker.ts`, `sdk/typescript/src/errors.ts`, `sdk/typescript/src/index.ts`
  - Test: `sdk/typescript/tests/`
- Python SDK (`sdk/python/`):
  - Modify: `sdk/python/bunqueue/worker_lifecycle.py`, `sdk/python/bunqueue/worker_runtime.py`
  - Test: `sdk/python/tests/`
- Go SDK (`sdk/go/`):
  - Modify: `sdk/go/worker_ack_batch.go`, `sdk/go/worker_heartbeat.go`, `sdk/go/worker.go`
  - Test: `sdk/go/`
- Rust SDK (`sdk/rust/`):
  - Modify: `sdk/rust/src/worker.rs`, `sdk/rust/src/worker_lifecycle.rs`, `sdk/rust/src/worker_state.rs`, `sdk/rust/src/lib.rs`
  - Test: `sdk/rust/src/`
- Conformance `C24` (`sdk/conformance/`):
  - Create: `sdk/conformance/checks-lock-renewal.ts`
  - Modify: `sdk/conformance/runner.ts` + all 4 drivers (`typescript.ts`, `python.py`, `go/process.go`, `rust/examples/conformance_driver/process.rs`)

- [ ] **Step 1:** Write failing native unit/integration tests in each SDK for `lockRenewalFailed` (once per lost delivery, no false positive on completion race, no emission on transient error) + `locksRenewed`.
- [ ] **Step 2:** Implement in all 4 SDKs + Conformance `C24`.
- [ ] **Step 3:** Verify each SDK's native checks & `C24` conformance pass.

---

### Task 7: Documentation, Changelogs, Full Gates, and Skeptic

**Files:**

- Modify: `docs/protocol.md`, `docs/features/tcp-protocol.md`, `docs/features/concurrency-and-locking.md`, `docs/features/client-sdk.md`, `docs/features/polyglot-sdks.md`
- Modify: `docs/src/content/docs/changelog.md`, `sdk/typescript/CHANGELOG.md`, `sdk/python/CHANGELOG.md`, `sdk/go/CHANGELOG.md`, `sdk/rust/CHANGELOG.md`
- Modify: `feature_list.json`, `progress.md`

- [ ] **Step 1:** Update internal engineering docs and `[Unreleased]` changelogs (0 em/en dashes).
- [ ] **Step 2:** Run host gates: `bun run typecheck`, `bun run format:check`, `bun run check:client-parity`, `bun run test:model`, `test/source-architecture.test.ts`, `./init.sh`.
- [ ] **Step 3:** Run fresh disposable Debian 13 Proxmox KVM VM gates: `bun run test:sandbox`, `bun run test:sandbox:sdk`, stock PostgreSQL `19.0` (incl. `test/repro-postgres-lock-renewal-failed.test.ts`), confirm VM destroyed+purged and `qm list` empty.
- [ ] **Step 4:** Run Pre-Commit Skeptic until `PASS` and report results to user for commit/push authorization.
