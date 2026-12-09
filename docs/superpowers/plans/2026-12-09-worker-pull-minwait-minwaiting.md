# Worker Pull Predicates (`minWaitMs` + `minWaiting`) — Implementation Plan (#219)

> **For agentic workers:** Follow TDD (RED -> GREEN -> REFACTOR) strictly. Keep all runtime source files `<= 300` lines (`<= 250` in `sdk/typescript/` and `sdk/python/`). Type-check only with `bun check`, format only with `bun fmt`.

**Goal:** Add stateless broker-enforced `minWaitMs` and `minWaiting` pull predicates across Core (Embedded, SQLite, TCP, HTTP, PostgreSQL HA), Bun/Node TypeScript client (`Worker`, `SandboxedWorker`, `Bunqueue`, `bunqueue-client` canonical + legacy), Python SDK, Go SDK, Rust SDK, and the cross-SDK conformance suite, with immediate-before-deferred long-poll wakeup fairness verified by TLA+/TLC.

**Issue:** https://github.com/egeominotti/bunqueue/issues/219

---

## Architecture & Invariants

1. **Wire Contract (`docs/protocol.md` §6.3, `PULL` & `PULLB`):**
   - Optional flat non-negative safe integers: `minWaitMs?: number` (default `0`), `minWaiting?: number` (default `0`).
   - Clients omit both fields on the wire when `0` / unset (100% backward compatible with older brokers).
   - `minWaitMs`: candidate ready job is eligible iff `job.runAt <= now - minWaitMs`. When a ready job exists but is younger than `minWaitMs`, long-poll sleeps until `job.runAt + minWaitMs` (capped by deadline) without busy-polling or thundering herd.
   - `minWaiting`: pull / batch claim proceeds only when the queue's ready non-expired job count (`runAt <= now`, unsatisfied dependencies excluded in PG) is `>= minWaiting`. For `PULLB`, checked once at batch claim entry; `minWaitMs` applies to every candidate job claimed.
   - When both `minWaitMs` and `minWaiting` are set, both MUST hold (`AND`).
   - Invalid values (`< 0`, `NaN`, `Infinity`, non-integer, non-number, `> MAX_SAFE_INTEGER`) are rejected loudly (`{ ok: false, error }` on TCP/HTTP; `TypeError`/`RangeError` in TS/Python constructors; clamped `>= 0` in infallible Go/Rust constructors).
2. **Core Safety Invariants:**
   - Filtered pulls (`minWaitMs > 0 || minWaiting > 0`) MUST NEVER call `shard.markExhausted(queue)` (would hide ready jobs from `minWaitMs: 0` fast workers).
   - `GroupScheduler.peek` with `minWaitMs > 0` MUST NOT `demoteReady` ready-but-young jobs and MUST preserve intra-group FIFO/priority order (never skip a young head job in a group to claim a later job in the same group).
   - `WaiterManager` separates `immediate` (`deferred: false`) and `deferred` (`deferred: true`) waiter lanes, always waking `immediate` waiters first and keeping `pendingImmediate` independent so a deferred waiter can NEVER steal a wakeup or hide a ready job from an immediate waiter.
   - PostgreSQL uses existing `bunqueue_jobs_ready_idx` / `bunqueue_jobs_fifo_ready_idx` indexes (zero schema migration; stays v24): bounded `LIMIT minWaiting` ready probe, `job.run_at <= now - minWaitMs` on ungrouped queries, and prefix-max `run_at` window check on grouped queries to preserve intra-group FIFO ordering.

---

## File Map

### Core (`src/`)
- **Create** `src/domain/types/pullFilter.ts` (`<= 70L`): `PullFilterOptions`, `hasPullFilter`, `validatePullFilterField`, `validatePullFilterOptions`, `assertPullFilterOptions`, `assertPullFilterField`.
- **Edit** `src/domain/types/commands/core.ts`: add `minWaitMs?: number`, `minWaiting?: number` to `PullCommand` & `PullBatchCommand`.
- **Edit** `src/domain/queue/waiterManager.ts`: dual-lane `immediate` vs `deferred` waiters + independent `pendingImmediate` / `pendingDeferred`.
- **Edit** `src/domain/queue/priorityQueue.ts`: add `checkReadyThreshold(now, minWaiting)` (O(`minWaiting`) early-exit count of non-expired ready jobs + earliest delayed `runAt` when `ready + delayed >= minWaiting`).
- **Edit** `src/domain/queue/groupScheduler.ts`: support optional `minWaitMs = 0` in `peek()` without demoting ready-but-young jobs and preserving intra-group head order.
- **Edit** `src/domain/queue/shard/state.ts` & `src/domain/queue/shard/limits.ts`: thread `deferred` on `waitForJob` and `minWaitMs` on `peekGroupCandidate`.
- **Edit** `src/application/operations/pullStateTransition.ts` & `src/application/operations/pull.ts`: thread `PullFilterOptions`, enforce `minWaiting` & `minWaitMs`, guard `markExhausted`, avoid thundering herd when `nextRunAt <= now + minWaitMs && minWaiting === 0`, pass `deferred = hasPullFilter(filter)` to `waitForJob`.
- **Edit** `src/application/queue-manager/delivery.ts`: accept optional `pullFilter?: PullFilterOptions` on `pull`, `pullWithLock`, `pullBatch`, `pullBatchWithLock`.
- **Edit** `src/infrastructure/server/handlers/pull.ts` & `src/infrastructure/server/http-routes/queueJobs.ts`: validate and forward `minWaitMs` & `minWaiting`.
- **Edit** `src/infrastructure/persistence/postgres/{claims.ts,claimBatch.ts,claimSelection.ts,store.ts}` & `src/application/postgres-queue-manager/delivery.ts`: native PG `minWaitMs` & `minWaiting` + intra-group FIFO prefix guard.
- **Edit** `src/client/types/worker.ts`, `src/client/worker/{types/options.ts,runtime/options.ts,runtime/execution.ts,runtime/manual.ts,workerPull.ts}`, `src/client/sandboxed/{types/options.ts,runtime/options.ts,runtime/state.ts,runtime/pool.ts,queueOps.ts}`, `src/client/bunqueue/{types.ts,runtime.ts}`: expose, validate, and forward `minWaitMs` & `minWaiting` (omitting on wire when `0`).

### All 4 Official SDKs + Conformance (`sdk/`)
- **TypeScript (`sdk/typescript/`):** Rebuild canonical bundle via `bun run build:client`; add `minWaitMs`/`minWaiting` to legacy `src/{worker-types,validation,worker-base,worker,bunqueue/*}.ts`; add tests in `tests/`.
- **Python (`sdk/python/`):** Add `min_wait_ms: int = 0`, `min_waiting: int = 0` to `bunqueue/{worker,worker_options,worker_runtime,simple/*}.py`; add unit + E2E tests in `tests/`.
- **Go (`sdk/go/`):** Add `MinWaitMs int`, `MinWaiting int` to `worker.go` & `worker_poll.go`; add unit + E2E tests.
- **Rust (`sdk/rust/`):** Add `pub min_wait_ms: u64`, `pub min_waiting: usize` to `src/{worker,worker_limits}.rs`; add unit + E2E tests.
- **Conformance (`sdk/conformance/`):** Forward `minWaitMs`/`minWaiting` in all 4 drivers (`typescript.ts`, `python.py`, `go/process.go`, `rust/examples/conformance_driver/process.rs`) and add check `C19` in `checks-operations.ts`.

### Verification & Docs
- **Tests:** `test/worker-pull-minwait-minwaiting.test.ts` (`<= 300L`), `test/postgres-pull-minwait-minwaiting.test.ts` (`<= 300L`), plus native SDK unit/E2E tests & `C19` conformance.
- **Formal Model:** TLC 2.19 spec `PullMinWaitAndWaiters.tla` verifying immediate-before-deferred fairness, no lost wakeups, no `markExhausted` poisoning, and `3+` mutants caught.
- **Docs:** `docs/protocol.md`, `docs/data-model.md`, `docs/features/{client-worker-sdk,job-lifecycle,job-options-validation,postgres-multibroker,polyglot-sdks,rust-sdk}.md`, `sdk/{typescript,python,go,rust}/{README,CHANGELOG}.md`, `sdk/typescript/LEGACY.md`, `docs/src/content/docs/changelog.md` (`[Unreleased]`).
- **Gates:** `typecheck`, `format:check`, `check:client-parity`, `test:model`, `test:sandbox`, `test:sandbox:sdk`, `./init.sh`, `gate-delta.sh`, Pre-Commit Skeptic `PASS`, Pre-Push Skeptic `PASS`, CI GREEN.
