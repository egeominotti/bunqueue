# Weighted Rate Limiting (`weight` / TPM) Implementation Plan

> **For agentic workers:** Follow TDD strictly (RED -> verify fail -> minimal GREEN -> verify pass) across each task. Keep every runtime `src/` file `<= 300` lines, `sdk/typescript/` & `sdk/python/` files `<= 250` lines, `sdk/go/` & `sdk/rust/` files `<= 300` lines.

**Goal:** Add optional positive safe integer per-job `weight` (default `1`, omitted on wire when `1`) enforced atomically by queue rate limiters, per-group rate limiters, PostgreSQL HA claims (schema v25), client `WorkerRateLimiter`, and all 4 official SDKs + Conformance `C20`, with zero breaking changes and zero SQLite DDL migration.

**Architecture:** Optional `weight?: number` on `Job`/`CompactJob` (omitted when `1`, helper `resolveJobWeight(job)` returning `>= 1`), stored in SQLite `extended_options` BLOB and PostgreSQL `bunqueue_jobs.weight BIGINT DEFAULT 1` with `bunqueue_queue_state.{rate_limit,rate_count}` widened to `BIGINT`. Oversize jobs (`weight > limit`) admit once on an empty/full window and consume the window to prevent permanent starvation.

**Tech Stack:** Bun 1.4.5, TypeScript ESM (`bun check`, `bun fmt`), SQLite (`bun:sqlite`), PostgreSQL 17-19 (`bun:sql`), TLA+ / TLC 2.19, Python 3, Go, Rust, Docker sandbox gates.

**Spec:** `docs/superpowers/specs/2026-12-09-weighted-rate-limiting-design.md`

## Global Constraints

- Zero breaking changes: `weight` is optional, defaults to `1`, omitted on `Job`/`CompactJob` and TCP/HTTP wire when `1`.
- SQLite stays `SCHEMA_VERSION = 37` (zero DDL; stored in `extended_options` BLOB when `> 1`).
- PostgreSQL upgrades cleanly `v24 -> v25` with idempotent DDL and zero data loss (`schemaFingerprint.ts` updated; `test/postgres-mixed-version-rolling-upgrade.test.ts` and `test/postgres-schema-guard.test.ts` green).
- All `src/**/*.ts <= 300` lines; `sdk/typescript/{src,tests}/*.ts <= 250` lines; `sdk/python/**/*.py <= 250` lines; `sdk/go/*.go <= 300` lines; `sdk/rust/src/*.rs <= 300` lines.
- Typecheck ONLY via `bun check`, format ONLY via `bun fmt`, zero lint suppressions, zero version bumps, zero new runtime deps, zero em/en dashes in changelogs.

## Review Focus

1. `weight = 0`, negative, fractional (`1.5`), `NaN`, `Infinity`, `> Number.MAX_SAFE_INTEGER`, string `'abc'` rejected across embedded, TCP `PUSH`/`PUSHB`/`PUSHF`, HTTP `POST /jobs` & `/bulk`, and all 4 SDKs.
2. Oversize job (`weight > rateLimit`) waits while window/bucket is non-empty, admits once full/empty, and blocks follow-up jobs until refill/window reset (no starvation, no double-admit).
3. `WorkerRateLimiter` with `max: 100_000` and `weight: 50_000` uses O(1) memory/time (1 entry, never 50,000 array pushes) and never deadlocks native `batch` mode.
4. PostgreSQL `v24 -> v25` upgrade on an existing populated v24 database preserves all rows (`weight = 1`), widens `rate_limit`/`rate_count` to `BIGINT` (`> 2^31 - 1` TPM!), and serializes concurrent weighted pulls without over-spending budget.
5. `CompactJob` 47-field parity for default `weight: 1` jobs remains byte-identical (`test/compact-job-memory-invariants.test.ts`).

---

### Task 1: Domain Model, Validation, Core Queue/Group Rate Limiters & SQLite Persistence

**Files:**
- Create: `src/domain/types/jobWeight.ts` (`<= 50L`: `validateJobWeight`, `assertJobWeight`, `resolveJobWeight`)
- Modify: `src/domain/types/jobs/model.ts` (`weight?: number` on `Job` and `JobInput`)
- Modify: `src/domain/job/compactJob.ts` (`declare readonly weight?: number`, preserve in `materializeJobInternal` only when `!== undefined`)
- Modify: `src/domain/job/create.ts` (`applyNonDefaultOptions` sets `weight` only when `> 1`)
- Modify: `src/domain/job/options.ts` + `src/domain/job/optionNormalize.ts` (validate `weight` positive safe integer in `validateJobOptions`, coerce numeric strings cleanly in `normalizeJobInput`)
- Modify: `src/domain/types/queue.ts` (`RateLimiter.tryAcquire(cost = 1)` + `getTtl(maxJobs?, needed = 1)` with oversize-on-full-bucket admission)
- Modify: `src/domain/queue/limiterManager.ts` + `src/domain/queue/shard/limits.ts` (pass `cost = 1` to `tryAcquireRateLimit`, `getRateLimitTtl`, `checkGroup`, `acquireGroup`)
- Modify: `src/domain/queue/groupLimiterManager.ts` + `src/domain/queue/groupScheduler.ts` + `src/domain/queue/groupSchedulerOrder.ts` (`status` / `acquire` take `cost = 1`, `GroupScheduler.peek` passes `resolveJobWeight(job)` to `eligibility`)
- Modify: `src/application/operations/pullStateTransition.ts` (pass `resolveJobWeight(job)` to `tryAcquireRateLimit` & `acquireGroup`; set `scan.nextRunAt` from `getRateLimitTtl` on rate-limit rejection so long-poll wakes on refill)
- Modify: `src/infrastructure/persistence/jobOptionsBlob.ts` + `src/infrastructure/persistence/sqliteSerializer.ts` (persist `weight` in `extended_options` when `> 1`, restore on `rowToJob`; zero SQLite DDL)
- Test: `test/weighted-rate-limiting.test.ts`

- [ ] Write RED tests covering validation, default omission (`CompactJob` parity), queue weighted token bucket + oversize admission + refill wakeup, group weighted fixed window + cross-group round-robin skip + oversize admission, and SQLite restart recovery.
- [ ] Run `BUNQUEUE_EMBEDDED=1 bun test test/weighted-rate-limiting.test.ts` and verify RED failure.
- [ ] Implement minimal code across the files above (all `<= 300L`).
- [ ] Verify GREEN (`--rerun-each 3`) + `test/compact-job-memory-invariants.test.ts` + group/rate-limit suites.

### Task 2: TCP/HTTP Protocol & Bun/Node Client (`Queue`, `Worker`, `WorkerRateLimiter`, `FlowProducer`, `Bunqueue`)

**Files:**
- Modify: `src/domain/types/commands/core.ts` (`weight?: number` on `PushCommand`, `PushBatchJobInput`)
- Modify: `src/infrastructure/server/handlers/core.ts` + `src/infrastructure/server/http-routes/queueJobs.ts` (forward `weight` on `PUSH`, `PUSHB`, HTTP `POST /queues/:queue/jobs` & `/bulk`)
- Modify: `src/client/types/job.ts` + `src/client/types/options.ts` (`weight?: number` on `JobOptions` and `Job`)
- Modify: `src/client/queue/operations/add/single.ts` + `bulk.ts` + `src/client/queue/jobProxy.ts` + `src/client/worker/jobParser.ts` + `src/client/worker/jobFactory.ts` (omit `weight` on wire when `<= 1`, expose `job.weight` when `> 1`, validate on `Queue.add`/`addBulk`)
- Modify: `src/client/worker/workerRateLimiter.ts` + `src/client/worker/runtime/execution.ts` + `src/client/worker/runtime/polling.ts` (O(1) weighted sliding-window entries `{ ts, weight }` + `activeWeight`, oversize admission on empty window, weighted batch capping)
- Test: `test/weighted-rate-limiting-tcp-http.test.ts`

- [ ] Write RED tests for TCP `PUSH`/`PUSHB`, HTTP `POST /jobs` & `/bulk`, `Queue.add`/`addBulk` wire omission when `1`, `Worker` client `limiter` weighted TPM (`max: 100_000`, `weight: 60_000` + `50_000`, oversize `150_000`, O(1) memory, weighted native `batch`).
- [ ] Verify RED failure, implement minimal changes, verify GREEN (`--rerun-each 3`).

### Task 3: PostgreSQL HA Schema v25 Migration & Weighted Claims

**Files:**
- Modify: `src/infrastructure/persistence/postgres/schema.ts` (`POSTGRES_SCHEMA_VERSION = 25`, `weight BIGINT NOT NULL DEFAULT 1` on `bunqueue_jobs`, widen `bunqueue_queue_state.{rate_limit,rate_count}` to `BIGINT`)
- Modify: `src/infrastructure/persistence/postgres/schemaFingerprint.ts` (fingerprint `bunqueue_jobs.weight` `'one'` and `bunqueue_queue_state.{rate_limit,rate_count}` `'bigint'`)
- Modify: `src/infrastructure/persistence/postgres/types.ts` + `admission.ts` + `batchAdmission.ts` + `control.ts` + `cloudReadModel.ts` (persist `weight`, decode `BIGINT` `rate_limit`/`rate_count` with `Number(...)`)
- Modify: `src/infrastructure/persistence/postgres/claims.ts` + `claimBatch.ts` + `claimSelection.ts` + `groupClaims.ts` (weighted queue prefix filtering with oversize-on-empty-window, SQL per-group `SUM(weight) OVER (...)` prefix weight with oversize head on empty window, `rate_count += claimed_weight` in `BIGINT`)
- Test: `test/postgres-weighted-rate-limiting.test.ts`

- [ ] Write RED real-PostgreSQL 19.0 tests covering v24->v25 upgrade with existing rows, `> 2^31 - 1` `BIGINT` TPM limit, weighted queue batch prefix + concurrent pulls, oversize admission on empty window, and grouped per-group weighted TPM.
- [ ] Verify RED failure on Docker PG 19.0, implement minimal changes, verify GREEN (`--rerun-each 3`) + `test/postgres-schema-guard.test.ts` + `test/postgres-mixed-version-rolling-upgrade.test.ts` + `test/postgres-groups.test.ts`.

### Task 4: All 4 Official SDKs (`typescript`, `python`, `go`, `rust`) + Conformance `C20`

**Files:**
- `sdk/typescript/`: rebuild canonical via `bun run build:client` + update legacy `JobOptions`/`Job`/validation/push/`WorkerRateLimiter` + unit & E2E tests + README/CHANGELOG.
- `sdk/python/`: `weight: int | None = None` on `Queue.add`/`add_bulk`/`Job`, wire omission when `<= 1`, validation, `RateGate` weighted support + pytest & E2E tests + README/CHANGELOG.
- `sdk/go/`: `Weight int64` on `JobOptions`/`Job`, wire omission when `<= 1`, validation + unit & integration tests (`-race`, `GOARCH=386`) + README/CHANGELOG.
- `sdk/rust/`: `weight: Option<u64>` / `.weight(n)` on `JobOptions`/`Job`, wire omission when `<= 1`, validation + `cargo test --locked` & `clippy -D warnings` + README/CHANGELOG.
- `sdk/conformance/`: `checks-weight.ts` (`C20`), wire into `runner.ts` and all 4 drivers (`typescript.ts`, `python.py`, `go/process.go`, `rust/examples/conformance_driver/process.rs`), verify `20/20 CONFORMANT` on SQLite + PostgreSQL 19.0.

### Task 5: TLA+ / TLC 2.19 Formal Verification, Docs & Full Mandatory Gates

- Model `WeightedRateLimit.tla` (token bucket + fixed window + oversize-on-empty-window + concurrent pulls) in TLC 2.19 (`0` errors, `0` deadlocks, `4/4` mutants caught).
- Update `docs/protocol.md`, `docs/data-model.md`, `docs/features/{job-lifecycle,job-options-validation,core-queue-engine,postgres-multibroker,client-worker-sdk,polyglot-sdks,rust-sdk}.md`, and `docs/src/content/docs/changelog.md` `[Unreleased]` (`0` em/en dashes).
- Run sequentially: `bun run build:client`, `bun run typecheck`, `bun run format:check`, `bun run check:client-parity`, `git diff --check`, `bun run test:model`, freeze tree, `bun run test:sandbox`, `bun run test:sandbox:sdk`, `./init.sh`, `gate-delta.sh` exit `3`, and **Pre-Commit Skeptic** until `PASS`.
