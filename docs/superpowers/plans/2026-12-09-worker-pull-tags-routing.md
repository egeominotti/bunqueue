# Stateless Capability / Tag Routing on `PULL`/`PULLB` — Implementation Plan

**Goal:** Add optional `tags?: readonly string[]` capability matching (`job.tags @> pullFilter.tags`) across Core, SQLite (zero DDL), TCP/HTTP, Bun/Node Client, PostgreSQL HA (schema v26 + GIN + v25->v26 live backfill), all 4 official SDKs, Conformance `C21`, TLA+/TLC 2.19, and docs.

**Spec:** `docs/superpowers/specs/2026-12-09-worker-pull-tags-routing-design.md`

### Task 1: Domain `PullFilterOptions.tags`, Core Engine & GroupScheduler (Zero SQLite DDL)
- Extend `src/domain/types/pullFilter.ts`: `tags?: readonly string[]`, `MAX_PULL_FILTER_TAGS = 64`, `MAX_PULL_FILTER_TAG_LENGTH = 256`, `validatePullFilterTags`, `assertPullFilterTags`, `jobMatchesPullTags`, `hasPullFilter`, `normalizePullFilter` (dedup + empty -> `undefined`).
- Update `src/application/operations/pullFilter.ts` (`checkReadyThreshold` filters by `tags`).
- Update `src/application/operations/pullStateTransition.ts` (ungrouped tag filtering -> park non-matching jobs without polluting `nextRunAt`, pass `tags` to `shard.peekGroupCandidate`).
- Update `src/domain/queue/shard/limits.ts`, `src/domain/queue/groupScheduler.ts`, `src/domain/queue/groupSchedulerPeek.ts` (plain lane filters by `tags` + `minWaitMs`; grouped lanes enforce strict intra-group FIFO head match on `tags`).
- Test RED -> GREEN: `test/worker-pull-tags-routing.test.ts` (validation, heterogeneous H100/A100/EU/US routing, multi-tag AND, untagged catch-all, long-poll deferred broadcast wakeup without cross-worker starvation, composition with `minWaitMs` + `minWaiting` + `weight`, strict FIFO group head, SQLite restart recovery).

### Task 2: TCP/HTTP Protocol & Bun/Node Client (`Worker`, `SandboxedWorker`, `Bunqueue`)
- Update `src/domain/types/commands/core.ts` (`tags?: string[]` on `PullCommand` and `PullBatchCommand`).
- Update `src/infrastructure/server/handlers/pull.ts` & `src/infrastructure/server/http-routes/queueJobs.ts` (validate & forward `tags` on TCP `PULL`/`PULLB`, HTTP `GET /queues/:queue/jobs?tags=a,b`, `POST /queues/:queue/jobs/pull-batch`).
- Update `src/client/types/worker.ts`, `src/client/worker/runtime/{options,polling}.ts`, `src/client/worker/workerPull.ts`, `src/client/sandboxed/{types,worker,lifecycle}.ts`, `src/client/bunqueue/{types,bunqueue}.ts` (validate `tags`, omit when empty on `PULLB`, forward in `getNextJob` and `SandboxedWorker` `autoStart` gate).
- Test RED -> GREEN: `test/worker-pull-tags-routing-tcp-http.test.ts`, then `bun run build:client && bun run check:client-parity`.

### Task 3: PostgreSQL HA Schema v26 (`tags TEXT[]` + GIN + Live Backfill) & Claims
- Update `src/infrastructure/persistence/postgres/{schema,schemaFingerprint,schemaInitialization,types,admission,batchAdmission,claims,claimSelection}.ts` (`POSTGRES_SCHEMA_VERSION = 26`, `tags TEXT[] NOT NULL DEFAULT '{}'`, `bunqueue_jobs_tags_gin_idx`, live-row v25->v26 backfill from `payload`, `tags @> $pullTags::text[]` on `countReadyForMinWaiting` & `selectUngroupedCandidates`, `BOOL_AND(ready.tags @> $pullTags::text[]) OVER (...)` on `selectGroupedCandidates`).
- Register `test/postgres-pull-tags-routing.test.ts` in `POSTGRES_SERIAL_FILES` in `scripts/test-postgres.ts` (uses `withIsolatedDatabase` for `v25 -> v26` live-tagged-job upgrade test!).
- Test RED -> GREEN on real Docker PG 19.0 (`postgres-pull-tags-routing`, `postgres-schema-guard`, `postgres-mixed-version-rolling-upgrade`, `postgres-pull-minwait-minwaiting`).

### Task 4: All 4 Official SDKs (`typescript`, `python`, `go`, `rust`) + Conformance `C21`
- Dispatch 4 parallel SDK subagents (`sdk/typescript`, `sdk/python`, `sdk/go`, `sdk/rust`) + add `sdk/conformance/checks-pull-tags.ts` (`C21`) and wire into `runner.ts`.

### Task 5: TLA+/TLC 2.19 (`PullTagRouting.tla`), Docs & Full Mandatory Gates
- Model & verify `PullTagRouting.tla` (`0` errors, `4/4` mutants caught), update `/docs` + `changelog.md` `[Unreleased]`, run `typecheck`, `format:check`, `check:client-parity`, `test:model`, `test:sandbox`, `test:sandbox:sdk` (`21/21 CONFORMANT` on SQLite + PG 19.0), `./init.sh`, Pre-Commit Skeptic `PASS`, commit, FF-merge `main`, Pre-Push Skeptic `PASS`, push `origin/main`, watch CI green!
