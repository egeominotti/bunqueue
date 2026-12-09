# Incremental Job Streaming (`job.stream()` / TCP / HTTP SSE) Implementation Plan

> **For agentic workers:** Follow strict TDD (RED -> GREEN -> REFACTOR), keep every source file within repo line caps (`src/ <= 300L`, `sdk/typescript/{src,tests} <= 250L`, `sdk/python <= 250L`, `sdk/go` non-test `<= 300L`, `sdk/rust/{src,examples} <= 300L`), use only `bun check` and `bun fmt`.

**Goal:** Deliver bounded, lease-fenced, replay-capable incremental job streaming from workers to consumers across Embedded, TCP, HTTP SSE, PostgreSQL HA (schema v27), and all 4 official SDKs with Conformance `C22` and TLA+/TLC proof.

**Architecture:** A lazy, bounded `JobStreamStore` in Core handles in-memory ring buffering, subscriber capture-before-replay deduplication, and terminal lifecycle closure without SQLite DDL; PostgreSQL v27 adds `bunqueue_job_streams` plus a lazy `PostgresJobStreamHub` (`LISTEN/NOTIFY` + pre-`done` final flush) for lossless cross-broker streaming.

**Tech Stack:** TypeScript (Bun 1.4.5), MessagePack TCP, Bun HTTP `ReadableStream` SSE, PostgreSQL 17-19, Python 3, Go, Rust, TLA+/TLC 2.19.

**Spec:** `docs/superpowers/specs/2026-12-09-job-streaming-sse-design.md`

## Global Constraints
- Zero breaking changes, zero SQLite DDL, zero version bumps/tags/publishes.
- `src/` files `<= 300` lines; `sdk/typescript/{src,tests} <= 250L`; `sdk/python <= 250L`; `sdk/go` non-test `<= 300L`; `sdk/rust/{src,examples} <= 300L`.
- No `await` inside synchronous shard locks; preserve lock hierarchy `jobIndex -> completedJobs -> shards[N] -> processingShards[N]`.
- Typecheck only with `bun check`, format only with `bun fmt`.

## Review Focus
1. **Subscribe-during-stream race:** A chunk emitted between reading snapshot and attaching live listener must neither be lost nor duplicated (capture-before-replay + `lastSentSeq` dedup).
2. **Zombie worker chunk injection:** A worker whose lock expired and whose job was retried onto Attempt 2 must be rejected when calling `job.stream()` with its stale token; Attempt 2 chunks keep `seq` strictly monotonic.
3. **Retryable failure must NOT close stream:** `EventType.Failed` with `terminal === false` must keep subscribers open; only terminal completion/failure/removal/obliterate emits `done`.
4. **Cross-broker final chunk before `ACK` (`removeOnComplete: true`):** Broker A streams chunk N then `ACK`s immediately; Broker B receiving `completed` must still flush chunk N before emitting `done`.
5. **SSE injection & backpressure safety:** Event names with `\r`/`\n`/`\0` or `'done'` are rejected; chunk data with newlines is JSON-encoded on one SSE `data:` line; slow SSE/TCP clients hit bounded backpressure and clean up on abort.

---

### Task 1: TLA+ / TLC Formal Model (`JobStreamReplayAndTermination.tla`)
- Create TLA+ spec & `.cfg` in conversation scratch + verify 0 errors & 4/4 semantic mutants caught (missed capture-before-replay, stale zombie token allowed, retryable fail closes stream, missing pre-`done` cross-broker flush).

### Task 2: Domain Types, Validation & Bounded `JobStreamStore` (TDD RED -> GREEN)
- Files: `src/domain/types/jobStream.ts`, `src/domain/queue/jobStreamStore.ts`, `test/job-streaming-core.test.ts`.
- Verify RED -> GREEN: monotonic `seq`, ring-buffer count/byte eviction + `truncated`, capture-before-replay dedup, terminal closure (retryable fail keeps open), LRU job cap, TTL expiry, SSE injection / `'done'` / >64KiB validation.

### Task 3: Core `QueueManager`, TCP Protocol, HTTP SSE & Bun/Node Client (TDD RED -> GREEN)
- Files: `src/application/jobStreamManager.ts`, `src/application/queue-manager/{state,observability,lifecycle,control}.ts`, `src/domain/types/commands/{monitoring,protocol}.ts`, `src/infrastructure/server/handlers/monitoring/stream.ts`, `src/infrastructure/server/tcp/{jobStreamSubscriptions,connections}.ts`, `src/infrastructure/server/{tcp,http,httpEndpoints,http-routes/jobAdvanced,jobStreamSse}.ts`, `src/client/{types/job,jobConversionTypes,jobConversion,worker/workerJobContext,worker/handlers/queries,worker/processorHandlers,sandboxed/wrapper,sandboxed/runtime/dispatch,sandboxed/queueOps,sandboxed/types/process,tcp/runtime/health,tcp/runtime/state,queue/runtime/queries,queue/operations/jobStream,queue-events/tcpJobStreamSubscription}.ts`.
- Test: `test/job-streaming-transport.test.ts` (Embedded, TCP, HTTP SSE w/ `Last-Event-ID` & `?afterSeq=` & `?mode=json`, SandboxedWorker, lease-token zombie fencing, early disconnect cleanup, retry continuity).

### Task 4: PostgreSQL HA Schema v27 + Cross-Broker Fan-Out (TDD RED -> GREEN)
- Files: `src/infrastructure/persistence/postgres/{schema,schemaFingerprint,jobStreams,jobStreamHub,store,queueDestruction,destructiveMutations,terminal,maintenance}.ts`, `src/application/postgres-queue-manager/{state,services}.ts`, `scripts/run-postgres-test-suites.ts` (register serial file).
- Test: `test/postgres-job-streaming.test.ts` (isolated DB `v26 -> v27` upgrade, catalog repair, single-broker + 2-broker cross-broker live streaming with `removeOnComplete: true` pre-`done` final flush, zombie token fencing, replay truncation, obliterate cleanup).

### Task 5: All 4 Official SDKs (Parallel Subagents) + Conformance `C22`
- Dispatch 4 parallel subagents (`sdk/typescript`, `sdk/python`, `sdk/go`, `sdk/rust`) for `job.stream()`, `queue.getJobStream()`, `queue.streamJob()`, and conformance driver ops, plus `sdk/conformance/checks-job-stream.ts` (`C22`) registered in `runner.ts`.

### Task 6: Internal Docs, Changelog `[Unreleased]`, Gates, Skeptics, Commit, Push & CI
- Update `docs/data-model.md`, `docs/protocol.md`, `docs/architecture.md`, `docs/features/{tcp-protocol,tcp-server-handlers,http-sse-websocket,client-queue-sdk,client-worker-sdk,postgres-multibroker}.md`, `docs/src/content/docs/changelog.md` `[Unreleased]`.
- Run sequential static checks (`typecheck`, `format:check`, `sdk/typescript check`, `check:client-parity`), `test:model`, `test:sandbox`, `test:sandbox:sdk`, `./init.sh`, `gate-delta.sh`, Pre-Commit Skeptic `PASS`, commit, FF-merge `main`, Pre-Push Skeptic `PASS`, push `origin/main`, watch CI green.
