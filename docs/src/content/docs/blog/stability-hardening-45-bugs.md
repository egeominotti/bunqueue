---
title: "Hardening bunqueue: 45 Stability Bugs, Zero Behavior Changes"
description: "A four-wave stability audit across bunqueue's transport, core engine, SQLite and PostgreSQL persistence, workers, and workflow recovery: 45 defects reproduced 3/3 on Debian 13 and fixed without changing public behavior."
head:
  - tag: meta
    attrs:
      property: og:image
      content: https://bunqueue.dev/og/blog/stability-hardening-45-bugs.png
  - tag: meta
    attrs:
      property: og:type
      content: article
  - tag: meta
    attrs:
      property: article:published_time
      content: "2026-11-28"
---

<div class="bq-wrap bq-hero">
  <span class="bq-eyebrow">blog · engineering</span>
  <h1 class="bq-hero-h1 bq-bench-h1">45 stability bugs. Zero behavior <em>changes.</em></h1>
  <p class="bq-hero-sub">A four-wave audit across server transport, queue internals, SQLite and PostgreSQL persistence, workers, and workflow recovery. Every defect reproduced three times on Debian 13 before a single line of fix landed.</p>
</div>

Production reliability in a job queue rarely breaks on the happy path. It breaks when a disk fills during a buffered write, when a slow SSE client stops reading, when `obliterate()` races with a delayed retry, when an auto-ACK fails after a job has already finished, or when a workflow engine restarts halfway through child compensation.

Over four focused waves, we audited bunqueue from wire framing down to SQLite write buffers, PostgreSQL lock ordering, and workflow crash recovery. The campaign landed **45 confirmed stability fixes** across **72 source files** (`+1,095 / -436` lines), **48 new regression tests** across **10 test files** (`3,151` lines), and **16 updated internal technical references**—without changing public APIs, defaults, wire error contracts, or scheduling semantics.

These are **unreleased source changes**, not a new package release (`package.json` remains at `2.9.22`). Every fix lives in four sequential commits stacked on top of `53be601b`, with full regression coverage in the [changelog](/changelog/).

## Methodology: prove it fails three times, or it is not a bug

Static code audits are notorious for producing plausible-looking "fixes" that mask guesswork or silently alter intended semantics. To keep every change grounded in observable failure, every candidate defect had to clear four hard rules:

1. **Three independent RED runs on Linux first.** Each regression test ran against the untouched `53be601b` baseline on a dedicated Debian 13 (`x86_64`, 16 vCPU, 16 GiB RAM, Bun `1.4.5`; containerized sandboxes ran the repository's pinned Bun `1.4.4`) VM. Anything that could not fail deterministically **3/3 times** on baseline was rejected.
2. **Pure stability only.** No business-logic changes, no public signature changes, no modified expectations in existing tests, and no source file allowed past the repository's 300-line ceiling (the largest touched `src/` files are `src/client/sandboxed/runtime/pool.ts` and `src/application/lockManager.ts`, tied at 299 lines).
3. **Three independent GREEN runs plus full suites on Linux.** After fixing each wave, the regression tests plus companion suites had to pass **3/3 times** on the Debian 13 VM, alongside the full VM embedded (`43/43` suites, `349/349` tests) and TCP (`69/69` suites, `553/553` assertions) suites.
4. **Model, sandbox, and adversarial review gates.** Every engine, persistence, and client wave ran the `fast-check` state-machine campaign (`bun run test:model` against a real TCP broker and SQLite), the full containerized `bun run test:sandbox` suite (`unit`, `tcp`, `embedded`), and an adversarial `skeptic` review until `PASS`. Every wave failed round 1 of skeptic review on real edge cases, fixed them, and re-gated before passing round 2.

| Wave | Subsystem | Bugs fixed | New regression tests | `src/` files | `test:model` | Final `test:sandbox` (`unit` / `tcp` / `embedded`) |
| --- | --- | ---: | ---: | ---: | --- | --- |
| Wave 1 | Server transport, WS/SSE, `WaitJob`, Cloud | 9 | 9 | 17 | N/A | `12,010` / `553` / `349` (0 fail) |
| Wave 2 | Core queue engine, races, wakes, cleanup, cron | 14 | 17 | 22 | `12/12` (`104,965` asserts) | `12,027` / `553` / `349` (0 fail) |
| Wave 3 | SQLite & PostgreSQL persistence | 12 | 12 | 17 | `12/12` (`102,039` asserts) | `12,039` / `553` / `349` (0 fail) |
| Wave 4 | TCP client, Worker, SandboxedWorker, Batch, Workflow | 10 | 10 | 16 | `12/12` (`93,177` asserts) | `12,049` / `553` / `349` (0 fail) |
| **Total** | **End-to-end broker, persistence, and client** | **45** | **48** | **72** | **All green** | **`12,049` / `553` / `349` (0 fail)** |

## Wave 1: Server transport crash-safety, backpressure, and cancellation

The edge of a broker faces malformed frames, abruptly closed sockets, and consumers that stop draining their stream. Wave 1 closed nine failure paths across TCP, WebSocket, SSE, `WaitJob`, Prometheus label rendering, and Cloud telemetry senders.

The sharpest crash was a single malformed wire field: if a client sent a non-string `reqId` whose value could not be MessagePack-encoded (such as a `>64-bit BigInt`), the TCP handler's error path threw while serializing the error response itself, surfacing as an `unhandledRejection` capable of bringing down the server. Normalizing `reqId` before routing and guarding the error-write fallback eliminates that crash surface. On the same TCP path, pipelined frames now stop processing once a connection disconnects or drops on write overflow, and `SubscribeEvents` on a closed socket no longer registers an orphaned global event bridge.

SSE broadcasts previously had no backpressure ceiling: a single stalled consumer accumulated queued frames in memory without bound. Streams now enforce a **1 MiB** `ByteLengthQueuingStrategy` high-water mark (`SSE_MAX_BACKPRESSURE_BYTES`), dropping overflow chunks into `SseHandler.droppedMessages`, capping reconnect replay for stalled clients, and probing backpressured streams with a zero-byte heartbeat chunk so dead sockets are pruned cleanly.

| Area | Before | After |
| --- | --- | --- |
| TCP `reqId` & pipelining | Unencodable `reqId` triggered `unhandledRejection`; pipelined frames kept running after close/overflow and leaked `SubscribeEvents` bridges | Non-string `reqId` normalized; error-write fallback guarded; pipelined loop aborts on close/overflow; closed sockets never bind global event bridges |
| WebSocket async replies | Direct `ws.send()` after `await` could reject unhandled on disconnect races | Guarded across `WsHandler.onMessage`, `ws/subscriptions.ts`, and `http.ts` |
| SSE backpressure | Unbounded memory buffering on stalled clients | 1 MiB high-water mark, tracked drops (`droppedMessages`), bounded replay, zero-byte heartbeat pruning |
| `WaitJob` cancellation | Disconnected HTTP/WS/TCP callers held waiters and timers up to 10 minutes on memory/SQLite | Wired to `context.connectionSignal`; waiters and timers release immediately on disconnect (PostgreSQL multi-broker `waitForJobResult` unchanged) |
| Queue names & `/prometheus` | Non-string wire queue names could reach Prometheus `escapeLabel` and throw (including null-prototype objects) | `validateQueueName` rejects non-string wire values while preserving `'Queue name is required'`; `escapeLabel` coerces safely |
| Cloud senders | `WsSender.cleanup()` left `ws.onopen` and post-`await` dispatch active; failed `HttpSender` flushes lost chronological order and leaked 2xx bodies; `CloudAgent.stop()` sent HTTP when `useHttp: false` | `onopen` and post-`await` handlers guarded against stopped/stale sockets; failed flushes re-inserted at the buffer front; 2xx bodies cancelled; `useHttp: false` respected on stop |

## Wave 2: Core queue engine races, missing wakes, cleanup leaks, and cron

Inside the broker, invariants span several structures at once: priority heaps, `jobIndex`, processing maps, temporal indexes, group/concurrency counters, and long-poll waiters. Wave 2 resolved 14 defects where those structures drifted under concurrency or cleanup.

Two races stood out. First, `cleanOrphanedJobIndex` Phase 3 deleted entries without re-checking ownership under `shardLocks` or consulting `waitingDeps` and `waitingChildren`, which could evict parked dependency/flow parents or jobs concurrently pulled by a worker—and allocate ghost queue maps as a side effect. Second, `obliterate()` could race with `moveJobToDelayed`, `moveActiveToWait`, `moveToWaitingChildren`, and `discardJob`: once the shard lock was re-acquired, those mutations could resurrect an obliterated job, allocate a ghost `WaiterManager`, or write to SQLite outside the shard critical section. Revalidating `jobIndex` under `shardLocks`, running queued `discardJob` within a single shard write lock, and ordering in-memory cleanup and notifications before synchronous SQLite writes closed both races.

We also fixed four missing `shard.notify(job.queue)` wakes—in `stallDetection`, `lockManager` (DLQ bound expiry and protected cron retirement), `clientTracking` (disconnect release), and `dlqRetry`—that left long-polling workers asleep even after work was re-queued or a concurrency slot freed.

| Area | Before | After |
| --- | --- | --- |
| Orphan index & `obliterate()` races | `cleanOrphanedJobIndex` could delete live parents or pulled jobs; transition helpers could resurrect obliterated jobs or leave ghost `WaiterManager` state | Revalidated under `shardLocks` with `waitingDeps`/`waitingChildren` checks; queued `discardJob` atomic under one shard lock; `ShardLifecycle.obliterate` clears waiter state |
| Delayed counters & wakes | `changeWaitingDelay` drifted delayed metrics and missed wakes; zero-backoff `failJob` incremented delayed metrics; four recovery paths missed `shard.notify` | `ShardMetrics.updateDelayed` synced; `failJob` passes `job.runAt > now`; wakes fire before throwing storage writes in stall, lock, disconnect, and DLQ retry paths |
| `CronScheduler` | Overlapping `tick()` runs could double-fire; remove+add kept stale `lastFiredAt`; `persistCron` failures spun at 0 ms; exhausted `nextRun <= 0` schedules stayed in `cronHeap` | `tick()` serialized; generation guarded before recording `lastFiredAt` or re-inserting; `CronRuntime.add()` clears `lastFiredAt`; 1,000 ms backoff on `persistCron` errors; exhausted schedules excluded at runtime and load |
| Cleanup & auxiliary structures | Orphaned `temporalIndex` entries starved `cleanQueue`; `drain`/`clean`/`cancel`/TTL leaked `uniqueKey`, `customIdMap`, and `dependencyResults`; backward clock jump stalled `RateLimiter.refill()`; `orphanRecovery` skipped `startedAt === 0`; `TTLMap.has()` broke on `undefined`; late tokenless timeout ACKs could phantom-complete retries | Orphaned temporal entries pruned; all owned indexes released on removal/expiry; monotonic guard on clock jumps; `startedAt === 0` treated as active; `TTLMap.has()` + churn compaction fixed; `retryAttempt` tracked on retired timeout generations |

## Wave 3: SQLite and PostgreSQL persistence crash-safety and lock order

Persistence defects hurt most when storage is already under stress. Wave 3 fixed 12 bugs split across the SQLite write buffer/serializer and the PostgreSQL multi-broker store/manager.

On SQLite, the most severe bug lived in `WriteBuffer`: `commitFailedJob`, `requeueDlqJob`, `purgeDlqEntries`, `deleteJob`, and `commitRemovedCompletion` removed pending buffered entries *before* calling `safeWrite`. If disk space ran out (`SQLITE_FULL`) and `safeWrite` failed, the buffered job was already gone from memory and never reached disk—silent data loss. Pending entries are now removed only after `safeWrite` commits. Nearby, `WriteBuffer.stopGracefully()` now clears `backoffTimer` on both normal completion and timeout, `SqliteMutations.updateForRetry` stamps buffered state `'waiting'`, flushes pending inserts, and clears `started_at = NULL`, and `SqliteState` sets `PRAGMA busy_timeout = 5000` *before* schema checks while isolating the remaining PRAGMAs individually.

On PostgreSQL, `removePostgresChildDependency` promoted a parent without checking `parentRow.state === 'waiting-children'`, which could resurrect an active, completed, or failed parent and leave stale rows in `bunqueue_flow_failures`. Meanwhile, `changePostgresPriority`, `changePostgresDelay`, and `retryPostgresTerminalJob` could demote jobs whose dependencies were already satisfied, and `retryPostgresTerminalJob` risked lock-order inversion until dependency-completion advisory locks were acquired ahead of row locks.

| Backend | Before | After |
| --- | --- | --- |
| SQLite write buffer & retry | Failed `safeWrite` (`SQLITE_FULL`) dropped pending buffered jobs; `stopGracefully()` leaked `backoffTimer`; `updateForRetry` left stale `started_at` or unflushed inserts | Pending entries removed only post-commit; `backoffTimer` always cleared; `updateForRetry` flushes buffered inserts, stamps `'waiting'`, and clears `started_at = NULL` |
| SQLite startup, pagination & blobs | Schema check ran before `busy_timeout`; `getJobs` passed negative or `NaN` `LIMIT`/`OFFSET`; corrupt/non-array MessagePack blobs threw; `loadActiveJobs` and `getDlqEntry` lacked tie-breakers | `busy_timeout = 5000` first and per-statement PRAGMA isolation; invalid/reversed/non-positive bounds return `[]` with `start >= 0`; corrupt blobs guarded; deterministic `id` tie-breakers added |
| PostgreSQL flows & mutations | `removePostgresChildDependency` could resurrect non-`waiting-children` parents; priority/delay/retry mutations broke ready states for satisfied dependencies; `retryPostgresTerminalJob` risked lock-order deadlocks | Requires `parentRow.state === 'waiting-children'`, cleans `bunqueue_flow_failures`, emits `updated`; preserves satisfied-dependency ready states across priority, delay, and retry mutations, and acquires dependency-completion advisory locks before row locks in `retryPostgresTerminalJob` |
| PostgreSQL metrics, tokens & deferred writes | `getPostgresQueueMetrics` used unsafe array spreads and unchecked sparse indices; `forgetToken` cleared another worker's active token; deferred `drain`/`obliterate` failures left stale projections; retained failures grew unbounded | Direct bounded bucket construction against `maxMetricDataPoints`; `forgetToken` guarded by active-token ownership; `projectionRefreshes.supersede` + `finally` snapshot reconciliation; 1,000-entry cap on retained deferred failures |

## Wave 4: TCP clients, workers, sandboxed pools, batches, and workflow recovery

The final wave audited the client runtime, worker pools, Simple Mode batching, and Workflow Engine crash recovery, resolving 10 bugs that caused callers to hang, emit false failures, or stall on restart.

In `Worker`, a completed job could still be marked `FAIL` on the broker if its subsequent auto-ACK failed or if a user's `completed` listener threw—because both ran inside the processor's `try/catch` feeding `handleJobFailure`. Auto-ACK and `completed` emission now run outside the processor failure boundary, and errors are wrapped in a fresh contextual `Error` (`context: 'ack'`, `'ack-stale'`, or `'completed-listener'`) via `withErrorContext()` so shared `AckBatcher` failure instances are never mutated across jobs.

In `Worker` native batching, configuring `batch.size` larger than `limiter.max` livelocked because the batch waited forever for more tokens than the limiter could ever hold, and `groupLimiter` was not enforced across all candidate jobs in `startBatch()`. Capping batch assembly at `min(batch.size, limiter.max)`, computing `NaN`-safe multi-slot waits in `WorkerRateLimiter.getTimeUntilNextSlot()`, and tracking tentative per-group counts across every batch candidate fixed both issues.

In the Workflow Engine, restarting a parent whose owned child had crashed mid-compensation (persisted as `compensating`, or `failed` with `rollbackStatus === undefined`) caused `adoptExistingChild()` to poll passively until the sub-workflow timed out. `adoptExistingChild()` now runs inside `runSubWorkflow`'s `try/catch` boundary and invokes `recoverChildCompensation()` (guarded by `fence.assertActive()`), resuming interrupted rollback and settling `sub:<name>` as `failed`—parking the parent cleanly in `compensation-stuck`—if recovery cannot proceed (for example, if the child workflow is no longer registered).

| Component | Before | After |
| --- | --- | --- |
| `TcpClient` | Concurrent `connect()` waiters hung on connect/auth failure or `forceReconnect()`; encode/write throws stalled `processQueue()`; client `FrameSizeError` left desynced sockets open | `connectWaiters` rejected on failure and in `forceReconnect()` (`Connection lost`); per-command throw isolation with `removeByReqId()` double-count guard; `FrameSizeError` clears `writeQueue` and terminates the socket in `finally` |
| `Worker` & `AckBatcher` | Auto-ACK failure or throwing `completed` listener triggered `FAIL`/`failed` and mutated shared errors; `AckBatcher.queue()` after `stop()` armed `ackTimer`; batch `size > limiter.max` livelocked and bypassed `groupLimiter` | Isolated post-processor ACK and `completed` errors with fresh `withErrorContext()` wrappers; post-`stop()` `queue()` rejects immediately (preserving `stop()`'s silent clear of pre-existing entries); batch capped by `limiter.max` with multi-slot waits and per-group enforcement |
| `SandboxedWorker` | Processor paths with apostrophes (`'`) broke generated wrapper imports; jobs pulled after `stop()` started were dispatched or stalled in `threadForJob()` | Import specifiers serialized via `JSON.stringify` + `\u2028`/`\u2029` escaping; `stop()` releases pulled jobs via `moveActiveToWait`/`MoveToWait` and aborts `threadForJob()` immediately |
| `BatchAccumulator` & Workflow | Synchronous throws, non-array returns, or throwing result getters in `flush()` hung batch callers; restarted parents timed out waiting on owned children crashed mid-compensation | Synchronous `try/catch` + `Promise.resolve(...)` preserves sync call timing while settling all callers atomically on throws, non-arrays, and throwing getters; `adoptExistingChild()` resumes owned child compensation inside `runSubWorkflow`'s failure boundary |

## Verification and boundaries

Every wave was validated on the exact frozen staged tree before committing, followed by a full cross-subsystem verification pass over the stacked four-wave tree (`df629c9f`):

- **Debian 13 VM (`x86_64`, 16 vCPU, 16 GiB RAM, Bun `1.4.5`):** 3/3 independent RED runs against untouched `53be601b` (`0/9`, `0/17`, `0/12`, `0/10`) and 3/3 independent GREEN runs on each wave's fixed tree (`9/9`, `49/49`, `47/47`, `87/87` including companion suites), plus full VM embedded (`43/43` suites, `349/349` tests) and VM TCP (`69/69` suites, `553/553` assertions) suites on every wave. On the final combined tree, the VM also passed the full MCP suite (`576/576` across 46 files), WebSocket/SSE integration (`8/8` suites, `88/88` tests), Core Public API E2E (`621/621`, embedded and TCP with zero test doubles), and the combined chaos/crash-recovery/soak/durability/write-fault/stability suites (`94/94` across 24 files, `32,485` `expect()` calls).
- **Model-based state machine (`bun run test:model`, Bun `1.4.4`):** `12 pass / 0 fail` across all 6 model files on Waves 2, 3, and 4 (`104,965`, `102,039`, and `93,177` `expect()` calls).
- **Containerized product sandbox (`bun run test:sandbox`, Bun `1.4.4`, on Wave 4 tree `6aede091`):** `unit` **12,049 pass / 0 fail / 405 skip**, `tcp` **553 pass / 0 fail / 0 skip**, `embedded` **349 pass / 0 fail / 0 skip**. Waves 1 and 4 recorded single-sample 2-second transient peaks in the TCP container (`182.8 MiB` at `4.46%` returning to `65.3 MiB` on the next sample with `91.3 MiB` p95 on Wave 1; `187.7 MiB` at `4.58%` returning to `65.1 MiB` on the next sample with `93.0 MiB` p95 on Wave 4), with zero OOM or sustained growth.
- **Real PostgreSQL 18.7 (`bun run test:postgres` + ten-broker crash soak):** against a local `postgres:18.7` container (`18.7 (Debian 18.7-1.pgdg13+5)`, one patch above CI's pinned `18.6`), `572 pass / 0 fail / 1 skip` (`12,674` `expect()` calls across 126 files), plus the opt-in ten-process soak (`bun run test:postgres:ten-broker`: 10 concurrent brokers, 40 consumers, 20,000 steady-state jobs, 2 hard-crashed brokers, 5,000 recovery jobs, `200` recovered leases, `0` deadlocks, `0` `ackbFailures`, `0` `transactionRetries`)—`573/573` total passing.
- **All six official SDKs (`bun run test:sandbox:sdk`, SQLite and PostgreSQL C01–C18 conformance):** overall `PASS` with zero resource anomalies and zero surviving processes: TypeScript `882/0/0` (including Node 20/22, Deno, Bun, and Cloudflare `workerd` `18/18`), Python `219/0/0`, PHP `105/0/0`, Go `114/0/1`, Rust `92/0/1`, and Elixir `145/0/1`, plus client parity (`91` client and `39` workflow canonical exports, `0` differences; `133/133` parity tests).
- **Static checks, docs build, and adversarial review:** `bun run typecheck` (`890` + `2,183` files, 0 errors), `bun run format:check` (`2,393` files), full Astro docs build (`392` pages, `391` sitemap URLs, `259` release posts verified, `367/367` CI docs-reading tests across 34 files), `./init.sh` green, and a fresh `skeptic` review passing on every wave.

Two boundaries stay explicit: first, regression tests, soak runs, and model campaigns are evidence for the paths they exercise, not a blanket proof that no other edge cases exist; second, because these commits are local and unpushed, the GitHub Actions matrix (including PostgreSQL 16, 17, and `18.6`) remains pending until push and CI.

[Full changelog](/changelog/) · [All posts](/blog/)
