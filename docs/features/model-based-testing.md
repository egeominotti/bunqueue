# Model-Based Queue Verification

> **Category:** Verification · **Source:** `test/model-based/`

## Purpose & Model Suites

`test/model-based/` verifies bunqueue, S3 backup/restore, workflow execution, FlowProducer graphs, and monitoring aggregates against small executable specifications using `fast-check` commands, preconditions, shrinking, and seed replay.

- **Primary queue command model (`queue-model.test.ts`):** unmocked end-to-end state machine. Every run spawns `src/main.ts` on an isolated adjacent TCP/HTTP port pair (up to 5 bind/handshake retries checking `/ready` + TCP `Hello`), writes a fresh SQLite DB, speaks MessagePack TCP, and injects real `SIGKILL` crash restarts while the client stays connected (closing the client only after kill so disconnect-release cannot race crash recovery).
- **Terminal-lifecycle campaign (`terminal-lifecycle-commands.ts`):** weighted 30-run (`size: 'max'`, up to 40 commands) broker campaign targeting terminal transitions: push/pull/ack/fail, promote, progress, completed & DLQ retry, waiting/completed cancel, refused active/failed cancel, DLQ removal, flows, and `SIGKILL` restart.
- **Cross-queue isolation (`cross-queue-invariants.ts`):** 24 generated histories (up to 30 commands) across four queues spanning same-shard and cross-shard pairs, interleaving durable push/complete, pause/resume, `CompactMemory` (verified as observable no-op), and process restart.
- **Workflow model (`workflow-model.test.ts`):** 40 generated graphs (always non-vacuous) exercising retries, parallel groups, branches, timed/untimed gates, `forEach`, `map`, pivots, child workflows, compensation, signals, graceful/live restart, recovery during unwind, resume/abandon, and full-page SQLite query parity (`createdAt DESC, id DESC`).
- **FlowProducer model (`flow-producer-model.test.ts`):** 60 generated multi-tree graphs verifying global ID uniqueness, count conservation, symmetric `parentId`/`childrenIds`/`dependsOn` edges, cross-queue ownership, `depth`/`maxChildren` bounds, and atomic whole-batch rejection on late custom-ID collision.
- **Backup & monitoring models:** `backup-model.test.ts` (50 histories x 30 commands over real SQLite + WAL readers + S3 contract), `monitoring-model.test.ts` (500 histories x 80 actions on `WorkerManager` + Prometheus gauges), `enterprise-telemetry-model.test.ts` (500 backup-telemetry histories + 1,000 Prometheus queue-cardinality cases).

## Covered State & Post-Command Oracle

`QueueModel` tracks logical API state (`waiting`, `prioritized`, `waiting-children`, `delayed`, `active`, `completed`, `failed`), physical SQLite state (where retry backoff is `GetState=delayed`, `jobs.state=waiting`), accepted/removed/terminal custom-ID generations, attempts, stall counts, priorities, live lease tokens, queue controls, and rate tokens.

After every command, `RealQueue.assertConsistent` verifies:
1. Lifecycle conservation (`accepted - removed == live`, failed jobs counted once as DLQ).
2. `GetState` and `GetJob` parity (payload, priority, attempts, maxAttempts, stallCount).
3. No terminal generation redelivered; at most one active lease per job; every active job holds one live token.
4. `Count`, `GetJobCounts`, and `GetCountsPerPriority` (including paused and `waiting-children` views).
5. Exact SQLite `jobs` and `dlq` membership/state (at most one DLQ row per job) and persisted MessagePack payload, priority, retry/stall metadata, and `queue_state`.
6. `/stats` internal cardinalities (`jobIndex`, shard counters, processing maps, waitingDeps, completedJobs, locks).
7. Legal state edges, `attempts <= maxAttempts`, `stallCount <= maxStalls`, idempotent crash recovery, concurrency/rate token bounds & rollback, completed-retry clearing of result/attempts/stallCount/progress/message ([Dead Letter Queue](./dead-letter-queue.md#retrycompleted)), exact wire envelopes (`JobHeartbeatB` `{ ok, data: { ok, count } }`, `ACKB` `{ ok: true }`), and single-deletion TTL expiry.

## Running and replaying

```bash
bun run test:model
```

Defaults: 150 primary broker runs (up to 80 commands, 120 s `interruptAfterTimeLimit`), 30 terminal-lifecycle runs, 24 cross-queue runs, 60 FlowProducer runs, 40 workflow runs, plus backup and monitoring models. Modeled jobs use 60 s retry backoff so delayed retries do not mature mid-history.

Key environment controls:
- `BUNQUEUE_MODEL_SEED`, `BUNQUEUE_MODEL_PATH`, `BUNQUEUE_MODEL_SIZE` (`xsmall`..`max` — default `small` caps histories at ~10 commands; `max` uses the full command bound), `BUNQUEUE_MODEL_RUNS`, `BUNQUEUE_MODEL_COMMANDS`, `BUNQUEUE_MODEL_STATS=1` (prints executed command counts without altering RNG draws).
- Campaign-specific overrides: `BUNQUEUE_TERMINAL_MODEL_{RUNS,COMMANDS,PATH}`, `BUNQUEUE_CROSS_QUEUE_{RUNS,COMMANDS}`, `BUNQUEUE_FLOW_MODEL_{SEED,RUNS}`, `BUNQUEUE_WF_MODEL_{RUNS,COMMANDS,SEED}`.

Replay counterexamples with the exact seed, path, and size:

```bash
BUNQUEUE_MODEL_SEED=11 BUNQUEUE_MODEL_PATH=67 BUNQUEUE_MODEL_SIZE=medium bun run test:model
```

Broker campaigns run with `endOnFailure` (no auto-shrinking); minimize counterexamples by hand and save them as permanent failing `test/repro-model-*.test.ts` regressions before fixing runtime code. `bun run test:sandbox` runs the model suite as part of the unit suite.

## 71-Invariant Coverage Register

| IDs | Category | Owning Verification |
| --- | --- | --- |
| 1–8 | Core safety | Lifecycle command model after every command |
| 9–13 | Ordering and scheduling | Model contract commands + scheduling regressions |
| 14–16 | Limits and expiry | Model limiter/TTL commands + concurrency races |
| 17–18 | Counters and indexes | Model `/stats`, API, heap, and SQLite oracle |
| 19–20 | Crash loop and DLQ exactly-once | `SIGKILL` model commands + crash regressions |
| 21–23 | Cron | Focused cron, overlap, removal, and restart suites |
| 24–27 | Flow and parent/child | Model dependency policies + FlowProducer/workflow suites |
| 28–29 | Active DLQ behavior | Model retry/purge commands + DLQ retention suites |
| 30–32 | Pause, resume, drain, obliterate | Lifecycle model + dependency-cleanup regressions |
| 33–34 | Backoff and recovery time | Retry/backoff + persisted-recovery suites |
| 35–37 | Timeout, heartbeat, stall fencing | Worker/lock integration + duplicate-execution suites |
| 38–39 | Results and cleanup | Dependency/result retention & removal suites |
| 40–42 | TCP/HTTP/serialization | Protocol integration, batch, and MessagePack properties |
| 43–45 | Storage, migrations, WAL | SQLite migration, integrity, restart, checkpoint suites |
| 46 | Quiescent equivalence | Clean-restart snapshot comparisons |
| 47–52 | Multi-queue / shard isolation & `CompactMemory` | Four-queue cross-shard TCP/SQLite campaign |
| 53 | Durable retention boundary | `test/repro-retention-boundary-invariants.test.ts` (low-cap eviction vs SQLite durability) |
| 54 | Correlated overload response | Real TCP limiter `reqId` correlation regression |
| 55 | Complete stale-dependency GC | Shard, reverse index, buffer, and SQLite regression |
| 56 | Live dependency results & `removeOnComplete` proofs | `repro-dependency-completion-{retention,pinning}.test.ts` |
| 57–59 | Durable progress, DLQ policy, manual active-to-waiting | Model oracle + restart regressions |
| 60–69 | CLI determinism and complete surface | Argv/flag properties, wire fixtures, E2E command matrices |
| 70–71 | Backup telemetry & Prometheus cardinality | `enterprise-telemetry-model.test.ts` |

## Open Candidate Invariants (Not Yet Enforceable)

| Candidate | Desired Invariant | Current Blocker |
| --- | --- | --- |
| C6 | Every persisted transition atomic under injected I/O fault | Example-based fault tests only; no transition-wide fault model |
| C7 | No-duplicate / no-skip pagination under concurrent mutation | Static ordering is deterministic; no snapshot cursor contract |
| C8 | Strong custom-ID/unique-key idempotency across cache eviction | Memory/SQLite custom-ID/unique-key structures are bounded LRUs/trimmed sets |
| C9 | Direct internal cardinality oracles for keys, groups, limiters, reverse edges | `/stats` exposes aggregates only |
| C10 | Exact JSON monitoring totals across full `bigint` range | TCP/HTTP stats convert to JS `number` (> `2^53` loses precision) |

**Extension rule:** new queue transitions or persisted controls must add a command, model transition, and oracle check here without weakening any invariant; keep wall-clock subsystems (cron, workflows) in focused state machines.
