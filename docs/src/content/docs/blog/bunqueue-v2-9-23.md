---
title: "bunqueue v2.9.23"
description: "45 stability bugs fixed across transport, core engine, SQLite/PostgreSQL persistence, workers, and workflow recovery without changing public API signatures or scheduling semantics; up to 321.78x faster multi-queue idle monitoring and 18.94x faster 64 KiB MessagePack decoding (12.38% faster end-to-end TCP); PostgreSQL completion pruning cut from 10.4 s in CI (12.9-17.3 s locally) to ~15 ms on stale statistics; and a six-layer validation gauntlet culminating in a 5-minute 1,952,622-job marathon."
head:
  - tag: meta
    attrs:
      property: og:image
      content: https://bunqueue.dev/og/blog/bunqueue-v2-9-23.png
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
  <span class="bq-eyebrow">blog · release</span>
  <h1 class="bq-hero-h1 bq-bench-h1">bunqueue <em>v2.9.23</em></h1>
  <p class="bq-hero-sub">45 stability bugs fixed across transport, core engine, SQLite and PostgreSQL persistence, workers, and workflow recovery—plus up to 321.78× faster multi-queue idle monitoring, 18.94× faster 64 KiB MessagePack decoding, ~15 ms PostgreSQL completion pruning on stale stats, and a six-layer production torture gauntlet.</p>
</div>

<p class="bq-release-byline"><img src="https://github.com/egeominotti.png?size=64" alt="" width="28" height="28" loading="lazy" /> <a class="bq-release-author" href="https://github.com/egeominotti">egeominotti</a></p>

Queues earn trust in failure modes, not benchmarks. Between v2.9.22 and v2.9.23 we ran a four-wave stability audit from raw TCP wire framing down to SQLite write buffers, PostgreSQL advisory locks, worker pools, and nested workflow rollback. The campaign fixed **45 confirmed stability defects** across **72 source files** (`+1,095 / -436` lines) backed by **48 new deterministic regression tests** (`3,151` lines across `10` test files)—without changing public API signatures, normal-path defaults, or scheduling semantics (failure-path and validation guardrails are listed in [Before you upgrade](#before-you-upgrade)).

This release also ships two targeted hot-path optimizations—lazy multi-queue active-count aggregation (**25.23×** to **321.78×** faster idle-monitoring passes) and native `Buffer.indexOf` MessagePack `__proto__` scanning (**18.94×** faster 64 KiB decoding, **12.38%** faster end-to-end TCP)—alongside job-delivery, dependency-ordering, and nested workflow rollback invariants, a **10.4 s (CI) / 12.9–17.3 s (local) → ~15 ms** PostgreSQL completion-prune plan fix, cleaner `Worker.close()` shutdown error handling, and a **six-layer production validation gauntlet** including a 5-minute **`1,952,622`-job** continuous endurance marathon, real Linux kernel `ENOSPC`, and a 10-broker PostgreSQL `18.7` crash soak.

#### To install bunqueue v2.9.23

```bash title="bun"
bun add bunqueue@2.9.23
```

```bash title="npm"
npm install bunqueue@2.9.23
```

```bash title="docker"
TAG=2.9.23
docker run -p 6789:6789 -p 6790:6790 ghcr.io/egeominotti/bunqueue:$TAG
```

#### To upgrade bunqueue

```bash
bun add bunqueue@latest
```

## 45 stability bugs fixed across four hardening waves

Every defect in the four-wave campaign had to reproduce **3/3 times** on untouched baseline (`53be601b`) on a dedicated Debian 13.7 VM before any fix landed, then pass **3/3 times** after the fix without altering existing test expectations or growing any source file past `299` lines:

| Wave | Subsystem | Bugs fixed | New tests | `src/` files | Highlight fixes |
| --- | --- | ---: | ---: | ---: | --- |
| Wave 1 | Server transport, WS/SSE, `WaitJob`, Cloud | 9 | 9 | 17 | Non-string `reqId` normalization & guarded TCP error fallback; pipelined disconnect/overflow abort; `1 MiB` SSE backpressure ceiling (`SSE_MAX_BACKPRESSURE_BYTES`) & zero-byte heartbeat pruning; immediate `WaitJob` cancel on disconnect; wire `validateQueueName` & safe Prometheus label escaping; Cloud sender lifecycle & ordering |
| Wave 2 | Core queue engine, races, wakes, cleanup, cron | 14 | 17 | 22 | `cleanOrphanedJobIndex` & `obliterate()` shard-lock revalidation; atomic queued `discardJob`; four missing `shard.notify` wakes (stall, lock expiry, disconnect, DLQ retry); serialized `CronScheduler.tick()`, `1,000 ms` `persistCron` backoff & exhausted schedule exclusion; index leak cleanup, backward clock guard, `TTLMap.has()`, tokenless timeout ACK guard |
| Wave 3 | SQLite & PostgreSQL persistence | 12 | 12 | 17 | SQLite `WriteBuffer` post-commit removal (no job loss on `SQLITE_FULL`), `backoffTimer` cleanup, `updateForRetry` flush + `started_at = NULL`, `busy_timeout = 5000` before schema check, bounded `getJobs`, corrupt blob guards, `id` tie-breakers; PostgreSQL `waiting-children` guard, satisfied-dependency preservation, advisory lock order, bounded metrics, active-token `forgetToken`, `1,000`-cap deferred failures |
| Wave 4 | TCP client, Worker, SandboxedWorker, Batch, Workflow | 10 | 10 | 16 | `TcpClient` `connectWaiters` draining, per-command throw isolation, `FrameSizeError` socket teardown; isolated post-processor auto-ACK & `completed`-listener errors (`withErrorContext`); `AckBatcher` post-`stop()` rejection; native batch `min(batch.size, limiter.max)` & per-candidate `groupLimiter`; `SandboxedWorker` apostrophe paths & `stop()` release; `BatchAccumulator` sync-throw/getter isolation; nested `adoptExistingChild()` compensation recovery |
| **Total** | **End-to-end broker, storage, and client** | **45** | **48** | **72** | **Zero public API or scheduling semantics changes (`+1,095 / -436` lines, 16 feature docs updated)** |

Read the full subsystem breakdown and root-cause analysis in the [stability hardening engineering post](/blog/stability-hardening-45-bugs/).

## How v2.9.23 was tested: six layers of test engineering

Unit tests confirm individual functions; they rarely catch slow file-descriptor leaks, SQLite WAL checkpoint stalls, partial TCP frame splits under backpressure, split-brain zombie workers, or real kernel `ENOSPC`. Before cutting v2.9.23, we subjected the hardened tree (`6d7fd2e2`) to a **six-layer verification architecture** engineered so each layer targets a failure class the previous layer cannot observe:

| Layer | What it hunts | Mechanism | Verified result |
| --- | --- | --- | --- |
| 1. Reproduce-first & anti-flake | Known regressions & race flakiness | `3/3` RED on `53be601b` → `3/3` GREEN on Debian 13.7 + `--rerun-each 5` across `14` files | `48/48` new tests; `430/430` (`2,675` asserts in `27.03 s`) |
| 2. Stateful `fast-check` models | Arbitrary command interleavings & counter drift | Shrinking random histories against a real TCP broker, SQLite, and `SIGKILL` (`3×` Linux scale) | `12/12` (`130,888` asserts in `90.52 s`; waves: `104,965` / `102,039` / `93,177`) |
| 3. Continuous endurance & chaos | Memory/FD leaks, WAL bloat, p99 latency drift | Multi-service sim, `45 s` chaos soak (`160` kills), `35×` `SIGKILL` fuzz, `5-min` `1.95M`-job marathon | `0` lost jobs, FDs `12 → 84 → 12`, WAL `4.05 → 4.27 MiB` |
| 4. Extreme torture & distributed faults | Wire fragmentation, zombie races, disk-full corruption | `400` TCP storm, `100` WS + `60` SSE flood, lossless `1–3 B` fault proxy, `40` zombie fences, `16 MiB tmpfs` `ENOSPC` | `1,000/1,000` trickle, `200/200` blackhole, `80/80` fenced, `9/9` `ENOSPC` |
| 5. Multi-broker PG 18.7 & 6 SDKs | Cross-process advisory locks & wire conformance | Real PostgreSQL `18.7` (`10` brokers, `2` crashes) + 6 SDKs (`C01–C18`, SQLite + PG) + full Linux suites | `573/573` PG (`0` deadlocks), `6/6` SDKs PASS (`0` anomalies) |
| 6. Controlled A/B benchmarks | Unintended hot-path overhead from stability guards | Same-host `53be601b` vs `6d7fd2e2` on macOS Apple M5 Max & Linux AMD Ryzen 9 9950X | Zero regression across SQLite, TCP, `getJobs`, Workflow |

### 5-minute continuous production endurance marathon (`1,952,622` jobs)

On a dedicated Debian 13.7 VM (`x86_64`, AMD Ryzen 9 9950X, 16 vCPU, 15 GiB RAM, Bun `1.4.5`), a single live broker ran `300 s` of mixed production traffic followed by full drain (`410 s` total) onto a **`2.12 GiB`** SQLite database while recording `59` telemetry samples of RSS, `/proc/<pid>/fd`, database/WAL sizes, and end-to-end probe latency:

| Marathon metric (`59` samples, `410 s`) | Start | First-half median | Second-half median | Peak / Steady | Post-drain |
| --- | ---: | ---: | ---: | ---: | ---: |
| Broker RSS | `64.1 MiB` | `521 MiB` | `571.9 MiB` | `650.8 MiB` | `516.9 MiB` |
| Kernel open FDs | `12` | `84` | `84` | `84` | **`12`** |
| SQLite WAL (on `2.12 GiB` DB) | `4.05 MiB` | — | — | `4.27 MiB` | `4.27 MiB` |
| Probe latency (`p50` / max `p99`) | — | `7.00 ms` | `5.35 ms` | `42.96 ms` max `p99` | — |

The marathon pushed and 100% drained **`1,952,622` jobs** (`0` lost, `0` stuck) across **`8` flash-sale burst waves** (`20,000` jobs each), **`19` forced worker kills**, **`6,465/6,465` DLQ verifications**, **`450` Flow DAGs** (`1,800` nodes), **`3,000` `SandboxedWorker` jobs**, **`156` Workflows** (`72/72` compensations), **`604` cron ticks**, **`59,025,290` WebSocket events**, **`30` rotated stalled SSE streams**, **`1,448` hostile/corrupt TCP frames** rejected cleanly, **`362/362` HTTP pushes and `/prometheus` scrapes**, and **`3` consecutive `SIGKILL` cycles** recovering **`3,000/3,000` durable jobs**.

Alongside the marathon, the same VM passed:

- **Multi-service simulation (Stage 1):** `50,000` flash-sale jobs in `7.19 s` (`6,952` jobs/s, `p50 1,620 ms`, `p99 1,994 ms`), `11,500` multi-tenant jobs + `500` DLQ across `3` worker kills, `100` Flow DAGs (`400` nodes), `150` `SandboxedWorker` jobs (apostrophe path + rolling restart), `65` TCP Workflows (`30` linear, `20` signal, `15` rollbacks = `30/30` child compensations), `5/5` exact cron ticks, `191,439` WS events, `20` stalled SSE streams, `43/43` `/prometheus` scrapes, and `1,000/1,000` durable jobs recovered across `SIGKILL` (RSS `63.6` → peak `461.2` → `419.5 MiB`, FDs `12` → peak `75` → `55`).
- **Extended chaos soak & 35-cycle SIGKILL fuzzing (Stages 2–4):** `45 s` soak (`SOAK_MS=45000`, `SOAK_KILL_MS=250`) completing `30,000/30,000` jobs (`30,045` asserts) across **`160` violent worker kills** with WAL flat at `4.1 → 4.3 MB` and probe latency `p50 0.041 → 0.044 ms` / `p99 0.161 → 0.151 ms`; `35` consecutive `SIGKILL` crash cycles (`7/7`, `4,473` asserts); and `83/83` (`947` asserts) fault-injection, truncated/corrupted WAL, write-contention, and wait-saturation checks.

### Hostile networks, split-brain zombies, nested crashes, and real Linux `ENOSPC`

- **Extreme broker torture:** `400`-client TCP connection storm (`FDs 12 → 12`); `100` WebSocket + `60` stalled SSE streams under `10,000` jobs (`1,842,200` WS messages, `FDs 12 → 11`, RSS `126.4 MiB`); `200` concurrent `obliterate()`/`drain()`/`clean()`/`pause()`/`resume()` operations across `6` live worker queues (`postObliterateClean: true`); `100,000`-job `1–4 KiB` backlog (push `1,593 ms` / `62,775` ops/s, drain `7,819 ms` / `12,789` ops/s, RSS `617.8 MiB`, invalid bounds returning `[]`); and `10` live TLS `SIGHUP` rotations (`8` valid + `2` corrupted cert pairs refused atomically).
- **Lossless TCP fault proxy:** A custom adversarial proxy built on `SocketWriteQueue` split wire frames into `1–3 B` trickle chunks (**`1,000/1,000` jobs completed**) and injected a `2.5 s` silent blackhole followed by abrupt `RST` (**`200/200` jobs recovered**).
- **Split-brain zombie fencing:** `40` simultaneous lease-expiry races where frozen workers woke up and fired `80` stale `ACK`/`FAIL` mutations after new workers took ownership—**`80/80` rejected**, **`0` poisoned results**.
- **3-level nested workflow crash & multi-queue DAG `SIGKILL`:** Restarting a crashed `parent → mid → leaf` workflow resumed compensation in exact order `leaf-2 → leaf-1 → mid-1 → parent-1`, and operator controls settled stuck rollbacks (`resumeCompensation()` → `failed/completed`, `abandonCompensation()` → `failed/stuck`). `40` multi-queue DAGs across all 4 failure policies (`10` normal, `10` ignore, `10` remove, `10` failParent→DLQ) survived broker `SIGKILL` intact.
- **Live SQLite snapshots & real kernel `ENOSPC`:** `3` concurrent `VACUUM INTO` snapshots taken under active writes all passed `PRAGMA integrity_check = ok`, and mounting a real **`16 MiB tmpfs`** filesystem drove SQLite straight into kernel `ENOSPC`/`SQLITE_FULL` across all `DF1–DF9` scenarios (**`9 pass / 0 fail`**, `130` asserts in `879 ms`).

### PostgreSQL 18.7 ten-broker crash soak, all 6 official SDKs, and full Linux suites

- **Real PostgreSQL `18.7`:** `572 pass / 0 fail / 1 skip` (`12,674` asserts across `126` files) plus `bun run test:postgres:ten-broker` (`10` concurrent brokers, `40` consumers, `20,000` steady jobs at `6,546.55` jobs/s, `2` hard-crashed brokers, `5,000` recovery jobs, `200` recovered leases, **`0` deadlocks**, **`0` `ackbFailures`**, **`0` `transactionRetries`**) — **`573/573` passing**.
- **All 6 official SDKs (`bun run test:sandbox:sdk`, SQLite + PostgreSQL C01–C18):** `0` anomalies on `6d7fd2e2`, `0` surviving processes — TypeScript `882/0/0` (Node 20/22, Deno, Bun, Cloudflare `workerd` `18/18`), Python `219/0/0`, PHP `105/0/0`, Go `114/0/1`, Rust `92/0/1`, Elixir `145/0/1`, plus client parity (`91` client and `39` workflow exports, `0` diffs, `133/133` parity tests).
- **Native Linux `x86_64` Bun `1.4.5` suites:** embedded `43/43` (`349/349`), TCP `69/69` (`553/553`), WebSocket/SSE `8/8` (`88/88`), MCP `46/46` (`576/576`), Core Public API E2E (`621/621`), and built-client/parity (`149/0/2` across `17` files).

### Controlled A/B benchmarks confirm zero stability overhead

Comparing `53be601b` against `6d7fd2e2` on identical hardware shows the 45 stability guards add zero hot-path regression:

| Benchmark (median) | macOS M5 Max (`53be601b` → `6d7fd2e2`) | Linux 9950X (`53be601b` → `6d7fd2e2`) |
| --- | --- | --- |
| SQLite durable lifecycle (`5,000` × 5) | `9,153` → `9,131` jobs/s (`546.27` → `547.57 ms`) | `23,173` → `23,258` jobs/s (`215.77` → `214.98 ms`) |
| TCP serde pipelined (`20,000` × 5) | `18,282` → `17,825` ops/s (`p50 50 → 52 µs`) | `14,771` → `14,954` ops/s (`p50 98 → 99 µs`, `p99 523 → 501 µs`) |
| TCP `PUSHB` bulk (`20,000` × 5) | `91,328` → `90,271` ops/s | `90,903` → `90,568` ops/s |
| `getJobs` `20,000` jobs (`no filter`, 500 runs) | `259.7` → `259.5 µs` | `302.8` → `303.1 µs` (`all states 193.9 → 183.7 µs`) |
| TCP `50,000` push / bulk (median of 3) | `62,769 → 63,056` / `62,848 → 63,650` ops/s | `73,545 → 74,470` / `74,551 → 77,684` ops/s |
| Workflow Engine (`tcp/linear`, 5 runs) | `1,036` → `1,040` wf/s | `2,088` → `2,110` wf/s |

## Faster idle monitoring and MessagePack decoding

Two focused hot-path optimizations reduce repeated work while keeping exact compatibility boundaries (full report in [Faster Monitoring and MessagePack](/blog/faster-monitoring-and-msgpack/)):

- **Lazy multi-queue active-count aggregation:** queue idle monitoring now builds one active-count map across processing shards per pass instead of rescanning every processing shard for every queue, invalidating the map whenever a synchronous idle callback runs and keeping the direct scan for single-queue checks.

| Workload | Baseline median | Candidate median | Change |
| --- | ---: | ---: | ---: |
| Idle monitoring: `100` queues, `10,000` active jobs | `2.284235 ms` | `0.090535 ms` | **25.23× faster** |
| Idle monitoring: `1,000` queues, `100,000` active jobs | `502.040724 ms` | `1.560187 ms` | **321.78× faster** |
| Idle monitoring control: `1` queue | `0.169 µs` | `0.193 µs` | `+24 ns` (`14.29%`) |
| MessagePack decode: `2,000` × `64 KiB` text payload | `186.146666 ms` | `9.827125 ms` | **18.94× faster** |
| End-to-end TCP (`PUSH` + `PULL`/`ACK`, `2,000` × `64 KiB`) | `455.990833 ms` | `399.550833 ms` | **12.38% faster (`1.141×`)** |

- **Native `Buffer.indexOf` `__proto__` scan:** MessagePack decoding scans for `__proto__` over a zero-copy `Buffer` view bounded to the exact input byte range while keeping the safe prototype-preserving materialization path unchanged. Small `32`-byte TCP payloads showed overlapping distributions and remain inconclusive.

## Job delivery, dependency ordering, and workflow rollback invariants

Commit `53be601b` closed ten subtle lifecycle and rollback defects across embedded, SQLite, and PostgreSQL modes:

- **Cron scheduler origin vs. ordinary jobs:** the broker now records which scheduler emitted each cron tick, so ordinary user jobs that happen to use a `cron:` deduplication key survive worker disconnects, lease recovery, restarts, and scheduler registration under the same key.
- **Preserved `waiting-children` payloads & durable dependency promotion:** repeating a push for a cached custom ID preserves a job manually parked in `waiting-children` with its original payload; cancelling a waiting dependent leaves unfinished prerequisites intact; and waiting jobs still advance when an earlier prerequisite completion has already left the in-memory cache.
- **Worker lease, pause, and group-slot hygiene:** graceful worker shutdown keeps active deliveries leased until they settle, pausing during a pull preserves the returned delivery, and mutating `job.data` inside a processor still releases the concurrency slot acquired for the job's original group.
- **Nested workflow rollback safety:** child compensation verifies the stored execution definition hash (`WorkflowDefinitionMismatchError` on mismatch), retention preserves child execution history still needed by a live parent, and signal waits inside child workflows retain their deadlines across engine restarts.

## PostgreSQL completion pruning drops from 10.4 s (CI) / 12.9–17.3 s (local) to ~15 ms on stale statistics

On a fresh namespace or one that grew since the last `ANALYZE`, PostgreSQL's planner estimated roughly one row for completion-tombstone pruning and picked nested loops that rescanned jobs once per completion and per dependency—taking **`10.4 s`** on `290` completions in CI and **`12.9–17.3 s`** on `619` locally (PostgreSQL `16–18`) while holding the namespace's retention lock, starving sibling brokers' `60 s` sweeps with `lock_timeout` and slowing graceful shutdown. The candidate query now avoids nested loops and probes each recheck row by its full key, running in **~`15 ms`** on the same data with identical pruned rows and no schema change.

## Before you upgrade

- **Cron ticks in flight across the upgrade:** active cron jobs written by an older broker carry no scheduler origin and follow ordinary job recovery, so an in-flight tick from before the upgrade can run again.
- **Retained completed `customId` dependency guard:** reusing a `customId` matching a retained completed job that still has unresolved dependency consumers now throws `Custom ID <id> still has unresolved dependency consumers` instead of overwriting it.
- **Manual `Worker.getNextJob()` lease renewal and shutdown:** manually pulled jobs are no longer automatically heartbeat-renewed outside `processJobManually()` (extend manual leases explicitly with `extendLock` / `jobHeartbeat`), and `getNextJob()`/`processJob()` return `undefined` (releasing any concurrently pulled job) as soon as `close()` begins.
- **Nested workflow definition guard:** if a child workflow's registered definition changed since its execution started, rollback now throws `WorkflowDefinitionMismatchError` instead of running mismatched compensations. Keep the previous definition registered while draining in-flight runs.
- **SSE `1 MiB` backpressure limit:** `SSE_MAX_BACKPRESSURE_BYTES` (`1024 * 1024`) drops overflow chunks for stalled consumers (`SseHandler.droppedMessages`), stops reconnect replay under backpressure, and prunes closed backpressured streams on zero-byte heartbeats.
- **Strict wire queue names and `reqId`:** non-string wire queue names now return `'Queue name must be a string'` (omitted/`null`/`''` still return `'Queue name is required'`); non-string TCP/WebSocket `reqId` values are normalized to `undefined`.
- **`CloudAgent.stop()` honors `useHttp: false`:** stopping `CloudAgent` no longer attempts a final HTTP shutdown snapshot when `useHttp` is `false`.
- **`WaitJob` disconnect cancellation:** disconnected HTTP, WebSocket, and TCP `WaitJob` callers release waiters and timers immediately on memory/SQLite (PostgreSQL `waitForJobResult` is unchanged).
- **`CronScheduler` persistence backoff & exhausted schedules:** `persistCron` failures back off by `1,000 ms` instead of spinning at `0 ms`, and schedules with `nextRun <= 0` stay out of `cronHeap`.
- **SQLite `getJobs` bounds & startup `busy_timeout`:** `getJobs` returns `[]` for `NaN`/`Infinity`/`end <= 0`/`end <= start` (clamping negative `start` to `0`); `PRAGMA busy_timeout = 5000` now runs before schema verification, with remaining PRAGMAs isolated individually.
- **PostgreSQL `removeChildDependency` guard & deferred-write failure cap:** `removeChildDependency` now returns `false` unless the parent is in `'waiting-children'` (and emits `'updated'` on the child when removed); `PostgresDeferredWriteQueue` retains at most the latest `1,000` deferred failure entries.
- **Worker error boundaries, `close()`, `AckBatcher`, and native batches:** auto-ACK failures and throwing `completed` listeners no longer `FAIL` completed jobs and emit fresh `Error` instances with `cause` and `context` (`'ack'`, `'ack-stale'`, `'completed-listener'`), logging via `console.error('[Worker] Processor error:', ...)` when no `'error'` listener is attached; `Worker.close()` suppresses `ClientClosedError` from in-flight `Heartbeat`, `JobHeartbeat`, and `RegisterWorker` calls; `AckBatcher.queue()` after `stop()` rejects immediately with `'AckBatcher stopped'`; native `Worker` batching caps size at `min(batch.size, limiter.max)` and enforces `groupLimiter` across all candidates.
- **TLS unix-socket rollback:** any `chown` error during rollback now logs `HTTP unix socket owner not restored after a TLS reload` and still restores the previous `chmod` mode.
- **Python SDK (`bunqueue-client`) requires Python `3.10`+:** Python `3.9` support is dropped in the repository for the next Python SDK release (existing PyPI `0.1.5` remains installable on Python `3.9`). Server, wire protocol, and other SDKs are unaffected.
- **Minimum supported PostgreSQL version is `16`:** CI now tests PostgreSQL `16–18` (`18.6` pinned and recommended). The runtime does not reject PostgreSQL `15`, but it is no longer covered by CI.

## Other improvements and bugfixes

- **`Worker.close()` stops emitting `ClientClosedError` from in-flight heartbeats and `RegisterWorker`:** fire-and-forget `Heartbeat`, `JobHeartbeat`, and `RegisterWorker` calls cancelled by the Worker's own pool teardown no longer surface as unhandled `error` events, while every other error and `ClientClosedError` while running continue to emit normally.
- **TLS reload rollback on the HTTP unix socket:** restores the previous socket mode even when `chown` fails with an error other than `EPERM`.
- **Faster, stronger test suite:** replacing fixed sleeps with condition polling across the `15` slowest unit files cut summed host time from `676 s` to `117 s` (about `140 s` off `4`-worker unit wall time), and tightening DLQ/stall/workflow integration waits brought full parallel sandbox runtime from `8.92` to `6.83` minutes (`TCP 8.91 → 5.94 min`, `embedded 4.13 → 1.58 min`); `4` previously skipped PostgreSQL regression files (`21` cases) now run automatically under `test:postgres` with a coverage guard, and `3` long-standing flakes (`cron-test-midnight-boundary`, `wait-hold-routing-flake`, `cpu-intensive-blocking-test-flake`) plus `2` PostgreSQL CI flakes are fixed.
- **Package & repository cleanup:** `package.json` `files` uses `!dist/benchmark/**` for `bun pm pack` parity, and dead internal barrels/helpers removed `24` unused compiled files from the package (`1,724` files instead of `1,748`) with zero public API changes; cross-client contributor Agent Skills (`.agents/skills/`), `ci-watch.sh`, and hardened `machine-gate.sh` (retiring exit `3` with no remaining Bun-only Machine gap) landed in contributor tooling.

## How these numbers were measured

- **Idle monitoring & MessagePack (`bf559e5a`):** measured serially on native macOS (Apple M5 Max, 18 logical CPUs, 64 GiB RAM, Bun `1.4.4`), `7` fresh-process measurements per variant after `1` warm-up; TCP run used memory-only storage without auto-batching.
- **A/B stability regression benchmarks (`53be601b` vs `6d7fd2e2`):** measured natively on macOS (Apple M5 Max, 18 logical CPUs, 64 GiB RAM, Bun `1.4.4`) and diagnostically on a Debian 13.7 Linux VM (AMD Ryzen 9 9950X, 16 vCPU, 15 GiB RAM, Bun `1.4.5`), `5` runs per scenario (`3` for `50,000` push/bulk, `500` calls for `getJobs`).
- **Endurance marathon, extreme torture, hyper-advanced distributed faults, and `ENOSPC`:** executed on the Debian 13.7 VM (`x86_64`, Bun `1.4.5`) against live TCP/HTTP/SQLite broker processes; PostgreSQL `18.7` (`postgres:18.7`) and 6-SDK C01–C18 conformance ran in isolated containers.
- **PostgreSQL completion prune:** measured locally on PostgreSQL `16–18` (`619` completions) and observed in CI (`290` completions).

## Thanks to 1 contributor!

- [@egeominotti](https://github.com/egeominotti)

---

[← bunqueue v2.9.22](/blog/bunqueue-v2-9-22/) · [Release on GitHub](https://github.com/egeominotti/bunqueue/releases/tag/v2.9.23) · [Commits since v2.9.22](https://github.com/egeominotti/bunqueue/compare/v2.9.22...v2.9.23) · [Full changelog](/changelog/) · [All posts](/blog/)
