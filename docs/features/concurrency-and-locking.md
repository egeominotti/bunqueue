# Concurrency & Locking

> **Category:** Engine · **Source:** `src/shared/{lock,asyncLock,rwLock,lockError,lockTimeout,semaphore}.ts`, `src/domain/job/{locks,constants}.ts`, `src/domain/queue/expiryWakeTimers.ts`, `src/domain/types/stall.ts`, `src/application/{lockManager,lockOperations,clientTracking,clientOwnership,stallDetection,orphanRecovery}.ts`, `src/application/operations/{jobClaim.ts,checkpointResult.ts,ack/extract.ts}`, `src/infrastructure/persistence/postgres/concurrencyWake.ts`, `src/client/concurrencyPool.ts`, `src/client/worker/{poolLease,poolFairShare,sandboxedPoolLease,workerTtl}.ts`, `src/client/sandboxed/runtime/ttl.ts`

## Purpose & Scope

Provides in-process synchronization primitives (`AsyncLock`, `RWLock`, `Semaphore`), per-job lease tokens (`JobLock` + TTL), lock-expiration reclamation (`checkExpiredLocks`), and two-phase heartbeat stall detection (`checkStalledJobs`).

Delegated: shard data structures and `releaseJobResources` ([Core Queue Engine](./core-queue-engine.md)), push/pull/ack/fail transitions ([Job Lifecycle](./job-lifecycle.md)), worker heartbeat loops ([Client SDK: Worker](./client-worker-sdk.md)), and periodic timer scheduling ([Background Tasks](./background-tasks.md)).

## Synchronization Primitives

- **`AsyncLock` (`src/shared/asyncLock.ts`):** FIFO mutex with direct ownership handoff (`locked` reserved before resolving the oldest live waiter so newcomers cannot barge). Idempotent `LockGuard.release()`.
- **`RWLock` (`src/shared/rwLock.ts`):** multi-reader / single-writer lock with **writer priority** and FIFO writers, used for `shardLocks[]` and `processingLocks[]`. Writer release directly transfers ownership to the oldest live writer; only when no writer waits are queued readers released. Timeout cancellation decrements `writerWaiting` once and re-dispatches. Idempotent read/write guards.
- **Lock timeout (`lockTimeout.ts`, `lockError.ts`):** defaults to `LOCK_TIMEOUT_MS` (`5000` ms, whole ms `>= 1`, parsed lazily via `parseDurationEnv` and validated at server startup / `QueueManager` construction; explicit `timeoutMs <= 0` rejects immediately if contended, `NaN` throws `TypeError`, long waits use `safeTimeout`). Throws `LockTimeoutError` (`LOCK_TIMEOUT_MESSAGES`), which TCP returns unredacted and `Worker` treats as a transient pull refusal.
- **`Semaphore` (`src/shared/semaphore.ts`):** direct permit handoff; bounds in-flight pipelined commands per TCP connection (`MAX_CONCURRENT_PER_CONNECTION = 50`).
- **`ConcurrencyPool` (`src/client/concurrencyPool.ts`, `src/client/worker/{poolFairShare,poolLease,sandboxedPoolLease}.ts`):** client-side pre-pull FIFO slot limiter coordinating concurrent execution across multiple `Worker`, `SandboxedWorker`, and `Bunqueue` instances. `tryAcquire()` refuses to barge ahead of queued FIFO waiters, `acquire(signal?)` cleans up abort listeners on both grant and cancellation, dynamic `max` setter drains waiters immediately when raised, native batch pulls hold one slot per batch, and all unused/cancelled leases release without leaking. Under contended multi-worker scalar pulls, `poolFairShare.ts` coordinates water-filling max-min fair-share targets (`computeFairShareTarget`, ascending `workerCap` with deterministic `leaseId` tie-breaking) via an external `WeakMap<ConcurrencyPool, Set<FairShareContender>>` contender registry, preventing `count=1` pull/ack collapse while preserving strict FIFO no-barging `tryAcquire()` and `ConcurrencyPool`'s 3/6 inline JSC shape (`ConcurrencyPool.tla`: `145,552` generated / `12,861` distinct states, `0` errors; `ConcurrencyPoolFairShare.tla`: `11,879,974` generated / `691,209` distinct states, depth `46`, `0` errors, `2/2` mutants caught).

## Temporary Concurrency Expiry & Worker TTL

- **Concurrency TTL expiry & wake timers (`ExpiryWakeTimers`, `concurrencyWake.ts`):** `setGlobalConcurrency*` and `setGroupConcurrency` accept `ConcurrencyOptions { ttlSeconds? }`. In memory/SQLite, `ExpiryWakeTimers` (`src/domain/queue/expiryWakeTimers.ts`) arms unref'd `safeDeadline` timers keyed per queue/group that expire the cap and wake parked long-poll waiters (`cancelQueue` / `clear` clean up on obliterate/shutdown). In PostgreSQL, `concurrencyWake.ts` stores DB-clock `concurrency_expires_at`, emits `pg_notify`, and computes DB-clock remaining-ms wake hints (`nextPostgresGroupConcurrencyExpiryMs`) so HA peer brokers wake without busy spinning even after restarts.
- **Worker-side execution TTL (`WorkerOptions.ttl`, `workerTtl.ts`, `sandboxed/runtime/ttl.ts`):** scalar ms or per-job-name `JobTtlMap` armed strictly when shorter than broker `job.timeout` (or `SandboxedWorker` effective timeout). In `Worker`, expiration aborts `ctx.signal` without setting `shouldAbandonOutcome` so Observable processors unsubscribe, drain pending checkpoints, and send broker `FAIL` (allowing retries to resume from `job.returnvalue`). In `SandboxedWorker`, expiration first posts cooperative `{ type: 'abort' }` over IPC and arms a bounded grace timer (`Math.min(Math.max(killGraceMs, 250), 2_000)` ms) before falling back to hard termination (`onTimeout`) for non-cooperative loops.

## Lock Hierarchy & Pull Handoff

Strict acquisition order across the entire engine:

`jobIndex` (lock-free read) -> `completedJobs` -> `shards[N]` (`shardLocks[shardIdx]`) -> `processingShards[N]` (`processingLocks[procIdx]`).

- Never acquire `processingLocks` before `shardLocks`. `checkExpiredLocks` pre-groups work by `(shardIdx, procIdx)` to honor this order across shards; `handleStalledJob` and `orphanRecovery` acquire `shardLocks` then `processingLocks`.
- **Atomic pull handoff:** `tryDequeueNextJob` pops the job, inserts into `processingShards`, and flips `jobIndex` to `processing` in one synchronous critical section under `shardLocks[idx]` (no `await`); `finalizeProcessing` runs persistence/counters/broadcast after lock release and skips delivery if a management op claimed the job in between.

## Job Leasing & Generation Fencing

`JobLock` (`{ jobId, token, owner, createdAt, expiresAt, lastRenewalAt, renewalCount, ttl }`) uses `Bun.randomUUIDv7()` tokens (`DEFAULT_LOCK_TTL = 30_000` ms). Expiry is inclusive (`now >= lock.expiresAt`). Lease durations on `PULL`/`PULLB`, `ExtendLock(s)`, and `JobHeartbeat` must be finite numbers (`NaN`/`Infinity`/non-number rejected; `0` on `JobHeartbeat` leaves TTL unchanged; remote `ExtendLock(s)` and positive-duration `JobHeartbeat` require a valid non-empty token).

1. **Acquire (`createLock`):** requires the job to be `processing`. Returns `null` if a current-generation lease already exists (prevents double-lease); replaces any lease from an earlier generation (`isLeaseFromEarlierGeneration`: `job.startedAt > lock.createdAt`) and detaches its client ownership.
2. **Renew (`renewJobLock` / `renewJobLockBatch`):** requires `processing` state, current generation, exact token, and unexpired lease; refreshes both `expiresAt` and `job.lastHeartbeat` (satisfying stall detection too). An expired active lock moves from `jobLocks` into a WeakMap-keyed expired-lock record (`jobClaim.ts`) so `getLockInfo` returns `null` while `checkExpiredLocks` still reclaims it and `assertLeaseToken` still fences stale tokens.
3. **Authorize & #101 grace window (`assertLeaseToken`, `assertProcessingLease`):** `ACK`, `FAIL`, `ACKB` (preflighted positionally across the whole batch before any extraction), and all active management moves (`moveJobToDelayed`, `moveActiveToWait`, `moveToWaitingChildren`, `discardJob`) require the exact token whenever an active or tracked-expired lease exists, re-validating inside `processingLocks`. An expired lease of the **current** generation (`job.startedAt <= lock.createdAt`) is still honored until reclaimed; any lease from an earlier generation is rejected. Active jobs with no lease remain movable administratively.
4. **Release & client ownership:** terminal transitions and management claims release `jobLocks`, clear WeakMap lease tracking (`clearJobLeaseTracking`), and detach `clientJobs` in O(1) via `clientJobOwners` (`releaseClaimedJobOwnership`, `detachEndedClientJob`, guarding against detaching a newer delivery on another pooled socket). On TCP disconnect, `releaseClientJobsWithRetry` calls `releaseClientJobs(clientId, { preserveOnError: true })` so unreleased `clientJobs` entries survive `LockTimeoutError` across retry attempts and remain visible to the lock-free `forceReleaseClientJobs()` fallback (which skips actively renewed `renewalCount > 0` siblings via `isReleasable()`), while standalone single-shot callers (`preserveOnError: false` default) still drop `clientJobs` in `finally` to prevent map leaks.

## Recovery Sweeps (`checkExpiredLocks` & `checkStalledJobs`)

Both run every `stallCheckMs` (`5_000` ms) from `background/lifecycle.ts` and share the guarantee that **overlapping stall, orphan, and lock-expiry sweeps transition any delivery at most once**:

### `checkExpiredLocks` (`lockManager.ts`)

1. Lock-free scan of `jobLocks` (and tracked expired locks); deletes orphan or earlier-generation guard locks without touching newer lockless deliveries.
2. Groups surviving expired jobs by `(shardIdx, procIdx)` and re-validates under `shardLocks` -> `processingLocks` that the same job object, same expired lease object, and same delivery generation are still active.
3. Removes from processing and detaches client ownership.
   - Scheduler-owned `preventOverlap` `cron:` jobs are **discarded** (retiring `(jobId, token)` in `retiredCronLeaseTokens`, releasing resources/dependency pins/flow failures, and deleting from SQLite).
   - Other jobs increment `attempts` and `stallCount`: if `attempts >= maxAttempts` or `stallCount >= maxStalls`, `handleRecoveryBoundExceeded` releases resources, moves to DLQ, persists **both** `saveDlqEntry` + `deleteJob` (plus `flow_failures` outbox via `commitFailedJob` for policy-bearing flow children, applied after lock release), releases dependency-result pins and flow-failure maps, and broadcasts `Stalled` then `Failed`. Otherwise `requeueExpiredJob` releases resources, requeues with backoff, persists `updateForRetry`, notifies, and broadcasts `Stalled`.
4. Deletes the lock and emits `job:lock-expired`. (`LockContext` MUST carry `storage`, `dependencyResults`, and `clearFlowFailures`.)

### `checkStalledJobs` (`stallDetection.ts`, `src/domain/types/stall.ts`)

Two-phase heartbeat detection to avoid single-cycle GC false positives:
1. Confirms candidates already in `stalledCandidates` via `getStallAction` (`Keep` if `startedAt === null`, within `gracePeriod`, or `now - lastHeartbeat <= (job.stallTimeout ?? stallInterval)`; else `MoveToDlq` when `stallCount + 1 >= maxStalls`, else `Retry`).
2. Scans `processingShards` to collect candidates for the next cycle.
3. For each confirmed stall, `handleStalledJob(job, action, ctx, stillStalled)` acquires `shardLocks` -> `processingLocks`, re-verifies job identity and `stillStalled` (so a late heartbeat/renewal keeps the job), enforces `attempts >= maxAttempts` as terminal, detaches client ownership, releases resources, discards `cron:` `preventOverlap` jobs, or retries (`computeRetryRunAt`, persisting both `attempts` and `stallCount`) / moves to DLQ (committing `flow_failures` atomically). Retains `jobLocks` as a stale-outcome guard (`cleanOrphanedJobLocks` preserves unexpired guard locks on queued stall retries and records expired ones in `stallRetryTokens`). Broadcasts `Stalled`, `job:stalled`, and `stalled` webhook after releasing locks.

## PostgreSQL Multi-Broker Fencing

- Disconnect cleanup captures `(jobId, token)` pairs before any `await`, fences SQL releases by immutable token, retries transient errors with coalesced per-client sessions, and never erases a newer custom-ID generation's lease.
- A reentrant lifecycle gate rejects new work after shutdown while letting in-flight work finish; long-polls hold admission only during claim transactions.
- Direct claim bumps local projection generation before publishing tokens so stale async event projections cannot clear live ownership. DLQ auto-retry acquires queue-policy share locks and sorted advisory completion locks before locking failed rows so concurrent brokers never duplicate retries.

## Configuration

| Name | Default | Effect |
| --- | --- | --- |
| `LOCK_TIMEOUT_MS` (env) | `5000` | Default `AsyncLock`/`RWLock` timeout (whole ms `>= 1`) |
| `DEFAULT_LOCK_TTL` | `30_000` ms | Default job lease TTL |
| `StallConfig.enabled` / `stallInterval` | `true` / `30_000` ms | Per-queue toggle (also gates orphan recovery) / no-heartbeat window |
| `StallConfig.maxStalls` / `gracePeriod` | `3` / `5_000` ms | Stalls before DLQ / startup grace window |
| `stallCheckMs` | `5_000` ms | Cadence for `checkStalledJobs` and `checkExpiredLocks` |
| `MAX_CONCURRENT_PER_CONNECTION` | `50` | Per-socket TCP pipelining `Semaphore` permits |

## Related Docs

- [Core Queue Engine](./core-queue-engine.md) · [Job Lifecycle](./job-lifecycle.md) · [Background Tasks](./background-tasks.md)
- [Rate Limiting & Concurrency](./rate-limiting-and-concurrency.md) · [Shared Timers & Durations](./shared-timers.md)
- [Client SDK: Worker](./client-worker-sdk.md) · [Dead Letter Queue](./dead-letter-queue.md) · [TCP Server Handlers](./tcp-server-handlers.md)
