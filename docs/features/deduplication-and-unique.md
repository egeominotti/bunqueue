# Deduplication & Unique Jobs

> **Category:** Jobs · **Source:** `src/domain/queue/uniqueKeyManager.ts`, `src/domain/types/deduplication.ts`, `src/application/operations/{customId,pushDeduplication,pushAdmission,pushLocks}.ts`, `src/client/queue/deduplication.ts`, `src/client/jobDeduplication.ts`, `src/client/bunqueue/dedupDebounce.ts`

## Purpose & Scope

Provides two orthogonal admission-deduplication mechanisms:
1. **Custom job IDs (`jobId` -> `job.customId`):** broker-wide idempotency while a job is unfinished (`waiting`/`prioritized`/`delayed`/`waiting-children`/`active`). Memory/SQLite checks `customIdMap` (50,000-entry LRU) with authoritative `jobIndex` fallback; PostgreSQL checks locked database identity. Completed and DLQ generations are terminal and reusable for a fresh generation.
2. **Unique keys (`deduplication.id` -> `job.uniqueKey`):** queue-scoped suppression, TTL extension, or replacement (`UniqueKeyManager`, one per shard) within an optional TTL.

Neither mechanism guarantees permanent business deduplication across terminal states; keep external side effects idempotent. Delegated: `customIdMap` storage ([Core Queue Engine](./core-queue-engine.md)), startup rehydration ([Background Tasks](./background-tasks.md)), lock hierarchy ([Concurrency & Locking](./concurrency-and-locking.md)), and `cron:<name>` overlap keys ([Scheduler & Cron](./scheduler-and-cron.md)).

## Interfaces & Wire Mapping

- **`UniqueKeyManager` (`uniqueKeyManager.ts`):** `isAvailable`, `getEntry` (both lazy-expire when `expiresAt !== null && expiresAt <= now`), `register`, `registerWithTtl`, `extendTtl`, `release`, `releaseIfOwned(queue, key, ownerId)`, `cleanExpired`, `clearQueue`.
- **Strategy precedence (`deduplication.ts`):** `getDeduplicationStrategy` resolves `keepLastIfActive` (when owner is active) > `replace` > `reschedule` > `extend` > `reject`; omitted `ttl` (or `keepLastIfActive: true`) -> `expiresAt = null` (never expires).
- **Client & TCP introspection:**
  - `Queue.getDeduplicationJobId(id)` / deprecated `Queue.getDebounceJobId(id)` -> `GetDeduplicationJobId` (`{ data: { jobId } }`)
  - `Queue.removeDeduplicationKey(id)` / deprecated `Queue.removeDebounceKey(id)` -> `RemoveDeduplicationKey` (`{ data: { count } }`, `1` only if released; also clears any pending `keepLastIfActive` successor)
  - `Job.removeDeduplicationKey()` -> `RemoveJobDeduplicationKey` (`{ data: { removed } }`, owner-checked so an older job cannot clear a replacement's key; also clears SQLite `jobs.unique_key` and any pending `keepLastIfActive` successor)
- **Wire mapping (`operations/add/payload.ts`):** `uniqueKey = deduplication?.id`, `customId = jobId` (explicit only — `deduplication.id` is never mirrored into `customId`, otherwise `handleCustomId` would short-circuit `replace`/`extend`). Polyglot SDKs apply the same split.
- **Events:** `EventType.Duplicated` (`'duplicated'` and BullMQ `'deduplicated'` alias carrying `deduplicationId` and `deduplicatedJobId`) on reject/extend/reschedule/keepLastIfActive; dashboard `job:deduplicated` and `batch:pushed` (`duplicates` count).
- **Helper consumers:** `Forwarder` assigns `fwd:<source.queueKey>:<localJobId>` as `jobId` ([Store-and-Forward](./store-and-forward.md)); Simple Mode `DedupDebounceMerger` auto-injects `deduplication.id = "${name}:${JSON.stringify(data)}"` (default TTL `3_600_000` ms).

## Admission Flows

Both checks run inside `withPushWriteLocks` (`customIdLock` when `customId` or `parentId` exists, then target + prior-owner + parent `shardLocks` in ascending shard order, re-verified after lock acquisition). Persistence commits before RAM publication.

### 1. Custom-ID Idempotency (`customId.ts`)

1. Validates well-formed Unicode (`assertWellFormedJobId`, rejecting lone UTF-16 surrogates).
2. Checks `customIdMap.get(customId) ?? jobId(customId)` in `jobIndex`: if `queue` (run queue, `waitingChildren`, or `waitingDeps`) or `processing` (and not in `completedJobs`), returns the existing job/ID idempotently.
3. **Dependency-consumer guard:** if a completed job or `depCompletions` proof still has unresolved waiters in any shard, throws `Custom ID <id> still has unresolved dependency consumers`.
4. **Atomic terminal reuse:** reusing a completed, DLQ, or unreferenced `depCompletions` generation builds a `CustomIdRetirement` plan without mutating RAM yet, then retires the old persisted row/result/DLQ/proof and inserts the successor in **one SQLite transaction** (bypassing `WriteBuffer` even for non-durable adds so a crash can never delete the old generation without persisting its successor). Only after commit does `commitCustomIdAdmission` retire RAM state, clear stale `timedOutJobs`/retired-lease markers, and update `customIdMap`.
5. **Orphan-row safety:** SQLite `insertJob` and `batchInsert` use `ON CONFLICT(id) DO UPDATE` across all 38 columns (binding fresh `NULL`/`0` execution columns for new admissions) so an orphan row left by an out-of-order legacy obliterate/flush cannot collide on PK or leak stale execution metadata.

### 2. Unique-Key Deduplication (`pushDeduplication.ts`)

1. **`keepLastIfActive`:** when the current owner is `active`, ignores `ttl`, keeps the active owner running, overwrites the pending successor payload (`shard.pendingDedupNextJobs` + `activeJob.deduplicationNextJob`, persisted in SQLite `extended_options` BLOB and PostgreSQL `bunqueue_jobs.payload` with zero schema migrations), keeps `uniqueKey` alive across intermediate retries, and enqueues the latest stored successor automatically once the active owner finishes (terminal completion, batch completion, or terminal failure). Manually releasing the key (`removeDeduplicationKey`, `removeJobDeduplicationKey`, `obliterate`, or `replace` transfer) discards any pending successor.
2. **`replace`:** rejects if `DependencyResultTracker` reports any live consumer of the owner (`Cannot replace deduplicated job <id> because live jobs depend on it`). For pending owners, atomically deletes the old SQLite row and inserts the successor in one transaction (bypassing `WriteBuffer` even when non-durable), then retires heap/wait-set/counters/indexes and publishes the successor (in-batch same-key replacements collapse to the final survivor). Active owners are never removed: one SQLite transaction clears the active row's `unique_key` and inserts the successor, transferring key ownership (and clearing any `keepLastIfActive` successor) so the predecessor's later ACK/FAIL cannot release the successor's key.
3. **`reschedule`:** when `dedup.reschedule` is `true` and the owner is queued (`waiting`/`prioritized`/`delayed`), updates the existing owner's `runAt = now + delay` in heap, temporal/delayed index, and persistence (waking waiters if moved earlier/ready and extending TTL if `extend && ttl` without `keepLastIfActive`), emits `duplicated`, and skips inserting a new job; if the owner is active or otherwise in `jobIndex`, suppresses the duplicate without mutating the running job.
4. **`extend` (requires `dedup.extend && dedup.ttl`, ignored when `keepLastIfActive: true`):** extends TTL and skips when owner is queued; throws `Duplicate unique_key (extended TTL)` if the owner vanished.
5. **`reject` (default):** skips and broadcasts `duplicated` while the owner is queued or active in `jobIndex`; allows new admission once the owner is terminal.

### 3. Batch Push (`pushBatch.ts`) & PostgreSQL

- `PUSHB` is an ordered accepted-prefix batch (not an all-or-nothing graph commit like `PUSHF`): suppressed inputs return existing IDs; if a later input throws, the accepted prefix is persisted, counted, and notified before returning the error.
- **PostgreSQL:** locks custom-ID and unique-key identities in canonical order, retires prior completion proofs before publishing reused IDs, and probes owner dependency identity without waiting on replacement to avoid row-lock/advisory-lock deadlocks ([PostgreSQL Multi-Broker](./postgres-multibroker.md)).

## Lifecycle, Bounds & Gotchas

- **Release:** `releaseJobResources(..., ownerId)` releases `uniqueKey` only when `ownerId` still owns it; ACK/terminal FAIL clear `customIdMap`; `cancelJob` releases owned keys from run queue, `waitingChildren`, and `waitingDeps`; `obliterate` clears the queue's keys and custom-ID mappings.
- **Restart rehydration:** `recoverPendingJobs` restores `customIdMap` and unique keys with TTL; `recoverCompletedJobs` deliberately skips `customIdMap` (completed collisions resolve via SQLite fallback). Schema v38 dropped unused `idx_jobs_unique` and `idx_jobs_custom_id` B-trees because RAM indexes own live checks.
- **Memory bounds:** `customIdMap` caps at `maxCustomIds` (`50_000`, `LRUMap`, `QueueManagerConfig` only); `UniqueKeyManager` is swept on cleanup ticks and force-trimmed by half when a queue exceeds `1_000` entries (which can end unique-key suppression early).
- **Debounce is metadata-only:** `opts.debounce` stores `debounceId`/`debounceTtl` without setting `uniqueKey` and does **not** suppress pushes on its own; use `deduplication: { id, ttl, extend: true }` for BullMQ-style debounce behavior.

## Related Docs

- [Core Queue Engine](./core-queue-engine.md) · [Job Lifecycle](./job-lifecycle.md) · [Persistence](./persistence.md)
- [PostgreSQL 17-19 Multi-Broker](./postgres-multibroker.md) · [Scheduler & Cron](./scheduler-and-cron.md)
- [Store-and-Forward](./store-and-forward.md) · [Simple Mode](./simple-mode.md) · [Data Model](../data-model.md)
