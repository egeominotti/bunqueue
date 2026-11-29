# Deduplication & Unique Jobs

> **Category:** Jobs · **Source:** `src/domain/queue/uniqueKeyManager.ts`, `src/domain/types/deduplication.ts`, `src/client/queue/deduplication.ts`, `src/client/jobDeduplication.ts`, `src/application/operations/customId.ts`, `src/application/operations/pushDeduplication.ts`, `src/application/operations/pushAdmission.ts`, `src/application/operations/push.ts`, `src/application/operations/pushBatch.ts`, `src/client/bunqueue/dedupDebounce.ts`, `src/client/forwarder.ts`

## Purpose

Suppresses duplicate admissions within ownership limits. **Custom job IDs**
(`jobId`) return an unfinished generation while its ownership is retained;
ordinary memory/SQLite adds depend on a bounded ownership LRU (50,000 IDs by
default), whereas PostgreSQL checks live database identity. **Unique keys**
(`deduplication.id`) independently suppress / extend / replace jobs while their
key is owned, within an optional TTL. Local checks run under shard write locks,
but locking does not recover ownership evicted from the custom-ID cache.
Terminal custom IDs can be reused for a fresh generation. Keep external
effects idempotent; neither mechanism promises permanent business deduplication.

## Responsibilities & Scope

Owns:

- The `UniqueKeyManager` (`src/domain/queue/uniqueKeyManager.ts`): per-queue `key → UniqueKeyEntry` registry with TTL expiry, one instance per `Shard`.
- The deduplication type model and strategy resolution (`reject` / `extend` / `replace`) in `src/domain/types/deduplication.ts`.
- The push-time identity decisions (`handleCustomId`, `handleDeduplication`) and
  post-persistence publication in the focused application operation modules.
- The client-side `Bunqueue` dedup/debounce option merger (`DedupDebounceMerger`) and the live lookup/release surfaces on `Queue` and `Job`.

Does NOT own:

- The `customIdMap` LRU itself: lives on `QueueManagerState` (`src/application/queue-manager/state.ts`) and is passed into the push context; see [Core Queue Engine](./core-queue-engine.md).
- Persistence of `unique_key` / `custom_id` columns and the recovery rehydration: see [Persistence](./persistence.md). Re-registration on startup happens in [Background Tasks](./background-tasks.md).
- Lock acquisition / ordering: see [Concurrency & Locking](./concurrency-and-locking.md).
- Resource release on completion/failure (`releaseJobResources`): invoked from the ack/fail paths in [Job Lifecycle](./job-lifecycle.md).
- Cron overlap prevention: `preventOverlap` is implemented in [Scheduler & Cron](./scheduler-and-cron.md); this module only supplies the `cron:<name>` unique key semantics.

## Dependencies

Internal:

- `src/domain/types/job.ts`: `Job.uniqueKey`, `Job.customId`, `Job.deduplicationTtl/Extend/Replace`, `Job.debounceId/debounceTtl`, and `JobInput`/`createJob`.
- `src/domain/types/deduplication.ts`: `UniqueKeyEntry`, `DeduplicationOptions`, `DeduplicationStrategy`, plus the pure helpers `isUniqueKeyExpired` / `calculateExpiration` / `getDeduplicationStrategy`.
- `src/domain/queue/shard/keys.ts`: delegates unique-key calls to its private
  `UniqueKeyManager` (`keys.ts:7-33`).
- `src/shared/lru.ts` (`LRUMap`): backs `customIdMap`.
- `src/shared/lock.ts` (`withWriteLock`): wraps the push critical section.

External/runtime: the memory/SQLite engine uses Bun plus the SQLite `jobs`
table and `idx_jobs_unique`; the PostgreSQL engine uses Bun's native `SQL`
client plus database rows/advisory locks. MessagePack encoding uses `msgpackr`,
the package's only third-party runtime dependency.

## Public Interface

### `UniqueKeyManager` (`src/domain/queue/uniqueKeyManager.ts`)

```typescript
class UniqueKeyManager {
  isAvailable(queue: string, key: string): boolean; // :18
  getEntry(queue: string, key: string): UniqueKeyEntry | null; // :29
  register(queue: string, key: string, jobId: JobId): void; // :40  (legacy, no TTL)
  registerWithTtl(queue: string, key: string, jobId: JobId, ttl?: number): void; // :45
  extendTtl(queue: string, key: string, ttl: number): boolean; // :60
  release(queue: string, key: string): boolean; // :68
  releaseIfOwned(queue: string, key: string, ownerId: JobId): boolean; // :73
  cleanExpired(): number; // :81
  clearQueue(queue: string): void; // :96
  getMap(): Map<string, Map<string, UniqueKeyEntry>>; // :101
}
```

`getEntry` and `isAvailable` are lazy-expiring: they delete the entry in place if `isUniqueKeyExpired` returns true, so an expired key transparently frees its slot on the next read (`uniqueKeyManager.ts:21-24`, `:32-35`).

`Shard` exposes thin delegations: `isUniqueAvailable`, `getUniqueKeyEntry`, `registerUniqueKey`, `registerUniqueKeyWithTtl`, `extendUniqueKeyTtl`, `releaseUniqueKey`, `releaseUniqueKeyIfOwned`, `cleanExpiredUniqueKeys`, and the `uniqueKeys` getter.

### Deduplication types & helpers (`src/domain/types/deduplication.ts`)

```typescript
type DeduplicationStrategy = 'reject' | 'extend' | 'replace';               // :9
interface DeduplicationOptions { id: string; ttl?: number; extend?: boolean; replace?: boolean; } // :14
interface UniqueKeyEntry { jobId: JobId; expiresAt: number | null; registeredAt: number; }        // :28

getDeduplicationStrategy(opts): DeduplicationStrategy;   // :40  replace > extend > reject
isUniqueKeyExpired(entry, now=Date.now()): boolean;      // :49  expiresAt !== null && expiresAt <= now
calculateExpiration(ttl, now=Date.now()): number | null; // :56  ttl===undefined → null (never expires)
```

### Client-side helpers (`src/client/queue/deduplication.ts`, `src/client/jobDeduplication.ts`)

```typescript
// src/client/queue/deduplication.ts
getDeduplicationJobId(ctx, deduplicationId): Promise<string | null>;
removeDeduplicationKey(ctx, deduplicationId): Promise<number>;

// src/client/jobDeduplication.ts:9-21
removeJobDeduplicationKey(id, embedded, transport): Promise<boolean>;
```

The first two are surfaced on `Queue`; the owner-aware third helper (`src/client/jobDeduplication.ts`) backs every
public `Job.removeDeduplicationKey`. All three use `QueueManager` directly in
embedded mode and dedicated TCP commands remotely. Queue-level removal returns
`1` only when a live key was released. Job-level removal succeeds only when
that exact job is still the registered owner.

### `DedupDebounceMerger` (`src/client/bunqueue/dedupDebounce.ts`)

```typescript
class DedupDebounceMerger {
  constructor(dedup: BunqueueDeduplicationConfig | null, debounce: BunqueueDebounceConfig | null);
  get active(): boolean;
  merge(name: string, opts?: JobOptions, data?: unknown): JobOptions | undefined; // :21
}
```

### TCP commands / events

- Dedup options ride on `PUSH` / `PUSHB` (`PushCommand.uniqueKey`, `.jobId`, `.dedup`, `.debounceId`, `.debounceTtl`).
- `GetDeduplicationJobId { queue, deduplicationId }` returns `{ data: { jobId } }`.
- `RemoveDeduplicationKey { queue, deduplicationId }` returns `{ data: { count } }`.
- `RemoveJobDeduplicationKey { id }` returns `{ data: { removed } }` and enforces ownership.
- Event emitted on suppression: `EventType.Duplicated` = `'duplicated'` (`src/domain/types/queue.ts:154`), broadcast from the default reject path (`src/application/operations/pushDeduplication.ts:93-106`).
- Dashboard-only events: `job:deduplicated` (strategy `extend` / `default`) and `batch:pushed` with a `duplicates` count.

## Data Models

Wire/job fields relevant here (full definitions in [data-model](../data-model.md)):

| Field                                 | Source                                 | Meaning                                                                  |
| ------------------------------------- | -------------------------------------- | ------------------------------------------------------------------------ |
| `JobOptions.jobId`                    | `src/client/types/options.ts:64`       | Custom idempotency id → becomes `job.customId` and the job's primary key |
| `JobOptions.deduplication`            | `src/client/types/options.ts:81`       | `{ id, ttl?, extend?, replace? }` (BullMQ v5 compatible)                 |
| `JobOptions.debounce`                 | `src/client/types/options.ts:82`       | `{ id, ttl }` (stored only; see gotcha below)                            |
| `Job.uniqueKey`                       | `src/domain/types/jobs/model.ts:60`    | `= deduplication.id`; drives unique-key dedup                            |
| `Job.customId`                        | `src/domain/types/jobs/model.ts:62`    | `= jobId` (explicit custom id only); mapped via `customIdMap`            |
| `Job.deduplicationTtl/Extend/Replace` | `src/domain/types/jobs/model.ts:85-87` | persisted dedup strategy/TTL                                             |
| `UniqueKeyEntry`                      | `domain/types/deduplication.ts:28`     | in-memory `{ jobId, expiresAt, registeredAt }`                           |

Client → wire mapping (`src/client/queue/operations/add/payload.ts:37-86`): `uniqueKey = deduplication?.id`, `customId = jobId` (only an **explicit** `jobId`), `dedup = { ttl, extend, replace }`. The dedup id is carried solely by `uniqueKey` into `handleDeduplication` and is deliberately **not** mirrored into `customId`: doing so made `handleCustomId` short-circuit a same-key re-add as an idempotent no-op _before_ `handleDeduplication`'s suppress/replace/extend logic could run, silently dropping `replace`/`extend` in **embedded** mode. The TCP single-push (`core.ts:50` → `customId: cmd.jobId`) and bulk paths already send `customId = jobId` only, so this aligns embedded with the (correct) TCP behavior.

The polyglot SDKs apply the same `deduplication` → `uniqueKey` + `dedup` split
before the TCP `PUSH`/`PUSHB` (for example `sdk/python/bunqueue/options.py` and
`sdk/elixir/lib/bunqueue/options.ex`). A client that sent only `dedup` would be
silently ignored by `handleDeduplication`, which returns early without a
`uniqueKey`.

SQLite columns: `jobs.unique_key`, `jobs.custom_id` (`schema.ts:36-37`). Note
`idx_jobs_unique ON jobs(queue, unique_key) WHERE unique_key IS NOT NULL`
(`schema.ts:72-73`) is a **non-unique** lookup index. The custom ID becomes the
`jobs.id` primary key, but ordinary single/batch persistence uses
`ON CONFLICT(id) DO UPDATE`; the primary key is not a live-generation
deduplication guard after ownership-cache eviction. `durable` changes commit
timing, not this admission limitation.

Consequently, custom IDs are broker-wide rather than queue-scoped. A live
generation suppresses the same ID across queues only while the local ownership
cache retains it; PostgreSQL uses the authoritative namespace/id row instead.
`uniqueKey`, by contrast, remains
scoped by queue.

## Business Logic / Control Flow

Single push: `pushJob` takes the required write locks and runs both checks inside them (`src/application/operations/push.ts:56-138`).

### 1. Custom-ID idempotency: `handleCustomId` (`customId.ts`)

1. No `customId` → return a fresh generated id.
2. Validate that `input.customId` is well-formed Unicode via `assertWellFormedJobId(input.customId, 'custom ID')` (`customId.ts:63`, rejecting lone UTF-16 surrogates).
3. `id = jobId(input.customId)` (the custom id _is_ the job id). Look up
   `customIdMap`. **Only on a cache hit**, an unfinished generation (not in
   `completedJobs`) can become an idempotent skip. A cache miss has no
   authoritative live-row/index rejection; the later checks only identify
   terminal/dependency retirement. The existing owner's shard may be locked
   via `jobIndex` without repairing that missing admission check. On a hit,
   three unfinished states are covered:
   - **waiting / delayed / prioritized**: `jobIndex` type `queue` and present in the PriorityQueue → return the existing job.
   - **waiting-children**: the lookup returns the original job when manually parked in `shard.waitingChildren`, or the existing ID when dependency-gated in `shard.waitingDeps`.
   - **active (processing)**: `jobIndex` type `processing`; the job was popped from the queue and is still running on a worker, with its row still on disk → idempotent skip via the existing id.
     For an active or dependency-gated job, the push path can return a placeholder carrying the existing ID. **Completed (#92) and DLQ jobs are terminal** and fall through to the reuse path below.
4. **Dependency-consumer guard (`customId.ts:105-112`):** if the ID is completed or has a `depCompletions` proof and any shard still has waiting jobs referencing it (`shard.getJobsWaitingFor(id)`), `handleCustomId` throws `Custom ID <id> still has unresolved dependency consumers`.
5. **Terminal reuse is planned, not applied.** Completed, DLQ, and unreferenced
   payload-free dependency-completion generations produce a
   `CustomIdRetirement`. The inspection phase does not remove the old job,
   result, DLQ entry, completion proof, index, or map entry.
6. The matching SQLite admission retires the exact persisted generation and
   inserts the successor in one transaction. This holds for non-durable adds
   too: an admission that carries a retirement bypasses the `WriteBuffer`
   (`SqliteJobLifecycle.insertJob`), so a crash can never leave the old
   generation deleted while its successor is still buffered. If that
   transaction is rejected, including because the disk is full, the previous
   generation and result remain authoritative before and after restart.
7. After persistence succeeds, `commitCustomIdAdmission` applies the matching
   RAM retirement, clears stale timeout/retired-lease markers, and records
   `customIdMap.set(customId, id)`. The recycled ID therefore exposes exactly
   one generation and a rejected candidate exposes none of its ownership.

### 2. Unique-key dedup: `handleDeduplication` (`src/application/operations/pushDeduplication.ts:46-109`)

1. No `job.uniqueKey` → `{ skip: false }`.
2. No existing entry → allow admission. Key ownership is registered only when
   the job is published after any required persistence succeeds.
3. **`replace`**: retire the exact pending owner from the runnable heap or
   dependency wait set together with its queue counters, temporal index,
   dependency consumer, custom-id mapping, and `jobIndex` entry. Replacement
   deletes the superseded SQLite row and inserts the new row in one
   transaction before publishing the in-memory transition, whether or not the
   successor is `durable`: the successor never waits in the `WriteBuffer`
   after its predecessor's row is gone. A same-key batch collapses
   intermediate generations so only its final replacement survives in
   persistence. Active owners are never removed. A replacement clears the
   active row's key and inserts the successor in one SQLite transaction, again
   regardless of `durable`, so the key always has a persisted owner. RAM
   ownership moves only after the persistence step succeeds. The predecessor
   finishes under its old lease, and its later completion or failure cannot
   release the successor's key. Replacement is rejected before persistence when
   `DependencyResultTracker` reports any live consumer of the owner, because
   removing that id would strand the dependency graph.
4. **`extend`** (requires `dedup.extend && dedup.ttl`): extend the existing
   owner's TTL and return `{ skip: true, existingId }` when it is still queued
   (emits `job:deduplicated` strategy `extend`). If the owner vanished, throw
   `Duplicate unique_key (extended TTL)`.
5. **Default (reject, BullMQ-style):** if the owner is still in the queue **or**
   tracked in `jobIndex` (including active/processing, where the key is held
   until ACK), broadcast `EventType.Duplicated`, emit `job:deduplicated`, and
   skip. No candidate custom-ID or key ownership has been published to undo.
6. If the prior owner is gone from `jobIndex` (completed/failed), allow the new
   admission and register its key only after the required storage operation.

When a dedup result is `skip`, the caller returns the existing queued job if found, otherwise a placeholder carrying `existingId` so the caller sees the correct id without a duplicate insert (`src/application/operations/push.ts:81-91`). The custom-ID path can also return a placeholder for active and dependency-gated jobs.

### 3. Batch push: `pushJobBatch` (`src/application/operations/pushBatch.ts`)

Runs `handleCustomId` + `handleDeduplication` per input inside one write-lock scope; suppressed inputs (custom-id idempotent skip, whether queued, active, or waiting-children, or unique-key dedup) push the existing id into `resultIds` and continue, inserting nothing. Emits a `batch:pushed` dashboard event with `duplicates: inputs.length - inserted` after full success.

`PUSHB` is an ordered batch, not an atomic graph commit (`PUSHF` provides that
contract). If a later input throws after an earlier prefix was admitted, the
accepted prefix is persisted according to each job's `durable` option, counted,
announced and notified before the original error is returned. Inputs after the
failure are not evaluated. This prevents a rejected request from leaving a
RAM-only, uncounted prefix while avoiding a false all-or-nothing guarantee.

### Lookup: `getJobByCustomId` (`src/application/operations/query/jobLookup.ts:71-103`)

`customIdMap.get(customId)` → `jobIndex` location → resolve from queue / `waitingDeps` / `waitingChildren` / `processingShards` / completed (storage fallback) / DLQ.

### Forwarder dedup key (`src/client/forwarder.ts:96`)

Store-and-forward assigns the deterministic remote id
`fwd:<source.queueKey>:<localJobId>`, sent as `jobId`. Suppression lasts while
remote live ownership is retained: memory/SQLite use the bounded cache;
PostgreSQL checks the database. Completion/DLQ permits a fresh generation, and
cache eviction can end local-engine protection earlier. Keep remote effects
idempotent. See [Store-and-Forward](./store-and-forward.md).

### Bunqueue auto-dedup/debounce (`dedupDebounce.ts:21`)

If a `Bunqueue` instance is configured with `deduplication`/`debounce`, `merge` injects defaults into each `add` (unless already set): `deduplication.id = "${name}:${JSON.stringify(data)}"` with `ttl ?? 3600000` and the configured `extend`/`replace`; `debounce.id = name`, `debounce.ttl`.

## Concurrency & Locking

Both `handleCustomId` and `handleDeduplication` execute inside write locks acquired by `withPushWriteLocks` (`src/application/operations/pushLocks.ts:41-69`). When any input specifies `customId` or a parent link, `withPushWriteLocks` acquires `customIdLock` first (`:48-50`), then locks the target queue shard plus any other shard owning a live queued or terminal DLQ custom-ID generation (or parent) in ascending shard order (`:53-56`), revalidating the required shard set after acquisition (`:58-60`). Cross-queue live lookup and terminal retirement therefore never mutate or inspect shard-private state unlocked, and cannot invert lock order. The `customIdMap` write, unique-key registration, queue insertion, indexes and counters are published together only after the required storage admission succeeds.

Lock order follows the global hierarchy (`jobIndex` → `completedJobs` → `shards[N]`); the unique-key registry is private state of the held shard, so no extra lock is needed. See [Concurrency & Locking](./concurrency-and-locking.md).

The PostgreSQL engine uses the database-authoritative equivalent. Admission
locks custom-ID and unique-key identities in canonical order before inspecting
the current generation. A replacement that discovers a different owner after
the unique-key lock probes that owner's dependency identity without waiting: it
returns the existing generation as a duplicate when concurrent dependency
admission owns the identity, and otherwise rejects replacement while a committed
live consumer exists. This prevents a replace/delete race without introducing a
row-lock-to-advisory-lock deadlock. See
[PostgreSQL 16–18 Multi-Broker Persistence](./postgres-multibroker.md).

Lifecycle / release:

- On successful ack and on terminal fail, `Shard.releaseJobResources(queue, uniqueKey, groupId, ownerId)` releases the key only if the terminating generation still owns it. The default-reject path intentionally holds the key for active jobs until ack.
- `ack`/terminal-failure paths also delete the `customId` mapping (`ack/completion.ts:43`, `ack/failure.ts:28,113`, `ackHelpers.ts:223-225`).
- `cancelJob` releases the key owner-safely whether the job is in the queue, `waitingChildren`, or `waitingDeps`.
- Explicit release also calls `SqliteStorage.clearJobUniqueKey(ownerId)`, so a restart cannot rehydrate a key that the client already removed.

## Edge Cases & Failure Modes

- **TTL semantics:** `ttl` undefined ⇒ `expiresAt = null` ⇒ never expires (`calculateExpiration`, `deduplication.ts:56`). Expiry is lazy on read plus a periodic sweep.
- **Active / waiting-children custom IDs require retained local ownership:** on
  a `customIdMap` hit, `handleCustomId` checks `!completedJobs.has(id)` plus the
  queue/processing location and returns the existing job/id without insertion.
  After eviction, those live checks are skipped. SQLite's upsert does not turn
  that miss into uniqueness rejection. This is a correctness limitation to
  investigate with a failing public-path regression, not supported live-job
  replacement semantics. No evicted-live-ID runtime reproduction is claimed here.
- **Custom-id reuse after completion (#92):** completed rows survive on disk; the reuse path detects them (`customId.ts:88-93`) and retires their in-memory/durable entries (`customId.ts:128-132`) so the recycled id does not falsely report `completed` or collide on the PK at flush.
- **Custom-id reuse after DLQ:** a terminal DLQ generation is retired from SQLite in the same transaction that inserts the replacement jobs row (durable or not), and then from the owning shard, `jobIndex` and its O(1) counter. Both `PUSH` and `PUSHB` share this path, so the deterministic id has exactly one observable generation and the old entry cannot keep `failed` inflated or reappear after restart.
- **Orphan-row reconciliation via upsert:** a durable `jobs` row can outlive its in-memory tracking when the legacy fire-and-forget `obliterate()` races an in-flight durable insert, or when a write-buffer flush is reordered relative to that insert. (`obliterateAsync()` is the authoritative ordered API for new code.) The `customIdMap` / `jobIndex` entries may be cleared while the row survives. A later re-add of the same custom id finds no mapping → reuse path → insert. To stop the recycled id colliding on the PK (`UNIQUE constraint failed: jobs.id`), **both** insert statements use `ON CONFLICT(id) DO UPDATE` (upsert): the orphan row is overwritten in place at insert time. Both the single-row `insertJob` (`statements.ts:43-80`) and batch insert (`batchInsert.ts:63-90,135-140`) explicitly bind all 38 columns (including the 6 execution columns `started_at`, `completed_at`, `progress`, `progress_msg`, `last_heartbeat`, and `stacktrace`), and `DO UPDATE SET` overwrites all non-id columns from `excluded.*`: fresh admissions bind fresh `NULL`/`0` execution values, while delayed `WriteBuffer` retries bind the job's current lifecycle values, so an orphan row can never retain stale `progress=100`, `completed_at`, or `stacktrace` from a prior life. A brand-new id is a plain INSERT with **zero** extra cost, so the customId hot path is not taxed. In the buffered batch path this also prevents one collision from failing the whole flush and dropping every innocent job batched in the same window (`reportLostJobs`). `jobs` has no foreign keys; its completion-count triggers intentionally observe the `DO UPDATE` state/queue transition, while avoiding `REPLACE`'s separate DELETE+INSERT lifecycle. Covered by `test/repro-idem-active-readd.test.ts`.
- **Recycled-id timeout marker (#33/#75):** stale `timedOutJobs` entries are cleared on reuse so the new job's stall-retry recovery is not silently dropped (`src/application/operations/customId.ts:151-155`).
- **`extend` with vanished owner:** throws `Duplicate unique_key (extended TTL)` rather than silently inserting (`src/application/operations/pushDeduplication.ts:80-91`).
- **Restart rehydration:** `recoverPendingJobs` re-populates `customIdMap` for pending jobs and re-registers unique keys via `registerUniqueKeyWithTtl(..., job.deduplicationTtl ?? undefined)` (`background/recovery/pending.ts`). `recoverCompletedJobs` deliberately does **not** add completed jobs to `customIdMap`, avoiding LRU eviction of pending mappings (`background/recovery/restore.ts`); custom-id collisions against completed jobs are caught by the storage fallback in `handleCustomId`.
- **Replace durability:** after a successful replacement (durable or not) the
  retired id resolves as unknown and cannot be restored by recovery. A restart
  sees only the final payload, including when multiple same-key replacements
  arrived in one batch.
- **Crash right after a buffered retirement:** previously a non-durable
  re-add of a terminal custom id, or a non-durable `replace`, committed the
  retirement on its own and buffered the successor, so a crash inside the
  10 ms flush window left neither generation on disk. The retirement and the
  successor row now always share one transaction (`PUSH`, `PUSHB`, dedup
  replacement and active-key transfer). Covered by
  `test/repro-custom-id-retire-not-atomic.test.ts`,
  `test/repro-custom-id-retire-bulk-active.test.ts` and
  `test/sqlite-buffered-retirement.test.ts`.
- **Active replacement durability:** the active row remains recoverable but no
  longer persists the deduplication key. The successor row and ownership transfer
  are committed together (also without `durable`), so restart before the predecessor acknowledgement
  restores the successor as the only key owner.
- **Dependent owners cannot be replaced:** a replacement throws
  `Cannot replace deduplicated job <id> because live jobs depend on it` while a
  live job consumes that id. The owner, incoming custom-id reservation and
  dependency topology remain unchanged; use an explicit flow migration instead
  of replacing a dependency node.
- **PostgreSQL custom-ID generations:** reusing a terminal custom ID retires its
  prior completion proof before the new row becomes visible. Serial batch and
  flow admission retire the complete planned ID set first, so a reverse-order
  child binds to the new parent generation rather than a stale tombstone.
- **Post-commit cleanup errors:** releasing obsolete dependency-completion pins
  happens after the replacement commit. If that cleanup fails, the accepted
  single job or batch prefix is still persisted, counted, announced and
  notified before the cleanup error is surfaced; a cleanup exception cannot
  leave committed jobs invisible to accounting.
- **Memory bounds:** ordinary memory/SQLite `customIdMap` is an `LRUMap` capped
  at `QueueManagerConfig.maxCustomIds` (default `50_000` in
  `application/types/config.ts`; initialized in `queue-manager/state.ts`).
  Eviction is not live-job-aware; after it, a re-add is not guaranteed to
  preserve the original generation. This is not repaired by SQLite's primary
  key or durable admission. Only the low-level QueueManager config exposes the
  cap: no Queue/Worker option, typed standalone-server field, CLI flag or env
  setting does. PostgreSQL checks locked database identity independently.
  Atomic flow creation separately checks `jobIndex`/SQLite rows or PostgreSQL
  `rejectExisting`, rejecting existing IDs; ordinary adds retain their own limit.
  Unique-key registries are separately swept every cleanup tick and force-trimmed
  by half above 1000 per-queue entries; that can also end suppression early.
- **Debounce is metadata-only (gotcha):** `debounce` sets
  `job.debounceId`/`job.debounceTtl` (`operations/add/single.ts:74-75`,
  `operations/add/bulk.ts:73-74`, `domain/job/create.ts:107-108`) but does **not**
  populate `uniqueKey`, so it does not itself suppress pushes;
  `handleDeduplication` returns early when `uniqueKey` is falsy. BullMQ-style
  debounce behavior requires `deduplication` with `extend: true` (in
  `DedupDebounceMerger`, `dedupDebounce.ts:21-40`, `deduplication` forwards the
  configured `extend` and `replace` flags unchanged, while `debounce` sets only
  the metadata-only `opts.debounce` fields).
- **Stale-generation protection:** queue-level release resolves the current owner before deleting the key; job-level release compares the requested job id to that owner. If a replacement generation has acquired the same key, an old `Job` returns `false` and cannot clear either the in-memory registry or the replacement row's `unique_key` value.
- **Obliterate:** `Shard` clears the per-queue unique-key registry (`uniqueKeyManager.clearQueue`, `domain/queue/shard/lifecycle.ts`) and `QueueManagerControl.obliterate` removes the queue's owned custom-id mappings (`queue-manager/control.ts`).
- **Cron overlap:** `preventOverlap` derives the unique key `cron:<name>` (`src/domain/types/cron.ts:142`); `removeOrphanedCronJob` releases it for stale waiting jobs on re-upsert (`queue-manager/services.ts`).

## Configuration

| Option / Env                                                        | Default                | Effect                                                       |
| ------------------------------------------------------------------- | ---------------------- | ------------------------------------------------------------ |
| `maxCustomIds` (QueueManager config, `application/types/config.ts`) | `50_000`               | LRU cap for `customIdMap`                                    |
| per-queue unique-key trim threshold (`cleanupTasks.ts:116`)         | `1000`                 | force half-trim above this size                              |
| `JobOptions.jobId`                                                  | -                      | custom idempotency id                                        |
| `JobOptions.deduplication.{id,ttl,extend,replace}`                  | `ttl` none / no expiry | unique-key dedup + strategy                                  |
| `Bunqueue` `deduplication.ttl` (`dedupDebounce.ts:28`)              | `3600000` ms           | default dedup TTL for auto-injected keys                     |
| `JobOptions.debounce.{id,ttl}`                                      | -                      | persisted debounce metadata (no push suppression on its own) |

No dedicated environment variables; the unique-key cleanup runs on the shared cleanup task (~10s; see [Background Tasks](./background-tasks.md)).

## Related Docs

- [Core Queue Engine](./core-queue-engine.md)
- [Job Lifecycle](./job-lifecycle.md)
- [Job Queries & Queue Control](./job-queries-and-control.md)
- [Scheduler & Cron](./scheduler-and-cron.md)
- [Background Tasks](./background-tasks.md)
- [Persistence](./persistence.md)
- [Store-and-Forward & BullMQ Compatibility](./store-and-forward.md)
- [Simple Mode (Bunqueue all-in-one)](./simple-mode.md)
- [Concurrency & Locking](./concurrency-and-locking.md)
- [Architecture](../architecture.md)
- [Data Model](../data-model.md)
