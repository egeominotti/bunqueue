# Data Structures (PriorityQueue, heaps, maps)

> **Category:** Engine · **Source:** `src/domain/queue/priorityQueue.ts`, `src/domain/queue/priorityHeapStorage.ts`, `src/domain/queue/priorityQueueOrder.ts`, `src/domain/queue/priorityQueueCounters.ts`, `src/domain/queue/priorityQueueDue.ts`, `src/domain/types/priorityQueue.ts`, `src/domain/queue/temporalManager.ts`, `src/domain/queue/temporalIndex.ts`, `src/domain/queue/temporalChunk.ts`, `src/domain/queue/jobLocation.ts`, `src/domain/job/compactJob.ts`, `src/shared/minHeap.ts`, `src/shared/skipList.ts`, `src/shared/skipListNodes.ts`, `src/shared/types/skipList.ts`, `src/shared/lruMap.ts`, `src/shared/lruSet.ts`, `src/shared/boundedMap.ts`, `src/shared/boundedSet.ts`, `src/shared/ttlMap.ts`, `src/shared/histogram.ts`, `src/shared/arrays.ts`, `src/shared/lru.ts`

## Purpose

This module provides the in-memory data structures the engine is built on: a parallel-array indexed 4-ary priority heap for ready jobs, a sorted chunked temporal index + delayed min-heap for cleanup/delay ordering, compact internal `Job` records (`CompactJob`) and frozen `JobLocation` flyweights for queue/DLQ index entries, and a family of bounded/LRU/TTL containers used for memory-capped metadata (results, custom IDs, logs, completed-job tracking). These are generic, dependency-free building blocks (no SQLite, no I/O) consumed by [Core Queue Engine](./core-queue-engine.md) shards, the [Scheduler & Cron](./scheduler-and-cron.md), and [Stats, Metrics & Monitoring](./stats-and-monitoring.md). They exist to keep hot-path operations at O(log n) or better while minimizing per-job heap allocations and enforcing hard memory bounds on every unbounded collection.

## Responsibilities & Scope

Owns:

- `IndexedPriorityQueue` + `PriorityHeapStorage`: the per-(shard, queue) ready-job ordering and O(1) lookup-by-id index, backed by parallel column arrays (`jobId[]`, `priority[]`, `runAt[]`, `lifo[]`, `gen[]`, plus optional `groupFifoOrder[]` and module-level scratch `HeapEntry` adapters for custom comparators) to eliminate per-job wrapper objects and `BigInt` allocations.
- `TemporalManager`: the `createdAt`-ordered cleanup index and the `runAt`-ordered delayed-job tracker (min-heap + sets).
- `TemporalIndex` + `temporalChunk.ts`: per-queue sorted 128-entry chunks (`Float64Array` timestamps + `JobId[]` with head-cursor compaction) plus a reverse job-ID chunk map for queue-local range scans and direct removal.
- `CompactJob` (`src/domain/job/compactJob.ts`): compact internal `Job` record keeping hot scheduling fields in inline slots, default optional fields on the prototype, and the initial timeline entry inline without array allocation until accessed or serialized (`toJSON()`/`materializeJob()`).
- `queueJobLocation` / `dlqJobLocation` (`src/domain/queue/jobLocation.ts`): bounded frozen flyweight `JobLocation` instances for queued and DLQ jobs (never used for `processing`, which requires per-delivery identity).
- `MinHeap<T>`: generic 4-ary min-heap used by `TemporalManager`, `PriorityQueueCounters`, `DueTracker`, `JobTimeoutScheduler`, `TTLMap`, and `CronScheduler`.
- `SkipList<T>`: generic probabilistic sorted multiset/set with range queries.
- `LRUMap` / `LRUSet` / `BoundedMap` / `BoundedSet` / `TTLMap`: eviction-bounded containers.
- `Histogram`: fixed-bucket latency histogram for Prometheus output.

Does NOT own:

- Shard locking, job state transitions, or which job to pull (see [Core Queue Engine](./core-queue-engine.md) and [Job Lifecycle](./job-lifecycle.md)).
- Persistence of any of these structures; they are pure in-memory. Durability is [Persistence](./persistence.md).
- Cron scheduling logic (only lends `MinHeap` to it); see [Scheduler & Cron](./scheduler-and-cron.md).
- Unique-key/dedup semantics (see [Deduplication & Unique Jobs](./deduplication-and-unique.md)).

## Dependencies

Internal:

- `IndexedPriorityQueue` and `TemporalManager` depend only on `src/domain/types/job` (`Job`, `JobId`).
- `TemporalManager` depends on `MinHeap` and `TemporalIndex`; `TemporalIndex` depends on `temporalChunk.ts` (`Float64Array` chunks).
- `TTLMap` depends on `MinHeap`.
- `BoundedMap` reuses the `MapLike` interface from `lruMap`; `BoundedSet` reuses `SetLike` from `lruSet`.
- `src/shared/lru.ts` is the barrel re-exporting `LRUMap`, `LRUSet`, `BoundedMap`, `BoundedSet`, `TTLMap`.

External/runtime: none beyond standard JS `Map`/`Set`, `Math.random` (skip-list level promotion), `setInterval` (`TTLMap` cleanup), and `Float64Array` (`Histogram` bucket counts). Zero third-party dependencies.

## Public Interface

### `IndexedPriorityQueue` (`src/domain/queue/priorityQueue.ts`)

Backed by a 4-ary heap (`D = 4`) stored in parallel column arrays (`PriorityHeapStorage`, `src/domain/queue/priorityHeapStorage.ts`: `jobId: JobId[]`, `priority: number[]`, `runAt: number[]`, `lifo: number[]`, `gen: number[]`, optional `groupFifoOrder`, using module-level scratch `HeapEntry` adapters when a custom comparator such as `GroupScheduler`'s is supplied) plus a direct `Map<JobId, Job>` index, a lazy sparse `genOverride` map, and lazy per-ID `staleCounts` tracking on default queues. This eliminates per-job `HeapEntry`, `IndexedJob`, and `BigInt` allocations while preserving identical ordering, bounded memory under `remove()` churn, lazy-deletion `getStaleRatio()`, and `compact()` behavior.

- `get size: number`, `get isEmpty: boolean`
- `push(job: Job): void`: O(log₄ n)
- `pop(): Job | null`: pops highest-priority job, skipping stale heap entries
- `peek(): Job | null`
- `find(jobId: JobId): Job | null`: O(1)
- `has(jobId: JobId): boolean`: O(1)
- `remove(jobId: JobId): Job | null`: O(1); deletes from index only, heap entry left stale
- `updatePriority(jobId, newPriority, newLifo?): boolean`: O(log n)
- `updateRunAt(jobId, newRunAt): boolean`: O(log n)
- `values(): Job[]`, `forEachJob(visit): void` (same order as `values()`, no array copies), `clear(): void`
- `getStaleRatio(): number`, `needsCompaction(threshold = 0.2): boolean`, `compact(): void`
- `countStatesAt(now): { waiting, prioritized, delayed }`: incremental after the first call (see below)
- `countsPerPriority(): ReadonlyMap<number, number>`: live jobs per priority, incremental
- `idleRunAt(now): number | null | undefined` and `markExhausted(): void`: idle-pull shortcut for shard queues (see below)

**Incremental counts** (`priorityQueueCounters.ts`). The first `countStatesAt` or
`countsPerPriority` call builds a `PriorityQueueCounters` from the index; every
insert, removal and update keeps it current. A job is delayed when `runAt > now`,
otherwise prioritized when `priority > 0`, otherwise waiting: the same rule as a
full scan. Jobs still in the future sit in a runAt min-heap and are counted as due
when a read reaches their run time. A read whose `now` is earlier than the previous
one (clock moved backwards), or a NaN `now`, falls back to a full scan. A job whose
`runAt` is already past at insert time is counted as due at once (the clock
advances to that time), so only future jobs enter the heap. Heap entries hold the
job id and run time only, never the job, so a removed job is not kept alive; stale
entries are dropped when they surface, and the heap is compacted when it exceeds
`2 * highWater + 1024` (`priorityQueueCounters.ts:68`).

**Idle-pull shortcut** (`priorityQueueDue.ts`, shard queues only: constructor
flag `trackDue`). After a pull scan visits every job and finds none due
(`markExhausted`), the next `idleRunAt(now)` builds a `DueTracker`: a min-heap of
each job's earliest due time (`min(runAt, createdAt + ttl)`, a lower bound of both
readiness and TTL expiry) and a min-heap of `runAt`. When nothing can be due at
`now`, it returns the earliest `runAt` (or `null`), which is exactly what a full
scan would report after parking every job; otherwise it returns `undefined` and the
scan runs as before. `pop()` drops the tracker, so queues with ready jobs pay
nothing; a NaN due time counts as always due. Entries hold job ids only and are
live while the job is queued with the same time.

**Rule for callers:** a queued `Job` must not be mutated in place (`runAt`,
`priority`, `ttl`, `createdAt`). The counts and the idle tracker record these
values when the job is inserted; change them through `updateRunAt` /
`updatePriority`, or remove the job and push it again (all current code paths do).

### `TemporalManager` (`src/domain/queue/temporalManager.ts`)

- `addToIndex(createdAt, jobId, queue): void`: O(log n)
- `getOldJobs(queue, thresholdMs, limit): Array<{ jobId, createdAt }>`: O(log n + k)
- `removeFromIndex(jobId): void`, `clearIndexForQueue(queue): void`
- `cleanOrphaned(validJobIds: { has(jobId): boolean }): number`: accepts a `Set` or any membership predicate
- `isDelayed(jobId): boolean`, `addDelayed(jobId, runAt): void`, `removeDelayed(jobId): boolean`
- `refreshDelayed(now: number): number`: O(k), returns count that became ready
- `get indexSize`, `get delayedCount`, `clearDelayed()`, `clear()`, `getSizes()`
- Exported type: `interface TemporalEntry { createdAt: number; jobId: JobId; queue: string }`

### `TemporalIndex` (`src/domain/queue/temporalIndex.ts`)

- `add(createdAt, jobId, queue): void`: O(1) for monotonic timestamps (appends to the tail 128-entry chunk), O(log(q/128)) for out-of-order timestamps with 64/64 chunk splitting
- `getOldJobs(queue, threshold, limit): Array<{ jobId, createdAt }>`: linear scan across queue head chunks stopping at `ts > threshold`
- `remove(jobId): void`: direct reverse lookup to the owning chunk(s) (`TemporalChunk | TemporalChunk[]`) plus intra-chunk shift and amortized O(1) head-cursor compaction
- `clearQueue(queue): void`, `cleanOrphaned(validJobIds): number`, `clear(): void`
- `get size: number`

### `CompactJob` & `JobLocation` Flyweights (`src/domain/job/compactJob.ts`, `src/domain/queue/jobLocation.ts`)

- `createCompactJob(...)` (`src/domain/job/create.ts`) constructs internal `CompactJob` instances for in-memory queue storage (`push`, `pushBatch`, `flowPush`): hot scheduling fields (`id`, `queue`, `name`, `data`, `createdAt`, `runAt`, `startedAt`, `attempts`, `lastHeartbeat`, `priority`) occupy inline slots, unchanged optional defaults inherit from `CompactJob.prototype` (sharing frozen `EMPTY_JOB_IDS` / `EMPTY_TAGS`), and the initial timeline transition is stored as `(code, timestamp)` inline until `job.timeline` is read. `toJSON()` and `materializeJob(job)` materialize the full 47-field plain `Job` for JSON, MessagePack (`msgpackr`), and query responses without exposing internal `_tl*` fields; `cloneJob(job, overrides)` shallow-clones while preserving prototype defaults. Public `createJob(...)` continues returning a standard 47-own-field plain `Job` safe for arbitrary object spreads.
- `queueJobLocation(shardIdx, queueName)` and `dlqJobLocation(queueName)` return bounded (16,384-entry cap) frozen flyweight `JobLocation` records for `jobIndex`. `type: 'processing'` locations are never interned because `clientOwnership.ts` and `cleanupTasks.ts` use fresh per-delivery object identity to fence stale disconnects and orphan sweeps.

### `MinHeap<T>` (`src/shared/minHeap.ts`)

- `constructor(compare: (a: T, b: T) => number)`
- `get size`, `get isEmpty`, `push(item)`, `pop(): T | undefined`, `peek(): T | undefined`
- `clear()`, `toArray(): T[]`, `buildFrom(items: T[])`: O(n) heapify; `removeWhere(predicate): T | undefined`: O(n)

### `SkipList<T>` (`src/shared/skipList.ts`)

- `constructor(compare, maxLevel = 16, probability = 0.5, equals?)`
- `insert(value): boolean`, `delete(value): boolean`, `deleteWhere(predicate): T | null`
- `find(value): T | null`, `has(value): boolean`, `first(): T | null`, `shift(): T | null`
- `rangeUntil(maxValue, limit?): T[]`: O(log n + k); `takeWhile(predicate, limit?): T[]`
- Insert of a value strictly greater than the current maximum is O(1): it links behind each level's tail (`tails[]`) instead of searching; the predecessor array is reused across calls
- `values(): Generator<T>`, `toArray(): T[]`, `clear()`, `removeAll(predicate): T[]`
- `get size`, `get isEmpty`

### Eviction-bounded containers (`src/shared/`)

- `LRUMap<K,V>` implements `MapLike<K,V>`; `constructor(maxSize, onEvict?)`; doubly-linked list, O(1) `get`/`set` with move-to-front; evicts tail (least recent).
- `LRUSet<T>` implements `SetLike<T>`; same eviction model for membership.
- `BoundedMap<K,V>` / `BoundedSet<T>`: FIFO batch eviction, no recency tracking; `evictBatchSize = max(1, floor(maxSize * 0.1))`.
- `TTLMap<K,V>`: `constructor(ttlMs, cleanupIntervalMs = 60_000)`; `set(key, value, ttlMs?)`, `get`, `has`, `delete`, `clear`, `stop()`; exposes `heapSize`, `staleEntryCount`. **Must call `stop()`** to clear the cleanup interval.
- `MapLike<K,V>` and `SetLike<T>` interfaces are exported for substitutability.

### `Histogram` (`src/shared/histogram.ts`)

- `constructor(buckets = DEFAULT_BUCKETS)`: buckets sorted ascending, `+Inf` bucket appended.
- `observe(value): void`: O(log b) bucket find + one increment (cumulative counts are summed on read)
- `getSum()`, `getCount()`, `percentile(p)`, `toPrometheus(name, help, outputScale = 1): string`, `reset()`

This module exposes no TCP commands, HTTP endpoints, CLI commands, or events directly; it is consumed by higher layers that do.

## Data Models

`Job` (`src/domain/types/jobs/model.ts:43`) is the payload stored in `IndexedPriorityQueue`; the ordering reads `priority` (`:48`), `lifo` (`:50`), `runAt` (`:51`), and `id` (`JobId`, a branded `string`, `:1`). Full definition in [data-model](../data-model.md).

Internal shapes:

- `HeapEntry { jobId, priority, runAt, lifo, generation: bigint, groupFifoOrder?: bigint }` (`src/domain/types/priorityQueue.ts:3-10`): lightweight metadata held in the heap array; the full `Job` lives only in the index map.
- `TemporalEntry { createdAt, jobId, queue }`: skip-list node value, ordered by `(createdAt, jobId)`.
- `DelayedEntry { jobId, runAt }`: `MinHeap` entry for delayed jobs.

## Business Logic / Control Flow

### Priority ordering (`comparePriorityEntries`, `priorityQueueOrder.ts:4`)

1. Higher `priority` first (`b.priority - a.priority`).
2. At equal priority, `lifo` entries form a deterministic partition ahead of
   FIFO entries. LIFO entries use descending `jobId` order (default IDs are
   time-ordered UUIDv7); FIFO entries use earlier `runAt` and then ascending
   `jobId`. This makes mixed FIFO/LIFO comparisons total and transitive.

### Lazy invalidation via generations (`priorityQueue.ts`)

On default queues (`!trackAllGenerations`), each `push` of a fresh job writes generation `0` in `heap.gen` without allocating `genOverride` or `staleCounts`; `remove()` increments `staleCounts[id]` and deletes any `genOverride[id]`, while `updatePriority`, `updateRunAt`, or re-pushing an ID with live stale heap slots (`staleCounts.has(id)`) allocates a bumped generation in `genOverride`. Custom-comparator heaps (`trackAllGenerations = true`, e.g., `GroupScheduler`) assign a monotonically increasing numeric generation per insert and delete `genOverride[id]` immediately on `pop`/`remove` so `genOverride.size <= jobs.size`. `pop`/`peek` compare the top heap slot's generation against `jobs.get(id)` and `genOverride?.get(id) ?? 0`; on mismatch the slot is dropped via `removeTop()` (decrementing `staleCounts[id]` on default queues) and the scan continues. Consequences:

- `remove` and updates do **not** touch the heap; they only mutate `jobs` (and `staleCounts`/`genOverride`), so the heap accumulates stale slots at the exact same `getStaleRatio()`.
- `compact()` filters out stale slots and rebuilds via O(n) `heapify`, clearing `staleCounts` (and resetting generations / clearing `genOverride` on default queues); `needsCompaction(threshold)` returns `getStaleRatio() > threshold`. Background tasks trigger this: `cleanupTasks.ts:43` uses threshold `0.2` (and calls `shard.compactSecondaryQueues(0.2)` at `:47` for `GroupScheduler` secondary heaps), `statsManager.ts:158` uses `0.1`.

One `IndexedPriorityQueue` is created lazily per queue name inside a shard
(`src/domain/queue/shard/state.ts:79-91`); `push`/`pop`/`find`/`remove` are driven
by `src/application/operations/*` (for example `pushInsert.ts:77-92` and completion
resource release at `ack/completion.ts:34-36`).

### Temporal index & delayed refresh

- `TemporalIndex` owns a `QueueChunkList` of sorted 128-entry chunks (`Float64Array` timestamps + `JobId[]`) per queue, ordered by the total key `createdAt → jobId`, with a `head` cursor that compacts lazily once `head >= 64 && head * 2 >= chunks.length`. A reverse `Map<JobId, TemporalChunk | TemporalChunk[]>` locates removals in O(1) chunk lookup without allocating per-job wrapper arrays in the common single-entry case. `getOldJobs` scans from `list.head` and stops as soon as `ts > threshold`.
- Delayed jobs are tracked in three structures kept in sync: `delayedJobIds: Set`, `delayedHeap: MinHeap<DelayedEntry>` (by `runAt`), and `delayedRunAt: Map<JobId, number>` (current `runAt`). `refreshDelayed(now)` pops due entries and verifies `delayedRunAt` to reject stale removals or old deadlines.
- Delayed removal remains lazy, but `maybeCompactDelayedHeap` bounds retained stale entries. It clears immediately when no delayed jobs remain; otherwise, once at least 256 entries are stale and stale entries are at least as numerous as live entries, it rebuilds in O(n) with `MinHeap.buildFrom()`.

### Heaps

`MinHeap` and `IndexedPriorityQueue` are both 4-ary (`D = 4`): parent at `floor((idx-1)/4)`, children at `4*idx+1 .. 4*idx+4`. 4-ary is chosen for cache locality (children contiguous, fewer levels). `bubbleDown` scans up to 4 children sequentially picking the smallest (`minHeap.ts:114`). `MinHeap` backs `TemporalManager.delayedHeap`, `PriorityQueueCounters.pending` (`priorityQueueCounters.ts:37`), `DueTracker.due`/`runAt` (`priorityQueueDue.ts:32-33`), `JobTimeoutScheduler.deadlines` (`background/timeouts.ts:69`), `TTLMap.expiryHeap` (`ttlMap.ts:42`), and `CronScheduler.cronHeap` (`src/infrastructure/scheduler/cron/runtime.ts:22-24`).

### Skip list

Probabilistic levels via `randomLevel()` (`skipList.ts:65`), `maxLevel = 16`, `probability = 0.5`. `insert` (`:73`) finds position per level, and when an `equals` fn is supplied scans the run of compare-equal nodes for a true duplicate (`:93`-`:99`), returning `false` if found. A value that compares strictly after the last node is appended behind each level's tail without a search. `delete` unlinks at each level, moves any tail pointer that referenced the node to its predecessor, then lowers `level`. Range/scan helpers (`rangeUntil`, `takeWhile`, `values`) walk level-0 forward pointers.

### Eviction containers

- `LRUMap.set` (`lruMap.ts:85`): existing key updates value + `moveToFront`; new key evicts `tail` (least recent) when `size >= maxSize`, firing `onEvict`, then `addToFront`. Iteration is tail→head (oldest→newest) to mimic native `Map` order.
- `BoundedMap`/`BoundedSet`: existing key is a fast no-op/update; at capacity, `evictBatch` removes the oldest 10% in one pass (`boundedMap.ts:44`, `boundedSet.ts:37`) to amortize iterator cost.
- `TTLMap`: `set` stamps `expiresAt = now + ttl` and pushes onto `expiryHeap`; updating an existing key increments `staleCount` and triggers `maybeCompact()` (as do `delete` and lazy expiry in `get` and `has`), bounding heap size under churn between cleanup intervals. `get` and `has` lazily evict expired keys, and `has` checks map presence directly so stored `undefined` values report `true`. `cleanup` pops the heap while `expiresAt <= now`, verifying the cache entry's `expiresAt` still matches before deleting (stale entries just decrement `staleCount`). `maybeCompact` rebuilds the heap once `staleCount / heapSize > 0.5` and `heapSize >= 100`.

### Histogram

`observe` binary-searches the bucket boundary and increments that bucket only; `percentile` and `toPrometheus` build the cumulative counts (Prometheus `le` semantics) on read. `percentile(p)` returns the first bucket whose cumulative count reaches `(p/100)*count`. `toPrometheus` emits `_bucket{le=...}`, `_sum`, `_count` lines including the `+Inf` bucket (multiplying bucket bounds and sum by `outputScale`). Consumed by `LatencyTracker` (`latencyTracker.ts:10`-`:34`) for `bunqueue_push_duration_seconds`, `bunqueue_pull_duration_seconds`, and `bunqueue_ack_duration_seconds` (observed in ms, exported in seconds via `outputScale = 0.001`).

## Concurrency & Locking

These structures are **not internally synchronized**. Bun/JS is single-threaded per event loop, and concurrency safety is provided by the caller: each `IndexedPriorityQueue`/`TemporalManager` instance lives inside a shard and is only touched while that shard's async lock is held (lock order `jobIndex → completedJobs → shards[N] → processingShards[N]`). See [Concurrency & Locking](./concurrency-and-locking.md). The only timer-driven mutation is `TTLMap`'s `setInterval` cleanup, which runs synchronously on the event loop. No leases or heartbeats live here.

## Edge Cases & Failure Modes

- **Stale heap entries (priority queue):** `remove`/`update` invalidate via generation rather than splicing, so the heap can grow beyond `size`. If `compact()` is never called the heap leaks memory; background cleanup/stats call `needsCompaction(0.2)`/`(0.1)` then `compact()` to bound it.
- **Generation overflow:** uses `bigint`, so it cannot overflow even at sustained extreme throughput.
- **Delayed-job staleness:** dead `DelayedEntry` records are rejected against `delayedRunAt` and periodically rebuilt; heap memory is therefore proportional to live delayed work plus a bounded stale threshold, not lifetime churn.
- **Same job ID at multiple timestamps:** the reverse map stores an entry array. `remove(jobId)` removes its earliest temporal entry, preserving the previous one-at-a-time semantics when tests or recovery insert multiple timestamps for one ID.
- **Queue-local clear:** `clearQueue` detaches reverse-map entries while deleting the queue skip list; `cleanOrphaned` removes every entry for IDs absent from the supplied valid set.
- **`TTLMap` interval leak:** the cleanup `setInterval` keeps the instance alive; failing to call `stop()` leaks memory (documented invariant at the top of `ttlMap.ts`).
- **Memory bounds** are enforced by capacity-constructed containers in
  `QueueManager`: `completedJobsData` (`BoundedMap`),
  `completedJobs` (`BoundedSet`), `timedOutJobs`,
  `retiredTimeoutLeaseTokens`, and `retiredCronLeaseTokens` (`BoundedMap`),
  `depCompletions` (`DependencyCompletionTracker`), and
  `jobResults`/`customIdMap`/`jobLogs`/`perQueueMetrics` (`LRUMap`). The
  completion tracker uses exact one-at-a-time FIFO eviction for recent IDs and
  a separate pinned set whose members correspond to live reverse dependency
  ownership. Its FIFO is an explicit head-indexed order with per-occurrence
  tokens: eviction is amortized O(1), and stale slots left by pin, delete, or
  same-ID reuse cannot evict a newer occurrence. Periodic compaction bounds the
  order storage without restarting an iterator over deleted `Set` slots.
- **`Histogram.percentile`** returns `0` for an empty histogram and clamps to the largest finite bucket for high percentiles; it reports bucket boundaries, not interpolated values.
- **Unused-in-`src` containers:** `LRUSet` and `TTLMap` are exported and unit-tested but currently have no production call site in `src/` (only `test/lru.test.ts`); they remain part of the public toolkit.

## Configuration

These structures take sizes as constructor arguments; defaults that bind them come from `DEFAULT_CONFIG` (`src/application/types/config.ts`):

| Collection (consumer)                                                                                       | Container                     | Default cap                                    | Source                        |
| ----------------------------------------------------------------------------------------------------------- | ----------------------------- | ---------------------------------------------- | ----------------------------- |
| `completedJobs`, `completedJobsData`, `timedOutJobs`, `retiredTimeoutLeaseTokens`, `retiredCronLeaseTokens` | `BoundedSet`/`BoundedMap`     | `maxCompletedJobs = 50_000`                    | `application/types/config.ts` |
| `depCompletions` recent tier                                                                                | `DependencyCompletionTracker` | `maxCompletedJobs = 50_000`                    | `dependencyCompletions.ts`    |
| `depCompletions` pinned tier                                                                                | `Set`                         | Live completed IDs referenced by `waitingDeps` | `dependencyCompletions.ts`    |
| `jobResults`                                                                                                | `LRUMap`                      | `maxJobResults = 10_000`                       | `application/types/config.ts` |
| `removedResults` (results of jobs removed on completion, memory only)                                       | `RemovedResults` (ring + TTL) | `maxRemovedResults = 1_000`, 60 s TTL          | `removedResults.ts`           |
| `jobLogs`                                                                                                   | `LRUMap`                      | `maxJobLogs = 10_000`                          | `application/types/config.ts` |
| `customIdMap`, `perQueueMetrics`                                                                            | `LRUMap`                      | `maxCustomIds = 50_000`                        | `application/types/config.ts` |

Other tunables: `SkipList` `maxLevel = 16`, `probability = 0.5`; `MinHeap`/`IndexedPriorityQueue` branching `D = 4`; delayed-heap compaction minimum `256` stale entries with `stale >= live`; `TTLMap` `cleanupIntervalMs = 60_000`, compaction `threshold = 0.5` / `minSize = 100`; priority-queue compaction thresholds `0.2` (cleanup) and `0.1` (stats); `Histogram` `DEFAULT_BUCKETS` `[0.1, 0.5, 1, 2.5, 5, 10, 25, 50, 100, 250, 500, 1000, 2500, 5000, 10000]` ms. No environment variables affect this module directly.

## Related Docs

- [Core Queue Engine](./core-queue-engine.md): shards that own `IndexedPriorityQueue` + `TemporalManager` instances
- [Job Lifecycle (push / pull / ack / fail)](./job-lifecycle.md): operations driving heap push/pop
- [Concurrency & Locking](./concurrency-and-locking.md): the locks protecting these non-synchronized structures
- [Background Tasks](./background-tasks.md): compaction, delayed refresh, and cleanup scheduling
- [Scheduler & Cron](./scheduler-and-cron.md): `MinHeap`-backed cron ordering
- [Stats, Metrics & Monitoring](./stats-and-monitoring.md): `Histogram`/`LatencyTracker` consumers
- [Persistence (SQLite, WriteBuffer, ReadThrough)](./persistence.md): durability layer behind these in-memory structures
- [architecture](../architecture.md) · [data-model](../data-model.md)

## Array helpers (`src/shared/arrays.ts`)

- `appendAll(target, items)`, `minOf(values)`, `maxOf(values)`: the results of
  `target.push(...items)`, `Math.min(...values)` and `Math.max(...values)` without
  spreading, which throws `RangeError` past a few hundred thousand elements.
