# Data Structures (PriorityQueue, heaps, maps)

> **Category:** Engine · **Source:** `src/domain/queue/{priorityQueue,priorityHeapStorage,priorityQueueOrder,priorityQueueCounters,priorityQueueDue,temporalManager,temporalIndex,temporalChunk,jobLocation}.ts`, `src/domain/types/priorityQueue.ts`, `src/domain/job/{compactJob,compactJobMsgpack,compactJobMsgpackTables,groupFifoOrder}.ts`, `src/shared/{hash,minHeap,skipList,skipListNodes,lruMap,lruSet,boundedMap,boundedSet,ttlMap,histogram,arrays,lru}.ts`, `src/shared/types/skipList.ts`

## Purpose

Dependency-free in-memory building blocks consumed by [Core Queue Engine](./core-queue-engine.md) shards, [Scheduler & Cron](./scheduler-and-cron.md), and [Stats, Metrics & Monitoring](./stats-and-monitoring.md). They keep hot-path operations at O(log n) or better, avoid per-job wrapper allocations, and enforce hard memory caps on metadata collections. Durability belongs to [Persistence](./persistence.md); locking and state transitions belong to [Core Queue Engine](./core-queue-engine.md) and [Job Lifecycle](./job-lifecycle.md).

## Core Structures

### `IndexedPriorityQueue` (`src/domain/queue/priorityQueue.ts`)

Per-(shard, queue) ready-job 4-ary heap (`D = 4`) stored in parallel column arrays (`PriorityHeapStorage`: `jobId[]`, `priority[]`, `runAt[]`, `lifo[]`, `gen[]`, optional `groupFifoOrder[]`, plus module-level scratch `HeapEntry` adapters for custom comparators such as `GroupScheduler`) alongside a `Map<JobId, Job>` index.

- **Ordering (`comparePriorityEntries` in `priorityQueueOrder.ts`):** higher `priority` first (`b.priority - a.priority`). At equal priority, LIFO entries form a deterministic partition ahead of FIFO entries: LIFO uses descending `jobId` (time-ordered UUIDv7); FIFO uses earlier `runAt`, then ascending `jobId`. This makes mixed FIFO/LIFO comparisons total and transitive.
- **Operations:** `push`, `updatePriority`, `updateRunAt` in O(log₄ n); `find`, `has`, `remove` in O(1); `pop`, `peek`, `values`, `forEachJob` (zero-copy iteration), `clear`, `getStaleRatio`, `needsCompaction(threshold = 0.2)`, `compact`.
- **Lazy invalidation:** default queues (`!trackAllGenerations`) store generation `0` on fresh inserts without allocating `genOverride` or `staleCounts`. `remove()` increments `staleCounts[id]` and deletes `genOverride[id]`; `updatePriority`, `updateRunAt`, or re-pushing an ID with live stale slots bumps `genOverride`. Custom-comparator heaps (`trackAllGenerations = true`) assign a monotonic generation per insert and delete `genOverride[id]` on `pop`/`remove`. `pop`/`peek` discard mismatched top slots. Background cleanup compacts at `getStaleRatio() > 0.2` (and calls `shard.compactSecondaryQueues(0.2)`); stats snapshots compact at `> 0.1`.
- **Incremental counts (`PriorityQueueCounters` in `priorityQueueCounters.ts`):** lazily built on first `countStatesAt(now)` or `countsPerPriority()` call and updated incrementally thereafter. Classifies jobs as delayed (`runAt > now`), prioritized (`priority > 0`), or waiting. Future jobs sit in a `runAt` min-heap holding only `(jobId, runAt)` (never the `Job` reference), compacted once heap size exceeds `2 * highWater + 1024`. Backward clock jumps or `NaN` fall back to a full scan.
- **Idle-pull shortcut (`DueTracker` in `priorityQueueDue.ts`, shard queues with `trackDue`):** after a pull scan finds no due job (`markExhausted()`), `idleRunAt(now)` builds two ID-only min-heaps: earliest due time (`min(runAt, createdAt + ttl)`) and `runAt`. If nothing is due at `now`, it returns the earliest `runAt` (or `null`) without scanning; otherwise it returns `undefined` and the full scan runs. `pop()` drops the tracker; `NaN` due times always count as due.
- **Caller invariant:** never mutate `runAt`, `priority`, `ttl`, or `createdAt` on a queued `Job` in place. Always use `updateRunAt` / `updatePriority` or remove and re-push.

### `TemporalManager` & `TemporalIndex` (`temporalManager.ts`, `temporalIndex.ts`, `temporalChunk.ts`)

- **`TemporalIndex`** stores per-queue sorted 128-entry chunks (`Float64Array` timestamps + `JobId[]`) ordered by `(createdAt, jobId)`. Monotonic appends are O(1); out-of-order inserts split 64/64 in O(log(q/128)). A `head` cursor compacts lazily when `head >= 64 && head * 2 >= chunks.length`. A reverse `Map<JobId, TemporalChunk | TemporalChunk[]>` gives O(1) chunk lookup on `remove(jobId)` (when one ID appears at multiple timestamps, `remove` deletes its earliest entry). `getOldJobs(queue, thresholdMs, limit)` scans head chunks until `ts > threshold`. `cleanOrphaned(validJobIds)` accepts any `{ has(jobId): boolean }` predicate.
- **Delayed tracking (`TemporalManager`):** keeps `delayedJobIds: Set`, `delayedHeap: MinHeap<{ jobId, runAt }>`, and `delayedRunAt: Map<JobId, number>` in sync. `refreshDelayed(now)` pops due entries and verifies `delayedRunAt` to ignore stale entries. Lazy compaction clears the heap when empty and rebuilds with `MinHeap.buildFrom()` once `stale >= 256 && stale >= live`.

### `CompactJob` & `JobLocation` Flyweights (`compactJob.ts`, `compactJobMsgpack.ts`, `jobLocation.ts`)

- **`createCompactJob(...)`** stores hot scheduling fields (`id`, `queue`, `name`, `_data`, `_rawData`, `createdAt`, `runAt`, `startedAt`, `completedAt`, `attempts`, `lastHeartbeat`, `priority`) inline (avoiding a `StructureID` transition when `completedAt` is stamped on ACK), inherits `COMPACT_JOB_PROTOTYPE_DEFAULTS` (`constants.ts`, sharing frozen `EMPTY_JOB_IDS` / `EMPTY_TAGS`), keeps the initial timeline entry inline as `(code, timestamp)` until `job.timeline` is accessed, and unboxes `RawMsgpackData` into `_rawData` with a lazy `data` getter/setter. Accessing `job.data` decodes once and immediately clears `_rawData = undefined` (preventing double RAM and stale bytes after in-place mutation); assigning `job.data` likewise clears `_rawData`. `rawJobDataBytes(job)` exposes untouched `_rawData` for zero-re-encode SQLite inserts (`batchInsert.ts`, `jobLifecycle.ts`).
- **`CompactJob[MSGPACK_ENCODE]`** (`compactJobMsgpack.ts` + pre-encoded blocks in `compactJobMsgpackTables.ts`) writes standard MessagePack directly into the encoder slab — emitting `_rawData` via `writeRaw` when untouched and staying byte-for-byte identical to `toJSON()` without allocating a 47-field object or materializing `_tl`. `toJSON()` and `materializeJob(job)` produce a plain 47-field `Job` without internal `_tl*` or `_rawData` fields. `groupFifoOrder` is stored out-of-line in a `WeakMap<object, bigint>` (`src/domain/job/groupFifoOrder.ts`) rather than as an own property, and `cloneJob(job, overrides)` (`src/domain/job/compactJob.ts`) constructs `new CompactJob(...)` when cloning a `CompactJob` (preserving prototype defaults, untouched `_rawData`, and copying `groupFifoOrder` via `copyGroupFifoOrder`), eliminating JSC Butterfly spill for grouped, tagged, and weighted jobs. Public `createJob(...)` returns a plain 47-own-field `Job`.
- **`queueJobLocation(shardIdx, queueName)` / `dlqJobLocation(queueName)`** return bounded (16,384-entry cap) frozen flyweights for `jobIndex`. `processing` locations are never interned because per-delivery object identity fences stale disconnects and orphan sweeps.

### Generic & Bounded Shared Containers (`src/shared/`)

| Structure | Behavior & Key Invariants |
| --- | --- |
| `MinHeap<T>` | 4-ary min-heap (`push`, `pop`, `peek`, `buildFrom` O(n), `removeWhere` O(n)). Backs `TemporalManager`, `PriorityQueueCounters`, `DueTracker`, `JobTimeoutScheduler`, `TTLMap`, `CronScheduler`. |
| `SkipList<T>` | Probabilistic sorted set/multiset (`maxLevel = 16`, `probability = 0.5`, optional `equals`). O(1) tail append via `tails[]`; range queries via `rangeUntil`, `takeWhile`, `values`. |
| `LRUMap<K,V>` / `LRUSet<T>` | Doubly-linked O(1) `get`/`set` with move-to-front; tail eviction with optional `onEvict`; oldest-to-newest iteration (`MapLike` / `SetLike`). `LRUSet` is exported/tested without current `src/` call sites. |
| `BoundedMap<K,V>` / `BoundedSet<T>` | FIFO batch eviction (`max(1, floor(maxSize * 0.1))` oldest entries per overflow), no recency tracking. |
| `TTLMap<K,V>` | Per-key TTL with lazy expiry on `get`/`has` (`has` preserves stored `undefined`), `MinHeap` expiry cleanup on `setInterval` (`cleanupIntervalMs = 60_000`), heap compaction at `stale / heap > 0.5 && heap >= 100`. **Must call `stop()`** to avoid leaking the interval. Exported/tested without current `src/` call sites. |
| `DependencyCompletionTracker` | Exact one-at-a-time head-indexed FIFO with per-occurrence tokens (amortized O(1), immune to stale-slot eviction) plus a pinned `Set` for live IDs referenced by `waitingDeps`. |
| `Histogram` | Fixed ascending buckets (`DEFAULT_BUCKETS = [0.1, 0.5, 1, 2.5, 5, 10, 25, 50, 100, 250, 500, 1000, 2500, 5000, 10000]` ms) + `+Inf`. O(log b) `observe`; cumulative counts computed on read (`percentile` returns `0` when empty and clamps to largest finite bucket; `toPrometheus` applies `outputScale`, e.g., `0.001` for seconds in `LatencyTracker`). |
| `arrays.ts` | `appendAll(target, items)`, `minOf(values)`, `maxOf(values)` — safe for >100k elements without spread `RangeError`. |
| `hash.ts` | 32-bit FNV-1a (`fnv1a`), power-of-2 shard routing (`SHARD_COUNT`, `SHARD_MASK`), and bounded `shardIndex(queue)` cache (`MAX_SHARD_CACHE_SIZE = 4096`, clearing on overflow; `getShardCacheSize()` for diagnostics) avoiding repeated string hashing on hot queue lookups. |

## Concurrency & Memory Caps

These structures are **not internally synchronized**. Callers must hold the appropriate lock in hierarchy `jobIndex → completedJobs → shards[N] → processingShards[N]` (see [Concurrency & Locking](./concurrency-and-locking.md)). Default caps from `DEFAULT_CONFIG` (`src/application/types/config.ts`):

| Consumer Collection | Container | Default Cap |
| --- | --- | --- |
| `completedJobs`, `completedJobsData`, `timedOutJobs`, `retiredTimeoutLeaseTokens`, `retiredCronLeaseTokens` | `BoundedSet` / `BoundedMap` | `maxCompletedJobs = 50_000` |
| `depCompletions` (recent / pinned) | `DependencyCompletionTracker` | `50_000` recent + live `waitingDeps` refs |
| `jobResults`, `jobLogs` | `LRUMap` | `maxJobResults = 10_000`, `maxJobLogs = 10_000` |
| `removedResults` (memory-only `removeOnComplete` results) | `RemovedResults` (ring + TTL) | `maxRemovedResults = 1_000`, 60 s TTL |
| `customIdMap`, `perQueueMetrics` | `LRUMap` | `maxCustomIds = 50_000` |

## Related Docs

- [Core Queue Engine](./core-queue-engine.md) · [Job Lifecycle](./job-lifecycle.md) · [Concurrency & Locking](./concurrency-and-locking.md) · [Background Tasks](./background-tasks.md) · [Stats & Monitoring](./stats-and-monitoring.md) · [Data Model](../data-model.md)
