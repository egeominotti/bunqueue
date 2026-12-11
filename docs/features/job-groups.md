# Job Groups

> **Category:** Scheduling · **Source:** `src/domain/queue/{groupScheduler,groupSchedulerOrder,groupLimiterManager}.ts`, `src/domain/job/groupFifoOrder.ts`, `src/application/operations/pushGroupCapacity.ts`, `src/infrastructure/persistence/postgres/{groupClaims,groups,groupSchema,groupStateRetention}.ts`, `src/client/queue/operations/groups.ts`

## Purpose & Contract

Partitions a single queue into independently scheduled, rate-limited, and concurrency-capped tenant streams via `JobOptions.group: { id, priority?, maxSize? }`.

- **Precedence & ordering:** ready ungrouped jobs run before grouped jobs; grouped jobs rotate round-robin across eligible groups and run by **ascending `group.priority`** (`0` first, integer `0..2_097_151`, matching BullMQ Pro) with monotonic FIFO ties (`groupOrder` ordinal + ID tie-break). Delayed and dependency-blocked jobs remain ineligible until ready.
- **Capacity (`group.maxSize`):** atomically rejects admission when pending group depth reaches `maxSize` — including SQLite/embedded `pushJobBatch` (`validateBatchGroupCapacity` pre-simulates customId skips, dedup replacements, and cross-group replacements before shard mutation) and bypassing `AddBatcher` in `Queue.add()`.
- **Local-override model (BullMQ Pro parity):** group concurrency and fixed-window rate limits are unlimited unless the `Worker` supplies `group.concurrency` / `group.limit`. Stored `setGroupConcurrency` / `setGroupRateLimit` overrides apply only when the `Worker` supplies the corresponding default. Manual `worker.rateLimitGroup(job, duration)` installs an immediate cooldown regardless of worker defaults and returns the job to waiting.
- **Validation:** group IDs are strings or safe integers (normalized to decimal strings, `1..256` chars, no `\0`); limits, durations, concurrency, and pull defaults must be positive safe integers.

## Public API & Wire Commands

`Queue` async broker-authoritative methods (`src/client/queue/operations/groups.ts`): `getGroupJobsCount`, `getGroupsJobsCount`, `getGroupActiveCount`, `setGroupRateLimit`, `getGroupRateLimit`, `removeGroupRateLimit`, `getGroupRateLimitTtl` (`0` = available, `-2` = no window), `setGroupConcurrency`, `getGroupConcurrency`, `removeGroupConcurrency`, `pauseGroup`, `resumeGroup`, `isGroupPaused`, `getGroupJobs(groupId, start?, end?)`, `getCountsPerPriorityForGroup(groupId)`.

Worker API: `new Worker(name, processor, { group: { concurrency?, limit?: { max, duration } } })` and `worker.rateLimitGroup(job, duration)`.

TCP commands (14 total): `GetGroupJobsCount`, `GetGroupsJobsCount`, `GetGroupActiveCount`, `Set/Get/RemoveGroupRateLimit`, `GetGroupRateLimitTtl`, `Set/Get/RemoveGroupConcurrency`, `PauseGroup`, `ResumeGroup`, `IsGroupPaused`, `RateLimitGroup` (`PULL`/`PULLB` carry worker group defaults).

## Embedded & SQLite Scheduling

- **Lazy secondary index (`GroupScheduler`):** ungrouped queues allocate zero secondary state. Upon the first grouped insert, builds three structures in O(n) under the shard lock (dropped when the last grouped job leaves): an ungrouped ready heap, a delayed/TTL wake heap (`createdAt + ttl + 1` matching strict `age > ttl`), and per-group FIFO heaps linked in an O(1) circular rotation. Periodic cleanup compacts secondary heaps at > 20% stale entries (`compactSecondaryQueues(0.2)`). `peek()` lazily demotes heads if the wall clock jumps backward.
- **Monotonic FIFO ordinal:** hidden `bigint` ordinal persisted for grouped jobs in SQLite `extended_options` (ungrouped rows unchanged), preserving order across custom IDs, equal timestamps, retries, and restarts.
- **Slot ownership & persistence:** every grouped pull records its holder in `activeGroupHolders` (`activeGroups` is never cap-trimmed; see [Group slot ownership](./rate-limiting-and-concurrency.md#group-slot-ownership)). SQLite schema v36 persists overrides and pause state in `group_state` (rate windows and manual cooldowns stay in memory). Rate/concurrency override mutations commit SQLite before updating RAM; override removal runs column reset + empty-row delete in one transaction. `pauseGroup`/`resumeGroup` update shard memory then write `group_state`.

## PostgreSQL Multi-Broker Scheduling

PostgreSQL schema v20+ (`POSTGRES_SCHEMA_VERSION`) makes group order and budgets database-authoritative across brokers:
- `bunqueue_group_order_seq` (`BIGINT CACHE 1`) allocates `bunqueue_jobs.group_order` before the 1,000-row batch chunk boundary; `bunqueue_queue_state.group_sequence` tracks rotation; `bunqueue_group_state` (PK-only for HOT updates) stores overrides, pause state, manual deadlines, fixed-window state, and `last_served`; `bunqueue_jobs_group_ready_idx` indexes ready grouped claims.
- Admissions with `maxSize` take sorted group-capacity advisory locks before identity locks.
- Claims serialize queue rotation on `bunqueue_queue_state`, discover ready groups in `O(G)` index seeks via `WITH RECURSIVE` loose index scan (`ensurePostgresGroupStates`), compute per-group capacities from unexpired `active` rows in a `capacities AS MATERIALIZED` CTE, select candidates via `CROSS JOIN LATERAL` over `bunqueue_jobs_group_ready_idx` (one position per eligible group per round), and lock top rows via `FOR UPDATE OF job SKIP LOCKED` — committing rotation, budget, active transition, leases, and events in one transaction.
- `moveActiveToWait` preserves `Math.min(job.runAt, now)` (`preserveReadyRunAt`) on both SQLite and PostgreSQL so returned head jobs stay ahead of newer siblings.
- `groupStateRetention.ts` prunes inactive `bunqueue_group_state` rows only when no queued/active job, override, pause, manual cooldown, or active window remains. Startup verifies exact sequence/column/index/predicate fingerprints and repairs drift under the schema lock.

Measured trade-off: saturated-group pull improves ~73x median (0.02 ms vs 1.43 ms) with zero ungrouped regression and a small mixed-batch indexing overhead ([benchmark report](../benchmarks/job-groups-2026-08-31.md)).

## Related Docs

- [Rate Limiting & Concurrency](./rate-limiting-and-concurrency.md) · [Job Lifecycle](./job-lifecycle.md)
- [PostgreSQL 17-19 Multi-Broker](./postgres-multibroker.md) · [Protocol](../protocol.md) · [Data Model](../data-model.md)
