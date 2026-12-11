# Dead Letter Queue (DLQ)

> **Category:** Jobs · **Source:** `src/domain/queue/dlqShard.ts`, `src/application/{dlqManager,dlqRetry,completedRetry}.ts`, `src/domain/types/dlq.ts`, `src/client/queue/{dlq,dlqOps,dlqJobMethods}.ts`

## Purpose & Scope

Terminal sink for jobs that can no longer make progress (exhausted attempts, processing timeout, explicit discard, stall limit, expired lock, startup crash recovery, corrupt dependencies, or flow parent failure). Stores per-queue `DlqEntry` records (original `Job`, `FailureReason`, error, `AttemptRecord[]`, timestamps, retry schedule, expiry) with optional auto-retry and age-based auto-purge.

Delegated: deciding DLQ entry ([Job Lifecycle](./job-lifecycle.md), [Concurrency & Locking](./concurrency-and-locking.md)), SQLite `dlq` DDL ([Persistence](./persistence.md)), PG transactional DLQ ([PostgreSQL Multi-Broker](./postgres-multibroker.md)), and the 60 s maintenance timer ([Background Tasks](./background-tasks.md)).

## Interfaces & Data Model

- **`DlqShard` (`dlqShard.ts`):** per-shard storage of `DlqEntry[]`, `DlqConfig`, and `StallConfig`; FIFO `maxEntries` eviction (`add`, `restoreEntry`, `getEntries`, `getJobs`, `getFiltered`, `remove`, `removeAll`, `getAutoRetryEntries`, `getExpiredEntries`, `purgeExpired`, `clear`, `getCount`).
- **Application ops (`dlqManager.ts`, `dlqRetry.ts`, `completedRetry.ts`):** reads/stats/purge/remove, `retryDlqJob`, `retryDlqJobs`, `retryDlqByFilter`, `processAutoRetry`, and sibling `retryCompletedJobs`. Contexts require nullable `storage` and all auxiliary ownership maps (`jobIndex`, `jobResults`/`jobResultQueues`, `dependencyResults`, `customIdMap`, `jobLogs`/`jobLogQueues`) so terminal removal cleans all projections.
- **Client SDK (`Queue`):** `setDlqConfig[Async]`, `getDlqConfig[Async]`, `getDlq[Async](filter?)`, `getDlqJobsAsync(count?)`, `getDlqStats[Async]()`, `retryDlq[Async](id?)`, `retryDlqByFilter[Async](filter)`, `purgeDlq[Async]()`, `removeDlqJob[Async](id)`, `retryCompleted[Async](id?)`, `retryJobs({ state?, count?, timestamp? })`. **Note:** synchronous methods are embedded-only snapshots or TCP fire-and-forget returning `0`; use `*Async` variants over TCP. Every `Job` inside `DlqEntry` is wired with live callbacks (`dlqJobMethods.ts`).
- **Wire / HTTP:** TCP `Dlq`, `GetDlqStats`, `RetryDlq`, `PurgeDlq`, `RemoveDlqJob`, `RetryCompleted`, `GetDlqConfig`, `SetDlqConfig`; matching HTTP routes under `/queues/:queue/dlq*` and `/queues/:queue/retry-completed`. Dashboard events: `dlq:{added,retried,retry-all,purged,auto-retried,expired}`, `flow:failed`.
- **`FailureReason` (`dlq.ts`):** `explicit_fail`, `max_attempts_exceeded`, `timeout`, `stalled`, `ttl_expired` (reserved), `worker_lost` (reserved), `unknown`. SQLite `dlq` table (`id`, `job_id`, `queue`, `entry` msgpack BLOB, `entered_at`); `job_id` is **not** UNIQUE so deletion removes all matching rows.

## Lifecycle & Transition Contracts

### Entering the DLQ

Every entry path commits the DLQ row and deletes the live `jobs` row together (preventing orphan `jobs` rows that collide on retry with `UNIQUE constraint failed: jobs.id`). Explicit `discardJob` performs both writes under the shard lock so concurrent `RemoveDlqJob` cannot race a late insert.
- **Retry history:** retryable attempts accumulate in non-enumerable `DlqRetryState` (persisted in `jobs.dlq_retry_state`; cleared by assigning `undefined` rather than `delete` to preserve JSC hidden classes). Timeout failures carry `FailureReason.Timeout` through retries and recovery without contaminating later ordinary failures.
- **Flow children & parents:** stall, lock-expiry, startup-recovery, and `failParentOnFailure` DLQ moves all commit `flow_failures` outbox records atomically with the DLQ move ([FlowProducer](./flow-producer.md#failure-policies-and-recovery)). `moveParentToFailed` re-checks `jobIndex.get(parentId)?.type === 'queue'` under the shard lock so concurrent sibling failures emit one parent failure.
- **`maxEntries` eviction:** FIFO oldest-first on `add()`, `restoreEntry()`, or lowering `maxEntries`, cleaning terminal index/result/log ownership and deleting durable DLQ/job/result rows.

### Manual, Filtered & Auto-Retry

- Preflights generation validity plus live and intra-batch `customId`/`uniqueKey` conflicts before mutation (conflicts skip/return `0` leaving the DLQ entry intact).
- Resets `attempts`, `runAt`, `startedAt`, `stallCount`, and `lastHeartbeat`, clears auto-retry state, and appends a bounded `waiting` timeline entry (`< MAX_TIMELINE_ENTRIES`).
- Commits SQLite `requeueDlqJob` / batched `requeueDlqJobs` (deleting DLQ row(s) + inserting waiting job row(s)) **before** mutating RAM, indexes, ownership, and notifying workers (`notifyBatch`). Storage failure leaves memory and disk terminal.
- **`processAutoRetry` (opt-in, `autoRetry: true`):** backoff `autoRetryInterval * 2^(retryCount - 1)` up to `maxAutoRetries`; clones schedule before persisting so write failures never mutate retry metadata; re-failure after auto-retry continues the same chain.

### Permanent Removal & Purge

- **`removeDlqJob(queue, id)`:** commits SQLite deletion first, then runs `DlqShard.removeAll` (dropping any recovered duplicates and decrementing the counter by exact count) and cleans `jobIndex`, results, logs, dependency-result consumers, guarded `customIdMap`, buffered rows, durable jobs/results, and parent `flow_failures`. If `id` already belongs to a newer live generation, only stale `(queue, id)` DLQ rows are deleted. Idempotent (`false` if missing; throws on storage error).
- **`purgeDlqJobs` / `purgeExpiredDlq`:** delete captured entries in one `SqliteStorage.purgeDlqEntries` transaction before clearing terminal projections, protecting newer live generations reusing the same ID.
- **PostgreSQL:** enforces dependency-safe destructive lock ordering; skips or returns `false` for DLQ producers still referenced by an external live consumer.

### `retryCompleted`

`retryCompletedJobs` (`src/application/completedRetry.ts`) retries completed jobs (sibling, not DLQ):
- On SQLite, single-ID lookup filters `state='completed'`; bulk retry keyset-pages 500 rows at a time in `(completed_at, id)` oldest-first order (reaching rows evicted from the hot cache). Accepts optional `id`, `limit`, and `timestamp` cutoff.
- Resets `attempts`, `stallCount`, `progress` (`0`), `progressMessage` (`null`), `startedAt`, `completedAt`, and `lastHeartbeat` while preserving stacktrace and bounded timeline.
- Runs the same generation and unique-key ownership preflight as DLQ retry, then commits `SqliteStorage.requeueCompletedJob` (updating job state and deleting `job_results`) **before** updating RAM, `jobIndex`, ownership maps, and heap. Failed writes leave the completed generation authoritative.

## Configuration

Per-queue via `queue.setDlqConfig(...)` / `SetDlqConfig`, persisted in `queue_state.dlq_config` (restored before active recovery; returning all fields to defaults prunes the map entry and row):

| Field | Default | Normalization / Meaning |
| --- | --- | --- |
| `autoRetry` | `false` | Background auto-retry toggle (does not retro-schedule existing entries) |
| `autoRetryInterval` | `3_600_000` (1 h) | Base backoff interval (finite non-negative int) |
| `maxAutoRetries` | `3` | Max auto-retries before `nextRetryAt = null` |
| `maxAge` | `604_800_000` (7 d) | Auto-purge age (`null` = never) |
| `maxEntries` | `10_000` | Per-queue FIFO cap (positive int `>= 1`) |

Maintenance cadence: `QueueManagerConfig.dlqMaintenanceMs` (`60_000` ms).

## Related Docs

- [Job Lifecycle](./job-lifecycle.md) · [Background Tasks](./background-tasks.md) · [Persistence](./persistence.md)
- [FlowProducer](./flow-producer.md) · [PostgreSQL 17-19 Multi-Broker](./postgres-multibroker.md) · [Data Model](../data-model.md)
