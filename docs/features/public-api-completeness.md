# Public API Completeness

> **Category:** Client SDK · **Source:** `src/client/queue/`, `src/client/queue/dlqJobMethods.ts`, `src/client/queueGroup.ts`, `src/client/jobConversion.ts`, `src/client/jobDeduplication.ts`, `src/application/queueManager.ts`, `src/infrastructure/server/handlers/`

## Purpose

Defines the live-implementation contract for public Queue, Job, DLQ, and QueueGroup methods across embedded and TCP SQLite modes, ensuring no exposed method returns fabricated sentinels, drops options, or yields detached `Job` instances.

## Covered Surface (70 Callable Surfaces)

### Queue, Group & Query Families (39)

| Area | Methods | Normative Behavior |
| --- | --- | --- |
| Queue limits (4) | `getGlobalConcurrency`, `getGlobalRateLimit`, `getRateLimitTtl`, `isMaxed` | Live limiter and concurrency state in embedded and TCP modes. |
| Deduplication (3) | `Queue.getDeduplicationJobId`, `Queue.removeDeduplicationKey`, `Job.removeDeduplicationKey` | Owner-aware, generation-safe key lookup and release (a stale job cannot delete a replacement generation's key). |
| Dependencies (6) | `getDependencies`, `getJobDependencies`, `getJobDependenciesCount`, `getWaitingChildren`, `getWaitingChildrenCount`, `moveJobToWaitingChildren` | Deterministic cross-queue pagination, empty results for missing queried parents, durable `waiting-children` state preserved across restart. |
| Worker discovery (2) | `getWorkers`, `getWorkersCount` | Queue-filtered live workers from embedded registry or TCP response. |
| Queue groups (5) | `listQueues`, `pauseAll`, `resumeAll`, `drainAll`, `obliterateAll` | Awaitable `*Async` counterparts operate on group queues in both modes. |
| DLQ (4) | `getDlq`, `getDlqStats`, `retryDlqByFilter`, `retryCompleted` | Authoritative `*Async` variants return full metadata/counts over TCP; `retryCompleted` works in memory and SQLite modes. |
| Bulk retry (1) | `retryJobs` | Supports both exposed states and honors `count` and terminal `timestamp` cutoffs. |
| State queries (14) | `getJobs`, `getJobsAsync`, 10 sync/async state aliases, `getPrioritized`, `getPrioritizedCount` | `end: -1` exhausts embedded state and drains 1,000-row TCP pages (deduping IDs); `asc` orders before slicing; counts read authoritative state counters. |

### Live DLQ `Job` Methods (32; 1 overlap on `removeDeduplicationKey`)

`src/client/queue/dlqJobMethods.ts` builds the live operation context passed by `dlq.ts` through `toDlqEntry` / `createPublicJob`, wiring all 32 non-serialization methods on `DlqEntry.job` in embedded and TCP modes:

- **State & mutation (12):** `updateProgress`, `log`, `getState`, `remove`, `retry`, `getChildrenValues`, `updateData`, `promote`, `changeDelay`, `changePriority`, `extendLock`, `clearLogs`
- **Predicates (6):** `isWaiting`, `isActive`, `isDelayed`, `isCompleted`, `isFailed`, `isWaitingChildren`
- **Dependencies & transitions (8):** `getDependencies`, `getDependenciesCount`, `moveToCompleted`, `moveToFailed`, `moveToWait`, `moveToDelayed`, `moveToWaitingChildren`, `waitUntilFinished`
- **Failure & ownership (6):** `discard`, `getFailedChildrenValues`, `getIgnoredChildrenFailures`, `removeChildDependency`, `removeDeduplicationKey`, `removeUnprocessedChildren`

## Runtime Invariants & Boundaries

- **Sync vs Async:** synchronous query/control snapshots that cannot await a TCP round trip remain embedded-only; their async companions are authoritative in both modes. `trimEvents`, `QueueEvents`, Worker `stalled`, `Queue.waitJobUntilFinished()`, and `FlowProducer.getParentResult(s)` execute authoritatively in both modes.
- **Pagination caveat:** finite `[start, end)` ranges issue one request; unbounded TCP queries fetch 1,000-row pages until a short page. Because wire pagination is offset-based rather than snapshot-based, concurrent mutations between pages can shift rows.
- **`moveToWaitingChildren`:** atomically updates heap/processing ownership, counters, indexes, concurrency slots, timeline, and SQLite; restart preserves the explicit state rather than re-queuing as runnable.

## Verification

```bash
BUNQUEUE_EMBEDDED=1 bun test test/stub-contract
```

Covers `fast-check` properties, real TCP broker checks, exhaustive pagination/ordering, delegation + real TCP E2E for all 32 DLQ `Job` methods, and waiting-children restart recovery. Complemented by the compiler-enforced [Core Public API E2E Matrix](./core-public-api-e2e.md), `bun run test:model`, and `bun run test:sandbox`.

## Related Docs

- [Core Public API E2E](./core-public-api-e2e.md) · [Client SDK: Queue](./client-queue-sdk.md) · [Dead Letter Queue](./dead-letter-queue.md) · [Deduplication & Unique Jobs](./deduplication-and-unique.md) · [FlowProducer](./flow-producer.md) · [Data Model](../data-model.md)
