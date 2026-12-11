# Rate Limiting & Concurrency Control

> **Category:** Control · **Source:** `src/domain/queue/{limiterManager,groupLimiterManager}.ts`, `src/domain/types/queue.ts`, `src/application/activeJobIds.ts`, `src/infrastructure/server/rateLimiter.ts`, `src/client/worker/{workerRateLimiter,groupConcurrency}.ts`, `src/client/queue/rateLimit.ts`

## Purpose & Scope

bunqueue throttles work across four independent, orthogonal layers:
1. **Per-queue server limits (`LimiterManager`):** token-bucket `RateLimiter` and per-job `ConcurrencyLimiter` enforced inside the pull shard lock.
2. **Per-job-group server limits (`GroupLimiterManager` / PostgreSQL `bunqueue_group_state`):** fixed-window group rate limits and per-group active slot caps (see [Job Groups](./job-groups.md)).
3. **Protocol abuse limiter (`ProtocolRateLimiter`):** per-connection (TCP UUID `clientId`) and per-IP (HTTP) sliding-window request cap.
4. **Worker-local SDK limiters (`WorkerRateLimiter`, `GroupConcurrencyLimiter`):** BullMQ v5-compatible `{ max, duration, groupKey? }` start-rate or per-group concurrency throttling inside a single `Worker`.

Delegated: pull critical section ([Job Lifecycle](./job-lifecycle.md)), queue pause/resume ([Job Queries & Control](./job-queries-and-control.md)), `WorkerOptions.concurrency` ([Client SDK: Worker](./client-worker-sdk.md)), and SQLite `queue_state`/`group_state` DDL ([Persistence](./persistence.md)).

## Interfaces & Surfaces

- **`LimiterManager` (`src/domain/queue/limiterManager.ts`):** `peekState` (non-allocating), `setRateLimit(queue, limit, durationMs?, ttlMs?)`, `clearRateLimit`, `expireRateLimitIfNeeded` (lazy TTL check on pull and read, no timer), `tryAcquireRateLimit(queue, cost = 1, now?)`, `getRateLimit`, `getRateLimitTtl`, `getRateLimitRetryAfter`, `setConcurrency(queue, limit, activeJobIds?)`, `clearConcurrency`, `tryAcquireConcurrency(queue, jobId)`, `releaseConcurrency(queue, jobId)`, `getConcurrency`, `isConcurrencyMaxed`. Returning all queue fields to defaults deletes the `QueueState` entry via `pruneDefaultState`.
- **`RateLimiter` (`src/domain/types/queue.ts`):** weighted token bucket with capacity `limit` and refill rate `limit / (durationMs / 1000)` tokens/s. Normal jobs (`cost <= capacity`) deduct `cost`; oversize jobs (`cost > capacity`) wait until full (`tokens >= capacity`), admit once, and drain to `0` (no head-of-line starvation). Guards backward wall-clock jumps (`now <= lastRefill`) by resetting `lastRefill` without subtracting tokens.
- **`ConcurrencyLimiter` (`src/domain/types/queue.ts`):** tracks a `Set<JobId>` of active holders instead of a bare counter; duplicate acquire/release or releasing a non-holder is a no-op.
- **`ProtocolRateLimiter` (`src/infrastructure/server/rateLimiter.ts`):** `SlidingWindowDeque` per client key (truncated to 128 chars; `maxClients` default `50_000` with oldest-entry eviction; unref'd `safeInterval` cleanup sweep). Bypasses HTTP `OPTIONS`, `/health*`, `/live`, `/ready`, `POST /gc`, and `GET /heapstats`; rejects other HTTP over-limit traffic with `429` (`{ ok: false, error: 'Rate limit exceeded' }`). Drops TCP/WS clients on disconnect.
- **Client SDK (`Queue`):** `setGlobalRateLimit[Async](max, duration?)`, `removeGlobalRateLimit[Async]()`, `setGlobalConcurrency[Async](n)`, `removeGlobalConcurrency[Async]()`, `rateLimit(expireTimeMs)` (sets broker-side `limit: 1` + `ttl`; survives client exit; throws on `<= 0`/non-finite), `getGlobalRateLimit()`, `getGlobalConcurrency()`, `getRateLimitTtl(maxJobs?)` (`-2` = no limit), `isMaxed()`. All four getters read `QueueManager.getQueueLimitStatus` / TCP `GetQueueLimits` with lazy TTL expiry.
- **Wire / HTTP / CLI:** TCP `RateLimit`, `RateLimitClear`, `SetConcurrency`, `ClearConcurrency`, `GetQueueLimits`, and group commands (`handlers/groups.ts`); HTTP `PUT|DELETE /queues/:queue/{rate-limit,concurrency}`; CLI `rate-limit set|clear` and `concurrency set|clear`. Dashboard events: `ratelimit:{set,cleared,rejected,hit}`, `concurrency:{set,cleared,rejected}`.

## Server Pull Gate & Slot Ownership

Inside `tryPullFromShard` (under `shardLocks[idx]`):
1. Return empty if `shard.isPaused(queue)`.
2. Select next ready candidate via `GroupScheduler` (weighted group eligibility skips over-budget groups without breaking intra-group FIFO).
3. Reserve `tryAcquireConcurrency(queue, job.id)` -> `tryAcquireRateLimit(queue, weight)` (releasing concurrency on miss and setting `scan.nextRunAt` from `getRateLimitRetryAfter`) -> `acquireGroup(queue, groupId, job.id, groupOptions, now, weight)` (releasing concurrency on miss).
4. Pop job (guarded by candidate-ID identity check — any mismatch releases slots and restores the popped job untouched) and advance group round-robin. Batch pull repeats per job and stops cleanly with partial results if any limiter exhausts.

Queue limits persist to SQLite `queue_state` (`group_state` v36 for group overrides; PostgreSQL `bunqueue_group_state` v20 for overrides + live shared fixed windows). Defaults are unlimited per queue until configured.

### Concurrency Slot Ownership

- **Active seeding:** creating a `ConcurrencyLimiter` while jobs are already running (first `setConcurrency` or after `clearConcurrency`) seeds its holder `Set` from `activeJobIdsOf(queue, processingShards, jobIndex)`. Updating an existing limiter preserves all current holders; lowering below active count blocks new pulls until holders release.
- **Per-job release:** every active exit path (ACK, fail, stall, orphan recovery, lock expiry, client disconnect, `moveToDelayed`, `moveActiveToWait`, `moveToWaitingChildren`, `discard`, failed-handoff `requeueJob`, `cron:` discard) releases via `shard.releaseJobResources(queue, uniqueKey, groupId, jobId)` and wakes the released queue's waiters. Late ACKs of already-retried jobs (`completeStallRetriedJob`) release nothing because the retry already released the slot.
- **PostgreSQL:** derives active counts directly from unexpired `active` rows inside the claim transaction.

### Group slot ownership

Group active counts follow the exact same job-ID ownership invariant:
- **Holders:** each shard maintains `activeGroupHolders: Map<queue, Map<JobId, groupId>>` backing `activeGroupCounts` and `activeGroups`. `activateGroup(queue, groupId, jobId)` is idempotent per job; `releaseGroup(queue, groupId, jobId)` decrements and wakes waiters only when `jobId` holds a slot in `groupId`.
- **Always tracked:** every grouped pull records its holder even when no `group.concurrency` default or override is active yet, so later overrides or workers immediately count already-running jobs without a seeding scan.
- **Exits & late ACKs:** every active exit routes through `releaseJobResources` / `releaseGroup`; late ACKs of retried jobs (`completeStallRetriedJob`) never release a group slot; `obliterate` and empty-queue cleanup drop holders and counts together; restart recovery starts empty.
- **PostgreSQL:** derives group capacity from unexpired `active` rows in `claimSelection.ts`; completions are token-fenced against active rows.

## Worker-Side Limiters (`WorkerRateLimiter` & `GroupConcurrencyLimiter`)

In `Worker` state initialization, **`limiter.groupKey` switches modes**: if `groupKey` is set, `WorkerRateLimiter` is disabled and `limiter.max` acts as per-group concurrency via `GroupConcurrencyLimiter` (never both simultaneously).

- **`WorkerRateLimiter`:** O(1)-space weighted sliding window (`tryAcquire` runs synchronously in `startJob` before dispatch; tokens record job **starts**, never released on completion; oversize jobs admit on empty window; native `batch` mode caps cumulative weight at `max` after the first job). `Worker.rateLimit(expireTimeMs)` sets a monotonic temporary override (`Math.max`) independent of the rolling window. `doPullBatch` caps pull size by `getAvailableSlots() - pendingPull`.
- **`GroupConcurrencyLimiter`:** `getGroupValue(job)` reads `job.data[groupKey]` (`null`/`undefined` = unlimited) using a total, non-throwing stringifier (falling back to `Object.prototype.toString` or `[bunqueue:unprintable-group-value]`). `WorkerState.beginDelivery`/`finishDelivery` pair `reserve(job)` (capturing key once at dispatch so payload mutation cannot leak) and `release(key)` (pruning zero-count map entries). When all buffered groups are blocked, pull-ahead uses `activeJobs` so runnable groups can still be discovered.

## Configuration

Protocol-level limiter env vars (`rateLimiterEnvConfig()`, validated by `resolveServerConfig` and lazily for programmatic servers; see [Upgrade compatibility](./configuration.md#upgrade-compatibility-with-2910)):

| Env var | Default | Accepted | Meaning |
| --- | --- | --- | --- |
| `RATE_LIMIT_WINDOW_MS` | `60000` | ms `>= 1`; `0` disables; negative -> `0` + warn; unreadable errors | Sliding window size per client |
| `RATE_LIMIT_MAX_REQUESTS` | `10000` | `>= 1`; unreadable -> unlimited + warn; `<= 0` errors | Max raw requests per client per window |
| `RATE_LIMIT_CLEANUP_MS` | `60000` | ms `>= 1`; `<= 0`/unreadable -> default + warn | Idle client-deque sweep interval |

Per-queue limits are set at runtime (default unlimited) and persisted in `queue_state`. Worker-local limits use `WorkerOptions.limiter: { max, duration, groupKey? }`; broker-side group limits use `WorkerOptions.group: { concurrency?, limit?: { max, duration } }`.

## Related Docs

- [Job Groups](./job-groups.md) · [Job Lifecycle](./job-lifecycle.md) · [Concurrency & Locking](./concurrency-and-locking.md)
- [Core Queue Engine](./core-queue-engine.md) · [Client SDK: Worker](./client-worker-sdk.md) · [Configuration](./configuration.md)
- [Data Model](../data-model.md) · [Protocol](../protocol.md)
