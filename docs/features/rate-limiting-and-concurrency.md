# Rate Limiting & Concurrency Control

> **Category:** Control · **Source:** `src/domain/queue/limiterManager.ts`, `src/domain/queue/groupLimiterManager.ts`, `src/domain/types/queue.ts`, `src/application/activeJobIds.ts`, `src/infrastructure/server/rateLimiter.ts`, `src/client/worker/workerRateLimiter.ts`, `src/client/queue/rateLimit.ts`, `src/client/queue/operations/groups.ts`, `src/client/worker/groupConcurrency.ts`

## Purpose

bunqueue throttles work at four independent layers: (1) **per-queue rate + concurrency limits** enforced server-side at pull time (`LimiterManager` + token-bucket `RateLimiter` + `ConcurrencyLimiter`), (2) **per-job-group fixed-window rate and concurrency limits** admitted by the broker (`GroupLimiterManager` or database-authoritative PostgreSQL state), (3) a **protocol-level abuse limiter** that caps raw TCP frames per connection UUID `clientId` and HTTP requests per client IP (`ProtocolRateLimiter`), and (4) **worker-side limiters** in the client SDK that gate how fast a single `Worker` starts jobs (`WorkerRateLimiter`, BullMQ v5 `{max, duration}`) and how many jobs run concurrently per legacy job-data group key (`GroupConcurrencyLimiter`). These layers are orthogonal.

## Responsibilities & Scope

Owns:

- Per-queue rate limiting (token bucket, jobs per configured window) and concurrency capping, stored per-shard in `LimiterManager` (`src/domain/queue/limiterManager.ts:11`).
- Token-bucket refill math and per-job concurrency slot ownership (`src/domain/types/queue.ts:35`, `:98`).
- Broker-authoritative per-group fixed windows, per-job group slot ownership and active counts, and stored local overrides (`src/domain/queue/groupLimiterManager.ts`, `src/domain/queue/shard/keys.ts`, `src/infrastructure/persistence/postgres/groups.ts`).
- Protocol-level per-client sliding-window request limiting for TCP and HTTP (`src/infrastructure/server/rateLimiter.ts:166`).
- Worker-local rate limiting and per-group concurrency in the client SDK (`src/client/worker/workerRateLimiter.ts:12`, `src/client/worker/groupConcurrency.ts:34`).
- Queue and group rate/concurrency TCP commands, plus queue-level HTTP routes and CLI subcommands.

Does NOT own:

- The actual pull/dequeue decision and queue locking: delegated to [Job Lifecycle](./job-lifecycle.md) and [Concurrency & Locking](./concurrency-and-locking.md). Limiters are consulted inside the pull lock but do not manage it.
- Pausing/resuming queues (also lives in `LimiterManager` via `QueueState.paused`, but documented under [Job Queries & Queue Control](./job-queries-and-control.md)).
- Worker concurrency cap (`WorkerOptions.concurrency`): a plain counter check in the worker poll loop, separate from the limiter classes here. See [Client SDK: Worker](./client-worker-sdk.md).
- Persistence of limit state to SQLite: write-through/recovery lives in [Persistence](./persistence.md) (`queue_state` table).

## Dependencies

Internal:

- `QueueState` / `createQueueState` / `RateLimiter` / `ConcurrencyLimiter` from `src/domain/types/queue.ts`: consumed by `LimiterManager`.
- `Shard` composes one `LimiterManager` per shard and exposes `setRateLimit` / `tryAcquireRateLimit` / `tryAcquireConcurrency` / `releaseConcurrency` through `ShardLimits` (`src/domain/queue/shard/limits.ts:8`).
- `QueueManager` routes limit mutations to the owning shard and writes them
  through to SQLite (`src/application/queue-manager/limits.ts`). A new limiter
  is seeded from `activeJobIdsOf(queue, processingShards, jobIndex)`
  (`src/application/activeJobIds.ts`), the queue's authoritative active set.
- Pull operations gate on the limiters (`src/application/operations/pullStateTransition.ts:148-161`); `releaseJobResources(queue, uniqueKey, groupId, jobId)` releases the concurrency slot and the group slot held by that job on every exit from active (`src/domain/queue/shard/limits.ts`).
- `RateLimiterOptions` from `src/client/types/worker.ts:3-7` configures the worker-side limiters.

External/runtime:

- Bun only: `Date.now()` for windows, `Bun.env` for protocol-limiter defaults, `setInterval`/`setTimeout`. No external libraries, no SQLite calls inside the limiter classes themselves.

## Public Interface

### Server-side classes

- `class LimiterManager` (`src/domain/queue/limiterManager.ts:11`)
  - `peekState(name): QueueState | undefined` (non-allocating read), `getState(name): QueueState`, `isPaused(name): boolean`, `pause(name)`, `resume(name)` (no-op on untracked queues; prunes default entries via `pruneDefaultState`)
  - `setRateLimit(queue, limit, durationMs?, ttlMs?): void`: creates `new RateLimiter(limit, limit / ((duration ?? 1000)/1000))`, so the limit means "`limit` per `duration` ms" (default: per second). `ttlMs` stamps `rateLimitExpiresAt = now + ttl` for broker-side auto-expiry. Non-finite / non-positive `duration`/`ttl` degrade to the defaults (1s window, permanent).
  - `clearRateLimit(queue): void`: also nulls `rateLimitDuration`/`rateLimitExpiresAt` and prunes the `QueueState` entry if all policy fields have returned to defaults
  - `expireRateLimitIfNeeded(queue): void`: lazy TTL check; called from the acquire path and from limit reads, so no timer exists and an expired limit can never throttle a pull
  - `tryAcquireRateLimit(queue, cost = 1, now?): boolean`: `true` if no limiter is set (runs the TTL check first)
  - `getRateLimit(queue): { max; duration } | null`, `getRateLimitTtl(queue, maxJobs?): number`, `getRateLimitRetryAfter(queue, cost = 1, now?): number`
  - `setConcurrency(queue, limit, activeJobIds?): void`: updates an existing `ConcurrencyLimiter` in place (its holders keep their slots); otherwise creates one seeded with `activeJobIds()`, the ids of the queue's currently active jobs
  - `clearConcurrency(queue): void`: drops the limiter and its holders and prunes default `QueueState`; a later set seeds a new one from the active jobs again
  - `tryAcquireConcurrency(queue, jobId): boolean`: `true` if no limiter is set
  - `releaseConcurrency(queue, jobId): void`: frees the slot held by `jobId`; no-op when the job holds none
  - `getConcurrency(queue): number | null`, `isConcurrencyMaxed(queue): boolean`
  - `deleteQueue(queue): void`, `clear(): void`, `getQueueNames(): string[]`, `getConfiguredQueueNames(now?): string[]`, `getStateMap(): Map<string, QueueState>`
- `class RateLimiter` (`src/domain/types/queue.ts:35`): weighted token bucket. `constructor(capacity, refillRate = capacity)`, `tryAcquire(cost = 1, now?): boolean`, `getTokens(now?): number`, `getTtl(maxJobs?, needed = 1, now?)`. Normal jobs (`cost <= capacity`) admit when `tokens >= cost` and deduct `cost`; oversize jobs (`cost > capacity`) wait until the bucket is full (`tokens >= capacity`), admit once, and drain `tokens = 0` to prevent permanent head-of-line starvation. `refill()` guards against backward wall-clock jumps (`now <= lastRefill`) by resetting `lastRefill = now` without subtracting tokens, preventing negative token debt on NTP step adjustments.
- `class ConcurrencyLimiter` (`src/domain/types/queue.ts:98`): `constructor(limit, activeJobIds?)`, `tryAcquire(jobId): boolean`, `release(jobId): void`, `getActive()` (number of holders), `getLimit()`, `setLimit(limit)`. It keeps a `Set<JobId>` of slot holders instead of a counter: a job that already holds a slot re-acquires it without taking another, and releasing a job that holds none changes nothing.
- `class ProtocolRateLimiter` (`src/infrastructure/server/rateLimiter.ts`): `constructor(config?: Partial<RateLimiterConfig>)`, `isAllowed(clientId): boolean`, `getRemaining(clientId): number`, `removeClient(clientId)`, `getStats(): { activeClients, maxClients }`, `stop()`. Module helpers `getRateLimiter(config?)` (lazy singleton), `stopRateLimiter()` and `rateLimiterEnvConfig()` (the `RATE_LIMIT_*` defaults, parsed on first use and cached; `createTcpServer`/`createHttpServer` call it before binding, applying the compatibility rules below). Programmatic fields are validated in the constructor (`windowMs` finite ms >= 1 or `0` to disable rate limiting, `maxRequests` whole number >= 1, `cleanupIntervalMs` finite ms >= 1 or `0` to disable the sweep, `maxClients` whole number >= 1 defaulting to `50_000`); client keys are truncated to 128 chars and oldest entries are evicted at capacity so spoofed keys cannot OOM the map.

### Client-side classes

- `class WorkerRateLimiter` (`src/client/worker/workerRateLimiter.ts:12`): O(1)-space weighted sliding window (`timestamps[]`, `weights[]`, `activeWeight`). `constructor(limiter: RateLimiterOptions | null)` (throws `RangeError` if `max` is not a positive integer or `duration` is not a positive finite number), `canProcessWithinLimit(): boolean`, `tryAcquire(cost = 1): boolean` (with oversize-on-empty-window admission when `cost > max` and `activeWeight === 0`), `getAvailableSlots(): number`, `getMaxLimit(): number`, `recordJobForLimiter(cost = 1): void`, `getTimeUntilNextSlot(required = 1): number`, `getRateLimiterInfo()`, `rateLimit(expireTimeMs): void` (monotonic: extends via `Math.max(this.rateLimitExpiration, Date.now() + expireTimeMs)`, ignoring non-finite or `<= 0`), `isRateLimited(): boolean`. Native `batch` mode (`src/client/worker/runtime/batchAssembly.ts`) caps cumulative batch weight at `getMaxLimit()` after the first job so weighted batches never deadlock.
- `class GroupConcurrencyLimiter` (`src/client/worker/groupConcurrency.ts:34`): `constructor(groupKey, max)` (throws `RangeError` if `max` is not a positive integer), `static fromOptions(limiter): GroupConcurrencyLimiter | null`, `canProcess(job): boolean`, `reserve(job): string | null`, `release(group: string | null): void`, `getGroupValue(job)`, `getGroupCount(group)`, `getMax()`, `getGroupKey()`, `clear()`.

### Client SDK (Queue) methods (`src/client/queue/rateLimit.ts`, surfaced by `src/client/queue/runtime/configuration.ts`)

- `setGlobalRateLimit(max: number, duration?: number)`: `max` jobs per `duration` ms (default 1000). The window is honored in both embedded and TCP modes; fire-and-forget over TCP.
- `setGlobalRateLimitAsync(max, duration?)` / `removeGlobalRateLimitAsync()` / `setGlobalConcurrencyAsync(n)` / `removeGlobalConcurrencyAsync()`: awaitable variants; resolve once the server has applied the change (no set-then-pull race).
- `removeGlobalRateLimit()`, `setGlobalConcurrency(concurrency)`, `removeGlobalConcurrency()`: fire-and-forget forms.
- `rateLimit(expireTimeMs)`: temporary throttle (`limit: 1` + broker-side `ttl`); throws on non-finite or non-positive input. The expiry lives on the broker, so it works identically embedded/TCP and survives client exit (see Edge Cases).
- `getGlobalRateLimit()`: returns `{ max, duration }` for the active queue limit, or `null`.
- `getGlobalConcurrency()`: returns the configured global cap, or `null`.
- `getRateLimitTtl(maxJobs?)`: returns the remaining temporary-limit TTL or token-bucket wait; `-2` means no rate limit.
- `isMaxed()`: reports whether all configured global-concurrency slots are currently occupied.

All four getters read the live `QueueManager` state in embedded mode and use
`GetQueueLimits` in TCP mode. Reads apply lazy rate-limit expiry before
returning, so an elapsed temporary limit is reported as absent.

### TCP commands (`src/domain/types/commands/limits.ts:3-110`)

- Queue limits (`src/infrastructure/server/handlers/advanced/queue.ts:103-208`):
  - `RateLimit { queue, limit, duration?, ttl? }`: `limit` validated as finite number, else error `"limit must be a finite number"`. `duration` = window ms (default 1000), `ttl` = broker-side auto-expiry ms; invalid values for either degrade to the defaults instead of failing.
  - `RateLimitClear { queue }`
  - `SetConcurrency { queue, limit }`: same finite-number validation.
  - `ClearConcurrency { queue }`
- Introspection (`src/infrastructure/server/handlers/introspection.ts:9-15`):
  - `GetQueueLimits { queue, maxJobs? }`: returns `{ data: { limits: { rateLimit, rateLimitTtl, concurrencyLimit, maxed } } }`.
- Group commands (`src/infrastructure/server/handlers/groups.ts:16-117`):
  - `Set/Get/RemoveGroupRateLimit`, `GetGroupRateLimitTtl`, `RateLimitGroup`, `Set/Get/RemoveGroupConcurrency`, `PauseGroup`, `ResumeGroup`, `IsGroupPaused`, `GetGroupJobsCount`, `GetGroupsJobsCount`, and `GetGroupActiveCount`. Every mutation and admission is server-side; see [Job Groups](./job-groups.md).

### HTTP endpoints (`src/infrastructure/server/httpRouteQueueConfig.ts:84`)

- `PUT /queues/:queue/rate-limit`: body `{ limit, duration?, ttl? }` → `RateLimit`
- `DELETE /queues/:queue/rate-limit` → `RateLimitClear`
- `PUT /queues/:queue/concurrency`: body `{ concurrency }` or `{ limit }` → `SetConcurrency`
- `DELETE /queues/:queue/concurrency` → `ClearConcurrency`
- Protocol limiter rejects raw requests with HTTP `429` + `{ ok:false, error:'Rate limit exceeded' }` (`src/infrastructure/server/http.ts:135`).

### CLI (`src/cli/commands/rateLimit.ts`)

- `rate-limit set <queue> <limit>` / `rate-limit clear <queue>`
- `concurrency set <queue> <limit>` / `concurrency clear <queue>`
- `limit` must be a positive number (jobs/sec for rate-limit, max concurrent for concurrency), else `CommandError`.

### Dashboard events emitted

`ratelimit:set`, `ratelimit:cleared`, `concurrency:set`, `concurrency:cleared` (`handlers/advanced/queue.ts:103-208`); `ratelimit:rejected`, `concurrency:rejected` (pull gate, `pullStateTransition.ts:149-155`); `ratelimit:hit` (protocol limiter, `tcp.ts:106-110`, `http.ts:129-136`).

## Data Models

See [data-model](../data-model.md) for full definitions. Most relevant shapes:

```typescript
// src/domain/types/queue.ts:9: in-memory per-queue control state
interface QueueState {
  readonly name: string;
  paused: boolean;
  rateLimit: number | null; // bucket capacity, null = unlimited
  rateLimitDuration: number | null; // configured window ms; null = 1000
  rateLimitExpiresAt: number | null; // temporary-limit deadline; null = permanent
  concurrencyLimit: number | null; // max concurrent, null = unlimited
  activeCount: number;
}

// src/infrastructure/server/rateLimiter.ts: protocol abuse limiter config
interface RateLimiterConfig {
  windowMs: number; // default 60000 (RATE_LIMIT_WINDOW_MS), finite ms >= 1; 0 disables
  maxRequests: number; // default 10000 (RATE_LIMIT_MAX_REQUESTS), whole number >= 1
  cleanupIntervalMs?: number; // default 60000 (RATE_LIMIT_CLEANUP_MS); 0 disables (tests only)
  maxClients?: number; // default 50000, whole number >= 1; bounds tracked client keys
}

// src/client/types/worker.ts:3: worker limiter (BullMQ v5 compatible)
interface RateLimiterOptions {
  max: number; // jobs per window OR per-group cap when groupKey set
  duration: number; // window in ms
  groupKey?: string; // job-data field; switches max to per-group concurrency
}

interface GroupWorkerOptions {
  concurrency?: number; // per-group default; omitted = unlimited
  limit?: { max: number; duration: number }; // fixed window per group
}
```

Queue limits are persisted in `queue_state`. Per-group overrides are persisted
in SQLite schema-v36 `group_state`; embedded runtime windows are in memory.
PostgreSQL schema-v20 stores overrides, pause/manual deadlines, and live
fixed-window accounting in `bunqueue_group_state` so all brokers share the same
capacity and eligibility state.

## Business Logic / Control Flow

### Per-queue server limiting (pull path)

`tryPullFromShard` (`src/application/operations/pull.ts`) runs entirely inside the shard write lock:

1. If `shard.isPaused(queue)` (read without allocating `QueueState`), return no job.
2. Ask `GroupScheduler` for the next ready ungrouped job or eligible
   priority/FIFO group head. Its secondary delayed heap and circular group
   rotation avoid scanning or reinserting an ineligible prefix of the
   authoritative heap.
3. `shard.tryAcquireConcurrency(queue, job.id)` (`pullStateTransition.ts:148`) atomically reserves the active slot for that job. On miss, emit `concurrency:rejected` and return no job.
4. `shard.tryAcquireRateLimit(queue, weight)` (`pullStateTransition.ts`, where `weight = resolveJobWeight(job)`) consumes `weight` tokens only after the concurrency check; if it rejects, it releases the job's just-acquired concurrency slot and records `scan.nextRunAt = now + getRateLimitRetryAfter(queue, weight, now)` so long-poll pulls wake promptly on refill.
5. For grouped work, `GroupScheduler.peek` passes `resolveJobWeight(job)` into `eligibility(groupId, weight)` so a group whose head job exceeds remaining group budget is skipped in round-robin (`retryAt = windowEnd`) without violating intra-group FIFO order; `shard.acquireGroup(queue, job.groupId, job.id, scan.groupOptions, now, weight)` atomically deducts `weight` (with oversize-on-empty-window admission) and records the job as a group-slot holder **before** popping; on failure it releases the queue concurrency slot and stops.
6. Pop/remove the selected job (`pullStateTransition.ts:163`), keep its concurrency and group slots for the entire active lifetime, and advance the round-robin cursor (`shard.advanceGroup`, `:185`).

Batch pull repeats the same selection and acquires **`resolveJobWeight(job)` rate tokens (default `1`) + one concurrency slot per delivered job**. The concurrency slot is released only when the job exits the active state (ack, fail-to-DLQ, stall handling, lock expiry, and the claim operations), all routed through `shard.releaseJobResources` → `releaseConcurrency(queue, job.id)`. Each release also notifies the same queue, so a long-poll waiter blocked by the cap retries immediately; another queue sharing the shard cannot consume that wake-up.

Group rate limits use fixed windows rather than the queue token bucket. A Worker
must provide `group.limit` to enable them; a stored group override replaces that
default for its ID. Likewise `group.concurrency` enables server-side per-group
active capacity and a stored concurrency override replaces that default. Both
defaults are unlimited when omitted. Group rate tokens are consumed only after
a candidate passes queue-level admission; active capacity is released on every
active exit while the fixed-window token remains consumed.

**Token bucket math** (`LimiterManager.setRateLimit`, `src/domain/queue/limiterManager.ts:63-72`; `RateLimiter.refill`, `src/domain/types/queue.ts:58-68`): capacity is `limit`, while refill rate is `limit / (durationMs / 1000)` tokens per second. On each `tryAcquire`, elapsed-time tokens are added up to the capacity and one token is consumed when available. The queue can burst up to `limit` jobs and then sustains exactly `limit` starts per configured window (one second when `duration` is omitted). The bucket is consumed at pull time, not at completion.

### Concurrency slot ownership

The global concurrency count is the number of active (processing) jobs of the
queue, as BullMQ counts the whole active list toward global concurrency:

- **Jobs already active count.** A limiter created while jobs of the queue are
  active (the first `setConcurrency`, or a `setConcurrency` after
  `clearConcurrency`) is seeded with their ids. `activeJobIdsOf` selects the
  jobs present in a processing shard and indexed `processing`; a job a failed
  handoff has already put back in the queue (indexed `queue`) is excluded. So
  push → pull → `setConcurrency(2)` → `pullBatch(2)` admits one job, not two.
- **Per-job release.** Slots are held by job id. A seeded job releases its own
  slot when it completes, fails, stalls or is moved; it can never release a slot
  it never held. Releasing twice, or releasing a job that is not active (for
  example a late ACK that completes a retried job waiting in the queue through
  `completeStallRetriedJob`), leaves the count unchanged, so no phantom slot
  admits extra work. A completion that has already taken its job out of
  processing when a new limiter is seeded is not counted, and its later release
  is a no-op on the new limiter.
- **Changing the limit** on an existing limiter keeps every holder; lowering it
  below the active count blocks new pulls until enough holders release.
- **Restart.** Startup recovery first moves every stored active job back to
  waiting or the DLQ, then restores `queue_state`; the restored limiter is seeded
  through the same helper and therefore starts from the jobs active after
  recovery (none).
- **Cost.** A queue without a limit has no limiter, so pull and release pay one
  map miss, as before. A limited queue pays one `Set.add` per admitted job and
  one `Set.delete` per release instead of a counter update. Seeding scans the
  processing shards once, only when a limiter is created, never on the pull or
  ACK path.
- **PostgreSQL** derives capacity from the queue's `active` rows with an
  unexpired lease inside the claim transaction
  (`src/infrastructure/persistence/postgres/claims.ts`), so it already counts
  jobs claimed before the limit, by any broker
  (`test/postgres-concurrency-limit-active-jobs.test.ts`).

Regression coverage: `test/repro-model-concurrency-limit-active-jobs.test.ts`
(model seed 418721315, path 108) and
`test/concurrency-limit-slot-ownership.test.ts` (every exit path of a job
active before the limit, a late completion of a retried job, the seed scope,
raising the limit, and restart). `test/cron-discard-slot-ownership.test.ts`
covers the exits that discard a `preventOverlap` cron job (`cron:` unique key)
instead of requeueing it: client disconnect (`releaseJobToQueue`), stall retry
and stall to the DLQ (`retryStalliedJob`, `moveStalliedJobToDlq`) and lock
expiry, for queue and group concurrency. Each frees the job's slot exactly once;
repeating the release or a late ACK of the discarded job frees nothing.

### Group slot ownership

The group active count follows the same rule: it is the number of active jobs
of the group, and a slot is held by a job id, never by a bare counter.

- **Holders.** Each shard keeps `activeGroupHolders: Map<queue, Map<JobId,
  groupId>>` next to the two views it feeds, `activeGroupCounts` (per-group
  count, read by admission and `getGroupActiveCount`) and `activeGroups` (the
  set of groups with an active job). `activateGroup(queue, groupId, jobId)`
  records the holder and increments the count; a job already holding the slot
  changes nothing. `releaseGroup(queue, groupId, jobId)` decrements the count
  and wakes the queue's waiters only when that job holds a slot of that group,
  so a duplicate release, the release of a job that never became active, or the
  release of a job of another group is a no-op.
- **Every pull tracks its holder,** whether or not the Worker supplies a group
  concurrency default, so jobs already active when an override is set, or when
  a Worker with `group.concurrency` starts, count toward it. No seeding scan is
  needed.
- **A late ACK of a retried job** (`completeStallRetriedJob`, the job is waiting
  in the queue) never releases a group or concurrency slot: the retry already
  released them, together with the unique key, and the group may have admitted
  another job since. Its owner-checked unique-key release frees the key only
  when it was registered for the queued job again (startup recovery, a DLQ
  retry) and is a no-op otherwise.
- **Exits.** ACK (single and batch), fail (retry, DLQ, removal, timeout), stall
  and orphan recovery, lock expiry, client disconnect, `moveToDelayed`,
  `moveActiveToWait`, `moveToWaitingChildren`, `discard` and a failed handoff
  (`requeueJob`) each release once through `releaseJobResources` /
  `releaseGroup`. Obliterate and empty-queue cleanup forget the queue's holders
  together with the counts, so an outcome that arrives afterwards finds no
  holder. Restart starts empty: recovery moves stored active jobs back to
  waiting or the DLQ.
- **Cost.** One extra map lookup and insert per grouped pull and one lookup and
  delete per grouped release; ungrouped jobs never touch these maps.
- **PostgreSQL** has no counter: the claim derives a group's capacity from its
  `active` rows with an unexpired lease (`claimSelection.ts`), a retry clears
  the lease, and a completion applies only to the `active` row whose token
  matches, so a late ACK of a retried attempt is rejected
  (`test/postgres-group-concurrency-late-ack.test.ts`).

Regression coverage: `test/repro-group-concurrency-late-ack-phantom.test.ts`
(late ACK through `completeStallRetriedJob`),
`test/repro-group-slot-phantom-release.test.ts` (duplicate and non-holder
releases), `test/group-slot-ownership.test.ts` (every exit path, a late
outcome after each, late ACK through `ackBatch`, an override set while jobs
run, a failed handoff, obliterate, and restart) and
`test/cron-discard-slot-ownership.test.ts` (the cron discard exits).

### Mutation + persistence

`QueueManager.setRateLimit/setConcurrency` (and their clears) route to the
owning shard's `LimiterManager`, then call `persistQueueState`
(`application/queue-manager/limits.ts`). `setConcurrency` passes a lazy
`activeJobIdsOf` supplier, evaluated only when a new limiter is created. Both
`persistQueueState` and `getQueueLimits` inspect `shard.peekState(queue)` so
read-only limit queries and default resets do not allocate phantom `QueueState`
entries. The persistence helper upserts the row
or deletes it when all queue policy has returned to defaults. Startup recovery
reapplies the state directly to the shard without a write-back loop
(`application/background/recovery/`).

`QueueManager.getQueueLimitStatus(queue, maxJobs?)` is the single read model
for the four public getters. It combines the configured `{max, duration}`, the
remaining TTL/cooldown, the concurrency limit, and current slot saturation
without mutating capacity except for the intentional lazy TTL expiry.

### Protocol-level limiting

Every inbound TCP frame calls `getRateLimiter().isAllowed(clientId)` (`src/infrastructure/server/tcp.ts:106-110`), keyed by the per-connection UUID `clientId` (`src/infrastructure/server/tcp/connections.ts:44`). On HTTP (`src/infrastructure/server/http.ts:94-136`), CORS `OPTIONS` preflight, health endpoints (`/health`, `/healthz`, `/live`, `/ready`), and debug endpoints (`POST /gc`, `GET /heapstats`) bypass rate limiting; all other HTTP requests call `getRateLimiter().isAllowed(clientIp)` (`http.ts:129-136`) keyed by `x-forwarded-for`/`x-real-ip`/`'unknown'`. `isAllowed` reads the per-client `SlidingWindowDeque` count and rejects when `count >= maxRequests` within `windowMs`; otherwise it records the timestamp (`src/infrastructure/server/rateLimiter.ts:180-200`). On TCP disconnect (`src/infrastructure/server/tcp/connections.ts:115-128`) and WebSocket close (`src/infrastructure/server/http.ts:249-253`), `removeClient` drops the connection's deque; stateless HTTP clients are evicted by the periodic sweep. The singleton is torn down via `stopRateLimiter()` on shutdown (`src/infrastructure/server/shutdownCoordinator.ts:149`).

### Worker-side rate limiting

In the worker state constructor (`src/client/worker/runtime/state.ts:121-124`):

```typescript
this.rateLimiter = new WorkerRateLimiter(
  options.limiter?.groupKey ? null : (options.limiter ?? null)
);
this.groupLimiter = GroupConcurrencyLimiter.fromOptions(options.limiter);
```

Key invariant: **if `limiter.groupKey` is set, the `WorkerRateLimiter` is disabled** and `limiter.max` instead becomes a per-group concurrency cap. A single `limiter` option is therefore _either_ a global rate limit _or_ a per-group concurrency limit, never both.

- `poll()` and `tryProcess()` (`worker/runtime/polling.ts`) check availability
  before pulling. `doPullBatch()` also caps the requested batch by
  `getAvailableSlots() - pendingPull`, so concurrent pulls cannot lease more
  work than the current budget.
- `startJob()` performs the authoritative synchronous `tryAcquire(count?)` immediately
  before dispatch. The token records a **job start** and is never consumed at
  completion; success, failure, retry attempts and long-running jobs therefore
  obey the same rolling start-time window.
- `processJobManually()` uses the same admission boundary after checking worker
  concurrency, duplicate job ids and group capacity. A waiting manual lease is
  returned to the broker if the worker closes before admission.
- `getTimeUntilNextSlot(required?)` returns the longer of the rolling-window wait and a
  temporary override wait, while retaining O(1) access to the oldest live token.
- `Worker.rateLimit(expireTimeMs)` sets that independent temporary override
  monotonically (`Math.max(this.rateLimitExpiration, Date.now() + expireTimeMs)`).
  It works without a configured rolling limiter and in `groupKey` mode, and does
  not inject synthetic timestamps into the rolling window.

### Worker-side group concurrency

`GroupConcurrencyLimiter` (`src/client/worker/groupConcurrency.ts:34-124`) tracks `activeByGroup: Map<groupValue, count>`:

- `getGroupValue(job)` reads `job.data[groupKey]`; `null`/`undefined`/missing → `null` (not subject to the limit); strings are used as-is and other values are stringified with template-literal conversion (numbers, booleans, bigint, arrays and ordinary objects keep their historical keys, e.g. `42`, `true`, `1,b`, `[object Object]`).
- `getGroupValue` is **total** (never throws): the ACK frontier, buffered
  admission (`canProcess`), and `reserve(job)` all call it on
  producer-controlled data. A value whose conversion throws (for example
  `{ toString: 'x' }`, valid JSON/msgpack, a null-prototype object, a symbol, or
  an array containing such a value) falls back to
  `Object.prototype.toString.call(value)` (`[object Object]`, `[object Symbol]`,
  `[object Array]`); if that or the property read itself throws, the constant
  `[bunqueue:unprintable-group-value]` is used. The fallback is deterministic,
  so the same job always maps to the same group and counts stay balanced; the
  limit still applies to such jobs (they may share a group with other values
  that stringify to the same tag).
- `canProcess(job)` → `current < maxPerGroup` (jobs without a group always pass).
- `reserve(job): string | null` (`groupConcurrency.ts:88-92`) computes the group key once at dispatch, increments its active count, and returns the key; `release(group: string | null): void` (`groupConcurrency.ts:95-103`) decrements that captured key even if the processor mutated `job.data`, preventing slot leaks.
- `getNextEligibleJob()` (`worker/runtime/buffer.ts`) scans for the first group
  with capacity. `WorkerState.beginDelivery` and `WorkerState.finishDelivery`
  (`src/client/worker/runtime/state.ts:178-213`) own the exactly-once
  `reserve`/`release` pair on `delivery.reservedGroup`.
- **Group pull-ahead exception** (`worker/runtime/polling.ts`): when the buffer
  is non-empty but every buffered group is blocked, the leased count uses
  `activeJobs` so the worker may discover another runnable group.

## Concurrency & Locking

- Server per-queue rate/concurrency checks (`tryAcquireRateLimit`, `tryAcquireConcurrency`, `releaseConcurrency`) run **inside the shard write lock** held during pull (`pull.ts:127,228`), so check-and-acquire is atomic with respect to other pullers on the same shard. There is no separate limiter lock; the limiter state lives within the shard's lock domain. See the lock hierarchy in [Concurrency & Locking](./concurrency-and-locking.md).
- `LimiterManager` and its `RateLimiter`/`ConcurrencyLimiter` are single-threaded JS objects with no internal locking; safety comes entirely from the surrounding shard lock. `QueueManager.setConcurrency` is synchronous, so the seed scan and the limiter swap cannot interleave with a pull's synchronous dequeue section.
- The acquire-at-pull / release-at-terminal pattern means a slot is held for the full active lifetime of a job. Because concurrency and group slots are keyed by job id, a duplicate or late release is harmless; any exit path that forgets to call `releaseJobResources` would still leak that job's slot; all known paths (ack, fail, stall, lock-expiry, cancel, obliterate-time release, and the management claim ops `moveActiveToWait`/`moveToWaitingChildren`/`moveJobToDelayed`/`discardJob`) route through it (repro: `test/repro-slot-release-claim-paths.test.ts`).
- `ProtocolRateLimiter`, `WorkerRateLimiter`, and `GroupConcurrencyLimiter` are not lock-protected; each is owned by a single connection/worker context.

## Edge Cases & Failure Modes

- **Default = unlimited per queue.** No `RateLimiter`/`ConcurrencyLimiter` exists until explicitly set; `tryAcquire*` returns `true` when absent (`limiterManager.ts:99`, `:153`). Returning a queue to default state (`resume`, `clearRateLimit`, `clearConcurrency`) deletes its `QueueState` map entry via `pruneDefaultState` (`limiterManager.ts:207-216`). The only always-on throttle is the protocol limiter at 10000 req/60s per client (the known "rate limit defaults to Infinity" caveat refers to per-queue limits being off by default).
- **`setGlobalRateLimit(max, duration)` honors `duration` end-to-end** (client → wire `duration` field → `LimiterManager` refill rate), matching BullMQ's `{max per duration}` semantics in both modes. Servers older than 2.8.35 ignore the field and fall back to the 1s bucket. The worker-side `WorkerRateLimiter` independently honors its own `{max, duration}`.
- The official TypeScript and Python network SDKs forward the same custom
  window as wire `duration`; omitting it preserves the broker's 1,000 ms
  default. Real-broker regressions read the applied window through
  `GetQueueLimits` so a silently dropped field cannot pass.
- **`Queue.rateLimit(expireTimeMs)` expires broker-side** (`rateLimit.ts`): both modes set `limit: 1` with a broker-side `ttl`; there is no client timer, so the expiry survives client exit and behaves identically embedded/TCP. Lazy expiry: the limit clears on the first pull or limit read past the deadline. During the window jobs still trickle at 1/sec (token refill), matching the previous approximation. Invalid `expireTimeMs` (non-finite or ≤ 0) throws. A TTL'd limit persisted to `queue_state` is restored with its remaining time on restart and never resurrects once expired.
- **TTL sentinel:** `getRateLimitTtl` returns `-2` when no rate limit exists. A temporary limit returns its remaining broker-side lifetime; a permanent token bucket returns the wait required for the requested token count.
- **`isMaxed` scope:** it reflects the global concurrency limiter, not worker-local concurrency or rate-token availability. With no configured global concurrency it is `false`.
- **Memory bounds.**
  - `SlidingWindowDeque` advances a head pointer for O(1) amortized expiry and compacts the array when `head > 1000` (`rateLimiter.ts:132-135`); the cleanup interval (`safeInterval`) deletes empty per-client deques every `cleanupIntervalMs` (`rateLimiter.ts:221-246`). The maintenance timer is unreferenced: it continues while TCP/HTTP work keeps the process alive but cannot prevent a stopped broker from exiting. Request-time lazy expiry remains authoritative, so timer scheduling never changes admission correctness.
  - The sweep is the only eviction for HTTP clients (TCP clients and WebSocket connections are also dropped on close). `RATE_LIMIT_CLEANUP_MS` of `0`, negative or unreadable keeps the 60,000 ms default with a warning; long periods are honored. Misread forms such as `1e12` fail startup. An unreadable window (`RATE_LIMIT_WINDOW_MS=abc`) also fails startup because it could prevent expiry forever. An unreadable request limit (`RATE_LIMIT_MAX_REQUESTS=abc`) preserves the compatibility behavior of disabling rate limiting, now with a warning; `0` and negative request limits remain errors.
  - `WorkerRateLimiter.evictExpired` advances head and compacts when more than half the token array is dead space (`workerRateLimiter.ts:129-139`).
  - `GroupConcurrencyLimiter.release` deletes a group's map entry once its count hits 0, so idle groups do not accumulate (`groupConcurrency.ts:95-103`).
- **Negative/non-positive limits:** CLI rejects `limit <= 0`; TCP handlers only require a finite number, so `RateLimit limit:0` would create a token bucket that never refills enough to grant a token (effectively blocks the queue). `ConcurrencyLimiter` with limit `0` blocks all pulls.
- **Candidate guard:** `tryDequeueNextJob` reserves the concurrency and group slots under the peeked candidate's id and activates the job it pops only when the two ids match. On a mismatch (or an empty pop) it releases the candidate's slots, returns a popped job to the queue unchanged (it was never checked for expiry, readiness or limits, and a re-keyed reservation would admit it unchecked), logs the mismatch and stops the pull, so no slot is ever held under an id that is not active (`test/pull-dequeue-candidate-guard.test.ts`).
- **Batch pull partial fill:** if rate or concurrency runs out mid-batch, `tryDequeueNextJob` returns `stop`; the batch loop breaks and returns the jobs gathered so far (`pullStateTransition.ts:148-161`, `pull.ts:239-247`), never an error.
- **Slot release on requeue:** a failed processing handoff triggers `requeueJob`, which releases the concurrency slot and group slot before pushing the job back, preventing a permanent slot leak on transient pull failures (`pullStateTransition.ts:212-249`). The job stays in its processing shard until a second critical section removes it; an outcome that reaches it in between releases nothing, because the job no longer holds either slot.
- **ACK in flight during cleanup:** an ACK or fail takes the job out of processing and releases its slots in a later critical section. Cleanup's orphaned-index sweep deletes a `processing` index entry only after a later sweep, at least `ORPHAN_INDEX_CONFIRM_MS` (60 s) on, finds the same location object, so it can no longer make that ACK drop the job and leak its slots (see [Background Tasks](./background-tasks.md)).
- **Limit set while jobs are active:** they count toward it (see Concurrency slot ownership); `isMaxed()` / `GetQueueLimits.maxed` report saturation from the same holder count.
- **Worker rate tokens represent starts:** admission consumes exactly one token
  before the processor is invoked. Completion does not release or add a token;
  capacity returns only when the recorded start leaves the rolling window.

## Configuration

Protocol-level limiter (`rateLimiterEnvConfig()`, `src/infrastructure/server/rateLimiter.ts`).
Values use the shared compatible numeric parser: forms such as `+5000`, `5000.0`
and, for duration fields, `5000ms` retain their parseInt reading, while misread exponent/unit forms are
rejected (see [Configuration](./configuration.md#upgrade-compatibility-with-2910)). An empty
value keeps the default. The rules
are exported (`RATE_LIMIT_WINDOW_SETTING`, `RATE_LIMIT_MAX_REQUESTS_SETTING`,
`RATE_LIMIT_CLEANUP_SETTING`) and the standalone server validates them in
`resolveServerConfig`, so a rejected value prints one `Fatal error:` line before storage
opens or the banner prints. Embedded and programmatic servers keep the lazy
accessor, which applies the same rules when the TCP or HTTP server is created:

| Env var                   | Default | Accepted                     | Meaning                                |
| ------------------------- | ------- | ---------------------------- | -------------------------------------- |
| `RATE_LIMIT_WINDOW_MS`    | 60000   | ms >= 1; 0 disables; negative → 0 with warning; unreadable is an error | Sliding window size per client |
| `RATE_LIMIT_MAX_REQUESTS` | 10000   | >= 1; unreadable → unlimited with warning; 0/negative are errors | Max raw requests per client per window |
| `RATE_LIMIT_CLEANUP_MS`   | 60000   | ms >= 1 (above 2^31 - 1 too); 0/negative/unreadable → default with warning | Interval to evict idle client deques |

Per-queue limits are runtime-set (TCP/HTTP/CLI/SDK), persisted in `queue_state`, and have no env defaults (unset = unlimited).

Worker-local limits are set via `WorkerOptions.limiter: { max, duration,
groupKey? }`. `WorkerOptions.group` is a separate broker-authoritative job-group
policy. `WorkerOptions.concurrency` (default 1) is the Worker's own parallelism
cap and does not replace either server limit.

## Related Docs

- [Job Lifecycle (push / pull / ack / fail)](./job-lifecycle.md)
- [Concurrency & Locking](./concurrency-and-locking.md)
- [Core Queue Engine (QueueManager & Shards)](./core-queue-engine.md)
- [Job Queries & Queue Control](./job-queries-and-control.md)
- [Client SDK: Worker (& sandboxed)](./client-worker-sdk.md)
- [Client SDK: Queue](./client-queue-sdk.md)
- [Job Groups](./job-groups.md)
- [Persistence (SQLite, WriteBuffer, ReadThrough)](./persistence.md)
- [TCP Server Command Handlers](./tcp-server-handlers.md)
- [HTTP / REST / SSE / WebSocket API](./http-api.md)
- [CLI](./cli.md)
- [architecture](../architecture.md)
- [data-model](../data-model.md)
