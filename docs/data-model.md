# Data Model

## Independent agent journal

The optional [`bunqueue/agents`](./features/agent-integrations.md) module uses a
dedicated SQLite file with application ID `0x4251414a`, user version `1`. Header
and committed WAL metadata are checked before SQLite opens existing files. It
adds no queue/workflow tables, transport commands or endpoints.

| Table | Durable identity and fields |
| --- | --- |
| `sessions` | `(execution_id, step_id)` primary key; session_id |
| `events` | cursor INTEGER PRIMARY KEY AUTOINCREMENT, execution_id, step_id, normalized JSON payload; `(execution_id, cursor)` index |
| `retention` | execution_id primary key; actual per-run eviction cursor dropped_through |
| `effects` | `(execution_id, step_id, call_id)` primary key; compare-and-set token, status constrained to pending/completed, JSON result |

Identity strings are nonempty and capped at 4096 UTF-8 bytes. Event defaults are
1000 records per run and 16384 bytes; maxima are 100000 records and 1048576 bytes.
Replay defaults to 100 and caps at 1000 records, with nonnegative safe-integer
after cursors and explicit per-run gaps. Effect results share the payload cap
and require JSON-compatible values. Prompts, raw provider messages, tool arguments
and successful outputs are excluded from progress. Durable business effect
results are caller-controlled. Sessions/effects/run count have no retention bound.

Public AgentEvent, AgentRunIdentity, AgentReplay, AgentTurnOptions,
AgentEffectOptions and EffectReconciliation types describe this optional boundary.
AgentTurnError distinguishes interrupted/failure/cancelled/needs_input/invalid_output.
Its optional recordingError exposes a secondary failure-event persistence error
while preserving the original terminal code and cause. Reconciliation objects
must match exact runtime shapes: not_applied/unknown contain only status;
completed also requires an explicit own result (undefined is supported).
AgentEffectUncertainError prevents repeating pending external work without caller
reconciliation. No remote exactly-once or automatic failed-step compensation
guarantee is introduced.

This document is the authoritative reference for how bunqueue represents data
across its four boundaries:

| Boundary                   | Representation                                | Source of truth                                     |
| -------------------------- | --------------------------------------------- | --------------------------------------------------- |
| **In-memory**              | `CompactJob` (internal queue storage) / plain TS `Job` + collections | `src/domain/types/*`, `src/domain/job/compactJob.ts`, `src/application/types/*` |
| **Local persistence**      | SQLite rows, BLOB = MessagePack               | `src/infrastructure/persistence/schema.ts`          |
| **On-disk (multi-broker)** | PostgreSQL rows, BYTEA = MessagePack          | `src/infrastructure/persistence/postgres/schema.ts` |
| **On-wire**                | msgpack-encoded `Command` / `Response` frames | `src/domain/types/commands/*`, `responses/*`        |

The same logical `Job` crosses the selected boundaries. A client sends a
`PushCommand` over TCP (msgpack). In memory/SQLite mode the server materializes
the job in a shard's `PriorityQueue`; when a data path is configured, the
`WriteBuffer` persists it to `jobs` with structured fields stored as MessagePack
BLOBs. PostgreSQL mode instead admits the encoded job to `bunqueue_jobs` inside
a database transaction and maintains a broker-local compatibility projection
from durable events and repair reads. These shapes are **not identical** —
`childrenCompleted` is reconstructed on reload. Recovery-critical
`stallCount` and all four BullMQ-v5 child-failure policies are persisted so a
restart cannot reset lifecycle or flow semantics.

Cross-references: [Job Lifecycle](./features/job-lifecycle.md),
[Persistence](./features/persistence.md),
[Core Queue Engine](./features/core-queue-engine.md),
[Data Structures](./features/data-structures.md),
[TCP Protocol](./features/tcp-protocol.md).

---

## Job

The core record. Defined in `src/domain/types/jobs/model.ts:43-99`.

```typescript
export interface Job {
  readonly id: JobId; // UUIDv7, branded string (types/jobs/model.ts:1)
  readonly queue: string;
  readonly name: string; // processor routing name, separate from user data
  readonly data: unknown; // user payload (msgpack BLOB on disk)
  readonly priority: number; // ungrouped: higher first; grouped: 0 first, then ascending
  readonly createdAt: number; // epoch ms
  readonly lifo: boolean; // tie-break among equal priority

  // Scheduling
  runAt: number; // createdAt + delay; negative delay keeps a past run time; <=now means ready
  startedAt: number | null; // set when pulled (active)
  completedAt: number | null; // set when completed

  // Retry config
  attempts: number; // attempts consumed so far
  readonly maxAttempts: number;
  readonly backoff: number; // base backoff ms
  readonly backoffConfig: BackoffConfig | null; // persisted in extended_options

  // Timeouts
  readonly ttl: number | null; // time-to-live from createdAt
  readonly timeout: number | null; // max processing time

  // Deduplication
  readonly uniqueKey: string | null;
  readonly cronName?: string; // scheduler-owned generation, persisted in extended_options
  manuallyParked?: boolean; // explicit waiting-children transition, persisted in extended_options
  readonly customId: string | null;

  // Dependencies & workflows
  readonly dependsOn: JobId[];
  readonly parentId: JobId | null;
  childrenIds: JobId[];
  childrenCompleted: number; // runtime only; reset to 0 on reload

  // Metadata
  readonly tags: string[];
  readonly groupId: string | null;

  // Progress tracking
  progress: number; // 0..100
  progressMessage: string | null;

  // Failure info
  stacktrace: string[] | null; // last failure stack, capped (#74)

  // Cleanup config
  readonly removeOnComplete: boolean;
  readonly removeOnFail: boolean;

  // Repeat config
  readonly repeat: RepeatConfig | null; // persisted in extended_options

  // Stall detection
  lastHeartbeat: number;
  readonly stallTimeout: number | null;
  stallCount: number; // persisted; cumulative across restarts

  // BullMQ v5 additional options
  readonly stackTraceLimit: number; // default 10
  readonly keepLogs: number | null;
  readonly sizeLimit: number | null;
  readonly failParentOnFailure: boolean;
  readonly removeDependencyOnFailure: boolean;
  readonly continueParentOnFailure: boolean;
  readonly ignoreDependencyOnFailure: boolean;
  readonly deduplicationTtl: number | null;
  readonly deduplicationExtend: boolean;
  readonly deduplicationReplace: boolean;
  readonly debounceId: string | null;
  readonly debounceTtl: number | null;
  readonly weight?: number; // positive safe integer (> 1 only; omitted when 1, persisted in extended_options)
  readonly durable?: boolean; // persisted in extended_options
  processedBy?: string; // worker name or ID that claimed the job on active transition (omitted until claimed; 0 RAM overhead on CompactJob.prototype; persisted in extended_options)

  timeline: JobTimelineEntry[]; // state-transition log (persisted as BLOB)
}
```

`customId` is a broker-wide identity key, not a per-queue key. When supplied it
also becomes `jobs.id`, whose SQLite primary key is global. Ordinary
memory/SQLite adds check the bounded `customIdMap` LRU (50,000 IDs by default)
and fall back to authoritative `jobIndex` lookup after cache eviction, so live
queued, `waiting-children`, and active generations are preserved across
single, cross-queue, and bulk adds even past the LRU cap. PostgreSQL checks
locked database identity independently. See
[Deduplication & Unique Jobs](./features/deduplication-and-unique.md). After a terminal
generation, reuse retires the completed/DLQ record and its result in the same
SQLite transaction that inserts the new generation (also for a non-durable
add, which then bypasses the `WriteBuffer`), and only afterwards retires the
in-memory record and result/log ownership. Because terminal IDs are reusable,
ordinary adds still must not be used as permanent business deduplication.
Persisted job IDs must be well-formed Unicode. Standalone custom IDs and every
planned atomic-flow ID are rejected if they contain an isolated UTF-16
surrogate, because such values do not round-trip through Bun SQLite TEXT and
could otherwise alias the replacement character after restart.
`FlowProducer` is stricter than standalone `Queue.add`: every planned flow ID
must be unowned by live state, SQLite/DLQ rows, retained completion/timeout
tombstones, retained results, or unresolved reverse-dependency entries. Reuse
therefore rejects the whole `PUSHF` request instead of retiring or rewriting
existing topology. Pure in-memory managers keep those terminal guards in
bounded collections; configured SQLite supplies the durable ownership check.
Flow topology metadata (`__parentId`, `__parentQueue`, `__childrenIds`,
`__flowParentId`, and `__flowParentIds`) is stored inside the data BLOB while
the job name remains in its dedicated field/column. Public Worker and Queue
reads expose those engine-owned fields. Updating flow data merges them back
atomically and rejects caller attempts to replace any reserved `__*` field;
ordinary jobs without topology metadata retain their existing data semantics.

Notable supporting types:

- `JobId = string & { readonly __brand: 'JobId' }`: UUIDv7, generated by
  `Bun.randomUUIDv7()` (`src/domain/job/ids.ts:24-26`).
- `RepeatConfig` (`src/domain/types/jobs/model.ts:15-27`): repeatable-job config (`every`, `pattern`,
  `limit`, `count`, `tz`, …). No dedicated legacy SQLite column; persisted in
  `jobs.extended_options`. PostgreSQL stores it in the complete job payload.
- `BackoffConfig` (`src/domain/types/jobs/model.ts:29-33`): `{ type: 'fixed' | 'exponential'; delay; maxDelay? }`.
  It is also the object form of `JobInput.backoff`, `PushCommand.backoff` and
  `CronJobOptions.backoff`. `DEFAULT_MAX_BACKOFF = 3_600_000` (1h) is the cap when
  `maxDelay` is absent. Backoff math in `calculateBackoff`
  (`src/domain/job/state.ts:64-74`): fixed = ±20% jitter, exponential = `delay * 2^attempts`
  with ±50% jitter, both capped at `maxDelay ?? DEFAULT_MAX_BACKOFF`. A processor
  `DelayedError` uses `calculateDelayedErrorDelay` (same file): the base delay
  (`backoffConfig.delay`, else `backoff`; a base that is not positive, e.g. `0`,
  negative or `NaN`, falls back to `1000`) with no growth or jitter, capped at a
  positive finite `maxDelay`, else `DEFAULT_MAX_BACKOFF`. `maxDelay: 0` does not
  apply to it, so the wait is always positive and finite: DelayedError counts no
  attempt, and a zero wait would re-pull the job in a tight loop. `PULL`/`PULLB` already serialize the whole `Job`,
  so `backoffConfig` (or `null`) reaches TCP workers, which parse it in
  `client/worker/jobParser.ts`.
  `maxDelay` accepts `0..MAX_BACKOFF_DELAY` (`86_400_000`, 24h; `backoff.delay` only
  needs to be finite and `>= 0`, since the cap applies); `0` makes every retry immediate (not a `DelayedError`
  postponement, see above). Every admission path (`PUSH`, `PUSHB`, HTTP push,
  atomic flows, embedded `add`/`addBulk`, cron templates) validates it with the
  shared `validateBackoffField` and rejects a non-numeric, non-finite or
  out-of-range value; `null` counts as absent. A missing object-form `delay` is the
  1000 ms default base (createJob's fallback), as on every path including job
  scheduler templates.
  `createJob` still keeps only a finite in-range value and silently drops anything
  else, for internal callers and stored rows that bypass validation. SQLite
  persists it in `jobs.extended_options`; PostgreSQL keeps it in the MessagePack
  job payload.
- `JobTimelineEntry` (`src/domain/types/jobs/model.ts:35-41`): `{ state, timestamp, worker?, error?, attempt? }`,
  capped at `MAX_TIMELINE_ENTRIES = 20` (`src/domain/job/constants.ts:2`).
- `JobLock` (`src/domain/types/jobs/model.ts:146-155`): `{ jobId, token, owner, createdAt, expiresAt,
lastRenewalAt, renewalCount, ttl }`. `DEFAULT_LOCK_TTL = 30_000`. A lease belongs to an earlier
  processing generation when `job.startedAt > lock.createdAt` (`isLeaseFromEarlierGeneration`,
  `src/domain/job/locks.ts`); a same-millisecond lease is current. Such a stale lease is replaced
  by `createLock`, rejected by lease-token checks, never counts as liveness for cleanup, and its
  expiry never reclaims the current delivery (the lock-expiry sweep only deletes it).

### Job State Machine

The persisted/enum states live in `JobState` (`src/domain/types/jobs/model.ts:6-13`):

| State         | Enum value    | Meaning                                           |
| ------------- | ------------- | ------------------------------------------------- |
| `waiting`     | `Waiting`     | Ready to be pulled (`runAt <= now`, priority `0`) |
| `prioritized` | `Prioritized` | Ready, `priority > 0` (derived from waiting+prio) |
| `delayed`     | `Delayed`     | `runAt > now`, waiting for its scheduled time     |
| `active`      | `Active`      | Pulled by a worker, in `processingShards`         |
| `completed`   | `Completed`   | ACKed successfully                                |
| `failed`      | `Failed`      | Terminal failure → DLQ                            |

Two additional states are reported in counts/queries but are _not_ members of
the `JobState` enum (see `JobCounts`, `src/domain/types/responses/model.ts:50-59`):

- `waiting-children` — parked in `shard.waitingDeps` or `shard.waitingChildren`
  (flow dependency not yet satisfied or explicitly parked by a public move).
  It is derived for in-memory queries and is also a valid SQLite `jobs.state`
  checkpoint so a manual transition survives restart.
  The public `Queue.getJobCounts()` / `getJobCountsAsync()` result includes the
  same `'waiting-children'` bucket (including `0` for an empty queue), so job
  state, listing, and count surfaces use one classification.
- `paused` — present in `JobCounts` for BullMQ parity; pausing is a queue-level
  flag (`QueueState.paused`), jobs are not individually re-stated.

`getJobState` (`src/application/operations/query/state.ts`) derives the state from where the
job currently lives (jobIndex location → shard sub-collection → SQLite fallback
via `resolveStateFromStorage`). The fallback checks a current buffered job
before its SQLite row, including completed jobs evicted from the hot cache. If the index entry
moves mid-lookup (a concurrent pull flipping queue to processing), it chases the
fresh location for up to 4 passes instead of reporting a false `unknown` (2.8.31).

Allowed transitions (enforced across `pull`/`ack`/`fail` operations and
`jobStateTransitions.ts`):

| From                              | To                 | Trigger                                                               |
| --------------------------------- | ------------------ | --------------------------------------------------------------------- |
| `delayed`                         | `waiting`          | scheduler when `runAt <= now`, or `Promote`                           |
| `waiting`                         | `active`           | `PULL` / `PULLB`                                                      |
| `waiting`                         | `waiting-children` | unmet dependency, including a linked `parent` child (`parentLink.ts`) |
| `waiting-children`                | `waiting`          | all `dependsOn` completed                                             |
| `active`                          | `completed`        | `ACK` (`ack`)                                                         |
| `active`                          | `failed`/`delayed` | `FAIL`: retry w/ backoff if `attempts < maxAttempts`                  |
| `active`                          | `waiting`          | `moveActiveToWait` (`jobStateTransitions.ts:17`)                      |
| `active`                          | `waiting-children` | `moveToWaitingChildren` (`jobStateTransitions.ts:99`)                 |
| `waiting`/`active`                | `failed`→DLQ       | `Discard` (`token?` required for a live lease)                        |
| `active`                          | `failed`→DLQ       | timeout / max stalls / max attempts                                   |
| `failed`(DLQ)                     | `waiting`          | `RetryDlq` / auto-retry                                               |
| `failed`(DLQ)                     | removed            | `RemoveDlqJob` / selective permanent deletion                         |
| `waiting`/`prioritized`/`delayed` | `delayed`          | `ChangeDelay` / `MoveToDelayed` (in-place `runAt`)                    |
| `active`                          | `delayed`          | `ChangeDelay` / `MoveToDelayed` (two-phase re-queue)                  |

> `ChangeDelay` and `MoveToDelayed` both carry a **relative** `delay` (ms) and an
> optional lease `token` on the wire; the client converts the public absolute
> `moveToDelayed(id, timestamp)` to `delay = max(0, timestamp - now)`. `delay` is
> required and must be a finite number in both modes (TCP/HTTP handlers,
> `QueueManager.changeDelay`/`changeWaitingDelay`, and the client job methods before
> sending); a negative delay keeps its past run time (`runAt = now + delay`: the job is
> ready at once, ahead of equal-priority FIFO jobs with later run times; priority
> and LIFO ordering still apply. The PostgreSQL engine applies `now +
> max(0, delay)`, as on 2.9.10) and one beyond ±`MAX_JOB_DURATION_MS` is clamped, as
> 2.9.10 applied them (`delayArgument`); a
> non-finite `timestamp` is rejected. In-queue
> jobs route through `changeWaitingDelay`, active jobs through the two-phase
> `moveJobToDelayed` — both share `QueueManager.moveToDelayed`/`changeDelay`
> (`application/queue-manager/job-management.ts`), so `MoveToDelayed` works over TCP/HTTP/MCP for
> waiting **and** active jobs (was previously a silent no-op for waiting jobs).
> An active leased transition requires the exact token. Processor-created Job
> objects capture it for `changeDelay()`, `retry()`, and `discard()`, whose
> public signatures intentionally do not expose a token argument. The
> synchronous `discard()` call is internally awaited by Worker outcome handling
> before its processing generation is released.

Helper predicates: `isDelayed`, `isReady`, `isExpired`, `isTimedOut`,
`canRetry` (`src/domain/job/state.ts`). `isReady` is `!(runAt > now)`, the exact
complement of `isDelayed`, so a NaN `runAt` is ready rather than stuck. `isTimedOut`
is `now >= processingDeadline(job)` (`src/domain/job/timeoutRule.ts`, the rule the
timeout scheduler and the Worker share): an absent, `0` or NaN `timeout` never times
out, and a fractional deadline is rounded up.
`calculateBackoff` always returns a finite delay >= 0 (see
[Job Options Validation](./features/job-options-validation.md#engine-guards)).

---

## JobOptions

`JobInput` (`src/domain/types/jobs/model.ts:97-144`) is the creation-time shape. Defaults are applied
by `createJob` (`src/domain/job/create.ts`) using `JOB_DEFAULTS` (`src/domain/job/constants.ts:5-13`).
`createJob` never stores NaN or a non-number in the `NOT NULL` columns: a NaN
`timestamp`, `delay`, `backoff` (or object `backoff.delay`), `priority` or
`maxAttempts` falls back to now, no delay or the default. A negative `delay` is kept as
in 2.9.10 (`run_at = created_at + delay`, bounded to ±`MAX_JOB_DURATION_MS`): the job is
never `delayed` and, among equal-priority FIFO jobs, sorts ahead of ready jobs
with a later `run_at`. Priority and LIFO ordering still apply.

`lifo` is stored as a boolean whatever the input (`1` is `true`), as the heap
comparator requires; `ChangePriority` normalizes its `lifo` the same way.
`ChangePriority` (any finite priority, a missing one is 0), `Progress`
(`normalizeProgress`, never refused), `Update` (serializable, no size limit) and
`ClearLogs` (`keepLogsArgument`) apply `src/domain/job/mutations.ts`.

Every public path validates the bounded options with `validateJobOptions`
(`src/domain/job/options.ts`) before admission, with the same rule in embedded and
TCP mode (wire field names over TCP/HTTP, SDK names such as `attempts` in the client;
`PUSHB`/`addBulk` prefix `jobs[i]: `). Only what cannot run is refused; every value
2.9.10 ran is admitted and stored by `normalizeJobInput`. A numeric string counts as
its number; "clamped" values above the maximum are stored as the maximum
(`MAX_JOB_DURATION_MS` = 4,320,000,000,000,000 ms):

| Option                                     | Bound                                                                                           |
| ------------------------------------------ | ----------------------------------------------------------------------------------------------- |
| `priority`                                 | finite (grouped: integer 0..2,097,151)                                                          |
| `delay`                                    | finite; negative = a past run time (ready; earlier run times go first among equal-priority FIFO jobs); clamped to ±MAX |
| `ttl`, `timeout`                           | finite, >= 0; clamped                                                                           |
| `stallTimeout`                             | finite                                                                                          |
| `maxAttempts`                              | any number, ±Infinity allowed; stored 1 or less → 1, fraction rounded up, at most 2,147,483,647 |
| `backoff`                                  | finite >= 0; object form: free `type`, `delay` 1000 when missing, `maxDelay` 0..86,400,000      |
| `timestamp`                                | finite, within ±4,320,000,000,000,000                                                           |
| `stackTraceLimit`, `keepLogs`, `sizeLimit` | finite                                                                                          |
| `groupMaxSize`                             | positive safe integer                                                                           |
| `dedup.ttl`, `debounceTtl`                 | finite; clamped                                                                                 |
| `repeat.every`                             | positive finite; clamped                                                                        |
| `PULL`/`PULLB` `minWaitMs`, `minWaiting`   | non-negative safe integer (`0..Number.MAX_SAFE_INTEGER`), default `0` (`src/domain/types/pullFilter.ts`) |
| `PULL`/`PULLB` `tags`                      | array of up to 64 non-empty strings (`1..256` UTF-16 code units, no NUL `\0`); empty array disables (`src/domain/types/pullFilter.ts`) |

| Option                      | Type                                                                | Default      |
| --------------------------- | ------------------------------------------------------------------- | ------------ |
| `data`                      | `unknown` (required)                                                | —            |
| `name`                      | `string` (optional)                                                | `'default'`  |
| `priority`                  | `number`                                                            | `0`          |
| `delay`                     | `number` (ms)                                                       | `0`          |
| `maxAttempts`               | `number`                                                            | `3`          |
| `backoff`                   | `number \| { type: 'fixed'\|'exponential'; delay; maxDelay? }`      | `1000`       |
| `ttl`                       | `number \| null`                                                    | `null`       |
| `timeout`                   | `number \| null`                                                    | `null`       |
| `uniqueKey`                 | `string \| null`                                                    | `null`       |
| `customId`                  | `string \| null`                                                    | `null`       |
| `dependsOn`                 | `JobId[]`                                                           | `[]`         |
| `childrenIds`               | `JobId[]`                                                           | `[]`         |
| `parentId`                  | `JobId \| null`                                                     | `null`       |
| `tags`                      | `string[]`                                                          | `[]`         |
| `groupId`                   | `string \| null`                                                    | `null`       |
| `groupMaxSize`              | `number \| undefined` (positive safe integer cap per group)         | `undefined`  |
| `lifo`                      | `boolean`                                                           | `false`      |
| `removeOnComplete`          | `boolean` (coerced, #90)                                            | `false`      |
| `removeOnFail`              | `boolean` (coerced, #90)                                            | `false`      |
| `stallTimeout`              | `number \| null`                                                    | `null`       |
| `repeat`                    | `{ every?, limit?, pattern?, count?, tz?, … }`                      | `null`       |
| `dedup`                     | `{ ttl?, extend?, replace? }`                                       | see below    |
| `durable`                   | `boolean` (SQLite: bypass buffer; PostgreSQL: no durability change) | `false`      |
| `stackTraceLimit`           | `number`                                                            | `10`         |
| `keepLogs`                  | `number \| null`                                                    | `null`       |
| `sizeLimit`                 | `number \| null`                                                    | `null`       |
| `failParentOnFailure`       | `boolean`                                                           | `false`      |
| `removeDependencyOnFailure` | `boolean`                                                           | `false`      |
| `continueParentOnFailure`   | `boolean`                                                           | `false`      |
| `ignoreDependencyOnFailure` | `boolean`                                                           | `false`      |
| `debounceId`                | `string \| null`                                                    | `null`       |
| `debounceTtl`               | `number \| null`                                                    | `null`       |
| `timestamp`                 | `number` (overrides `createdAt`)                                    | `Date.now()` |

`dedup` maps onto job fields via `parseBullMQV5Options` (`src/domain/job/create.ts:95-110`):
`deduplicationTtl = dedup.ttl ?? null`, `deduplicationExtend = dedup.extend ??
false`, `deduplicationReplace = dedup.replace ?? false`.

The client-facing `JobOptions` uses `group?: { id: string | number }`.
`normalizeGroupId` rejects empty/over-256-character values, NUL characters,
unsafe numbers, and non-string/non-number coercion, then maps the ID to internal
`JobInput.groupId: string | null`. `add`, `addBulk`, and flow admission all
perform the same conversion. Group membership persists in `jobs.group_id` and
is exposed again as `job.opts.group`.

See [Deduplication & Unique Jobs](./features/deduplication-and-unique.md).

---

## Queue Configuration Types

Defined in `src/domain/types/queue.ts`.

```typescript
export interface QueueState {
  // src/domain/types/queue.ts:9-19
  readonly name: string;
  paused: boolean;
  rateLimit: number | null; // token-bucket capacity
  rateLimitDuration: number | null; // window ms (null = 1000ms default)
  rateLimitExpiresAt: number | null; // epoch ms auto-expiry (null = permanent)
  concurrencyLimit: number | null; // max active jobs
  activeCount: number;
}
```

`createQueueState` defaults everything off (`paused:false`, limits `null`,
`activeCount:0`). This is the row persisted in `queue_state` (see schema) for
control-state recovery (#100). `rateLimitDuration` makes the limit mean
"`rateLimit` per `duration` ms" (refill rate = `limit / (duration/1000)`
tokens/sec); `rateLimitExpiresAt` is checked lazily on acquire, limit reads, and
empty-queue policy reconciliation — an expired limit clears itself broker-side,
and recovery skips already-expired rows (restoring live ones with their
remaining TTL).

Two runtime limiter classes back the config:

- `RateLimiter` (`src/domain/types/queue.ts:35-87`): token-bucket; `tryAcquire()`, `refill()`
  based on elapsed seconds × `refillRate` (defaults to `capacity`).
- `ConcurrencyLimiter` (`src/domain/types/queue.ts:98-134`): `holders: Set<JobId>` of the
  jobs holding a slot (the active count is its size), with `tryAcquire(jobId)`,
  `release(jobId)`, `setLimit`. `constructor(limit, activeJobIds?)` seeds the holders with the
  queue's jobs already active, so a limit set or re-set while jobs run counts them (BullMQ
  global-concurrency parity). Releasing a job that holds no slot is a no-op. Exists only while
  the queue has a concurrency limit; `setLimit` keeps the holders, `clearConcurrency` drops them.

Group concurrency slots use the same ownership rule on the shard
(`src/domain/queue/shard/keys.ts`): `activeGroupHolders: Map<queue, Map<JobId,
groupId>>` records every admitted grouped job, `activeGroupCounts` is the
per-group count derived from it, and `releaseGroup(queue, groupId, jobId)`
changes the count only when that job holds a slot of that group.

Supporting enums/types:

- `JobLocation` (`src/domain/types/queue.ts:137-141`): the jobIndex value:
  `{type:'queue',shardIdx,queueName}` | `{type:'processing',shardIdx,queueName}` |
  `{type:'completed',queueName}` | `{type:'dlq',queueName}`. Queued and DLQ entries
  reuse bounded frozen flyweights (`src/domain/queue/jobLocation.ts`) so a large backlog
  does not allocate one wrapper per job. Only a pull installs a `processing` entry and
  each pull always allocates a fresh object (never interned), so that object identifies
  one delivery.
- `ClientJobOwner` (`src/application/clientOwnership.ts`): `{ clientId, delivery }`: the TCP/WS/SSE
  connection that registered a job and the `jobIndex` entry current at registration. Disconnect
  release acts on a job only while `jobIndex.get(id)` is still that `processing` object.
- `EventType` (`src/domain/types/queue.ts:144-160`): 14 event types: `pushed`, `pulled`,
  `completed`, `failed`, `progress`, `stalled`, `removed`, `delayed`,
  `duplicated`, `retried`, `waiting-children`, `drained`, `paused`, `resumed`.
- `JobEvent` (`src/domain/types/queue.ts:163-177`): broadcast shape for subscribers.

See [Rate Limiting & Concurrency](./features/rate-limiting-and-concurrency.md),
[Concurrency & Locking](./features/concurrency-and-locking.md).

### Job group pull policy

```typescript
interface GroupWorkerOptions {
  concurrency?: number;
  limit?: { max: number; duration: number };
}
```

`WorkerOptions.group` travels with every `PULL`/`PULLB`. Both fields are
positive safe integers when supplied. Omission means unlimited group
concurrency and no group rate limit. Stored per-group overrides replace a
corresponding Worker default but do not enable a policy whose default was
omitted. See [Job Groups](./features/job-groups.md).

---

## DLQ Entry

Defined in `src/domain/types/dlq.ts`.

```typescript
export const enum FailureReason {
  // dlq.ts:9-24
  ExplicitFail = 'explicit_fail',
  MaxAttemptsExceeded = 'max_attempts_exceeded',
  Timeout = 'timeout',
  Stalled = 'stalled',
  TtlExpired = 'ttl_expired',
  WorkerLost = 'worker_lost',
  Unknown = 'unknown',
}

export interface AttemptRecord {
  // dlq.ts:27-40
  readonly attempt: number; // 1-based
  readonly startedAt: number;
  readonly failedAt: number;
  readonly reason: FailureReason;
  readonly error: string | null;
  readonly duration: number; // ms
}

export interface DlqEntry {
  // dlq.ts:127-146
  readonly job: Job; // full original job
  readonly enteredAt: number;
  readonly reason: FailureReason;
  readonly error: string | null;
  readonly attempts: AttemptRecord[]; // full attempt history
  retryCount: number; // retries from DLQ
  lastRetryAt: number | null;
  nextRetryAt: number | null; // null = no auto-retry
  readonly expiresAt: number | null; // null = never expire
}
```

`DlqConfig` (`dlq.ts:149-160`) with `DEFAULT_DLQ_CONFIG` (`dlq.ts:163-169`):

| Field               | Default            | Meaning                          |
| ------------------- | ------------------ | -------------------------------- |
| `autoRetry`         | `false`            | enable auto-retry from DLQ       |
| `autoRetryInterval` | `3_600_000` (1h)   | base interval (exponential)      |
| `maxAutoRetries`    | `3`                | retries before giving up         |
| `maxAge`            | `604_800_000` (7d) | age before auto-purge (`null`=∞) |
| `maxEntries`        | `10000`            | per-queue cap                    |

Auto-retry uses exponential backoff: `autoRetryInterval * 2^(retryCount-1)`
(`scheduleNextRetry`, `dlq.ts:241-253`). Lifecycle helpers: `createDlqEntry`,
`addAttemptRecord`, `isDlqEntryExpired`, `canAutoRetry`. Query/stats shapes:
`DlqFilter` (`dlq.ts:256-273`), `DlqStats` (`dlq.ts:276-291`).

The entire `DlqEntry` is persisted as a single MessagePack BLOB in the `dlq`
table's `entry` column. See [Dead Letter Queue](./features/dead-letter-queue.md).

While an automatic DLQ retry is waiting or active, its original entry times,
attempt history, retry count and next backoff live in a non-enumerable Job
symbol and in `jobs.dlq_retry_state`. This state is absent from the public Job
wire shape. Completion and manual retry clear it (by assigning `undefined`, so
the Job keeps its hidden class); a terminal re-failure consumes
it to reconstruct the same bounded DLQ generation.

`DlqEntry.reason` is the final failure classification, while each
`AttemptRecord.reason` describes its own attempt. The timeout deadline scheduler passes
`FailureReason.Timeout` explicitly through the internal failure transition, so
timeout history and terminal classification survive retries and SQLite restart.
Ordinary processor failures keep their existing `ExplicitFail` retry records
and `MaxAttemptsExceeded` terminal reason. `TtlExpired` and `WorkerLost` remain
reserved enum values; current TTL removal and disconnect recovery do not emit
them as terminal DLQ entries.

---

## Cron / Scheduler Model

Defined in `src/domain/types/cron.ts`.

```typescript
export interface CronJob {
  // cron.ts:31-56
  readonly name: string; // primary key
  readonly jobName: string; // name assigned to spawned jobs (default 'default')
  readonly queue: string;
  readonly data: unknown;
  readonly schedule: string | null; // cron pattern
  readonly repeatEvery: number | null; // positive safe-integer ms interval (alt. to schedule)
  readonly priority: number;
  readonly timezone: string | null; // IANA, e.g. "Europe/Rome"
  nextRun: number; // mutable
  executions: number; // mutable count
  readonly maxLimit: number | null; // null = unlimited
  readonly uniqueKey: string | null;
  readonly dedup: CronDedup | null; // { ttl?, extend?, replace? }
  readonly skipMissedOnRestart: boolean;
  readonly skipIfNoWorker: boolean;
  readonly preventOverlap: boolean;
  readonly jobOptions: CronJobOptions | null; // retry/cleanup policy (#86)
}
```

`CronJobInput` (`cron.ts:59-84`) is the creation shape; `createCronJob`
(`cron.ts:106-132`) requires either `schedule` or `repeatEvery`, rejects a supplied
interval unless it is a positive safe integer in milliseconds, and applies
defaults: `priority:0`, `executions:0`, `skipMissedOnRestart:true`,
`skipIfNoWorker:false`, `preventOverlap:true`. **Important:** `maxLimit <= 0`
is normalized to `null` (unlimited) — storing `0` would make `isAtLimit`
treat the cron as already exhausted (`cron.ts:124`). When both timing fields are
valid, `schedule` takes precedence for compatibility.

`CronJobOptions` (`cron.ts:20-28`) is the per-spawn subset of `JobInput`:
`maxAttempts`, `backoff`, `timeout`, `delay`, `stallTimeout`,
`removeOnComplete`, `removeOnFail`. `backoff` has the `number | BackoffConfig`
shape, so a spawned job inherits `maxDelay`. `assertValidCronInput` validates
these template fields (messages prefixed `jobOptions.`), the spawned `priority`
and `dedup.ttl` with the PUSH rules (refusing only what a job cannot run with, so every
template 2.9.10 stored is accepted), and caps `repeatEvery` at `MAX_JOB_DURATION_MS`,
in every backend. Spawned jobs are normalized like added ones (`normalizeJobInput`). Persisted definitions are not re-validated on load (that would block
startup): each invalid one logs a single warning naming the cron and the problem,
and `createJob` and `calculateBackoff` keep a legacy template's values safe.

Predicates: `isAtLimit` (`cron.ts:160-163`), `isDue` (`cron.ts:166-168`).
The SQLite engine persists this in `cron_jobs`; `dedup` and `jobOptions` are
BLOBs. The PostgreSQL engine persists the complete MessagePack cron value in
`bunqueue_crons.payload` beside indexed `next_run`/execution fields.

See [Scheduler & Cron](./features/scheduler-and-cron.md).

---

## Worker Model

Defined in `src/domain/types/worker.ts`. Worker registrations are in-memory only
in the memory/SQLite engine. PostgreSQL multi-broker mode also stores the encoded
worker, broker/client ownership, queue array, and heartbeat in
`bunqueue_workers`, so every broker sees the same registry.

```typescript
export type WorkerId = string;

export interface Worker {
  // worker.ts:11-26
  id: WorkerId;
  name: string;
  queues: string[];
  concurrency: number;
  hostname: string;
  pid: number;
  registeredAt: number;
  lastSeen: number; // updated by Heartbeat
  activeJobs: number;
  processedJobs: number;
  failedJobs: number;
  currentJob: string | null;
  clientId: string | null; // TCP client that registered (for cleanup)
}
```

`createWorker` (`worker.ts:38-60`) defaults `concurrency:1`,
`hostname:'unknown'`, `pid:0`, and generates `id` via `uuid()` if not given.
A worker is live while `now - lastSeen < WORKER_TIMEOUT_MS` (default 30000) and is
removed after three times that window by a sweep every `WORKER_CLEANUP_INTERVAL_MS`
(default 60000). Both are whole milliseconds >= 1, read once per process through
`workerTimeoutMs()` / `workerCleanupIntervalMs()` (`src/shared/workerTimeouts.ts`).
`validateWorkerName` and `normalizeWorkerName` (`src/domain/types/worker.ts`) validate
and trim optional worker display names (non-empty, `1..256` UTF-16 code units, no NUL `\0`).

```typescript
export interface JobLogEntry {
  // worker.ts:63-67
  timestamp: number;
  level: 'info' | 'warn' | 'error';
  message: string;
}
```

See [Workers Management](./features/workers-management.md).

---

## Webhook Model

Defined in `src/domain/types/webhook.ts`.

```typescript
export const WEBHOOK_EVENTS = [
  // webhook.ts:16-22
  'job.pushed',
  'job.started',
  'job.completed',
  'job.failed',
  'job.progress',
] as const;

// 'job.stalled' accepted on stored webhooks for back-compat but never emitted.
export type WebhookEvent = (typeof WEBHOOK_EVENTS)[number] | 'job.stalled';

export interface Webhook {
  // webhook.ts:31-42
  id: WebhookId; // uuid
  url: string;
  events: WebhookEvent[];
  queue: string | null; // null = all queues
  secret: string | null; // HMAC signing
  createdAt: number;
  lastTriggered: number | null;
  successCount: number;
  failureCount: number;
  enabled: boolean;
}

export interface WebhookPayload {
  // webhook.ts:66-74
  event: WebhookEvent;
  timestamp: number;
  jobId: string;
  queue: string;
  data?: unknown;
  error?: string;
  progress?: number;
}
```

`createWebhook` (`webhook.ts:45-63`) starts a webhook `enabled:true` with zeroed
counters. See [Webhooks & Events](./features/webhooks-and-events.md).

---

## Stall & Deduplication Types

### Stall (`src/domain/types/stall.ts`)

```typescript
export interface StallConfig {
  // stall.ts:9-18
  enabled: boolean; // default true
  stallInterval: number; // default 30_000 ms
  maxStalls: number; // default 3
  gracePeriod: number; // default 5_000 ms
}
// DEFAULT_STALL_CONFIG at stall.ts:21-26

export interface StallCheckResult {
  // stall.ts:29-38
  isStalled: boolean;
  stalledFor: number;
  shouldMoveToDlq: boolean;
  newStallCount: number;
}
```

`checkStall` (`stall.ts:41-89`): not-stalled while `startedAt === null` or
within `gracePeriod`; otherwise stalled when `now - lastHeartbeat > stallInterval`
(per-job `stallTimeout` overrides config). `StallAction` (`stall.ts:92-99`):
`Retry` | `MoveToDlq` | `Keep`. See [Stall detection](./features/concurrency-and-locking.md).

### Deduplication (`src/domain/types/deduplication.ts`)

```typescript
export type DeduplicationStrategy = 'reject' | 'extend' | 'replace';

export interface DeduplicationOptions {
  // deduplication.ts:14-23
  id: string; // maps to job.uniqueKey
  ttl?: number; // no expiry if unset
  extend?: boolean; // reset TTL instead of rejecting
  replace?: boolean; // replace data instead of rejecting
}

export interface UniqueKeyEntry {
  // deduplication.ts:28-35
  jobId: JobId;
  expiresAt: number | null; // null = never
  registeredAt: number;
}
```

`getDeduplicationStrategy` (`deduplication.ts:40-44`) resolves precedence
`replace > extend > reject`. See
[Deduplication & Unique Jobs](./features/deduplication-and-unique.md).

---

## Server Configuration Types

The server's settings come from CLI flags, the config file (`BunqueueConfig`,
`src/config/types.ts`), env vars and defaults, in that order of precedence, and
resolve into `ResolvedConfig` (`src/config/resolve.ts`). Every numeric setting is
declared once in `SETTINGS` (`src/config/settings.ts`): env names (aliases in
priority order), config-file key, CLI flag, accepted range and default.

```typescript
interface ResolvedConfig {
  // ...ports, host, sockets, TLS, auth, storage, PostgreSQL, telemetry, backup flag...
  shutdownTimeoutMs: number; // >= 0
  statsIntervalMs: number; // >= 1
  webhookMaxRetries: number; // WEBHOOK_MAX_RETRIES > 3 (file webhooks.* ignored)
  webhookRetryDelayMs: number; // WEBHOOK_RETRY_DELAY_MS > 1000
  workerTimeoutMs: number; // WORKER_TIMEOUT_MS > 30000 (file timeouts.worker ignored)
  lockTimeoutMs: number; // LOCK_TIMEOUT_MS > 5000 (file timeouts.lock ignored)
  logLevel: 'debug' | 'info' | 'warn' | 'error' | undefined; // logging.level > LOG_LEVEL > info
  logFormat: 'text' | 'json'; // logging.format > LOG_FORMAT > text
  configWarnings: string[]; // unknown config-file keys, tolerated values
  // Memory/SQLite only: result retention of jobs removed on completion (0 = off).
  // storage.* > BUNQUEUE_REMOVED_RESULT_RETENTION_MS / BUNQUEUE_MAX_REMOVED_RESULTS
  // (flags --removed-result-retention-ms / --max-removed-results); invalid = default.
  removedResultRetentionMs: number; // ms >= 0, default 60000
  maxRemovedResults: number; // >= 0, default 1000
}

// src/infrastructure/backup/s3BackupConfig.ts
interface S3BackupConfig {
  // ...credentials, bucket, endpoint, region, interval, retention, prefix, path...
  configErrors?: readonly string[]; // problems naming the setting: the backup never runs
}

// src/config/componentEnv.ts — read when the component is created
interface WebhookDelivery {
  readonly maxRetries: number; // attempts per event, first try included (>= 1)
  readonly retryDelayMs: number; // attempt n + 1 waits retryDelayMs * n (>= 0)
}
interface MonitoringThresholds {
  readonly queueIdleMs: number; // QUEUE_IDLE_THRESHOLD_MS, 0 = off
  readonly queueSize: number; // QUEUE_SIZE_THRESHOLD, 0 = off
  readonly workerOverloadMs: number; // WORKER_OVERLOAD_THRESHOLD_MS, 0 = off
  readonly memoryWarningMb: number; // MEMORY_WARNING_MB, 0 = off
  readonly storageWarningMb: number; // STORAGE_WARNING_MB, 0 = off
}
```

Validation rules (all sources):

- Env vars and CLI flags must read as a whole number within range. The forms
  `parseInt` read as meant are accepted (`+6789`, `1500.5` read as 1500, `5000ms`,
  `512MB`, `60000 # comment`); the forms it misread are errors (`1e12`, `5s`, `1.5e3`); an
  empty env var means unset. One parser does this for every whole-number env var:
  `parseIntegerEnv` (`src/shared/durations.ts`). A setting 2.9.10 replaced when
  invalid (`SETTINGS[...].legacy`: a `-1` threshold means 0, an invalid count means
  the default, an invalid retention means off) keeps that value, with a warning.
- Boolean env vars honour `1`/`0`, `true`/`false`, `yes`/`no`, `on`/`off` in any
  case; another word keeps 2.9.10's value, with a warning. `LOG_LEVEL` /
  `LOG_FORMAT` (and `logging.*` in the file) accept their values in any case and
  the aliases `warning`, `trace`, `verbose`, `fatal`, `critical`; another word is a
  warning.
- Config-file numbers must be finite and within range; a fraction is rounded
  down; ports, `timeouts.shutdown` / `stats` and the backup interval/retention also
  take a numeric string. `null` means unset; `storage.completedRetentionMs: null` is
  "disabled". A boolean given as another type keeps its 2.9.10 truthiness (`'false'`
  is true), with a warning; `cors.origins` takes a comma-separated
  string. `timeouts.worker`, `timeouts.lock` and `webhooks.*` are ignored, with a
  warning. Other keys must have their declared type.
- Unknown keys and tolerated values are warnings in `configWarnings`.
- Settings of a feature that is off (PostgreSQL on another driver, Cloud without
  Cloud, S3 backup disabled, the never-applied `BUNQUEUE_CLOUD_INTERVAL_MS`) are
  warnings. An enabled S3 backup that cannot run (missing bucket or credentials,
  an invalid interval or retention) never stops the server: `configErrors` names
  each problem and the scheduler logs them and runs no backup.
- Any other error throws a `ConfigError` (`problems: string[]`) that names each
  env var, config key or flag, and the server does not start.

`MonitoringState` (`src/application/monitoringChecks.ts`) carries the
`MonitoringThresholds` it was created with. See
[Configuration & Entrypoint](./features/configuration.md) for the full table.

---

## Wire Protocol Types

TCP frames are msgpack-encoded `Command` (request) and `Response` (reply)
objects. Every command extends `BaseCommand` (`src/domain/types/commands/base.ts:2-5`): a `cmd`
discriminator string plus an optional `reqId` for pipelining correlation. Every
response extends `BaseResponse` (`src/domain/types/responses/model.ts:6-9`): `{ ok: boolean; reqId? }`.

### Commands

The discriminated union `Command` (`src/domain/types/commands/union.ts:13-120`) covers the protocol command surface.
Representative shapes:

```typescript
export interface PushCommand extends BaseCommand {
  // src/domain/types/commands/core.ts:6-54
  readonly cmd: 'PUSH';
  readonly queue: string;
  readonly name?: string; // processor routing name, default 'default'
  readonly data: unknown;
  readonly priority?: number;
  readonly delay?: number;
  readonly maxAttempts?: number;
  readonly jobId?: string; // == customId
  readonly dependsOn?: string[];
  readonly durable?: boolean;
  readonly dedup?: { ttl?; extend?; replace? };
  // … plus ttl, timeout, uniqueKey, parentId, tags, groupId, groupMaxSize, lifo,
  //   removeOnComplete/Fail, repeat, stallTimeout, flow flags, timestamp …
}

export interface PushFlowCommand extends BaseCommand {
  readonly cmd: 'PUSHF';
  readonly jobs: AtomicFlowJobInput[]; // fully-resolved IDs and graph edges
}

export interface PullCommand extends BaseCommand {
  // src/domain/types/commands/core.ts:68-80
  readonly cmd: 'PULL';
  readonly queue: string;
  readonly timeout?: number; // wire long-poll ms, finite 0..60000; direct QueueManager waits differ
  readonly owner?: string; // lock owner id
  readonly workerName?: string; // optional trimmed worker display name (1..256 chars, no NUL) for job.processedBy
  readonly lockTtl?: number; // default 30000; any finite number (2.9.10), not NaN/Infinity
  readonly detach?: boolean; // don't auto-release on disconnect
  readonly group?: GroupPullOptions; // optional per-pull group concurrency, rate limit, or affinity
  readonly minWaitMs?: number; // optional minimum job readiness age (ms)
  readonly minWaiting?: number; // optional minimum ready non-expired queue depth
  readonly tags?: string[]; // optional worker capability tags (ALL containment)
}

export interface AckCommand extends BaseCommand {
  // src/domain/types/commands/core.ts:87-93
  readonly cmd: 'ACK';
  readonly id: string;
  readonly result?: unknown;
  readonly token?: string; // lock token verification
  readonly removeOnComplete?: boolean; // optional per-ACK removal override
}

export interface FailCommand extends BaseCommand {
  // src/domain/types/commands/core.ts:103-111
  readonly cmd: 'FAIL';
  readonly id: string;
  readonly error?: string;
  readonly token?: string;
  readonly unrecoverable?: boolean; // skip remaining retries
  readonly stack?: string[]; // persisted server-side, capped (#74)
  readonly removeOnFail?: boolean; // optional per-FAIL removal override
}
```

Command families (each is a `cmd`-tagged interface under `src/domain/types/commands/`; the legacy `command.ts` file is only a compatibility barrel): **Core**
(`PUSH`/`PUSHB`/`PUSHF`/`PULL`/`PULLB`/`ACK`/`ACKB`/`FAIL`), **Query** (`GetJob`,
`GetState`, `GetResult`, `GetJobs`, `GetJobCounts`, `GetCountsPerPriority`,
`GetJobByCustomId`, `Count`, `GetProgress`, `GetQueueLimits`,
`GetDeduplicationJobId`), **Management** (`Cancel`,
`Progress`, `Update`, `ChangePriority`, `Promote`, `WaitJob`, `MoveToDelayed`,
`MoveToWaitingChildren`, `Discard`, `MoveToWait`, `PromoteJobs`, `ChangeDelay`,
`RemoveDeduplicationKey`, `RemoveJobDeduplicationKey`), **Queue Control**
(`Pause`, `Resume`, `IsPaused`, `Drain`, `Obliterate`, `ListQueues`, `Clean`),
**DLQ** (`Dlq`, `GetDlqStats`, `RetryDlq`, `PurgeDlq`, `RemoveDlqJob`, `RetryCompleted`), **Rate/Concurrency**
(`RateLimit`, `SetConcurrency`, `*Clear`, `GetGroupJobsCount`,
`GetGroupsJobsCount`, `GetGroupActiveCount`, `Set/Get/RemoveGroupRateLimit`,
`GetGroupRateLimitTtl`, `Set/Get/RemoveGroupConcurrency`, `PauseGroup`,
`ResumeGroup`, `IsGroupPaused`, and `RateLimitGroup`), **Config** (`Set/GetStallConfig`,
`Set/GetDlqConfig`), **Cron** (`Cron`, `CronDelete`, `CronList`, `CronGet`),
**Logs** (`AddLog`, `GetLogs`, `ClearLogs`), **Heartbeat/Workers** (`Heartbeat`,
`JobHeartbeat`, `JobHeartbeatB`, `Ping`, `Register/UnregisterWorker`,
`ListWorkers`, `ExtendLock(s)`), **Webhooks** (`AddWebhook`, `RemoveWebhook`,
`ListWebhooks`, `SetWebhookEnabled`), **Flow** (`PUSHF`, `GetChildrenValues`,
`UpdateParent`, `GetFailed/IgnoredChildren*`, `RemoveChildDependency`,
`RemoveUnprocessedChildren`), **Monitoring** (`Stats`, `Metrics`, `TrimEvents`,
`Prometheus`, `StorageStatus`, `CompactMemory`), **Dashboard** (`DashboardOverview/Queues/Queue`),
**Auth/Negotiation** (`Auth`, `Hello`), and **Events / Job Streams** (`SubscribeEvents`,
`UnsubscribeEvents`, `StreamChunk`, `GetJobStream`, `SubscribeJobStream`,
`UnsubscribeJobStream`). `SubscribeEvents` carries a validated queue key and an
optional `eventTypes` filter (1 to 32 event type names; absent = every type);
`UnsubscribeEvents` has no payload. Lease durations (`PULL`/`PULLB` `lockTtl`,
`ExtendLock` `duration`, `ExtendLocks` `durations[i]`, a non-zero `JobHeartbeat`
`duration`) must be finite numbers (any sign, passed through as on 2.9.10, so a 2.9.10
Worker with `lockDuration: 0` keeps working); NaN, an infinity or a string is refused;
omitted means the default/current TTL, and an invalid `ExtendLocks` entry rejects the whole batch
(`durations[i]: ...`) before any lease changes. `HelloCommand` negotiates
`protocolVersion` and `ProtocolCapability[]`. Protocol revision 3 advertises
`pipelining` and `separate-job-name`: job envelopes expose top-level `name`
while preserving `data` as the original user value. Only the inbound legacy
decoder interprets an object-shaped `data.name` when top-level `name` is absent.

`StorageStatus` returns `{ data: { diskFull, error, since } }`. The manager keeps
the full internal diagnostic, but server/MCP/Cloud client projections replace a
non-disk storage error with `Internal server error`. SQLite disk-full responses
retain their existing actionable message and timestamp. A non-null error marks
health/readiness degraded even when `diskFull` is false.

`GetJobsCommand` carries optional `state`, `limit`, `offset`, and `asc`. The
server defaults `asc` to `true`; `false` reverses the stable createdAt/job-id
order before applying the page range.

The extended introspection/DLQ shapes are:

- `Dlq { queue, count?, filter? }` returns `{ jobs, entries }`; `entries`
  preserve the full failure metadata and embedded job snapshot.
- `GetDlqStats { queue }` returns `{ data: { stats } }`.
- `RetryDlq { queue, jobId?, count?, filter? }` returns the applied `count`.
- `RemoveDlqJob { queue, jobId }` returns `{ data: { removed } }`. It is an
  idempotent permanent deletion: `false` means no matching entry, while command
  errors remain error responses.
- `RetryCompleted { queue, id?, count?, timestamp? }` applies the optional
  terminal-time cutoff before the count cap. Each applied transition atomically
  changes the durable job to `waiting` and removes its `job_results` row before
  publishing the new in-memory generation. Attempts, progress/message,
  processing/completion timestamps, and heartbeat are reset; stacktrace and
  timeline history are preserved, with a new `waiting` timeline entry.
- `GetQueueLimits { queue, maxJobs? }` returns
  `{ data: { limits: { rateLimit, rateLimitTtl, concurrencyLimit, maxed } } }`.
- Deduplication lookup/removal responses use `data.jobId`, `data.count`, or
  `data.removed` respectively.

`UpdateParent` is retained for legacy multi-command flow clients. When
`parent.childrenIds` already contains the child, it is a child-only replacement
of the temporary `pending` parent marker and is legal even after the parent
became active or terminal. It does not reschedule or rewrite the parent.
Persisted `jobs`/DLQ child data and a `flow_failures` row keyed by the temporary
parent are updated in one transaction. If the edge is not predeclared, both
sides can be extended only while the parent is still queued.

### Responses

The `Response` union (`src/domain/types/responses/model.ts:155-176`) is also discriminated by shape, all
sharing `ok`. Key variants:

| Response                              | Shape (besides `ok`)                                      | Used by            |
| ------------------------------------- | --------------------------------------------------------- | ------------------ |
| `OkResponse`                          | `{ id? }`                                                 | PUSH, ACK, …       |
| `DataResponse<AckAlreadyFinalized>`   | `{ data: { applied:false; reason:'already-finalized' } }` | retired ACK / FAIL |
| `DataResponse<AckBatchIgnored>`       | `{ data: { ignoredIds; ignoredIndices } }`                | mixed retired ACKB |
| `BatchResponse`                       | `{ ids: string[] }`                                       | PUSHB              |
| `DataResponse<AtomicFlowBatchResult>` | `{ data: { jobs: Job[] } }`                               | PUSHF              |
| `JobResponse`                         | `{ job: Job }`                                            | GetJob             |
| `NullableJobResponse`                 | `{ job: Job \| null }`                                    | —                  |
| `PulledJobResponse`                   | `{ job: Job\|null; token: string\|null }`                 | PULL               |
| `PulledJobsResponse`                  | `{ jobs: Job[]; tokens: string[] }`                       | PULLB              |
| `JobsResponse`                        | `{ jobs: Job[] }`                                         | GetJobs            |
| `StateResponse`                       | `{ id; state: JobState }`                                 | GetState           |
| `ResultResponse`                      | `{ id; result: unknown }`                                 | GetResult          |
| `JobCountsResponse`                   | `{ counts: JobCounts }`                                   | GetJobCounts       |
| `QueuesResponse`                      | `{ queues: QueueInfo[] }`                                 | ListQueues         |
| `ProgressResponse`                    | `{ progress: number; message: string\|null }`             | GetProgress        |
| `BoolResponse`                        | `{ value: boolean }`                                      | IsPaused           |
| `CountResponse`                       | `{ count: number; ids?: string[] }`                       | Count / Clean      |
| `StatsResponse`                       | `{ stats: StatsData }`                                    | Stats              |
| `MetricsResponse`                     | `{ metrics: MetricsData }`                                | Metrics            |
| `CronResponse`                        | `{ cron: CronInfo }`                                      | Cron               |
| `CronListResponse`                    | `{ crons: CronInfo[] }`                                   | CronList           |
| `HelloResponse`                       | `{ protocolVersion; capabilities; server; version }`      | Hello              |
| `DataResponse<T>`                     | `{ data: T }`                                             | generic payloads   |
| `ErrorResponse`                       | `{ ok: false; error: string }`                            | failures           |

Normal ACK/FAIL/ACKB responses retain their historical `OkResponse` shape.
The data envelopes appear only when an exact timeout or retired-cron
generation lost the outcome race. `ignoredIndices` is aligned with the ACKB
input and remains authoritative when a job ID occurs more than once.

At the QueueManager boundary, an absent result is `undefined`, while a
completed job whose persisted result is JSON/MessagePack `null` returns `null`.
The SQLite adapter retains its lower-level nullable lookup; `hasResult(id)` is
used only to disambiguate those two public states. Falsy values are otherwise
returned unchanged.

Queue event delivery is server-initiated and therefore is not a `Response`:

```typescript
interface EventEnvelope {
  readonly type: 'event';
  readonly event: JobEvent;
}
```

It is emitted only on a connection that acknowledged `SubscribeEvents`, has no
`reqId`, and shares the same four-byte framing and MessagePack encoding.

Per-job incremental streaming uses two additional server-initiated envelopes on connections that acknowledged `SubscribeJobStream`:

```typescript
interface JobStreamFrame {
  readonly type: 'stream';
  readonly jobId: string;
  readonly chunk: { seq: number; event: string; data: unknown; timestamp: number };
}
interface JobStreamEndFrame {
  readonly type: 'streamEnd';
  readonly jobId: string;
  readonly state: string;
  readonly result?: unknown;
  readonly error?: string;
  readonly truncated?: boolean;
}
```

`CronInfo` carries `name`, `queue`, nullable `schedule`/`repeatEvery`, the
authoritative numeric `nextRun`, `executions`, and optional `jobName`,
`maxLimit`, `timezone`, and `priority`. The `Cron` add response uses
`CronResponse`; MCP and client adapters must read the nested `cron` object rather
than inventing top-level scheduling metadata. The MCP `SerializedCron` reports
exactly these fields (`jobName` defaulting to `'default'`, `priority` to `0`,
`timezone`/`maxLimit` to `null`). The add-time policies (`skipIfNoWorker`,
`preventOverlap`, `skipMissedOnRestart`), `uniqueKey`/`dedup` and `jobOptions`
are accepted by `Cron` but not echoed by `CronInfo`, so MCP cannot return them
in either mode.

`JobCounts` (`src/domain/types/responses/model.ts:50-59`) carries all 8 buckets including the virtual
`'waiting-children'` and `paused`. Builder helpers (`ok`, `batch`, `job`,
`pulledJob`, `error`, `hello`, `data`, `counts`, `stats`, `metrics`) live at
`src/domain/response/builders.ts:22-68`. See [TCP Protocol](./features/tcp-protocol.md).

### Prometheus operational schema

Registration values use gauges with `_registered` names
(`bunqueue_workers_registered`, `bunqueue_cron_jobs_registered`,
`bunqueue_webhooks_registered`), while lifetime event counts retain the
Prometheus `_total` counter suffix. Worker capacity is represented by
`bunqueue_worker_active_jobs` and `bunqueue_worker_concurrency_slots`.
Push/pull/ack histogram names end in `_duration_seconds`; bucket bounds and
sums are exported in seconds even though the internal latency tracker keeps
milliseconds for the TCP API. Storage/process gauges use `_bytes` or boolean
0/1 semantics. Per-queue state metrics carry a single escaped `queue` label.

### S3 backup object schema

Every current-format committed payload key is
`<prefix>bunqueue-<ISO timestamp>-<UUID>.db` and has a pre-published
`<key>.meta.json` sibling. Metadata contains the bunqueue version, timestamp,
uncompressed size, compressed size, SHA-256 of uncompressed bytes, and
`compressed: true`. A compressed object without metadata is invalid; only
legacy uncompressed SQLite objects may omit metadata.

`BackupResult.size` is the verified, uncompressed SQLite byte length.
`BackupResult.compressedSize` is present for current-format backup/restore
operations and is the S3 gzip-object byte length used by
`bunqueue_backup_last_size_bytes`.

---

## SQLite Schema

Source: `src/infrastructure/persistence/schema.ts`. Connection PRAGMAs
(`schema.ts:8-16`): WAL journal, `synchronous=NORMAL`, 64 MB cache,
`temp_store=MEMORY`, 256 MB mmap, 4 KB page, 5 s busy timeout.

All structured/payload columns are `BLOB` holding MessagePack: `data`,
`depends_on`, `children_ids`, `tags`, `timeline`, `stacktrace`, internal
`dlq_retry_state`, `extended_options`, DLQ `entry`,
cron `dedup`/`job_options`, and `job_results.result`.

### `jobs` (schema.ts:21-60)

```sql
CREATE TABLE IF NOT EXISTS jobs (
    id TEXT PRIMARY KEY,
    queue TEXT NOT NULL,
    name TEXT,
    data BLOB NOT NULL,
    priority INTEGER NOT NULL DEFAULT 0,
    created_at INTEGER NOT NULL,
    run_at INTEGER NOT NULL,
    started_at INTEGER,
    completed_at INTEGER,
    attempts INTEGER NOT NULL DEFAULT 0,
    max_attempts INTEGER NOT NULL DEFAULT 3,
    backoff INTEGER NOT NULL DEFAULT 1000,
    ttl INTEGER,
    timeout INTEGER,
    unique_key TEXT,
    custom_id TEXT,
    depends_on BLOB,
    parent_id TEXT,
    children_ids BLOB,
    tags BLOB,
    state TEXT NOT NULL DEFAULT 'waiting',
    lifo INTEGER NOT NULL DEFAULT 0,
    group_id TEXT,
    progress INTEGER DEFAULT 0,
    progress_msg TEXT,
    remove_on_complete INTEGER DEFAULT 0,
    remove_on_fail INTEGER DEFAULT 0,
    fail_parent_on_failure INTEGER NOT NULL DEFAULT 0,
    remove_dependency_on_failure INTEGER NOT NULL DEFAULT 0,
    continue_parent_on_failure INTEGER NOT NULL DEFAULT 0,
    ignore_dependency_on_failure INTEGER NOT NULL DEFAULT 0,
    stall_timeout INTEGER,
    last_heartbeat INTEGER,
    stall_count INTEGER NOT NULL DEFAULT 0,
    timeline BLOB,
    stacktrace BLOB,
    dlq_retry_state BLOB,
    extended_options BLOB
);
```

The row type `DbJob` mirrors this (BLOB → `Uint8Array`). `extended_options`
persists object backoff (including `maxDelay`), repeat-chain configuration, advanced log/size options,
dedup/debounce policy, `weight` (> 1), `processedBy` (last claiming worker attribution), and the durable-write flag; for grouped jobs it also
stores the hidden positive-decimal `groupFifoOrder`. Persisting `processedBy` in
`extended_options` (`jobOptionsBlob.ts`, written via `markActive`/`markActiveBatch`/`markReleased`
in `sqlite/jobLifecycle.ts`) requires zero SQLite schema migration (`SCHEMA_VERSION` stays `37`). A missing legacy blob uses
safe defaults. The order is restored as `bigint` and stays internal: ungrouped
jobs omit it and public job serialization does not expose it.
`childrenCompleted` remains a reconstructed runtime field. The four flow flags
map directly to their `_on_failure` columns; legacy rows receive safe false
defaults through migrations 23–26. `stallCount` maps to `jobs.stall_count`;
legacy rows receive the migration's safe zero default once, then every recovery
retry persists its increment.

`clearJobUniqueKey(jobId)` updates only `jobs.unique_key`. It is called after
an owner-aware in-memory release, preventing startup recovery from restoring a
key the public API already removed. `markWaitingChildren(jobId, timeline)`
writes `state='waiting-children'`, clears `started_at`, and persists the
transition timeline without altering the job identity or dependency blobs.
`markReleased(job)` writes the queued state the live broker holds a released
job in (`delayed`, `prioritized` or `waiting`, by `run_at` then `priority`),
clears `started_at` and leaves `attempts`/`stall_count` unchanged.

Indexes on `jobs`:

```sql
CREATE INDEX idx_jobs_queue_state        ON jobs(queue, state);
CREATE INDEX idx_jobs_queue_created      ON jobs(queue, created_at, id);
CREATE INDEX idx_jobs_queue_state_created ON jobs(queue, state, created_at, id);
CREATE INDEX idx_jobs_run_at             ON jobs(run_at) WHERE state IN ('waiting','prioritized','waiting-children','delayed');
CREATE INDEX idx_jobs_unique             ON jobs(queue, unique_key) WHERE unique_key IS NOT NULL;
CREATE INDEX idx_jobs_custom_id          ON jobs(custom_id) WHERE custom_id IS NOT NULL;
CREATE INDEX idx_jobs_parent             ON jobs(parent_id) WHERE parent_id IS NOT NULL;
CREATE INDEX idx_jobs_state_started      ON jobs(state, started_at) WHERE state = 'active';
CREATE INDEX idx_jobs_group_id           ON jobs(group_id) WHERE group_id IS NOT NULL;
CREATE INDEX idx_jobs_pending_priority   ON jobs(queue, state, priority DESC, run_at ASC) WHERE state IN ('waiting','prioritized','waiting-children','delayed');
CREATE INDEX idx_jobs_completed_order    ON jobs(completed_at DESC, id DESC) WHERE state = 'completed';
CREATE INDEX idx_jobs_completed_retention ON jobs(queue, COALESCE(completed_at, created_at), id) WHERE state = 'completed';
CREATE INDEX idx_jobs_completed_retention_global ON jobs(COALESCE(completed_at, created_at), id) WHERE state = 'completed';
```

### `flow_failures`

```sql
CREATE TABLE IF NOT EXISTS flow_failures (
    parent_id TEXT NOT NULL,
    child_id TEXT NOT NULL,
    child_queue TEXT NOT NULL,
    mode TEXT NOT NULL,
    error TEXT NOT NULL,
    created_at INTEGER NOT NULL,
    PRIMARY KEY (parent_id, child_id)
);
CREATE INDEX idx_flow_failures_parent ON flow_failures(parent_id);
```

This table is both a durable propagation outbox and the live value store for
child failures. A terminal child and its outbox row commit together, whichever
path makes it terminal: worker FAIL, lock expiry, stall detection, or startup
recovery of a job active at a crash. A parent that a `fail` row moves to the
DLQ is itself a terminal child: when it has a parent and a policy, its own row
commits with its DLQ move, so the policy climbs the tree one durable row per
level. Startup
replays rows before workers can observe recovered parents, appending the rows
of the parents it fails to the same pass. Before the replay, startup inserts
(`ON CONFLICT DO NOTHING`, one transaction) the row that older versions never
wrote for a recovered `waiting-children` parent whose dependency is in the DLQ
with a failure policy and no row for the pair, with the DLQ entry's error and
the child's last failed attempt as `created_at`; discarded children (reason
`unknown` without a `Child job ` error), children without a policy, parents
running when the child failed and parents acted on after it (a DLQ retry, a run,
a promotion: a non-`waiting-children` timeline entry or a `lastHeartbeat` at or
after the failure) get none
([Flow Producer](./features/flow-producer.md#startup-repair-of-parents-stuck-by-older-versions)). `fail` and `remove`
rows are deleted after application; `ignore` and `continue` remain readable
while the parent is live and are deleted when it reaches a terminal state or is
removed. Queue obliteration also matches `child_queue` directly and parent/child
IDs stored only in that queue's DLQ, so an orphan outbox row is removed even
when its owning `jobs` row was already retired. A persisted newer same-ID job or
DLQ generation in another queue fences auxiliary deletion derived from a stale
job or DLQ row.

### `dependency_completions`

```sql
CREATE TABLE IF NOT EXISTS dependency_completions (
    sequence INTEGER PRIMARY KEY AUTOINCREMENT,
    job_id TEXT NOT NULL UNIQUE,
    queue TEXT NOT NULL,
    completed_at INTEGER NOT NULL,
    pinned INTEGER NOT NULL DEFAULT 0
);
CREATE INDEX idx_dependency_completions_queue
    ON dependency_completions(queue);
```

This table is the payload-free completion proof for a
`removeOnComplete` job, and for a completed job later removed by `Cancel`
(`job.remove()`, issue #155), which writes it with the job's original
`completed_at`. Inserting the proof and deleting the `jobs`,
`job_results`, and parent-side `flow_failures` rows is one transaction.
`sequence` gives deterministic FIFO pruning against `maxCompletedJobs` for
unreferenced proofs. `pinned=1` means at least one live `waitingDeps` reverse
edge still owns the proof; such a row is exempt from FIFO pruning until every
consumer is durably promoted, detached, cancelled, cleaned, or obliterated.
The RAM tracker mirrors this as an exact-size recent FIFO plus a pinned set and
a queue-owner map with exactly the same lifetime. Thus
`recent <= maxCompletedJobs`, while pinned rows are proportional to distinct
completed dependency IDs referenced by live waiters. Memory-only obliteration
uses the owner map to delete the selected queue's hidden proofs.

Recovery deliberately loads the full table into temporary classification
state before applying a possibly smaller configured cap. After pending jobs
and reverse indexes are rebuilt, it reconciles `pinned` from those indexes,
prunes only unpinned rows, and hydrates the two RAM tiers. The record never
makes the removed job visible through Job/state/result/stats queries, and
`queue` exists so `obliterate(queue)` can delete the hidden state it owns.

### `completed_job_counts`

```sql
CREATE TABLE IF NOT EXISTS completed_job_counts (
    queue TEXT PRIMARY KEY,
    count INTEGER NOT NULL CHECK (count >= 0)
);
```

Four `jobs` triggers maintain this exact retained-completed count on insert,
state/queue transition, and delete. A zero count removes the queue row. Migration
37 backfills from `jobs` before the triggers become authoritative. Global and
per-queue runtime statistics read this table, so the bounded completed-job hot
cache cannot cap the reported SQLite total.

### `job_results` (schema.ts:94-98)

```sql
CREATE TABLE IF NOT EXISTS job_results (
    job_id TEXT PRIMARY KEY,
    result BLOB,
    completed_at INTEGER NOT NULL
);
```

Written via `INSERT OR REPLACE` (`statements.ts:96-97`).

### `dlq` (schema.ts:101-111)

```sql
CREATE TABLE IF NOT EXISTS dlq (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    job_id TEXT NOT NULL,
    queue TEXT NOT NULL,
    entry BLOB NOT NULL,         -- full DlqEntry (msgpack)
    entered_at INTEGER NOT NULL
);
CREATE INDEX idx_dlq_queue      ON dlq(queue);
CREATE INDEX idx_dlq_job_id     ON dlq(job_id);
CREATE INDEX idx_dlq_entered_at ON dlq(entered_at);
```

### `cron_jobs` (schema.ts:135-153)

```sql
CREATE TABLE IF NOT EXISTS cron_jobs (
    name TEXT PRIMARY KEY,
    queue TEXT NOT NULL,
    job_name TEXT,
    data BLOB NOT NULL,
    schedule TEXT,
    repeat_every INTEGER,
    priority INTEGER NOT NULL DEFAULT 0,
    next_run INTEGER NOT NULL,
    executions INTEGER NOT NULL DEFAULT 0,
    max_limit INTEGER,
    timezone TEXT,
    unique_key TEXT,
    dedup BLOB,
    skip_missed_on_restart INTEGER NOT NULL DEFAULT 0,
    skip_if_no_worker INTEGER NOT NULL DEFAULT 0,
    prevent_overlap INTEGER NOT NULL DEFAULT 1,
    job_options BLOB
);
```

Row type `DbCron` at `statements.ts:192-210`.

### `queue_state` (`src/infrastructure/persistence/schema.ts:156-168`)

```sql
CREATE TABLE IF NOT EXISTS queue_state (
    name TEXT PRIMARY KEY,
    paused INTEGER NOT NULL DEFAULT 0,
    rate_limit INTEGER,
    concurrency_limit INTEGER,
    rate_limit_duration INTEGER,   -- window ms (migration 15)
    rate_limit_expires_at INTEGER, -- epoch ms auto-expiry (migration 16)
    stall_enabled INTEGER,         -- nullable for legacy/default policy
    stall_interval INTEGER,
    max_stalls INTEGER,
    stall_grace_period INTEGER,
    dlq_config BLOB
);
```

Persists queue control-state for recovery (#100); row type `DbQueueState`
(`statements.ts:213-225`). On boot, recovery skips rate-limit rows whose
`rate_limit_expires_at` is already in the past and restores still-live TTL'd
limits with their remaining time. The four nullable stall columns persist a
complete custom `StallConfig`; recovery applies it before classifying active
rows, so the same `maxStalls` bound governs the crash that triggered recovery.
After expiry/default normalization, a row with no effective policy is deleted
instead of registering an empty queue. Empty-queue reconciliation deletes both
queue and group state synchronously before unregistering the queue name; a
storage error leaves the runtime registration intact.

### `group_state`

```sql
CREATE TABLE IF NOT EXISTS group_state (
    queue TEXT NOT NULL,
    group_id TEXT NOT NULL,
    rate_limit INTEGER,
    rate_duration INTEGER,
    concurrency_limit INTEGER,
    paused INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY (queue, group_id)
);
```

Stores durable local rate/concurrency overrides and pause state for job groups.
Rows with neither override and `paused = 0` are deleted. Embedded fixed-window timestamps/counts remain
runtime state, consistent with the existing in-memory queue limiter; startup
reapplies the stored configuration before workers pull. `obliterate(queue)`
deletes the queue's group rows.

### `queue_events`, `queue_metrics_meta`, and `queue_metric_buckets`

```sql
CREATE TABLE queue_events (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    queue TEXT NOT NULL,
    event_type TEXT NOT NULL,
    job_id TEXT NOT NULL,
    occurred_at INTEGER NOT NULL,
    payload BLOB
);
CREATE INDEX idx_queue_events_queue_id ON queue_events(queue, id DESC);

CREATE TABLE queue_metrics_meta (
    queue TEXT NOT NULL,
    type TEXT NOT NULL CHECK (type IN ('completed', 'failed')),
    total_count INTEGER NOT NULL DEFAULT 0,
    prev_ts INTEGER NOT NULL DEFAULT 0,
    prev_count INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY (queue, type)
);
CREATE TABLE queue_metric_buckets (
    queue TEXT NOT NULL,
    type TEXT NOT NULL CHECK (type IN ('completed', 'failed')),
    minute INTEGER NOT NULL,
    count INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY (queue, type, minute)
);
CREATE INDEX idx_queue_metric_buckets_window
    ON queue_metric_buckets(queue, type, minute DESC);
```

The event journal is ordered newest-first by its monotonic id and bounded per
queue. Metric rows are independent: trimming events never changes metric
counters. `total_count` is cumulative, while sparse minute rows are expanded to
a newest-first, zero-filled series and bounded to `maxMetricDataPoints`.
`obliterate(queue)` deletes all three table partitions. SQLite batch lifecycle
events are appended in input order in one transaction. Final per-queue journal
retention is equivalent to trimming after every scalar append; terminal metric
groups simulate each event in order before writing aggregate increments, which
preserves `prev_ts`, `prev_count`, zero-window behavior, and out-of-order minute
semantics exactly.

### `migrations` (`src/infrastructure/persistence/schema.ts:216-221`)

```sql
CREATE TABLE IF NOT EXISTS migrations (
    version INTEGER PRIMARY KEY,
    applied_at INTEGER NOT NULL
);
```

### `migration_progress`

```sql
CREATE TABLE IF NOT EXISTS migration_progress (
    version INTEGER NOT NULL,
    phase TEXT NOT NULL,
    last_key TEXT,
    processed_rows INTEGER NOT NULL DEFAULT 0,
    processed_bytes INTEGER NOT NULL DEFAULT 0,
    total_rows INTEGER NOT NULL DEFAULT 0,
    started_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL,
    PRIMARY KEY (version, phase)
);
```

Legacy payload rewrites update their cursor and row/byte totals in the same
transaction as each data batch. Completing a schema version inserts its
`migrations` marker and deletes that version's progress row atomically.

### Migrations (`src/infrastructure/persistence/migrations.ts:5-139`)

`SCHEMA_VERSION = 37`. Before applying PRAGMAs or schema changes, the runner
rejects a recorded version newer than the binary supports. It idempotently
ensures the complete base schema, then applies each pending version in order and
records that version separately. Schema statements are transactional and
suppress only exact duplicate schema-object errors. Legacy v31/v32 name
backfills use keyset pages bounded to 500 rows and 8 MiB of source payload per
transaction (one oversized row is processed alone); progress logs report rows,
bytes, and elapsed time, and the durable cursor makes reopening resume the
unfinished version.
Migration 6 remains two explicit statements so a partial historical upgrade can
resume at the missing column. Listeners bind only after migration and recovery,
and an interrupted payload rewrite must roll forward with the same/newer binary
or restore a pre-upgrade backup rather than downgrade.

| Version | Change                                                                                                                |
| ------- | --------------------------------------------------------------------------------------------------------------------- |
| 1       | Base `SCHEMA` (all tables + base indexes)                                                                             |
| 5       | Performance indexes: `idx_dlq_entered_at`, `idx_jobs_state_started`, `idx_jobs_group_id`, `idx_jobs_pending_priority` |
| 6       | `cron_jobs.unique_key`, `cron_jobs.dedup` (dedup for cron jobs)                                                       |
| 7       | `jobs.timeline` BLOB                                                                                                  |
| 8       | `cron_jobs.skip_missed_on_restart`                                                                                    |
| 9       | `cron_jobs.skip_if_no_worker`                                                                                         |
| 10      | `cron_jobs.prevent_overlap` (default 1)                                                                               |
| 11      | `idx_jobs_completed_order` (completed-job recovery, #84)                                                              |
| 12      | `cron_jobs.job_options` BLOB (per-cron retry/cleanup policy, #86)                                                     |
| 13      | `jobs.stacktrace` BLOB (persist last failure stack, #74)                                                              |
| 14      | Stable `getJobs` indexes on `(queue, created_at, id)` and `(queue, state, created_at, id)`                            |
| 15      | `queue_state.rate_limit_duration` (rate-limit window)                                                                 |
| 16      | `queue_state.rate_limit_expires_at` (rate-limit TTL auto-expiry; split from 15 so each ALTER retries idempotently)    |
| 17      | `jobs.stall_count` (cumulative crash/stall budget across recovery)                                                    |
| 18      | `queue_state.stall_enabled`                                                                                           |
| 19      | `queue_state.stall_interval`                                                                                          |
| 20      | `queue_state.max_stalls`                                                                                              |
| 21      | `queue_state.stall_grace_period`                                                                                      |
| 22      | `queue_state.dlq_config` (effective per-queue DLQ policy, MessagePack)                                                |
| 23      | `jobs.fail_parent_on_failure`                                                                                         |
| 24      | `jobs.remove_dependency_on_failure`                                                                                   |
| 25      | `jobs.continue_parent_on_failure`                                                                                     |
| 26      | `jobs.ignore_dependency_on_failure`                                                                                   |
| 27      | `flow_failures` durable outbox + parent index; rebuild pending indexes for `prioritized`/`waiting-children`           |
| 28      | Bounded `dependency_completions` evidence for crash-safe `removeOnComplete` dependency recovery                       |
| 29      | `dependency_completions.pinned` ownership for proofs referenced by live waiting parents                               |
| 30      | `jobs.dlq_retry_state` (bounded auto-retry chain/history across restart)                                              |
| 31      | `jobs.name` (operation name separated from user data)                                                                 |
| 32      | `cron_jobs.job_name` (scheduled operation name separated from data)                                                   |
| 33      | Queue event journal and per-queue metric tables/indexes                                                               |
| 34      | `jobs.extended_options` (repeat and advanced generation policy across restart)                                        |
| 35      | `group_state` durable per-group rate/concurrency overrides                                                            |
| 36      | `group_state.paused` durable per-group pause state                                                                    |
| 37      | Exact `completed_job_counts`, lifecycle triggers, and deterministic completed recovery/retention indexes              |

(Versions 2–4 are unused gaps; only the keys present in `MIGRATIONS` run.)

See [Persistence](./features/persistence.md).

---

## PostgreSQL 17–19 Schema

Source: `src/infrastructure/persistence/postgres/schema.ts`. This normalized
schema belongs to the optional server-only multi-broker engine. It is separate
from the SQLite schema above: selecting PostgreSQL never opens or migrates a
SQLite file. Every tenant-visible primary/unique key includes `namespace`, whose
default is `default`; all brokers intended to share work must use the same
namespace.

CI validates this schema on PostgreSQL 17, 18.6, and the pinned/recommended
19.0 release. PostgreSQL 15 and 16 are no longer tested; the minimum supported
version is 17. The bunqueue schema version below is independent from the
PostgreSQL server major.

Schema initialization runs inside a transaction guarded by a domain-separated
64-bit `hashtextextended` advisory key. The current
`POSTGRES_SCHEMA_VERSION` is **27** (adding `bunqueue_job_streams` for incremental
job streaming; persisting `job.processedBy` requires zero PostgreSQL schema
migration because `claimBatch.ts` writes `job.processedBy` inside the existing
`payload_base64` update on claim). Additive `ALTER TABLE ... ADD COLUMN IF NOT
EXISTS` statements upgrade earlier development schemas before version insertion.
The v26 migration adds `bunqueue_jobs.tags TEXT[] NOT NULL DEFAULT '{}'` and a
partial GIN index `bunqueue_jobs_tags_gin_idx` (`WHERE state IN ('waiting',
'prioritized', 'delayed')`, both fingerprinted in `schemaFingerprint.ts`) plus
keyset-paginated live-row tag backfill (`backfillPostgresJobTags` in
`jobTags.ts`) decoding pre-existing `payload` tags during `v25 -> v26` upgrade
or column repair with zero data loss.
The v25 migration adds `bunqueue_jobs.weight BIGINT NOT NULL DEFAULT 1` and
widens `bunqueue_queue_state.rate_limit` and `bunqueue_queue_state.rate_count`
from `INTEGER` to `BIGINT` (all fingerprinted in `schemaFingerprint.ts`) so
weighted token/credit rate limits (TPM `> 2^31 - 1`) enforce exact 64-bit
budgets with automatic zero-data-loss upgrade from v24.
The v24 migration adds nullable `bunqueue_jobs.lease_duration_ms BIGINT`
(fingerprinted in `schemaFingerprint.ts`) so claim persists the worker's
requested `lockTtl` (`postgresStoredLeaseMs`) and durationless heartbeats
preserve that exact lease span without inflating short leases to
`leaseDurationMs` or shrinking them when `updateProgress()` advances
`job.lastHeartbeat`.
The v23 migration adds the per-transaction `bunqueue_metric_pending` staging
table and its `DEFERRABLE INITIALLY DEFERRED` `bunqueue_apply_metric_pending`
constraint trigger (plus catalog fingerprinting of its columns, primary key,
trigger, and canonical function body) so open or partitioned broker transactions
never hold global row locks on `bunqueue_metric_buckets` or
`bunqueue_metric_totals` across network round-trips.
The v22 migration adds three partial `bunqueue_jobs` indexes
(`bunqueue_jobs_completed_recent_idx`, `bunqueue_jobs_non_completed_idx`, and
`bunqueue_jobs_fifo_ready_idx`) and includes all three in the catalog
fingerprint. The v21 journal-retention repair and v19 group-schema repair also fingerprint
catalog semantics after the version marker is current: sequence configuration,
column types/nullability/defaults, exact primary keys, index columns/order,
trigger transition tables, and function bodies.
Drift is repaired under the schema transaction and advisory lock. The two v21
retention tables contain only derived/transient accounting: repair blocks event
writes, discards malformed or duplicate accounting rows, recreates canonical
non-deferrable primary keys, rebuilds state from `bunqueue_events`, and restores
the triggers atomically. A same-name non-index relation or an external
dependency fails closed with an actionable PostgreSQL error instead of using
`CASCADE`.
The v17 migration upgrades the commit sequencer and runtime lock protocol to
length-prefixed, domain-separated 64-bit identities; old and new brokers must
not overlap during this coordinated migration. The v16 migration adds broker
session columns and exact-session lease/worker
indexes. The v15 migration also backfills `bunqueue_queue_state(namespace, queue)` from
distinct existing job rows so an empty-but-still-registered queue remains
discoverable after its last job is removed.

### `bunqueue_jobs`

Primary key: `(namespace, id)`. One row is the authoritative job generation.

| Column family  | Columns / meaning                                                                                                      |
| -------------- | ---------------------------------------------------------------------------------------------------------------------- |
| Identity       | `namespace`, `id`, `queue`                                                                                             |
| Encoded model  | `payload BYTEA` — complete MessagePack `Job`                                                                           |
| Lifecycle      | `state`, `run_at`, `created_at`, `started_at`, `completed_at`, `attempts`, `max_attempts`, `ttl`, `timeout`, `version` |
| Ordering       | `priority`, `lifo`, `group_id`, nullable `group_order BIGINT`, `weight BIGINT NOT NULL DEFAULT 1`                      |
| Idempotency    | `unique_key`, `unique_expires_at`, `custom_id`                                                                         |
| Relationships  | `parent_id`                                                                                                            |
| Lease fence    | `lease_owner`, `lease_broker_id`, `lease_broker_session_id`, `lease_token`, `lease_until`, `lease_duration_ms`, `lease_renewals` |
| Terminal state | `result`, `dlq_entry`, `dlq_retry_state`, `error`, `failure_reason`                                                    |

`state` is constrained to `waiting`, `prioritized`, `delayed`,
`waiting-children`, `active`, `completed`, or `failed`. Paused is a queue view,
not a stored job state. `lease_token` is the opaque fencing credential;
`lease_until` is compared against the PostgreSQL clock and is always a whole
millisecond in `[0, 8640000000000000]`; the upper value, the latest instant a
JavaScript `Date` represents, is a lease that never expires (`leaseDeadline.ts`,
see [Lease deadlines](./features/postgres-multibroker.md#lease-deadlines)).
`lease_duration_ms` stores the claimed lease span clamped to `[1, 8640000000000000]`
for active jobs (cleared to `NULL` on every transition out of `active`) so
durationless heartbeats preserve the worker's exact `lockDuration` independently
of `job.lastHeartbeat` and broker `leaseDurationMs`.
`lease_renewals` distinguishes an initial client-owned lease from one transferred
by a heartbeat.
`group_order` is allocated from `bunqueue_group_order_seq` only for grouped
admissions. The sequence is `BIGINT INCREMENT 1 CACHE 1`; batch admission
allocates all grouped positions in input order before splitting inserts into
1,000-row chunks. Existing grouped rows missing the value are backfilled
deterministically during migration.

Indexes:

- `bunqueue_jobs_ready_idx(namespace, queue, priority DESC, run_at, id)` for
  pending rows;
- `bunqueue_jobs_state_idx(namespace, queue, state, created_at, id)`;
- partial `bunqueue_jobs_lease_idx(namespace, lease_until)` for active rows;
- partial `bunqueue_jobs_broker_session_lease_idx(namespace, lease_broker_id, lease_broker_session_id, id)` for exact-session shutdown cleanup;
- partial `bunqueue_jobs_parent_idx(namespace, parent_id)`;
- partial `bunqueue_jobs_group_ready_idx(namespace, queue, group_id, priority,
run_at, group_order, id)` and `bunqueue_jobs_group_active_idx` for durable
  grouped priority/FIFO candidates and active capacity;
- partial `bunqueue_jobs_lifo_ready_idx` for the mixed-order probe;
- partial `bunqueue_jobs_fifo_ready_idx(namespace, queue, priority DESC, run_at ASC, id ASC)` where `group_id IS NULL AND NOT lifo AND state IN ('waiting', 'prioritized', 'delayed')` for the sort-free FIFO claim fast path;
- partial `bunqueue_jobs_completed_recent_idx(namespace, completed_at DESC NULLS LAST, id DESC)` where `state = 'completed'` for sort-free bounded startup snapshot loads;
- partial `bunqueue_jobs_non_completed_idx(namespace, created_at, id)` where `state <> 'completed'` for fast live-row startup scans;
- partial `bunqueue_jobs_ttl_pending_idx` for pending-expiry scans; and
- unique partial `bunqueue_jobs_live_unique_key_idx(namespace, queue,
unique_key)` for live states.

The common ungrouped FIFO claim checks `bunqueue_jobs_lifo_ready_idx` first;
when no ready LIFO job exists, it follows `bunqueue_jobs_fifo_ready_idx` ordering
directly with no sort and locks narrow ID/order tuples before payload retrieval. Grouped
candidate windows partition by `group_id` and order by `priority`, `run_at`,
`group_order`, then `id`; round-robin `last_served` chooses among lane heads. All paths use
`FOR UPDATE SKIP LOCKED` and recheck current-row eligibility.

### Relationship and completion tables

| Table                    | Primary key                          | Purpose / important indexes                                                                                                                                                                 |
| ------------------------ | ------------------------------------ | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `bunqueue_dependencies`  | `(namespace, job_id, dependency_id)` | Durable unresolved/completed dependency edges; reverse index `(namespace, dependency_id, job_id)`.                                                                                          |
| `bunqueue_completions`   | `(namespace, job_id)`                | Generation-scoped completion proof and optional result, including removed jobs; a `NULL` `result` marks a completed job removed by `Cancel` (its result is gone and reads as `undefined`); queue index `(namespace, queue, job_id)` and retention index `(namespace, completed_at DESC, job_id DESC)`. |
| `bunqueue_flow_failures` | `(namespace, parent_id, child_id)`   | Durable child failure policy (`fail`, `remove`, `ignore`, `continue`), error and timestamp; indexed by parent/mode. A row whose `(parent_id, child_id)` dependency edge still exists is a pending propagation record (a parent failed by `failParentOnFailure`, toward its own parent), written only while that edge exists; `ignore`/`continue` rows without the edge are the failure values recorded for a live parent, and a row without the edge whose parent is `failed`, `completed` or missing is an orphan of a lost race (that transition already cleared the values applied to the parent), deleted by the applier or by the recovery sweep. A missing row for a `waiting-children` parent's edge on a `failed` child with a policy (left by older versions) is inserted by the legacy repair pass (one full primary-key pass over `bunqueue_dependencies` per broker process, a slice at startup, then one slice 250 ms after the previous one finished until a clean pass ends), which re-checks under the terminal-failure locks before inserting.                                                                         |
| `bunqueue_repeat_links`  | `(namespace, original_id)`           | Exactly one successor generation per completed repeat job; successor reverse index.                                                                                                         |

Dependency evidence has its own namespace/ID advisory-lock domain. Names are
length-prefixed before `hashtextextended(..., 0)`; multi-key plans deduplicate
and sort the resulting 64-bit physical keys before acquiring them. Admission
locks every referenced dependency before reading proof or inserting an edge;
batch and flow admission lock the complete union in one statement. Completion
uses the same physical order, locks the affected parents before child rows, writes the
completion proof, then promotes resolved parents with their encoded payload,
timeline, state, version, and durable event in the same transaction. This closes
both commit orders of a concurrent late-consumer race without changing the
SQLite relationship model. The same child key serializes dynamic attachment,
detach, explicit terminal failure, and lease recovery. Those paths re-read
`parent_id` only after the child key is held, then acquire the sorted flow-parent
keys before job rows, closing the attachment TOCTOU window.

Custom-ID reuse retires an existing completion only while holding that same
identity lock and only after ID/key deduplication proves that exact candidate
will be inserted. A deduplicated candidate therefore preserves both
completion-only and retained terminal generations. Serial batches may exempt
only consumers inserted earlier in the same transaction, then recompute every
surviving inserted row against final proof and update its original `pushed`
payload without changing event order. A pre-existing live consumer still
rejects reuse. Unreferenced completion-only rows are retained newest-first up to
`maxCompletedJobs`; proofs referenced by live consumers are pinned outside the
cap. The local PostgreSQL Snapshot separately caps completed job objects at
`maxCompletedJobs` and results at `maxJobResults`, while durable child-result
queries continue to read this table directly.

Destructive commands discover IDs before locking, acquire sorted completion
identity locks, lock candidate/live-consumer rows, and then revalidate. A
producer is deletable only when each live consumer is part of the same atomic
delete set. This rule covers cancel/remove, clean/TTL/drain, DLQ limit/expiry,
cron lease cleanup, retry of completed generations, and obliterate; it prevents
an admitted `waiting-children` row from outliving both its job row and completion
proof.

### `bunqueue_queue_state`

Primary key: `(namespace, queue)`. The row serializes distributed control state:

- `paused`;
- `rate_limit` (`BIGINT`), `rate_duration_ms`, `rate_window_started_at`,
  `rate_expires_at`, and `rate_count` (`BIGINT`);
- `concurrency_limit`;
- `group_sequence`, the monotonic cursor used to assign durable round-robin
  positions; and
- MessagePack `stall_config` and `dlq_config`.

Claim transactions ensure this row exists. Default-policy claims hold `FOR
SHARE`, so competing claimers can proceed while queue-control updates remain
ordered behind them. Configured rate/concurrency claims retry with `FOR UPDATE`
before calculating shared capacity. A missing row means default
unpaused/unlimited policy and is recreated idempotently. Rate-limit duration and
TTL use the same normalization as SQLite: non-positive/non-finite duration is
stored as `NULL` and claims use the effective 1,000 ms default; a
non-positive/non-finite TTL is stored as `NULL` and does not expire.

### `bunqueue_group_state`

Primary key: `(namespace, queue, group_id)`. PostgreSQL schema v20 stores:

- configured `rate_limit` and `rate_duration_ms` overrides;
- `rate_window_started_at`, `rate_count`, `rate_effective_max`, and
  `rate_effective_duration_ms` for the active database-authoritative fixed
  window;
- optional `concurrency_limit`, durable `paused`, and
  `manual_rate_limit_until`; and
- `last_served`, the group's durable rotation position.

`rate_limit`, `rate_count`, `rate_effective_max`, and `concurrency_limit` are
`BIGINT`; duration and timestamp fields are also `BIGINT`. This preserves the
public positive-safe-integer contract instead of allowing PostgreSQL `INTEGER`
casts to round fractions or reject valid JavaScript safe integers. Shared
validation runs before every configuration write, so an invalid update cannot
reset a live window or replace an existing override.

`bunqueue_group_state_rotation_idx(namespace, queue, last_served, group_id)`
supports deterministic round-robin selection. Claim transactions refresh
windows with database time, calculate remaining rate/concurrency capacity from
live leases, lock candidate jobs with `FOR UPDATE SKIP LOCKED`, and commit the
budget plus the new cursor with the active transitions. Configuration and depth
getters read these same tables; queue destruction removes the rows.

Bounded retention selects at most 1,000 inactive rows per transaction (up to 10
batches per sweep). It resets obsolete `last_served` positions and deletes a row
only when no queued/active job, explicit rate/concurrency override, pause,
manual deadline, or live effective fixed window still owns it. Retention runs after terminal outcomes
and override removal, during startup, and every 60 seconds.

### Cron, worker, and broker coordination

| Table              | Primary key              | Stored data                                                                                                                                                                   |
| ------------------ | ------------------------ | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `bunqueue_crons`   | `(namespace, name)`      | MessagePack cron payload, `next_run`, execution count, optional limit, update time; due index `(namespace, next_run, name)`.                                                  |
| `bunqueue_workers` | `(namespace, id)`        | Owning `broker_id` + `broker_session_id`, optional TCP `client_id`, queue array, MessagePack worker, `last_seen`; GIN queue and session cleanup indexes.                      |
| `bunqueue_brokers` | `(namespace, broker_id)` | Internal `session_id`, `started_at`, and `heartbeat_at` used for fail-fast duplicate detection, stale takeover, and deterministic oldest-live-session startup reconciliation. |

Cron slots and heartbeats use PostgreSQL time. `skipIfNoWorker` reads the shared
worker table. `preventOverlap` cron jobs are never resurrected as ordinary work
when their protected lease expires or their broker shuts down.

### Events, logs, and metrics

- `bunqueue_events`: `BIGSERIAL id`, namespace, queue, event type, job ID,
  PostgreSQL-clock timestamp, optional MessagePack payload, and
  `transaction_id`. Job events can include job/state, result, error/removal, DLQ
  entry, and DLQ retry state so a remote broker can update its compatibility
  snapshot without a queue scan. The `removed` event of a completed job removed
  by `Cancel` (issue #155) carries only `state: 'completed'` and `removed: true`,
  no job, so the removal writes no new copy of the payload; earlier events for the
  job stay until retention trims them. The
  `(namespace, transaction_id, id)` index joins immutable event rows to their
  commit envelope; physical-ID indexes remain for trimming and diagnostics.
- `bunqueue_event_retention_state`: one consolidated row per
  `(namespace, queue)` with `retained_count` and the greatest observed
  `last_event_id`.
- `bunqueue_event_retention_deltas`: exact insert/delete changes keyed by
  `(namespace, queue, transaction_id)`. Statement-level transition triggers
  append only to the current transaction's rows, so event writers never lock
  shared counter state. Retention consolidates visible deltas under its existing
  per-queue lock, skips the old newest-window offset scan while under the cap,
  and deletes exactly the oldest excess. The accounting remains correct when
  concurrent transactions commit physical event IDs in a different order from
  allocation and cannot deadlock when transactions visit queues in opposite
  orders. Both retention primary keys are semantic schema guards rather than
  name-only checks; missing, reordered, standalone-`UNIQUE`, or deferrable
  variants are replaced during the transactional derived-state rebuild.
- `bunqueue_event_prune_watermarks`: namespace, queue, source event ID, and the
  highest physical event ID pruned through, plus `transaction_id`, `commit_seq`,
  cumulative `pruned_commit_seq`, cumulative `self_pruned_commit_seq`, and the
  transient `prunes_current_transaction` marker. `self_pruned_commit_seq` is the
  newest commit that pruned part of its own queue events; the commit trigger
  records it, every later watermark inherits the per-queue maximum, and it is
  what makes a reader reload a queue it can never observe completely from events
  alone. An uncommitted `prunes_current_transaction` marker is inherited the
  same way, so a second prune in the same transaction cannot clear it. The primary key
  `(namespace, queue, source_event_id)` preserves concurrently committed
  checkpoints. Windowed reads retain the maximum pruned-commit frontier even
  when a later physical ID belongs to an older commit; dominated physical
  checkpoints are compacted transactionally.
- `bunqueue_event_commit_seq`: a global PostgreSQL sequence fixed at `CACHE 1`.
  A deferred constraint trigger first takes a transaction advisory lock derived
  from the namespace and then calls `nextval`, so same-namespace values follow
  commit eligibility without updating a shared heap row. `CACHE 1` is a
  correctness guard: per-session sequence blocks could otherwise be consumed
  out of order by different broker connections. Rollbacks may leave harmless
  gaps.
- `bunqueue_event_commits`: one durable commit envelope per
  `(namespace, transaction_id)`, registered by statement transition triggers.
  The deferred trigger stamps only this compact row and any prune watermark;
  event rows remain immutable and replay joins through the envelope's indexed
  `commit_seq`. Envelopes with no remaining event or watermark reference are
  collected in bounded batches at startup and by adaptive maintenance that
  retries rapidly while a backlog remains.
- `bunqueue_job_logs`: `BIGSERIAL id`, namespace/job ID, timestamp, constrained
  level (`info`, `warn`, `error`), and message; indexed by namespace/job/id.
  Writers and retention/clear operations lock the owning `bunqueue_jobs` row,
  which serializes them with job removal and makes the retained maximum exact.
- `bunqueue_job_streams` (schema v27, `jobStreamSchema.ts`): composite primary
  key `(namespace, job_id, seq)` plus `(namespace, created_at)` index storing
  bounded incremental job stream chunks (`event`, MessagePack `payload BYTEA`,
  `created_at`), updated under the owning `bunqueue_jobs` row lock with lease
  fencing and paired with lightweight `NOTIFY bunqueue_job_streams` wakeup hints
  (`<1 KiB` JSON) for cross-broker live delivery and pre-`done` final flush.
- `bunqueue_metric_buckets`: one completed/failed count per
  `(namespace, queue, metric_type, minute)`.
- `bunqueue_metric_totals`: durable cumulative total and previous-sample fields
  per `(namespace, queue, metric_type)`.
- `bunqueue_metric_pending` (`metricSchema.ts`): transaction-private metric
  staging rows keyed by
  `(namespace, transaction_id, queue, metric_type, minute)` with nullable
  `prune_before BIGINT` for commit-deferred expired-bucket pruning. A
  `DEFERRABLE INITIALLY DEFERRED` `AFTER INSERT` constraint trigger
  (`bunqueue_apply_metric_pending`) runs inside PostgreSQL `COMMIT` (after
  `event-commit(ns)`): it prunes expired `bunqueue_metric_buckets` rows via
  `ORDER BY queue, metric_type, minute FOR UPDATE OF bucket SKIP LOCKED`,
  atomically drains all pending rows for `(namespace, transaction_id)`, and
  folds them into `bunqueue_metric_buckets` and `bunqueue_metric_totals` in
  canonical order. Zero rows survive normal commit or rollback, and zero global
  bucket/total locks are ever held mid-transaction by `idle in transaction`
  partitioned brokers. During schema drift repair (`initializePostgresSchema`),
  `TRUNCATE bunqueue_metric_pending` discards any rows stranded by a manually
  dropped or disabled trigger before restoring NOT NULL constraints and the
  primary key.

A transaction writes its lifecycle event and `pg_notify` wake-up before commit.
The v13 deferred sequencer assigns one `commit_seq` to its commit envelope and
watermarks immediately before commit. The advisory lock makes that sequence
commit-ordered within each namespace, while unrelated namespaces do not contend
on a heap row. LISTEN/NOTIFY is only a hint; brokers join the envelopes to
`bunqueue_events` after their `(commit_seq, id)` cursor. Event
pruning, including explicit trimming and batches larger than the retained
window, records a cumulative per-queue pruned-commit frontier in the same
transaction. A broker refreshes only when its per-queue applied commit cursor is
behind discarded history. Explicit trim derives its frontier from the deleted
rows' already-stamped commit envelopes, so a current broker is not invalidated
by the trim transaction itself. Physical `BIGSERIAL` allocation order is never
treated as commit order.

### `bunqueue_schema_migrations`

Primary key: `version`; `applied_at` stores the application timestamp for that
schema version, and `min_compatible_version INTEGER` records the oldest broker
schema version allowed to run against that migration during expand-and-contract
rolling upgrades (`POSTGRES_MIN_COMPATIBLE_SCHEMA_VERSION = 26` for v26). The
schema version is database-global because all bunqueue namespaces share the same
physical tables. Schema v26 adds `bunqueue_jobs.tags TEXT[] NOT NULL DEFAULT '{}'`
with partial GIN index `bunqueue_jobs_tags_gin_idx` and automatic live-row
backfill from `payload` for stateless worker capability/tag routing; schema v25
adds `bunqueue_jobs.weight BIGINT NOT NULL DEFAULT 1`
and widens `bunqueue_queue_state.{rate_limit,rate_count}` to `BIGINT` for
weighted rate limiting (TPM); schema v24 adds nullable `bunqueue_jobs.lease_duration_ms BIGINT`
to preserve exact claimed worker `lockDuration` across durationless heartbeats
and `updateProgress()` calls; schema v23 is a fail-closed breaking bump (`min_compatible_version = 23`,
requiring drained `strategy: Recreate` when upgrading from v22 so v22 eager
`buckets -> event-commit` locks never mix with v23 commit-time
`event-commit -> buckets` locks) adding `bunqueue_metric_pending` and its
deferred trigger; schema v22 adds three partial `bunqueue_jobs` indexes; schema
v21 adds exact event-retention state, transaction-private deltas, and guarded
statement-level insert/delete triggers.
Schema v20 adds durable group pause/manual deadlines and grouped priority indexing; v19 adds
durable group rotation and shared group limit state. Schema v18 adds the
per-queue `self_pruned_commit_seq` frontier and the commit sequencer that
records it, v17 upgrades the advisory-lock protocol, v16 adds broker-session
fencing, v15 backfills durable queue registry rows, v14 adds
bounded-completion query indexes, and v13 adds the commit-ordered journal.
Because schema migrations are database-global, `evaluatePostgresSchemaCompatibility()`
(`src/infrastructure/persistence/postgres/schemaCompatibility.ts`) evaluates
every recorded row with `version > supportedVersion` using `BOOL_AND` and fails
closed whenever **any** newer row has `min_compatible_version IS NULL`, `<= 0`,
or `> supportedVersion`: an older broker refuses to start after a breaking
migration (for example v22 after v23, v20 after v21, v18 after v19/v20, or v17 after v18).
When upgrading an existing current-version v24 database that lacks the
`min_compatible_version` column and already passes full catalog verification,
`backfillMinCompatibleVersionColumn()` adds and populates only
`bunqueue_schema_migrations.min_compatible_version` without running
`POSTGRES_SCHEMA` or locking live job/event tables. When every newer recorded
row explicitly declares `1 <= min_compatible_version <= supportedVersion` (an
additive expand migration), the older broker verifies all required `vN` catalog
objects without running `vN` DDL over `vN+1` and joins cleanly so Kubernetes
`RollingUpdate` mixed-version fleets operate with zero downtime
(`test/postgres-mixed-version-rolling-upgrade.test.ts`).
Initialization verifies
the journal tables, columns, indexes, functions, and
enabled triggers before skipping DDL. The guard verifies definitions rather than
names alone: sequence type/bounds/increment/cache/cycle, column
types/defaults/nullability, ordered index expressions and predicates, trigger
timing/transition tables/function bindings, and normalized PL/pgSQL bodies. A
semantically unchanged schema stays on the no-DDL path; drift is repaired under
the migration lock (never on a `compatible-newer` schema, which fails closed if
any required `vN` object is missing or altered). The same catalog gate requires
`bunqueue_jobs_live_unique_key_idx` to be an exact three-key partial unique
`btree`, including its live-state predicate and lack of expressions or included
columns. A same-name weaker index is rebuilt transactionally. Existing duplicate
live keys make initialization fail and roll back without deleting or merging
rows, preserving a fail-closed operator recovery boundary.

See [PostgreSQL 17–19 Multi-Broker Persistence](./features/postgres-multibroker.md)
for transaction boundaries, lease fencing, recovery, runtime configuration, and
the dedicated PostgreSQL validation suite.

## In-Memory Collections & Bounds

Defined on `QueueManagerState` (`src/application/queue-manager/state.ts`), with
its context interfaces in `src/application/types/contexts.ts`, and sized by
`DEFAULT_CONFIG` (`src/application/types/config.ts`). Cleanup runs every `cleanupIntervalMs`
(default 10 s). Like the other background periods (`stallCheckMs`,
`dependencyCheckMs`, `dlqMaintenanceMs`, `jobTimeoutCheckMs`), it must be a finite
number of milliseconds >= 1; `resolveQueueManagerConfig` checks this when the
QueueManager is constructed (see [Background Tasks](./features/background-tasks.md#configuration)).

| Collection                  | Type                                           | Max                       | Eviction                                      |
| --------------------------- | ---------------------------------------------- | ------------------------- | --------------------------------------------- |
| `jobIndex`                  | `Map<JobId, JobLocation>`                      | unbounded*                | follows job lifecycle (no cap)                |
| `completedJobs`             | `BoundedSet<JobId>`                            | 50,000                    | FIFO, **10% batch**                           |
| `depCompletions`            | `DependencyCompletionTracker`                  | 50,000 recent + live pins | exact FIFO; pins released with reverse edges  |
| `jobResults`                | `LRUMap<JobId, unknown>`                       | 10,000                    | LRU (1 entry on overflow)                     |
| `removedResults`            | `RemovedResults` (slot ring + lazy index)     | 1,000 records, 60 s each  | expired head first; 10% oldest slots at cap    |
| `jobLogs`                   | `LRUMap<JobId, JobLogEntry[]>`                 | 10,000                    | LRU                                           |
| `customIdMap`               | `LRUMap<string, JobId>`                        | 50,000                    | LRU                                           |
| `timedOutJobs`              | `BoundedMap<JobId, RetiredTimeoutGeneration>`  | 50,000                    | FIFO batch                                    |
| `retiredTimeoutLeaseTokens` | `BoundedMap<string, RetiredTimeoutGeneration>` | 50,000                    | FIFO batch                                    |
| `waitingDeps`               | per-shard map                                  | unbounded*                | follows live dependency waiters               |
| `activeGroupHolders`        | per-shard `Map<queue, Map<JobId, groupId>>`    | live grouped deliveries*  | owner-checked release on every active exit    |
| `pendingQueueAdmissions`    | `Map<string, number>`                          | transient*                | reference-counted `finally` release           |
| `clientJobs`                | `Map<clientId, Set<JobId>>`                    | live deliveries*          | detach on delivery end; dropped on disconnect |
| `clientJobOwners`           | `Map<JobId, ClientJobOwner>`                   | live deliveries*          | same records as `clientJobs`; cleanup prune   |
| `telemetryJournal.events`   | per-queue arrays                               | 10,000 each               | oldest event first                            |
| terminal metric buckets     | per queue/type map or SQLite rows              | 20,160 each               | minutes older than newest window              |

\* `jobIndex` and `waitingDeps` are keyed by live jobs; entries are removed with
their lifecycle or dependency edges rather than capped by size.
`activeGroupHolders` holds one entry per active grouped job; its derived views
`activeGroupCounts` (`Map<queue, Map<groupId, number>>`) and `activeGroups`
(`Map<queue, Set<groupId>>`) shrink with it, and obliterate or empty-queue
cleanup drops all three for the queue.
`pendingQueueAdmissions` contains only queue names currently crossing an
asynchronous single, batch, or flow admission boundary; concurrent operations
share a count and each releases exactly once. `clientJobs` and its reverse index
`clientJobOwners` hold one record per job delivered to a connection (one owner
per delivery). Every delivery-ending transition without the owner's outcome
detaches the record, disconnect drops the client, and cleanup's
`pruneEndedClientDeliveries` drops records whose delivery ended (an outcome sent
on another pooled connection), so with SQLite or in-memory storage they stay
bounded by live deliveries plus one cleanup interval. PostgreSQL mode runs no
cleanup and keeps no local `jobIndex`, so there a record left by an outcome
sent on another pooled connection lives until the pulling connection closes,
as `clientJobs` entries already did. The
`maxWaitingDeps` compatibility option has a default of `10_000` but is not
currently an admission or eviction limit. The other caps above reflect the
source defaults in `src/application/types/config.ts` (for example
`maxJobResults: 10_000`), matching the memory-bounds summary in
[`agents/project-reference.md`](./agents/project-reference.md#memory-bounds).

**Eviction policies:**

- `BoundedSet` (`src/shared/boundedSet.ts`) — pure FIFO, no recency tracking.
  When `size >= maxSize`, `evictBatch()` removes `floor(maxSize * 0.1)` oldest
  entries at once (`boundedSet.ts:22, 30-49`) to amortize iterator cost. Used by
  `completedJobs`.
- `BoundedMap` (`src/shared/boundedMap.ts`) uses the same bounded FIFO batch
  policy for timeout-generation records. The job-ID map retains the latest
  generation, while the token-keyed map can recognize multiple retired leases
  for one reused/retried ID.
- `DependencyCompletionTracker` (`src/application/dependencyCompletions.ts`) —
  exact FIFO eviction for at most `maxCompletedJobs` recent bare IDs plus a
  separate set for proofs owned by live dependency edges. Eviction deletes
  only an unpinned SQLite row; pin reconciliation is driven by reverse indexes.
- `LRUMap` (`src/shared/lruMap.ts`) — doubly-linked list, O(1)
  `moveToFront`. On `set` over capacity it evicts the single tail (least
  recently used) node and fires the optional `onEvict` callback
  (`lruMap.ts:85-106`). Used by `jobResults`, `jobLogs`, `customIdMap`.
- `RemovedResults` (`src/application/removedResults.ts`) — the memory-only
  result of each job removed on completion, as queue, result and expiry in a
  ring of at most `maxRemovedResults` slots (parallel arrays; a single TTL and
  the monotonic `performance.now` clock make insertion order expiry order; the
  capacity doubles when full and halves, down to 16 slots, when an eviction
  leaves it a quarter full, so slot memory follows the records held), with a
  `Map<JobId, slot>` index built lazily by the first read after an insert, so a
  completion writes one slot and never hashes or allocates. An insert frees
  expired head slots (one comparison while the head expiry lies ahead) and, at
  `maxRemovedResults`, the oldest 10% of the slots at once; the periodic cleanup
  purges expired records. A dropped record (forgotten, expired on read,
  superseded by a later record of its ID) releases its result at once and its
  slot when the head passes it. The batch ACK stamps its records with one clock
  reading (`now()`), so a record may expire up to that batch's duration early,
  never late. `removedResultRetentionMs` (default
  60,000) and `maxRemovedResults` (default 1,000) are `QueueManagerConfig`
  options normalized like `completedRetentionMs` (a finite number >= 0 is
  floored, anything else is the default; 0 disables the record); the server
  and the embedded shared manager also read them from
  `BUNQUEUE_REMOVED_RESULT_RETENTION_MS` / `BUNQUEUE_MAX_REMOVED_RESULTS`
  (`readRemovedResultRetention`, `src/config/componentEnv.ts`). The cap counts
  records, not bytes: up to `maxRemovedResults` × result size. Only
  `getCompletionAsync` (WaitJob, the wait readers) reads it, for an ID with no
  current generation in `jobIndex`; nothing is persisted, and PostgreSQL does not
  use it. Its size is `getMemoryStats().removedResults`.

See [Data Structures](./features/data-structures.md),
[Core Queue Engine](./features/core-queue-engine.md).

---

## Workflow execution model

The Bun-only workflow engine owns a separate synchronous SQLite store in
`src/client/workflow/`. It is not part of the TCP command model and is not
shared with the external SDKs.

### Public execution types

```typescript
interface Execution {
  id: string; // wf_ + 32 lowercase hex digits
  workflowName: string;
  state: 'running' | 'waiting' | 'completed' | 'failed' | 'compensating' | 'compensation-stuck';
  input: unknown;
  steps: Record<string, StepRecord>;
  currentNodeIndex: number;
  resolvedSteps?: string[];
  decisions?: Record<string, unknown>;
  definitionHash?: string;
  rollbackStatus?: 'completed' | 'not-applicable' | 'stuck';
  failureReason?: string;
  committedAt?: number;
  signals: Record<string, unknown>;
  parentExecutionId?: string;
  createdAt: number;
  updatedAt: number;
}

interface ExecutionListOptions {
  limit?: number; // default 100, integer 1..1000
  offset?: number; // default 0, non-negative safe integer
}
```

Execution IDs use 16 bytes from Web Crypto in the real runtime. Existing IDs
are opaque strings, so rows using the previous timestamp/random format remain
valid and require no migration. The simulated workflow clock has a separate
seeded entropy stream so IDs replay without perturbing retry jitter.

`decisions` is the durable control-flow journal. Keys identify branch choices,
loop conditions, `forEach` item snapshots, and sub-workflow input mapping by
node/iteration. The decision is written before selected effects run.

`definitionHash` is the SHA-256 identity of the sealed workflow name, explicit
revision, graph shape and scheduling options. Handler closure bodies cannot be
hashed safely; callers bump `new Workflow(name, { revision })` when semantics
change without a structural graph change. Legacy rows without a hash bind to
the first registered definition used to recover them.

`StepRecord` carries lifecycle timestamps, cumulative attempts, result/error,
forward idempotency identity, loop item/index/occurrence, child ownership and
one terminal compensation outcome. `map` nodes use the same
`running`/`completed`/`failed` record lifecycle even though they have no retry
or compensation handler.

### Workflow SQLite tables

`workflow_executions`:

| Column               | Type                      | Meaning                                                                  |
| -------------------- | ------------------------- | ------------------------------------------------------------------------ |
| `id`                 | `TEXT PRIMARY KEY`        | Opaque execution ID (or caller-supplied custom ID)                       |
| `workflow_name`      | `TEXT NOT NULL`           | Registered definition name                                               |
| `state`              | `TEXT NOT NULL`           | `ExecutionState` (includes `'cancelled'`)                                |
| `input`              | `BLOB`                    | MessagePack workflow input                                               |
| `steps`              | `BLOB`                    | MessagePack `Record<string, StepRecord>`                                 |
| `current_node_index` | `INTEGER NOT NULL`        | Durable graph cursor                                                     |
| `resolved_steps`     | `BLOB`                    | Selected branch step names                                               |
| `signals`            | `BLOB`                    | First-writer-wins signal payload map                                     |
| `created_at`         | `INTEGER NOT NULL`        | Creation time in milliseconds                                            |
| `updated_at`         | `INTEGER NOT NULL`        | Last persisted transition                                                |
| `meta`               | `BLOB NULL`               | Version-tolerant lifecycle metadata                                      |
| `needs_rollback`     | `INTEGER NOT NULL DEFAULT 0` | `1` when a `failed`/`cancelled` run still owes compensation (`rollbackStatus === undefined`) |
| `idempotency_key`    | `TEXT NULL`               | Optional per-workflow start deduplication key (`StartOptions.idempotencyKey`) |
| `definition_hash`    | `TEXT NULL`               | Sealed workflow structural SHA-256 hash (supports multi-version rolling deploys) |

`meta` currently packs `rollbackStatus`, `failureReason`, `committedAt`,
`parentExecutionId`, `decisions`, `definitionHash`, `deadlineAt`,
`idempotencyKey`, and `cancelled`. The v2 columns (`needs_rollback`,
`idempotency_key`, `definition_hash`) are added with guarded `ALTER TABLE`
statements and backfilled transactionally from `meta` so v1 databases upgrade
in place.

`workflow_executions_archive` has the same data columns plus
`archived_at INTEGER NOT NULL`. Archive copies and deletes up to 1000 rows in
one transaction, ordered by `updated_at ASC, id ASC`.

Indexes on the live table:

- `idx_wf_name(workflow_name)`
- `idx_wf_state(state)`
- `idx_wf_created(created_at DESC, id DESC)`
- `idx_wf_name_created(workflow_name, created_at DESC, id DESC)`
- `idx_wf_state_created(state, created_at DESC, id DESC)`
- `idx_wf_name_state_created(workflow_name, state, created_at DESC, id DESC)`
- `idx_wf_state_updated(state, updated_at ASC, id ASC)`
- `idx_wf_recoverable(updated_at ASC, id ASC) WHERE state IN ('running', 'waiting', 'compensating') OR (state IN ('failed', 'cancelled') AND needs_rollback = 1)`
- `idx_wf_active_by_name(workflow_name, created_at DESC, id DESC) WHERE state IN ('running', 'waiting', 'compensating', 'compensation-stuck') OR (state IN ('failed', 'cancelled') AND needs_rollback = 1)`
- `idx_wf_idempotency_key(workflow_name, idempotency_key) UNIQUE WHERE idempotency_key IS NOT NULL`

All execution-list filter combinations apply `WHERE`, then the total order
`created_at DESC, id DESC`, then `LIMIT/OFFSET`. The ID tie-breaker makes a
static dataset deterministic. Offset pagination is not a snapshot: concurrent
insertion can shift a later offset.

The `signals` column has a single writer, `SignalCoordinator`. General
execution updates never rewrite it from a stale in-memory snapshot. Signal
acceptance is first-writer-wins, and payload insertion plus the
`waiting -> running` resume claim occur in one immediate transaction.

### Workflow PostgreSQL tables

When `EngineOptions.postgres` is configured, `PostgresWorkflowStore`
(`src/client/workflow/postgresStore.ts`) initializes three PostgreSQL 17–19
tables under a transaction-scoped advisory lock
(`bunqueue:workflow:6:schema`, produced by `postgresAdvisoryLockName('workflow', 'schema')`)
in `src/client/workflow/postgresSchema.ts`:

`bunqueue_workflow_schema_migrations`: `version INTEGER PRIMARY KEY`, `applied_at BIGINT NOT NULL`, `min_compatible_version INTEGER` (current version `2`, `WORKFLOW_POSTGRES_MIN_COMPATIBLE_SCHEMA_VERSION = 2`; v1→v2 adds and backfills `needs_rollback`, `idempotency_key`, `definition_hash`, and O(active) partial indexes under the same advisory lock; existing v2 databases missing `min_compatible_version` backfill only the migrations table without locking live workflow tables; shares `evaluatePostgresSchemaCompatibility()` and full table/column/valid-ready index verification across all 22 execution columns, 16 archive columns, and 10 indexes in `hasCurrentWorkflowSchema()`). In SQLite mode (`src/client/workflow/storeSchema.ts`), `workflow_schema_migrations` (`version`, `applied_at`, `min_compatible_version`) enforces the identical fail-closed v2/expand-and-contract gate (all 14 execution columns, 14 archive columns, and 10 table-scoped indexes inside an immediate migration transaction, closing the SQLite handle on failed bootstrap) and rejects `PRAGMA user_version > 2` when `workflow_executions` already exists without `workflow_schema_migrations`.

`bunqueue_workflow_executions` (`PRIMARY KEY (namespace, id)`):

| Column                | Type                 | Meaning                                                                  |
| --------------------- | -------------------- | ------------------------------------------------------------------------ |
| `namespace`           | `TEXT NOT NULL`      | Logical tenant/environment isolation key (default `'default'`)           |
| `id`                  | `TEXT NOT NULL`      | Opaque execution ID (or caller-supplied custom ID)                       |
| `workflow_name`       | `TEXT NOT NULL`      | Registered definition name                                               |
| `state`               | `TEXT NOT NULL`      | `ExecutionState` (includes `'cancelled'`)                                |
| `input`               | `BYTEA`              | MessagePack workflow input                                               |
| `steps`               | `BYTEA`              | MessagePack `Record<string, StepRecord>`                                 |
| `current_node_index`  | `INTEGER NOT NULL`   | Durable graph cursor                                                     |
| `resolved_steps`      | `BYTEA`              | Selected branch step names                                               |
| `signals`             | `BYTEA`              | First-writer-wins signal payload map (`PostgresSignalCoordinator` only)  |
| `meta`                | `BYTEA`              | Version-tolerant lifecycle metadata (`ExecutionMeta`)                    |
| `parent_execution_id` | `TEXT`               | Indexed parent ID for O(log N) child adoption and retention checks       |
| `wait_deadline_at`    | `BIGINT`             | Epoch ms deadline indexed for multi-pod `waitFor` / `sleep` sweeping     |
| `lease_kind`          | `TEXT`               | `'node'` or `'compensation'` while a replica holds an active lease       |
| `lease_owner`         | `TEXT`               | Owning replica identifier (`wf:<pid>:<uuid>`)                            |
| `lease_token`         | `TEXT`               | Fencing token required by every leased execution/compensation `UPDATE`   |
| `lease_node_index`    | `INTEGER`            | Node index currently leased (cleared atomically on `advance`)            |
| `lease_until`         | `BIGINT`             | Epoch ms lease expiry renewed every `leaseDurationMs / 3`                |
| `needs_rollback`      | `BOOLEAN NOT NULL DEFAULT FALSE` | `TRUE` when a `failed`/`cancelled` run still owes compensation (`rollbackStatus === undefined`) |
| `idempotency_key`     | `TEXT`               | Optional per-(namespace, workflow) start deduplication key               |
| `definition_hash`     | `TEXT`               | Sealed workflow structural SHA-256 hash (multi-version rolling deploys)  |
| `created_at`          | `BIGINT NOT NULL`    | Creation time in milliseconds                                            |
| `updated_at`          | `BIGINT NOT NULL`    | Last persisted transition                                                |

`bunqueue_workflow_executions_archive` (`PRIMARY KEY (namespace, id)`) mirrors
the execution data columns plus `archived_at BIGINT NOT NULL`.

Indexes on `bunqueue_workflow_executions`:

- `idx_wf_pg_created(namespace, created_at DESC, id DESC)`
- `idx_wf_pg_name_created(namespace, workflow_name, created_at DESC, id DESC)`
- `idx_wf_pg_state_created(namespace, state, created_at DESC, id DESC)`
- `idx_wf_pg_name_state_created(namespace, workflow_name, state, created_at DESC, id DESC)`
- `idx_wf_pg_state_updated(namespace, state, updated_at ASC, id ASC)`
- `idx_wf_pg_parent(namespace, parent_execution_id, workflow_name, created_at ASC, id ASC) WHERE parent_execution_id IS NOT NULL`
- `idx_wf_pg_wait_deadline(namespace, wait_deadline_at ASC, id ASC) WHERE state = 'waiting' AND wait_deadline_at IS NOT NULL`
- `idx_wf_pg_recoverable(namespace, updated_at ASC, id ASC) WHERE state IN ('running', 'waiting', 'compensating') OR (state IN ('failed', 'cancelled') AND needs_rollback = TRUE)`
- `idx_wf_pg_active_by_name(namespace, workflow_name, created_at DESC, id DESC) WHERE state IN ('running', 'waiting', 'compensating', 'compensation-stuck') OR (state IN ('failed', 'cancelled') AND needs_rollback = TRUE)`
- `idx_wf_pg_idempotency_key(namespace, workflow_name, idempotency_key) UNIQUE WHERE idempotency_key IS NOT NULL`

## Serialization

Two layers:

### MessagePack (on-disk + on-wire)

`src/shared/msgpack.ts` owns the canonical codec used by TCP, the CLI/client,
and SQLite serialization. The common path uses msgpackr directly. A frame/blob
containing `__proto__` is decoded as maps and materialized with
`Object.defineProperty`, preserving `__proto__` and `__proto_` as distinct own
data properties without invoking prototype setters. The TCP transport frames
the same msgpack-encoded `Command`/`Response` objects. Encoding writes a
non-byte TypedArray or a `DataView` as a msgpack `bin` of exactly its own bytes
(`src/shared/msgpackByteViews.ts`), decoded as a `Uint8Array`; every other
value encodes exactly as with msgpackr's default `pack`.

- `pack(data)` → `Uint8Array`; written into BLOB columns. The single-row and
  batch insert binders only pack non-empty arrays
  (`depends_on`/`children_ids`/`tags`/`timeline` are stored as `NULL` when empty;
  `persistence/sqlite/jobLifecycle.ts:50-96`, `persistence/batchInsert.ts:96-144`).
- `unpack(buffer, fallback, context)` decodes with a try/catch that logs and
  returns the fallback on corruption (`sqliteSerializer.ts:25-33`).
- `rowToJob` (`sqliteSerializer.ts:166-256`) rebuilds a full `Job`, applying
  defaults for the non-persisted fields and re-branding ids.
- **Corrupt-dependency safety:** a `depends_on` blob that fails to decode is
  _not_ silently turned into `[]` (which the recovery path would treat as
  "ready, no deps" → out-of-order execution). `decodeDependsOn`
  (`sqliteSerializer.ts:124-143`) flags corruption and `rowToJob` stamps the job
  with the non-enumerable `CORRUPT_DEPENDS_ON` symbol (`sqliteSerializer.ts:106`)
  so recovery routes it to the DLQ.
- `reconstructDlqEntry` (`sqliteSerializer.ts:272-294`) re-brands ids and
  restores `stacktrace: null` for pre-#74 blobs.
- `brandId` (`sqliteSerializer.ts:267-269`) preserves the decoded runtime type
  (only stringifies genuine non-strings) so id equality survives the
  loss → DLQ → restart path.

### JSON (HTTP/CLI output)

`src/shared/serialization.ts` handles human-facing/HTTP JSON:

- `serializeJob` (`serialization.ts:28-64`) projects a `Job` into a plain object,
  stringifying `id`/`parentId`/`dependsOn`/`childrenIds` (BigInt-safe) and
  including optional `weight` (> 1) and `processedBy` only when defined.
- `bigIntReplacer` + `jsonStringify` (`serialization.ts:74-86`) emit BigInt as
  strings so `JSON.stringify` never throws.

### JSON (MCP tool output)

`bunqueue-mcp` preserves legacy JSON text (Prometheus is plain text) and adds
`structuredContent: { outcome, data, error?, suggestedAction? }`. `outcome` is
`success`, `not_applied`, `confirmation_required` or `error`. `data` is the
unchanged JSON payload, or `{ text }` for plain text. `error` carries a stable
`code`, `message`, conservative `retryable` boolean and optional
`outcomeUncertain`. Codes distinguish missing targets, invalid input, rejected
transitions, cancellation, unavailable backend/provider, confirmation and unknown
errors. False `success`/`executed` never becomes success; uncertain writes require
state inspection/reconciliation. Every tool advertises the envelope schema,
including dynamic discovery; dispatcher calls forward the target envelope once.
SDK failures before invoking a handler retain the SDK protocol error response.
Policy annotations are always present, independently of confirmation.

Dispatcher refusal/validation producers explicitly mark target non-execution,
represented by `error.outcomeUncertain: false`. This internal provenance does
not alter legacy text. Malformed backend replies are protocol failures even when
their message starts with "Invalid"; after a write they carry uncertainty and
reconciliation guidance rather than an invalid-caller-input classification.

`BUNQUEUE_MCP_PROFILE=agent` defaults only absent discovery/confirmation settings;
`bunqueue_get_capabilities` reports safe effective configuration and optional
workflow capabilities. `bunqueue-mcp --doctor --json` emits a readiness report
with `ok`, mode/profile/transport, persistence and workflow configuration, available
toolsets and backend checks, or a sanitized configuration error, and exits 0/1.
The doctor never creates an embedded manager or queue database, starts consumers,
or opens a serving transport. Embedded checks are filesystem/configuration checks;
TCP checks read broker statistics and close their pool. Workflow checks return
`configured`, `inspectionConfigured`, and `schemaChecked: false`; filesystem
readiness does not validate a workflow schema or signal registration. No SQLite
connection is opened, including for workflows, so dormant WAL stores gain no
sidecars. Startup performs the actual workflow schema validation. No schema or
scheduling semantics change.

The embedded and TCP
backends share one projection per shape, so both modes emit identical JSON
(contracts in `src/mcp/types/adapter.ts`, `types/jobOptions.ts`,
`types/inspection.ts`):

- `SerializedJob` — `{ id, name, queue, data, priority, state?, progress,
attempts, maxAttempts, createdAt, startedAt? }` (string id, ISO times) plus
  `SerializedJobOptions` from `backend/jobOptionsView.ts`: `backoff` always
  (a number, or `{ type, delay, maxDelay? }` from `backoffConfig`), and
  `timeout`, `stallTimeout`, `lifo`, `removeOnComplete`, `removeOnFail`, `tags`,
  `deduplicationId` (the job's `uniqueKey`) only when set. `PulledJob` adds
  `token` when a pull with an owner was issued a lock.
- `JobCounts` — the eight buckets of the wire `JobCounts`, with the shared
  `pausedView` applied in both modes.
- `SerializedDlqEntry` (`backend/dlqView.ts`) — the `DlqEntry` with its job
  serialized (state `failed`), timestamps as ISO strings or `null`, at most the
  last 10 `AttemptRecord`s (`duration` renamed `durationMs`) plus
  `attemptCount`, and error texts truncated at 1000 characters.
  `SerializedDlqStats` is `DlqStats` without the per-queue breakdown.
- `QueueLimits` (`backend/limitsView.ts`) — the engine/broker limit status
  (`rateLimit { max, duration }`, `rateLimitTtl`, `concurrencyLimit`, `maxed`)
  as `{ rateLimit: { max, durationMs } | null, rateLimitTtlMs (null for the -2
sentinel), rateLimited, concurrencyLimit, concurrencyMaxed }` plus `queue`,
  `paused` and the active count.
- Agent inspection (`src/mcp/inspectionPage.ts`, `diagnostics.ts`,
  `jobObservation.ts`) uses these same read APIs without adding engine/wire
  fields. Pages return live `offset`/`limit`, `count`, `hasMore`, `nextOffset`,
  `projection` and explicit truncation metadata. Default summaries omit data,
  tags, deduplication keys and progress messages. Diagnosis sums all eight
  mutually exclusive state buckets and reports observed limits/blockers with
  bounded samples; it cannot establish a root cause. Job observation reports
  `state`, `terminal`, `timedOut`, `cancelled`, `progress` and `nextPollMs`;
  completed results add `resultAvailable`/`resultTruncated`, while failure
  details are explicitly unavailable through the existing exact-job API.
  Unknown or removed jobs are not success. Projection values are bounded to
  4 KiB, serialized page data objects/prompt text to 64 KiB, with additional
  string/tree traversal limits. Page budgets cover the complete page data object
  including escaped queue/continuation metadata (`maxBytes:65536`). The full MCP
  CallToolResult adds legacy text, structured-result wrapping and JSON-RPC
  protocol overhead, so its finite wire size can exceed the page-data budget.
  Job IDs remain exact usable keys; summaries disclose
  byte-budget omissions through `omittedFields`/`omittedIdentifiers` rather
  than returning shortened identifiers. No SQLite table, lifecycle transition
  or lease changes.
- Workflow executions (`src/mcp/workflow/views.ts`, `jsonSafe.ts`) — the
  decoded `Execution` with BigInt as strings, Date as ISO strings, Map/Set/bytes/
  Error as `$type`-tagged objects and cycles as `"[Circular]"`.

See [Native MCP Server](./features/mcp-server.md) for the per-tool fields.

The offline evaluation result (`scripts/mcp-eval/task-types.ts`) is separate
from product storage/wire models: scenario, backend mode, driver, passed checks,
tool-call count, elapsedMs and UTF-8 responseBytes, optional supplied usage and
an error. Aggregation fails for any failed scenario or an empty evaluation.
Catalog measurements serialize complete tools/list descriptors and actual
disclosure results, including annotations and input/output schemas. Bytes are
direct measurements; ceil(bytes/4) tokens are explicitly approximate. No queue
schema, command, endpoint or runtime default is changed by the evaluator.

See [Persistence](./features/persistence.md),
[TCP Protocol](./features/tcp-protocol.md).
