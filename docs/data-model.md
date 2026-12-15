# Data Model

Authoritative reference for bunqueue's data representations across its four boundaries:

| Boundary | Representation | Source of truth |
| --- | --- | --- |
| **In-memory** | `CompactJob` (internal queue storage) / plain TS `Job` + collections | `src/domain/types/*`, `src/domain/job/compactJob.ts`, `src/application/types/*` |
| **Local persistence** | SQLite rows, `BLOB` = MessagePack (`SCHEMA_VERSION = 41`) | `src/infrastructure/persistence/schema.ts` |
| **Multi-broker persistence** | PostgreSQL 17-19 rows, `BYTEA` = MessagePack (`POSTGRES_SCHEMA_VERSION = 31`) | `src/infrastructure/persistence/postgres/schema.ts`, `relaySchema.ts` |
| **On-wire** | MessagePack-encoded `Command` / `Response` frames | `src/domain/types/commands/*`, `responses/*`, [Wire Protocol](./protocol.md) |

In memory/SQLite mode, jobs live in sharded `PriorityQueue`s and flush through
`WriteBuffer` into `jobs`. In PostgreSQL mode, jobs commit transactionally into
`bunqueue_jobs` while each broker maintains a bounded local projection from durable events
and repair reads. `childrenCompleted` is reconstructed on reload; recovery-critical
`stallCount`, `extended_options`, and all four child-failure policies are persisted.

Cross-references: [Job Lifecycle](./features/job-lifecycle.md),
[Persistence](./features/persistence.md), [PostgreSQL Multi-Broker](./features/postgres-multibroker.md),
[Core Queue Engine](./features/core-queue-engine.md), [Wire Protocol](./protocol.md).

---

## Independent agent journal

The optional [`bunqueue/agents`](./features/agent-integrations.md) module uses a dedicated
SQLite file (application ID `0x4251414a`, `user_version = 1`; header and committed WAL
validated before opening) and adds no queue/workflow tables or wire commands.

| Table | Durable identity and fields |
| --- | --- |
| `sessions` | `(execution_id, step_id)` PK; `session_id` |
| `events` | `cursor INTEGER PK AUTOINCREMENT`, `execution_id`, `step_id`, normalized JSON payload; `(execution_id, cursor)` index |
| `retention` | `execution_id` PK; per-run eviction cursor `dropped_through` |
| `effects` | `(execution_id, step_id, call_id)` PK; compare-and-set token, `status IN ('pending','completed')`, JSON result |

Identity strings are non-empty (`<= 4096` UTF-8 bytes). Event retention defaults to 1,000
records/run and 16 KiB/event (max 100,000 records, 1 MiB); replay defaults to 100 (max
1,000) with explicit gap reporting. Effect results share the payload cap and require
JSON-compatible values. Prompts, raw provider messages, tool arguments, and successful
outputs are excluded from progress. `AgentTurnError` distinguishes `interrupted`,
`failure`, `cancelled`, `needs_input`, and `invalid_output` (with optional
`recordingError`). `AgentEffectUncertainError` blocks repeating pending external work
until caller reconciliation (`not_applied`/`unknown` carry only `status`; `completed`
requires an own `result`).

---

## Job

Core record in `src/domain/types/jobs/model.ts`:

```ts
export interface Job {
  readonly id: JobId; // UUIDv7 branded string (or customId)
  readonly queue: string;
  readonly name: string; // processor routing name, separate from user data
  readonly data: unknown; // user payload (MessagePack BLOB/BYTEA)
  readonly priority: number; // ungrouped: higher first; grouped: 0..2_097_151 ascending
  readonly createdAt: number; // epoch ms
  readonly lifo: boolean; // tie-break among equal priority

  // Scheduling & lifecycle
  runAt: number; // createdAt + delay; <= now means ready
  startedAt: number | null;
  completedAt: number | null;

  // Retry & timeout
  attempts: number;
  attemptsStarted?: number; // number of times claimed/started by a worker
  readonly maxAttempts: number;
  readonly backoff: number; // base ms
  readonly backoffConfig: BackoffConfig | null; // persisted in extended_options
  readonly ttl: number | null;
  readonly timeout: number | null;

  // Deduplication & parking
  readonly uniqueKey: string | null;
  readonly cronName?: string; // persisted in extended_options
  manuallyParked?: boolean; // persisted in extended_options
  readonly customId: string | null;

  // Dependencies & flows
  readonly dependsOn: JobId[];
  readonly parentId: JobId | null;
  childrenIds: JobId[];
  childrenCompleted: number; // runtime only; reset on reload

  // Metadata, progress & failure
  readonly tags: string[];
  readonly groupId: string | null;
  progress: number; // 0..100
  progressMessage: string | null;
  stacktrace: string[] | null;

  // Cleanup, repeat & stall
  readonly removeOnComplete: boolean;
  readonly removeOnFail: boolean;
  readonly repeat: RepeatConfig | null; // persisted in extended_options
  lastHeartbeat: number;
  readonly stallTimeout: number | null;
  stallCount: number; // persisted; cumulative across restarts

  // BullMQ v5 options & attribution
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
  readonly deduplicationKeepLastIfActive?: boolean;
  deduplicationNextJob?: JobInput; // stored while active under keepLastIfActive
  readonly deduplicationReschedule?: boolean; // duplicate push reschedules queued owner's runAt
  readonly debounceId: string | null;
  readonly debounceTtl: number | null;
  readonly weight?: number; // > 1 only; omitted when 1, persisted in extended_options
  readonly durable?: boolean; // persisted in extended_options
  processedBy?: string; // claiming worker name/id, persisted in extended_options
  checkpointResult?: unknown; // incremental Observable returnvalue (SQLite jobs.checkpoint_result / PG bunqueue_jobs.result)
  deferredFailure?: string; // when set, job fails as unrecoverable immediately on claim
  readonly telemetry?: JobTelemetryOptions; // { metadata?, omitContext? }, persisted in extended_options / PG payload

  timeline: JobTimelineEntry[]; // capped at MAX_TIMELINE_ENTRIES = 20
}
```

Key identity & supporting invariants:

- **Global `customId`:** broker-wide identity (also becomes `jobs.id`). Memory/SQLite
  checks `customIdMap` (50,000-entry LRU) with `jobIndex` fallback for live generations;
  reusing a terminal ID atomically retires old `jobs`/`job_results`/`dlq`/
  `dependency_completions`/`flow_failures` rows in the same immediate transaction as the
  successor. `PUSHF` rejects any ID still owned by live state, SQLite/DLQ, tombstones,
  results, or reverse-dependency edges. Isolated UTF-16 surrogates are rejected at
  admission.
- **Flow metadata:** `__parentId`, `__parentQueue`, `__childrenIds`, `__flowParentId`,
  and `__flowParentIds` live inside `data` and are protected from overwrite on `Update`.
- **Backoff (`BackoffConfig`):** `{ type: 'fixed' | 'exponential' | string; delay?; maxDelay?; jitter? }`.
  When `jitter` is omitted, `'fixed'` uses `+/-20%` jitter and exponential uses `+/-50%` jitter;
  when `jitter` is explicitly set in `[0, 1]`, BullMQ's exact formula applies (`jitter: 0` = exact
  deterministic delay, `0 < jitter <= 1` = `Math.floor(rand * d * jitter + d * (1 - jitter))`),
  capped at `maxDelay ?? DEFAULT_MAX_BACKOFF`. Workers with `settings.backoffStrategy` can compute
  custom per-attempt delays (sent as `FAIL.retryDelay`, or `-1` mapped to `unrecoverable: true`).
  `DEFAULT_MAX_BACKOFF = 3_600_000` (1 h), `MAX_BACKOFF_DELAY = 86_400_000` (24 h).
  `calculateBackoff`: fixed uses `+/-20%` jitter, exponential uses `delay * 2^attempts`
  with `+/-50%` jitter, capped at `maxDelay ?? DEFAULT_MAX_BACKOFF` (`0` makes retries
  immediate). `DelayedError` uses `calculateDelayedErrorDelay`: positive base (fallback
  `1000`), no growth/jitter, capped at positive finite `maxDelay` (`maxDelay: 0` ignored
  so wait stays positive).
- **`JobLock`:** `{ jobId, token, owner, createdAt, expiresAt, lastRenewalAt, renewalCount, ttl }`
  (`DEFAULT_LOCK_TTL = 30_000`). `isLeaseFromEarlierGeneration` (`job.startedAt > lock.createdAt`)
  fences stale leases so expiry sweeps delete them without reclaiming the current delivery.

### Job State Machine

`JobState` enum (`src/domain/types/jobs/model.ts`): `waiting`, `prioritized` (`priority > 0`),
`delayed` (`runAt > now`), `active`, `completed`, `failed` (DLQ). Virtual/count states
(`JobCounts`): `waiting-children` (parked in `waitingDeps`/`waitingChildren`, also a
valid SQLite/PG checkpoint) and `paused` (queue-level flag view). `getJobState` chases
concurrent `jobIndex` moves for up to 4 passes and falls back to pending buffer -> SQLite.

| From | To | Trigger |
| --- | --- | --- |
| `delayed` | `waiting` | due `runAt <= now`, `Promote`, `PromoteJobs` |
| `waiting` / `prioritized` | `active` | `PULL` / `PULLB` |
| `waiting` / `active` | `waiting-children` | unmet `dependsOn` / `parent` link / `MoveToWaitingChildren` |
| `waiting-children` | `waiting` | all `dependsOn` completed |
| `active` | `completed` | `ACK` / `ACKB` |
| `active` | `delayed` / `failed` | `FAIL` (retry if `attempts < maxAttempts` and recoverable; else DLQ) |
| `active` | `waiting` | `MoveToWait` / disconnect release (`markReleased`) |
| `waiting` / `active` | `failed` (DLQ) | `Discard` (requires lease `token` if active), timeout, max stalls |
| `failed` (DLQ) | `waiting` / removed | `RetryDlq` / auto-retry / `RemoveDlqJob` / `PurgeDlq` |
| `waiting`/`prioritized`/`delayed`/`active` | `delayed` | `ChangeDelay` / `MoveToDelayed` (relative wire `delay`; active requires `token`) |

Predicates (`src/domain/job/state.ts`, `timeoutRule.ts`): `isReady = !(runAt > now)`,
`isTimedOut = now >= processingDeadline(job)` (absent/`0`/`NaN` never times out).

---

## JobOptions

`JobInput` (`src/domain/types/jobs/model.ts`) is validated across every public path by
`validateJobOptions` (`src/domain/job/options.ts`) and normalized by `normalizeJobInput`
(`MAX_JOB_DURATION_MS = 4_320_000_000_000_000` ms). Client `group?: { id, priority?, maxSize? }`
normalizes `id` (non-empty `<= 256` chars, no `\0`) to `groupId`.

| Option | Type / Default | Bounds & notes |
| --- | --- | --- |
| `data` | `unknown` (required) | Serialized as MessagePack |
| `name` | `string` (`'default'`) | Separate from user `data` |
| `priority` | `number` (`0`) | Finite (grouped: integer `0..2_097_151`) |
| `delay` | `number` (`0`) | Finite; clamped to `+/-MAX`; negative keeps past `runAt` (ready immediately) |
| `maxAttempts` | `number` (`3`) | Any number (`<= 1` -> `1`, fractional rounded up, capped `2_147_483_647`) |
| `backoff` | `number \| BackoffConfig` (`1000`) | Finite `>= 0`; object `maxDelay` in `0..86_400_000`, `jitter` in `0..1`, custom `type` allowed |
| `ttl`, `timeout` | `number \| null` (`null`) | Finite `>= 0`, clamped |
| `stallTimeout` | `number \| null` (`null`) | Finite |
| `uniqueKey` / `customId` | `string \| null` (`null`) | Deduplication key / global job ID |
| `dependsOn` / `childrenIds` / `parentId` | `JobId[]` / `JobId \| null` | Flow DAG edges |
| `tags` | `string[]` (`[]`) | Capability tags (`PULL` matches up to 64 tags, `1..256` chars, no `\0`) |
| `groupId` / `groupMaxSize` | `string \| null` / `number?` | Group lane ID / positive safe integer cap |
| `lifo`, `removeOnComplete`, `removeOnFail`, `durable` | `boolean` (`false`) | `durable` bypasses SQLite `WriteBuffer` |
| `repeat` | `RepeatConfig \| null` (`null`) | `repeat.every` positive finite, clamped |
| `dedup` | `{ ttl?, extend?, replace?, keepLastIfActive?, reschedule? }` | `ttl` finite, clamped; precedence `keepLastIfActive` (active) > `replace` > `reschedule` > `extend` > `reject` |
| `deferredFailure` | `string?` (`undefined`) | Non-empty failure message; when set, the broker fails the job as unrecoverable immediately upon claim |
| `debounceId` / `debounceTtl` | `string \| null` / `number \| null` | `debounceTtl` finite, clamped |
| `weight` | `number?` (`1`) | Positive safe integer (`> 1` stored in `extended_options` / PG `weight`) |
| `telemetry` | `JobTelemetryOptions?` (`undefined`) | `{ metadata?: string (<= 16384 chars), omitContext?: boolean }` (stored in `extended_options` / PG `payload`) |
| `stackTraceLimit` / `keepLogs` / `sizeLimit` | `10` / `null` / `null` | Finite numbers |
| `failParentOnFailure`, `removeDependencyOnFailure`, `continueParentOnFailure`, `ignoreDependencyOnFailure` | `boolean` (`false`) | Flow child-failure propagation flags |
| `timestamp` | `number` (`Date.now()`) | Finite within `+/-MAX_JOB_DURATION_MS` |
| `PULL`/`PULLB` `minWaitMs`, `minWaiting` | `number` (`0`) | Non-negative safe integers (`src/domain/types/pullFilter.ts`) |

---

## Queue, DLQ, Cron, Worker, Webhook, Stall & Config Types

- **Queue (`src/domain/types/queue.ts`, `src/domain/types/group.ts`, `src/domain/types/errors.ts`):** `QueueState { name, paused, rateLimit, rateLimitDuration, rateLimitExpiresAt, concurrencyLimit, concurrencyExpiresAt, activeCount }`,
  backed by token-bucket `RateLimiter`, holder-set `ConcurrencyLimiter` (seeded with
  already-active job IDs on `setLimit`), and `ExpiryWakeTimers` for temporary concurrency
  TTLs (`ConcurrencyOptions { ttlSeconds? }`). Group slots use
  `activeGroupHolders: Map<queue, Map<JobId, groupId>>`; `GroupStatus` defines
  `'waiting' | 'limited' | 'maxed' | 'paused'` (`GroupMetaOptions`, `GroupStatusEntry`,
  `GroupStatusCountEntry`, `GroupsCountByStatus`, `ObliterateOptions`,
  `GroupBatchPullOptions { minSize, timeoutMs }`, `GroupMaxSizeExceededError`, and numeric
  `ErrorCode` (`-1..-11`: `JobNotExist`, `JobLockNotExist`, `JobNotInState`, `JobPendingChildren`,
  `ParentJobNotExist`, `JobLockMismatch`, `ParentJobCannotBeReplaced`, `JobBelongsToJobScheduler`,
  `JobHasFailedChildren`, `SchedulerJobIdCollision`, `SchedulerJobSlotsBusy`, attached via
  `BunqueueError.code`).
  `JobLocation` uses frozen flyweights for `queue`/`dlq` and unique per-delivery objects
  for `processing` (referenced by `ClientJobOwner { clientId, delivery }`).
  `EventType` defines 18 events (`pushed`, `pulled`, `completed`, `failed`, `progress`,
  `stalled`, `removed`, `delayed`, `duplicated`, `retried`, `waiting-children`, `drained`,
  `paused`, `resumed`, `groups:paused`, `groups:resumed`, `cleaned`, `custom`).
  `GroupWorkerOptions { concurrency?, limit?: { max, duration } }` and `GroupPullOptions`
  (adding internal `affinity?` and `batch?: GroupBatchPullOptions`) travel with `PULL`/`PULLB`.
  Client runtime types also include `QueueOptions` (`prefix?`, `streams?: QueueStreamOptions`,
  `skipMetasUpdate?`, `settings?: QueueSettings { repeatStrategy? }`), `QueueMeta`, `JobRangeType`,
  `QueueEventsOptions` (`prefix?`, `lastEventId?`, `telemetry?`), `QueueEventsProducerOptions`
  (`prefix?`, `telemetry?`), `WorkerOptions` (`prefix?`, `maxStartedAttempts?`,
  `maximumRateLimitDelay?`, `stalledInterval?`, `runRetryDelay?`,
  `metrics?: MetricsOptions`, `useWorkerThreads?`, `workerForkOptions?`, `workerThreadsOptions?`),
  `JobOptions` (`prevMillis?`, `repeatJobKey?`), `SandboxedJob` / `JobJsonSandbox` (`finishedOn?`,
  `debounceId?`), `MoveToDelayedOpts { fetchNext?, fieldsToUpdate?, skipAttempt? }`,
  `RetryJobOpts { fieldsToUpdate?, resetAttemptsMade?, resetAttemptsStarted? }`,
  `GetDependenciesOpts { processed?, unprocessed?, failed?, ignored? }` (`DependenciesOpts { cursor?, count? }`),
  `FlowEntry`, `JobScheduler` / `isJobScheduler`, `ConcurrencyPool` / `ConcurrencyPoolOptions`,
  `AsyncFifoQueue<T>`, `LockManager` / `LockManagerOptions` / `LockManagerWorkerContext`,
  `JobTtlMap`, `JobJsonSandbox`, and zero-dependency OpenTelemetry interfaces & constants
  (`SpanKind`, `MetricNames` (8 `bunqueue.*` keys), `TelemetryAttributes` (37 `bunqueue.*` keys),
  `Telemetry`, `Tracer`, `Span`, `ContextManager` with optional `root?()`, `Meter` with optional
  `createGauge?()`, `Counter`, `Histogram`, `Gauge`, `TelemetryJobOptions`, `withDetachedContext`,
  `trace`).
- **Relay (`src/domain/types/relay.ts`):** `RelayErrorCode` (`InvalidTopic = -1`, `InvalidPattern = -2`,
  `NodeNotRegistered = -3`, `DataTooLarge = -4`, `InvalidId = -5`, `IncompatibleLayout = -6`),
  `RelayError`, `RelayMessage<T> { topic, data, mid, ts, retained }`, `RelayListener<T>`,
  `RelayPublishOpts { retain? }`, `RelayPublishResult { mid, nodes, endpoints }`,
  `RelaySubscription { pattern, unsubscribe() }`, `RelayOptions` (defaults: `namespace = 'default'`,
  `leaseDuration = 30_000`, `heartbeatInterval = Math.max(1, floor(leaseDuration / 3))`,
  `sweepInterval = leaseDuration`, `maxMessageSize = 524_288`, `inboxMaxLength = 10_000`,
  `lagThreshold = floor(inboxMaxLength / 2)`, `blockTimeout = 5_000`), `RelayNodeInfo`,
  `RelayNodeState`, `RelaySubscriptionState`, `RelaySubscriptionFilter`, `RelayPatternState`,
  `RelayRetainedMessage`, `RelayRetainedState`, `RelayNodeConnection`, `RelayCounts`,
  `RelayInboxEntry`, `RelayHeartbeatResult`, `RelayLagInfo`, `RelayLocalMessageEvent`, and
  `RelayPersistenceAdapter` / `RelayPersistenceSnapshot`. See [Native Relay](./features/relay.md).
- **DLQ (`src/domain/types/dlq.ts`):** `FailureReason` (`explicit_fail`,
  `max_attempts_exceeded`, `timeout`, `stalled`, `ttl_expired`, `worker_lost`, `unknown`),
  `AttemptRecord { attempt, startedAt, failedAt, reason, error, duration }`,
  `DlqEntry { job, enteredAt, reason, error, attempts, retryCount, lastRetryAt, nextRetryAt, expiresAt }`.
  `DEFAULT_DLQ_CONFIG`: `autoRetry: false`, `autoRetryInterval: 3_600_000`,
  `maxAutoRetries: 3`, `maxAge: 604_800_000`, `maxEntries: 10000`. Auto-retry backoff:
  `autoRetryInterval * 2^(retryCount - 1)`. Active auto-retries retain original metadata
  in `jobs.dlq_retry_state` (cleared on completion or manual retry).
- **Cron (`src/domain/types/cron.ts`):** `CronJob { name, jobName, queue, data, schedule, repeatEvery, priority, timezone, nextRun, executions, maxLimit, uniqueKey, dedup, skipMissedOnRestart, skipIfNoWorker, preventOverlap, jobOptions, startDate?, endDate?, schedulerKey? }`.
  Defaults: `priority: 0`, `skipMissedOnRestart: true`, `skipIfNoWorker: false`,
  `preventOverlap: true`; `maxLimit <= 0` normalizes to `null`; `schedule` takes
  precedence over `repeatEvery`. Optional `startDate`/`endDate`/`schedulerKey` window fields
  wrap inside SQLite `cron_jobs.job_options` BLOB under internal `__bqCronMeta`
  (`encodeCronJobOptionsBlob` / `decodeCronJobOptionsBlob`) and persist inside PostgreSQL
  `bunqueue_crons.payload` with zero DDL change. Validated by `assertValidCronInput` and
  `assertValidCronWindow`.
- **Worker (`src/domain/types/worker.ts`):** `Worker { id, name, queues, concurrency, hostname, pid, registeredAt, lastSeen, activeJobs, processedJobs, failedJobs, currentJob, clientId }`
  (in-memory in SQLite mode; `bunqueue_workers` in PG). Live while
  `now - lastSeen < WORKER_TIMEOUT_MS` (30 s); cleaned after `3x` every
  `WORKER_CLEANUP_INTERVAL_MS` (60 s). `JobLogEntry { timestamp, level: 'info'|'warn'|'error', message }`.
- **Webhook (`src/domain/types/webhook.ts`):** `WEBHOOK_EVENTS` (`job.pushed`,
  `job.started`, `job.completed`, `job.failed`, `job.progress`; legacy `job.stalled`
  accepted but never emitted), `Webhook { id, url, events, queue, secret, createdAt, lastTriggered, successCount, failureCount, enabled }`,
  `WebhookPayload`.
- **Stall & Dedup (`stall.ts`, `deduplication.ts`):** `DEFAULT_STALL_CONFIG`
  (`enabled: true`, `stallInterval: 30_000`, `maxStalls: 3`, `gracePeriod: 5_000`),
  `StallAction` (`Retry | MoveToDlq | Keep`). `DeduplicationOptions { id, ttl?, extend?, replace?, keepLastIfActive?, reschedule? }`
  (`keepLastIfActive` (active) > `replace` > `reschedule` > `extend` > `reject`), `UniqueKeyEntry { jobId, expiresAt, registeredAt }`.
- **Server config (`src/config/settings.ts`, `resolve.ts`, `componentEnv.ts`):**
  precedence `CLI flags > config file > env vars > defaults` -> `ResolvedConfig`.
  `parseIntegerEnv` validates whole-number env vars (rejecting misread forms like `1e12`
  or `5s`; invalid values fail fast with `ConfigError` naming every bad setting, except
  disabled optional subsystems and `S3BackupConfig.configErrors`, which log warnings and
  disable only backup). Key defaults: `workerTimeoutMs: 30_000`, `lockTimeoutMs: 5_000`,
  `webhookMaxRetries: 3`, `webhookRetryDelayMs: 1_000`, `removedResultRetentionMs: 60_000`,
  `maxRemovedResults: 1_000`. See [Configuration](./features/configuration.md).

---

## Wire Protocol Types

Normative wire specification: [Wire Protocol Specification](./protocol.md) and
[TCP Protocol](./features/tcp-protocol.md). Every request extends `BaseCommand`
(`{ cmd, reqId? }`) and every reply extends `BaseResponse` (`{ ok, reqId? }`). Protocol
version 3 negotiates `pipelining` and `separate-job-name` via `Hello`.

### Commands

Discriminated union `Command` (`src/domain/types/commands/union.ts`):

- **Core:** `PUSH`, `PUSHB`, `PUSHF`, `PULL`, `PULLB`, `ACK`, `ACKB`, `FAIL`
- **Query:** `GetJob`, `GetState`, `GetResult`, `GetJobs` (`asc` defaults `true`),
  `GetJobCounts`, `GetCountsPerPriority`, `GetJobByCustomId`, `Count`, `GetProgress`,
  `GetQueueLimits`, `GetDeduplicationJobId`
- **Management:** `Cancel`, `Progress`, `UpdateResult` (lease-fenced incremental checkpoint),
  `Update`, `ChangePriority`, `Promote`, `PromoteJobs`, `WaitJob`, `MoveToDelayed` (`fieldsToUpdate?`, `skipAttempt?`),
  `MoveToWaitingChildren`, `MoveToWait` (`state?`, `fieldsToUpdate?`, `resetAttemptsMade?`, `resetAttemptsStarted?`),
  `ChangeDelay`, `Discard`, `RemoveDeduplicationKey`, `RemoveJobDeduplicationKey`
- **Queue control & DLQ:** `Pause`, `Resume`, `IsPaused`, `Drain`, `Obliterate` (`force?`, `count?`),
  `ListQueues`, `Clean`, `Dlq`, `GetDlqStats`, `RetryDlq`, `PurgeDlq`, `RemoveDlqJob`,
  `RetryCompleted`
- **Limits & groups:** `RateLimit`, `RateLimitClear`, `SetConcurrency` (`ttlSeconds?`),
  `ClearConcurrency`, `GetGroupJobsCount`, `GetGroupsJobsCount`, `GetGroupActiveCount`,
  `Set/Get/RemoveGroupRateLimit`, `GetGroupRateLimitTtl`, `SetGroupConcurrency` (`ttlSeconds?`),
  `Get/RemoveGroupConcurrency`, `PauseGroup`, `ResumeGroup`, `IsGroupPaused`, `RateLimitGroup`,
  `GetGroups`, `GetGroupsByStatus`, `GetGroupsCount`, `GetGroupsCountByStatus`,
  `GetGroupStatus`, `GetGroupJobs`, `GetCountsPerPriorityForGroup`, `DeleteGroup`,
  `DeleteGroups`, `GetGroupMeta`, `RemoveGroupMeta`, `RemoveOrphanedJobs`,
  `RepairMaxedGroup`, `RepairStalledKey`
- **Config, cron, logs, workers, webhooks:** `Set/GetStallConfig`, `Set/GetDlqConfig`,
  `Cron`, `CronDelete`, `CronList`, `CronGet`, `AddLog`, `GetLogs`, `ClearLogs`,
  `Heartbeat`, `JobHeartbeat`, `JobHeartbeatB`, `Ping`, `Register/UnregisterWorker`,
  `ListWorkers`, `ExtendLock`, `ExtendLocks`, `AddWebhook`, `RemoveWebhook`,
  `ListWebhooks`, `SetWebhookEnabled`
- **Flows, monitoring, auth, streams:** `GetChildrenValues`, `UpdateParent` (legacy
  back-patch), `GetFailedChildrenValues`, `GetIgnoredChildrenFailures`,
  `RemoveChildDependency`, `RemoveUnprocessedChildren`, `Stats`, `Metrics`, `TrimEvents`,
  `PublishEvent`, `Prometheus`, `StorageStatus` (non-disk errors redacted to `Internal server error`),
  `CompactMemory`, `DashboardOverview`/`Queues`/`Queue`, `Auth`, `Hello`,
  `SubscribeEvents` (`lastEventId?` replay cursor) / `UnsubscribeEvents`, `StreamChunk`,
  `GetJobStream`, `SubscribeJobStream`/`UnsubscribeJobStream`.
- **Relay (19 commands: 17 RPC + 2 streaming):** `RelayRegisterNode`, `RelayHeartbeat`,
  `RelayUnregisterNode`, `RelaySweepNodes`, `RelayAddSubscription`, `RelayRemoveSubscription`,
  `RelayPublish`, `RelayReadInbox`, `RelayAck`, `RelayDeleteRetained`, `RelayGetCounts`,
  `RelayGetNodes`, `RelayGetSubscriptions`, `RelayGetPatterns`, `RelayGetRetained`,
  `RelayGetNamespaces`, `RelayGetNodeConnections`, plus `RelaySubscribe` and `RelayUnsubscribe`
  (total: **146** TCP commands).

### Responses, Server Envelopes, Prometheus & S3 Schemas

- **Response variants (`src/domain/types/responses/model.ts`):** `OkResponse`,
  `BatchResponse ({ ids })`, `JobResponse`/`NullableJobResponse`,
  `PulledJobResponse`/`PulledJobsResponse`, `JobsResponse`, `StateResponse`,
  `ResultResponse` (`undefined` = absent vs `null` = stored null), `JobCountsResponse`
  (8 buckets), `QueuesResponse`, `ProgressResponse`, `BoolResponse`, `CountResponse`,
  `StatsResponse`, `MetricsResponse`, `CronResponse`/`CronListResponse` (`CronInfo`),
  `HelloResponse`, `DataResponse<T>` (including retired `applied: false` / `ignoredIndices`
  envelopes and `PUSHF` jobs), and `ErrorResponse ({ ok: false, error })`.
- **Unsolicited server envelopes (no `reqId`):**
  `EventEnvelope { type: 'event', event: JobEvent }`,
  `JobStreamFrame { type: 'stream', jobId, chunk: { seq, event, data, timestamp } }`,
  `JobStreamEndFrame { type: 'streamEnd', jobId, state, result?, error?, truncated? }`,
  `RelayMessageFrame { type: 'relayMessage', namespace, nodeId, seq, endpointIds, message, backlog, dropped, lagging }`, and
  `RelayLagFrame { type: 'relayLag', namespace, nodeId, backlog, dropped, threshold }`.
  Relay RPC/subscription error replies carry optional `relayErrorCode: RelayErrorCode` (`-1..-6`).
- **Prometheus metrics:** registration gauges end in `_registered`, lifetime counters in
  `_total`, worker gauges `bunqueue_worker_active_jobs` / `_concurrency_slots`, latency
  histograms in `_duration_seconds`, and storage/process gauges in `_bytes` or `0/1`.
- **S3 backup objects:** `<prefix>bunqueue-<ISO>-<UUID>.db` paired with pre-published
  `<key>.meta.json` (`version`, `timestamp`, uncompressed/compressed sizes, uncompressed
  SHA-256, `compressed: true`).

---

## SQLite Schema

Source: `src/infrastructure/persistence/schema.ts` (`SCHEMA_VERSION = 41`). PRAGMAs:
`journal_mode=WAL`, `synchronous=NORMAL`, `cache_size=-64000`, `temp_store=MEMORY`,
`mmap_size=268435456`, `page_size=4096`, `busy_timeout=5000`. All `BLOB` columns store
MessagePack (`src/shared/msgpack.ts`).

### `jobs`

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
    extended_options BLOB,
    checkpoint_result BLOB
);
```

`extended_options` (`jobOptionsBlob.ts`) stores `backoffConfig`, `repeat`, `stackTraceLimit`,
`keepLogs`, `sizeLimit`, dedup/debounce policy (including `deduplicationKeepLastIfActive`,
`deduplicationNextJob`, `deduplicationReschedule`), `attemptsStarted`, `deferredFailure`,
`weight` (> 1), `processedBy`, `telemetry`, `durable`, `cronName`, `manuallyParked`, and
hidden `groupFifoOrder` (grouped jobs only).
`checkpoint_result` (v40) stores the latest incremental Observable checkpoint BLOB while the
job is active or retrying and is cleared on completion.

Active v40 indexes on `jobs`:

```sql
CREATE INDEX idx_jobs_queue_created              ON jobs(queue, created_at, id);
CREATE INDEX idx_jobs_queue_state_created        ON jobs(queue, state, created_at, id);
CREATE INDEX idx_jobs_run_at                     ON jobs(run_at) WHERE state IN ('waiting','prioritized','waiting-children','delayed');
CREATE INDEX idx_jobs_state_started              ON jobs(state, started_at) WHERE state = 'active';
CREATE INDEX idx_jobs_completed_retention        ON jobs(queue, COALESCE(completed_at, created_at), id) WHERE state = 'completed';
CREATE INDEX idx_jobs_completed_retention_global ON jobs(COALESCE(completed_at, created_at), id) WHERE state = 'completed';
```

### Supporting SQLite tables

```sql
CREATE TABLE IF NOT EXISTS flow_failures (
    parent_id TEXT NOT NULL, child_id TEXT NOT NULL, child_queue TEXT NOT NULL,
    mode TEXT NOT NULL, error TEXT NOT NULL, created_at INTEGER NOT NULL,
    PRIMARY KEY (parent_id, child_id)
);
CREATE INDEX idx_flow_failures_child ON flow_failures(child_id);

CREATE TABLE IF NOT EXISTS dependency_completions (
    sequence INTEGER PRIMARY KEY AUTOINCREMENT, job_id TEXT NOT NULL UNIQUE,
    queue TEXT NOT NULL, completed_at INTEGER NOT NULL, pinned INTEGER NOT NULL DEFAULT 0
);
CREATE INDEX idx_dependency_completions_queue ON dependency_completions(queue);

CREATE TABLE IF NOT EXISTS completed_job_counts (
    queue TEXT PRIMARY KEY, count INTEGER NOT NULL CHECK (count >= 0)
);

CREATE TABLE IF NOT EXISTS job_results (
    job_id TEXT PRIMARY KEY, result BLOB, completed_at INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS dlq (
    id INTEGER PRIMARY KEY AUTOINCREMENT, job_id TEXT NOT NULL, queue TEXT NOT NULL,
    entry BLOB NOT NULL, entered_at INTEGER NOT NULL
);
CREATE INDEX idx_dlq_queue ON dlq(queue);
CREATE INDEX idx_dlq_job_id ON dlq(job_id);
CREATE INDEX idx_dlq_entered_at ON dlq(entered_at);

CREATE TABLE IF NOT EXISTS cron_jobs (
    name TEXT PRIMARY KEY, queue TEXT NOT NULL, job_name TEXT, data BLOB NOT NULL,
    schedule TEXT, repeat_every INTEGER, priority INTEGER NOT NULL DEFAULT 0,
    next_run INTEGER NOT NULL, executions INTEGER NOT NULL DEFAULT 0, max_limit INTEGER,
    timezone TEXT, unique_key TEXT, dedup BLOB, skip_missed_on_restart INTEGER NOT NULL DEFAULT 0,
    skip_if_no_worker INTEGER NOT NULL DEFAULT 0, prevent_overlap INTEGER NOT NULL DEFAULT 1,
    job_options BLOB
);

CREATE TABLE IF NOT EXISTS queue_state (
    name TEXT PRIMARY KEY, paused INTEGER NOT NULL DEFAULT 0, rate_limit INTEGER,
    concurrency_limit INTEGER, concurrency_expires_at INTEGER, rate_limit_duration INTEGER,
    rate_limit_expires_at INTEGER, stall_enabled INTEGER, stall_interval INTEGER,
    max_stalls INTEGER, stall_grace_period INTEGER, dlq_config BLOB
);

CREATE TABLE IF NOT EXISTS group_state (
    queue TEXT NOT NULL, group_id TEXT NOT NULL, rate_limit INTEGER, rate_duration INTEGER,
    concurrency_limit INTEGER, concurrency_expires_at INTEGER, paused INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY (queue, group_id)
);

CREATE TABLE IF NOT EXISTS queue_event_counts (
    queue TEXT PRIMARY KEY, count INTEGER NOT NULL CHECK (count >= 0)
);
CREATE TABLE IF NOT EXISTS queue_metrics_meta (
    queue TEXT NOT NULL, type TEXT NOT NULL CHECK (type IN ('completed', 'failed')),
    total_count INTEGER NOT NULL DEFAULT 0, prev_ts INTEGER NOT NULL DEFAULT 0,
    prev_count INTEGER NOT NULL DEFAULT 0, PRIMARY KEY (queue, type)
);
CREATE TABLE IF NOT EXISTS queue_metric_buckets (
    queue TEXT NOT NULL, type TEXT NOT NULL CHECK (type IN ('completed', 'failed')),
    minute INTEGER NOT NULL, count INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY (queue, type, minute)
);

CREATE TABLE IF NOT EXISTS relay_nodes (
    namespace TEXT NOT NULL, id TEXT NOT NULL, info TEXT NOT NULL,
    registered_at INTEGER NOT NULL, lease_until INTEGER NOT NULL, last_heartbeat INTEGER,
    inbox_max_length INTEGER NOT NULL, dropped INTEGER NOT NULL DEFAULT 0,
    next_seq INTEGER NOT NULL DEFAULT 1, PRIMARY KEY (namespace, id)
);
CREATE INDEX idx_relay_nodes_lease ON relay_nodes(namespace, lease_until);
CREATE INDEX idx_relay_nodes_registered ON relay_nodes(namespace, registered_at, id);

CREATE TABLE IF NOT EXISTS relay_subscriptions (
    namespace TEXT NOT NULL, node_id TEXT NOT NULL, endpoint_id TEXT NOT NULL, pattern TEXT NOT NULL,
    PRIMARY KEY (namespace, node_id, endpoint_id, pattern)
);
CREATE INDEX idx_relay_subscriptions_pattern ON relay_subscriptions(namespace, pattern, node_id, endpoint_id);

CREATE TABLE IF NOT EXISTS relay_retained (
    namespace TEXT NOT NULL, topic TEXT NOT NULL, mid TEXT NOT NULL,
    ts INTEGER NOT NULL, expires_at INTEGER NOT NULL, data TEXT NOT NULL,
    PRIMARY KEY (namespace, topic)
);
CREATE INDEX idx_relay_retained_expires ON relay_retained(namespace, expires_at, topic);

CREATE TABLE IF NOT EXISTS relay_inbox (
    namespace TEXT NOT NULL, node_id TEXT NOT NULL, seq INTEGER NOT NULL, mid TEXT NOT NULL,
    topic TEXT NOT NULL, data TEXT NOT NULL, ts INTEGER NOT NULL, endpoint_ids TEXT NOT NULL,
    PRIMARY KEY (namespace, node_id, seq)
);

CREATE TABLE IF NOT EXISTS migrations (version INTEGER PRIMARY KEY, applied_at INTEGER NOT NULL);
CREATE TABLE IF NOT EXISTS migration_progress (
    version INTEGER NOT NULL, phase TEXT NOT NULL, last_key TEXT,
    processed_rows INTEGER NOT NULL DEFAULT 0, processed_bytes INTEGER NOT NULL DEFAULT 0,
    total_rows INTEGER NOT NULL DEFAULT 0, started_at INTEGER NOT NULL, updated_at INTEGER NOT NULL,
    PRIMARY KEY (version, phase)
);
```

- **`flow_failures`:** commits atomically with terminal child removal (`commitFailedJob`);
  startup runs legacy repair (`ON CONFLICT DO NOTHING`) then replays before workers start.
  `fail`/`remove` delete after application; `ignore`/`continue` remain until parent exit.
- **`dependency_completions`:** payload-free proof for `removeOnComplete` and completed
  `Cancel` jobs; unpinned rows FIFO-cap at `maxCompletedJobs`, pinned rows stay exempt
  while live `waitingDeps` edges exist.
- **`completed_job_counts`:** maintained by four `jobs` triggers (zero rows deleted).
- **SQLite migrations (`migrations.ts`, `sqliteMigration.ts`):** rejects databases newer
  than `SCHEMA_VERSION = 41`, ensures base schema idempotently, commits each version
  sequentially (ignoring only exact duplicate object errors), and checkpoints data
  backfills in `migration_progress` (500 rows / 8 MiB per tx). Major schema milestones:
  v1-16 base/cron/stacktrace/queue_state, v17-22 stall/dlq policies, v23-29 flow flags/
  `flow_failures`/`dependency_completions`, v30 `dlq_retry_state`, v31-32 separate job
  names, v33-36 telemetry/`extended_options`/`group_state`, v37 `completed_job_counts`,
  v38 `queue_event_counts` (replacing `queue_events`) and dropping 9 redundant indexes,
  v39 `idx_flow_failures_child` on `flow_failures(child_id)`,
  v40 `queue_state.concurrency_expires_at`, `group_state.concurrency_expires_at`, and
  `jobs.checkpoint_result`,
  v41 `relay_nodes`, `relay_subscriptions`, `relay_retained`, and `relay_inbox` plus 4 indexes.

---

## PostgreSQL 17-19 Schema

Source: `src/infrastructure/persistence/postgres/schema.ts` and `relaySchema.ts`
(`POSTGRES_SCHEMA_VERSION = 31`, `POSTGRES_MIN_COMPATIBLE_SCHEMA_VERSION = 31`).
Server-only multi-broker backend validated on PostgreSQL 17, 18.6, and 19.0 (minimum 17;
19.0 pinned and recommended). Every tenant table partitions by `namespace` (default
`'default'`).

### `bunqueue_jobs`

Primary key: `(namespace, id)`.

| Column family | Columns / meaning |
| --- | --- |
| Identity | `namespace`, `id`, `queue` |
| Encoded model | `payload BYTEA` (complete MessagePack `Job`, including `processedBy` and `telemetry`), plus unindexed nullable `state_meta BYTEA` (v30 MessagePack overlay for `processedBy`, `progress`, `progressMessage`, `timeline`, lossless float/`>int32` `priority`, `lifo`, `attemptsStarted` persisted on claim, and `clearedDedupNext`, avoiding full `payload` rewrites on claim, renew, ack, progress, and priority mutations and preserving HOT updates; cleared to `NULL` on full-`payload` writes) |
| Lifecycle | `state` (`waiting`/`prioritized`/`delayed`/`waiting-children`/`active`/`completed`/`failed`), `run_at`, `created_at`, `started_at`, `completed_at`, unindexed nullable `last_heartbeat BIGINT` (v30, enabling `payload`-free lease renewals and PostgreSQL HOT updates in `updatePostgresProgress`; cleared on full-`payload` writes), `attempts`, `max_attempts`, `ttl`, `timeout`, `version` |
| Ordering & routing | `priority`, `lifo`, `group_id`, `group_order BIGINT` (from `bunqueue_group_order_seq CACHE 1`), `weight BIGINT NOT NULL DEFAULT 1`, `tags TEXT[] NOT NULL DEFAULT '{}'` |
| Idempotency & parent | `unique_key`, `unique_expires_at`, `custom_id`, `parent_id` |
| Lease fence | `lease_owner`, `lease_broker_id`, `lease_broker_session_id`, `lease_token`, `lease_until` (`[0, 8640000000000000]`, see [Lease deadlines](./features/postgres-multibroker.md#lease-deadlines)), `lease_duration_ms BIGINT` (`[1, 8640000000000000]` while active, `NULL` otherwise), `lease_renewals` |
| Terminal & checkpoint state | `result` (completed returnvalue, or active/retrying incremental Observable checkpoint decoded to `checkpointResult`), `dlq_entry`, `dlq_retry_state`, `error`, `failure_reason` |

Active v30 indexes on `bunqueue_jobs` (`last_heartbeat` and `state_meta` are intentionally unindexed to preserve HOT updates):

- `bunqueue_jobs_ready_idx(namespace, queue, priority DESC, run_at, id)` (pending)
- `bunqueue_jobs_state_idx(namespace, queue, state, created_at, id)`
- partial `bunqueue_jobs_lease_idx(namespace, lease_until)` (active)
- partial `bunqueue_jobs_broker_session_lease_idx(namespace, lease_broker_id, lease_broker_session_id, id)`
- partial `bunqueue_jobs_parent_idx(namespace, parent_id)`
- partial `bunqueue_jobs_group_ready_idx(namespace, queue, group_id, priority, run_at, group_order, id)` & `bunqueue_jobs_group_active_idx`
- partial `bunqueue_jobs_lifo_ready_idx` & `bunqueue_jobs_fifo_ready_idx(namespace, queue, priority DESC, run_at ASC, id ASC)` (sort-free FIFO claim fast path)
- partial `bunqueue_jobs_tags_gin_idx` (GIN on `tags` for pending states)
- partial `bunqueue_jobs_completed_recent_idx(namespace, completed_at DESC NULLS LAST, id DESC)` & `bunqueue_jobs_non_completed_idx(namespace, created_at, id)`
- partial `bunqueue_jobs_ttl_pending_idx`
- unique partial `bunqueue_jobs_live_unique_key_idx(namespace, queue, unique_key)` (live states; verified exact 3-key btree)

### Companion PostgreSQL tables

| Table | Primary key | Purpose & key invariants |
| --- | --- | --- |
| `bunqueue_dependencies` | `(namespace, job_id, dependency_id)` | Durable edges; reverse index `(namespace, dependency_id, job_id)`. Serialized with admission/completion/removal via sorted 64-bit domain-separated advisory locks. |
| `bunqueue_completions` | `(namespace, job_id)` | Completion proof + optional result (`NULL` result = completed job removed by `Cancel`); queue & retention indexes; unreferenced rows capped at `maxCompletedJobs`, live-referenced proofs pinned. |
| `bunqueue_completion_retention_state` / `_deltas` | `namespace` / `(namespace, transaction_id)` | v30 lock-free O(1) completion retention counters (`total_count BIGINT NOT NULL DEFAULT 0` + per-transaction `delta_count BIGINT NOT NULL`) maintained by `AFTER INSERT` and `AFTER DELETE FOR EACH STATEMENT` triggers on `bunqueue_completions`; compacted via `FOR UPDATE SKIP LOCKED` under the namespace `completion-retention` advisory lock. |
| `bunqueue_flow_failures` | `(namespace, parent_id, child_id)` | Durable child failure policy (`fail`/`remove`/`ignore`/`continue`), error, timestamp; pending propagation rows vs live `ignore`/`continue` values; background repair pass heals legacy missing rows. |
| `bunqueue_repeat_links` | `(namespace, original_id)` | Exactly one successor per completed repeat job. |
| `bunqueue_queue_state` | `(namespace, queue)` | `paused`, `BIGINT` `rate_limit`/`rate_count`, `rate_duration_ms`, `rate_window_started_at`, `rate_expires_at`, `concurrency_limit`, `concurrency_expires_at` (v29), `group_sequence`, MessagePack `stall_config`/`dlq_config`. Default-policy claims take `FOR SHARE`; configured limits take `FOR UPDATE`. |
| `bunqueue_group_state` | `(namespace, queue, group_id)` | `BIGINT` rate/concurrency overrides, `concurrency_expires_at` (v29), `last_worker_concurrency` (v29), fixed-window counters, `paused`, `manual_rate_limit_until`, `last_served` (HOT-friendly; no secondary rotation index). Bounded retention sweeps <= 1,000 inactive rows/tx. |
| `bunqueue_crons` | `(namespace, name)` | MessagePack `CronJob` `payload` (including window fields `startDate`, `endDate`, and `schedulerKey`), `next_run`, `executions`, `max_limit`; due index `(namespace, next_run, name)`. |
| `bunqueue_workers` | `(namespace, id)` | Owning `broker_id` + `broker_session_id`, `client_id`, queues, MessagePack worker, `last_seen`; session cleanup index. |
| `bunqueue_brokers` | `(namespace, broker_id)` | `session_id`, `started_at`, `heartbeat_at` for duplicate detection, stale takeover, and oldest-live-session reconciliation. |
| `bunqueue_events` / `_commits` / `_commit_seq` | `BIGSERIAL id` / `(namespace, transaction_id)` | Commit-ordered outbox: deferred constraint trigger takes namespace advisory lock, allocates `CACHE 1` `commit_seq`, stamps compact commit envelope; replay joins on `(commit_seq, id)` while `pg_notify` is a hint only. |
| `bunqueue_event_retention_state` / `_deltas` / `_prune_watermarks` | `(namespace, queue)` / `(_, transaction_id)` / `(_, source_event_id)` | Statement-level triggers append transaction-private deltas (no shared counter lock); retention consolidates under per-queue lock and records cumulative `pruned_commit_seq` / `self_pruned_commit_seq` frontiers. |
| `bunqueue_job_logs` | `BIGSERIAL id` | `(namespace, job_id, id)` logs (`info`/`warn`/`error`), serialized under owning `bunqueue_jobs` row lock via 1-RTT linearizable PL/pgSQL helpers `bunqueue_add_job_log` and `bunqueue_clear_job_logs` (v30). |
| `bunqueue_job_streams` | `(namespace, job_id, seq)` | Bounded incremental job stream chunks (`event`, MessagePack `payload BYTEA`, `created_at`) with `NOTIFY bunqueue_job_streams` hints. |
| `bunqueue_metric_buckets` / `_totals` / `_pending` | `(namespace, queue, metric_type, minute)` | Commit-deferred `bunqueue_apply_metric_pending` trigger drains transaction-private `_pending` rows and prunes expired buckets via `FOR UPDATE SKIP LOCKED` inside `COMMIT` (lock order: `event-commit(ns)` -> `buckets` -> `totals`). |
| `bunqueue_relay_nodes` / `_subscriptions` / `_retained` / `_inbox` + `bunqueue_relay_mid_seq` | `(namespace, relay_namespace, ...)` | v31 HA Relay pub/sub tables + 4 secondary indexes (`_lease_idx`, `_registered_idx`, `_pattern_idx`, `_expires_idx`) + `BIGINT CACHE 1` message-ID sequence; cross-broker inbox wakeups publish on `POSTGRES_RELAY_CHANNEL = 'bunqueue_relay_events'` (`PostgresRelayHub` LISTEN + 250 ms fallback poll); catalog-verified by `hasCurrentPostgresRelaySchema`. |
| `bunqueue_schema_migrations` | `version` | Database-global version + `applied_at` + `min_compatible_version`. |

### PostgreSQL migration & catalog compatibility policy

Initialization runs under a domain-separated 64-bit advisory lock (`schema.ts`,
`schemaCompatibility.ts`, `schemaFingerprint.ts`):

- **Expand-and-contract (`min_compatible_version`):** `evaluatePostgresSchemaCompatibility()`
  evaluates all recorded rows with `version > supportedVersion` via `BOOL_AND` and fails
  closed if any newer row has `min_compatible_version` `NULL`, `<= 0`, or
  `> supportedVersion` (e.g., breaking v23 commit-deferred metrics requires drained
  `Recreate` from v22). Additive expand migrations (`1 <= min_compatible_version <= supportedVersion`)
  allow mixed-version `RollingUpdate` fleets without running older DDL over newer schemas.
- **Semantic catalog fingerprinting:** verifies sequence bounds/`CACHE 1`, column types/
  nullability/defaults, primary keys, index predicates/expressions (including exact 3-key
  `bunqueue_jobs_live_unique_key_idx`), trigger transition tables, and PL/pgSQL bodies.
  Unchanged schemas skip DDL; drifted current-version objects repair transactionally
  (rebuilding derived retention tables and truncating stranded `bunqueue_metric_pending`
  rows without `CASCADE`). Live-key duplicates fail closed and roll back.

---

## In-Memory Collections & Bounds

Defined on `QueueManagerState` (`src/application/queue-manager/state.ts`) and configured
by `DEFAULT_CONFIG` (`src/application/types/config.ts`; cleanup runs every `10 s`,
evicting 10% batches on FIFO structures):

| Collection | Type | Max | Eviction |
| --- | --- | --- | --- |
| `jobIndex` | `Map<JobId, JobLocation>` | live jobs | follows lifecycle |
| `completedJobs` | `BoundedSet<JobId>` | 50,000 | FIFO 10% batch (hot projection only) |
| `depCompletions` | `DependencyCompletionTracker` | 50,000 recent + live pins | exact FIFO; pins released with reverse edges |
| `jobResults` / `jobLogs` | `LRUMap` (+ paired queue-owner maps) | 10,000 each | LRU (1 entry on overflow) |
| `removedResults` | `RemovedResults` (slot ring + lazy map) | 1,000 records / 60 s | expired head first; 10% oldest at cap (memory-only, `BUNQUEUE_REMOVED_RESULT_RETENTION_MS` / `BUNQUEUE_MAX_REMOVED_RESULTS`) |
| `customIdMap` | `LRUMap<string, JobId>` | 50,000 | LRU |
| `timedOutJobs` / `retiredTimeoutLeaseTokens` | `BoundedMap` | 50,000 each | FIFO 10% batch |
| `waitingDeps` / `activeGroupHolders` / `pendingQueueAdmissions` | per-shard / manager maps | live entries | released on transition / `finally` |
| `clientJobs` / `clientJobOwners` | `Map<clientId, Set<JobId>>` / reverse | live deliveries | detached on end, disconnect, or cleanup prune |
| `telemetryJournal.events` / metric buckets | per-queue bounded | 10,000 / 20,160 min | oldest first |

---

## Workflow Execution Model

Owned by `src/client/workflow/` (Bun-only; separate from the TCP queue protocol).

- **`Execution`:** `{ id (wf_ + 32 hex), workflowName, state ('running'|'waiting'|'completed'|'failed'|'cancelled'|'compensating'|'compensation-stuck'), input, steps, currentNodeIndex, resolvedSteps?, decisions?, definitionHash?, rollbackStatus?, failureReason?, committedAt?, deadlineAt?, idempotencyKey?, cancelled?, signals, parentExecutionId?, createdAt, updatedAt }`.
- **Pagination:** `limit` default 100 (1..1000), `offset >= 0`, ordered `created_at DESC, id DESC`.
- **`signals` ownership:** written exclusively by `SignalCoordinator` / `PostgresSignalCoordinator` (first-writer-wins); general updates never overwrite it.
- **SQLite tables (`storeSchema.ts`, schema v3, `workflow_schema_migrations`):**
  `workflow_executions` (`id PK`, `workflow_name`, `state`, `input`, `steps`,
  `current_node_index`, `resolved_steps`, `signals`, `created_at`, `updated_at`, `meta`,
  `needs_rollback`, `idempotency_key`, `definition_hash`) + `workflow_executions_archive`
  (+ `archived_at`), with 8 indexes (`idx_wf_created`, `idx_wf_name_created`,
  `idx_wf_state_created`, `idx_wf_name_state_created`, `idx_wf_state_updated`, partial
  `idx_wf_recoverable`, `idx_wf_active_by_name`, unique `idx_wf_idempotency_key`).
- **PostgreSQL tables (`postgresSchema.ts`, schema v2, `bunqueue_workflow_schema_migrations`):**
  `bunqueue_workflow_executions` (PK `(namespace, id)`, 22 cols adding `parent_execution_id`,
  `wait_deadline_at`, `lease_kind`, `lease_owner`, `lease_token`, `lease_node_index`,
  `lease_until`, `needs_rollback BOOLEAN`, `idempotency_key`, `definition_hash`) +
  `bunqueue_workflow_executions_archive` (16 cols), with 10 indexes (`idx_wf_pg_*`
  covering list orders, parent adoption, wait deadlines, recoverables, actives, and
  unique idempotency keys). Both backends share the fail-closed `min_compatible_version`
  and catalog verification gate.

---

## Serialization

- **MessagePack (`src/shared/msgpack.ts`, `sqliteSerializer.ts`):** zero-dependency codec
  validating structure, depth (`<= 128`), extension allowlist, and UTF-8 in one pass,
  defining `__proto__` via `Object.defineProperty`, and encoding `ArrayBuffer`/`ArrayBufferView`
  as exact `bin` slices (decoding as owned `Uint8Array`). Empty array columns store `NULL`.
  Corrupt `depends_on` blobs stamp `CORRUPT_DEPENDS_ON` (routing to DLQ on recovery);
  other corrupt blobs fall back via `unpack`. `brandId` preserves `BigInt` IDs across
  restart.
- **JSON (`src/shared/serialization.ts`):** `serializeJob` projects BigInt-safe strings
  and omits default `weight`/`processedBy`; `jsonStringify` handles `BigInt` safely.
- **MCP JSON (`src/mcp/types/`, `backend/*View.ts`, `toolResults.ts`):** preserves legacy
  JSON text alongside `structuredContent: { outcome ('success'|'not_applied'|'confirmation_required'|'error'), data, error?: { code, message, retryable, outcomeUncertain? }, suggestedAction? }`.
  Shared embedded/TCP projections (`SerializedJob`, `JobCounts`, `SerializedDlqEntry`
  capped at 10 attempts / 1,000-char errors, `QueueLimits`, bounded 4 KiB field / 64 KiB
  page inspection views, `$type`-tagged workflow views). `bunqueue-mcp --doctor --json`
  validates config/filesystem/TCP without creating databases or opening SQLite WALs.
  Offline evaluation metrics (`scripts/mcp-eval/task-types.ts`) are separate from product
  models.
