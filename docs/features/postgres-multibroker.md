# PostgreSQL 17-19 Multi-Broker Persistence

> **Category:** Persistence · **Source:** `src/infrastructure/persistence/postgres.ts`, `src/infrastructure/persistence/postgres/`, `src/application/postgresQueueManager.ts`, `src/application/postgres-queue-manager/`, `src/infrastructure/server/storageAdapter.ts`, `src/infrastructure/server/storageManager.ts`, `src/infrastructure/cloud/queueAdapter/`, `docker-compose.postgres.yml`, `docker-compose.postgres-5nodes.yml`

## Purpose

Optional, database-authoritative server runtime for multi-broker bunqueue deployments.
Every broker connects to the same PostgreSQL database and `namespace` using Bun's native
`SQL` API (zero external JS database driver). CI validates PostgreSQL 17, 18.6, and the
pinned/recommended 19.0 release (minimum supported major: 17). Transactions, row locks,
advisory locks, `FOR UPDATE SKIP LOCKED`, and fenced lease tokens guarantee at most one
live lease per job generation.

Memory and SQLite remain the default engines and power embedded mode unchanged.
PostgreSQL is server-only and selected strictly by explicit driver/URL config; an explicit
`memory` driver ignores inherited SQLite data paths. MySQL is not implemented.

## Runtime Selection & Configuration

`resolveServerConfig()` selects the backend via `selectStorage()` (`src/config/storage.ts`):
`config.storage.driver` > `config.storage.url` (`postgres`) > `config.storage.dataPath`
(`sqlite`) > `BUNQUEUE_STORAGE_DRIVER` > `BUNQUEUE_POSTGRES_URL` (`postgres`) > SQLite env
data path > `memory`.

`storageAdapter.ts` (`StorageAdapterRegistry` + `ServerStorageManager`) owns backend
selection and idempotent coalesced shutdown (retaining ownership on transient errors for
retry). Validation rejects PostgreSQL without a URL, PostgreSQL combined with a SQLite
`dataPath`, explicit `driver: 'sqlite'` without a `dataPath`, and S3 snapshot backup with
memory/PostgreSQL. Listeners bind only after schema and event-stream startup succeed.

| Config path | Environment variable | Default / bounds |
| --- | --- | --- |
| `storage.driver` | `BUNQUEUE_STORAGE_DRIVER` | inferred (`memory` \| `sqlite` \| `postgres`) |
| `storage.url` | `BUNQUEUE_POSTGRES_URL` | none (secret; inject via env) |
| `storage.namespace` | `BUNQUEUE_POSTGRES_NAMESPACE` | `default` |
| `storage.brokerId` | `BUNQUEUE_BROKER_ID` | host/PID/random ID (unique per live broker) |
| `storage.poolSize` | `BUNQUEUE_POSTGRES_POOL_SIZE` | `4` (min `2`) |
| `storage.leaseDurationMs` | `BUNQUEUE_POSTGRES_LEASE_DURATION_MS` | `30000` (min `1000`, max `MAX_SAFE_INTEGER`) ¹ |
| `storage.pollIntervalMs` | `BUNQUEUE_POSTGRES_POLL_INTERVAL_MS` | `250` (min `25`, max `MAX_SAFE_INTEGER`) ¹ |
| `storage.statementTimeoutMs` | `BUNQUEUE_POSTGRES_STATEMENT_TIMEOUT_MS` | `30000` (`1..2147483647`) ² |
| `storage.lockTimeoutMs` | `BUNQUEUE_POSTGRES_LOCK_TIMEOUT_MS` | `5000` (`1..2147483647`) ² |
| `storage.idleTransactionTimeoutMs` | `BUNQUEUE_POSTGRES_IDLE_TRANSACTION_TIMEOUT_MS` | `30000` (`1..2147483647`) ² |
| `storage.maxConcurrentOperations` | `BUNQUEUE_POSTGRES_MAX_CONCURRENT_OPERATIONS` | `16` |
| `storage.maxQueuedOperations` | `BUNQUEUE_POSTGRES_MAX_QUEUED_OPERATIONS` | `128` (per priority lane) |
| `storage.maxSnapshotJobs` | `BUNQUEUE_POSTGRES_MAX_SNAPSHOT_JOBS` | `100000` |
| `storage.maxSnapshotPayloadBytes` | `BUNQUEUE_POSTGRES_MAX_SNAPSHOT_PAYLOAD_BYTES` | `268435456` (256 MiB) |

- ¹ `runtimeConfig.ts` floors fractions, raises below-min values to the minimum, rejects
  values above `Number.MAX_SAFE_INTEGER` (`RangeError`), and arms intervals beyond
  `2^31 - 1` ms through [`src/shared/timers.ts`](./shared-timers.md).
- ² Session timeouts (`sessionLimits.ts`) enforce PostgreSQL's `1..2147483647` ms range
  (`0`, negative, sub-ms, `NaN`, `Infinity`, or higher throw `RangeError` before any
  connection is created). Bun's pool additionally uses fixed 5 s connect, 30 s idle, and
  3,600 s max-lifetime guards.

## Architecture & Schema Boot

### Modular design

- **`PostgresQueueStore` (`persistence/postgres/`):** explicit transaction scripts using
  `PostgresContext` + `TransactionSQL` (no generic ORM; SQL plans and locks stay visible):
  `admissionStore.ts`, `batchAdmission.ts`/`batchAdmissionSql.ts`, `serialAdmission.ts`,
  `claims.ts`/`claimSelection.ts`/`claimSelectionTags.ts`/`claimSelectionGroupBatch.ts`/
  `claimSelectionGroupBatchTags.ts`/`claimReadiness.ts`/`claimBatch.ts`,
  `groupClaims.ts`/`groups.ts`/`groupQueries.ts`/`groupJobQueries.ts`/`groupMaintenance.ts`/
  `groupRepair.ts`/`groupBatchWake.ts`/`concurrencyWake.ts`/`groupStateRetention.ts`,
  `checkpointResult.ts`, `completionOutcome.ts`/`completionLifecycle.ts`/
  `completionQueries.ts`/`batchCompletion.ts`,
  `dependencyLocks.ts`/`dependencyPromotion.ts`/`dependencyDestruction.ts`,
  `destructiveMutations.ts`/`queueDestruction.ts`/`removeUnprocessedChildren.ts`,
  `flowFailurePropagation.ts`/`flowFailureRepair.ts`/`flowFailureMaintenance.ts`,
  `leaseStore.ts`/`leaseRenewal.ts`/`leaseDeadline.ts`/`leaseRelease.ts`,
  `brokerSessions.ts`/`brokerHeartbeat.ts`/`brokerClusterInventory.ts`,
  `events.ts`/`eventJournal.ts`/`eventRetention.ts`/`eventCatchupCursors.ts`/`eventCommitGc.ts`/`batchEvents.ts`,
  `metricWrites.ts`/`metricSchema.ts`, `jobStreams.ts`/`jobStreamHub.ts`,
  `crons.ts`/`cronBatch.ts`, `logs.ts`, `rateLimit.ts`, `readModels.ts`/`snapshotBudget.ts`.
- **`PostgresQueueManager` (`application/postgres-queue-manager/`):** adapts the async
  durable store to the transport-facing `QueueManager` surface (`config.ts`, `state.ts`,
  `delivery.ts`, `terminalDelivery.ts`, `lease.ts`, `operations.ts`, `control.ts`,
  `groups.ts`, `groupQueries.ts`, `limitViews.ts`, `queries.ts`, `services.ts`,
  `operationGate.ts`, `snapshot.ts`, `snapshotViews.ts`, `batchSnapshot.ts`,
  `directEvents.ts`, `projectionRefreshes.ts`, `jobRefreshes.ts`, `queueRefreshes.ts`,
  `queueLoads.ts`, `waitCompletion.ts`). Stops base SQLite
  maintenance timers immediately; only PostgreSQL runtime maintenance runs.
- **Server-only boundary:** TypeScript, Python, Go, and Rust clients use the unchanged TCP
  protocol without PostgreSQL drivers or credentials. Cloud snapshots use a dedicated
  `REPEATABLE READ READ ONLY` Strategy under `infrastructure/cloud/queueAdapter/` with
  zero fallback to broker-local caches for shared data.

### Pooler fallback, startup retry & schema v29 compatibility

- **PgBouncer / proxy fallback (`connection.ts`):** `connectPostgresWithPoolerFallback()`
  sends `application_name`, `statement_timeout`, `lock_timeout`, and
  `idle_in_transaction_session_timeout` as startup parameters; on `08P01` parameter
  rejection, latches `poolerFallback` (sending only `application_name` + best-effort
  post-connect `SET` timeouts; configure role/database timeouts under transaction poolers).
- **Startup failover retry (`startupRetry.ts`):** `runPostgresStartupWithRetry()` retries
  transient connect/failover/standby errors (`08*`, `25006`, `57P01-57P03`, PgBouncer
  `08P01`, Bun `ERR_POSTGRES_CONNECTION_*` / `IDLE_TIMEOUT` / `LIFETIME_TIMEOUT`, POSIX
  socket errors; unwrapping `cause` to depth 4, strictly disjoint from `40001`/`40P01`/
  `55P03`) across idempotent boot steps with jittered backoff (up to 8 attempts inside one
  shared `min(statementTimeoutMs, 15_000)` ms budget). Fails immediately on auth (`28P01`),
  duplicate broker (`PostgresBrokerIdentityInUseError`), or schema mismatch; aborts cleanly
  on `close()`.
- **Schema initialization & fingerprinting (`schemaInitialization.ts`, `schemaCompatibility.ts`,
  `schemaFingerprint.ts`, `groupSchemaFingerprint.ts`):** `POSTGRES_SCHEMA_VERSION = 29`
  (`POSTGRES_MIN_COMPATIBLE_SCHEMA_VERSION = 29`; v29 adds
  `bunqueue_queue_state.concurrency_expires_at`, `bunqueue_group_state.concurrency_expires_at`,
  and `bunqueue_group_state.last_worker_concurrency`). Runs under cluster-wide advisory lock
  `bunqueue:schema` with transaction-local `lock_timeout` floor `min(statementTimeoutMs, 5000)` ms
  and up to 5 contention retries (`40001`/`40P01`/`55P03`).
  - **Expand-and-contract:** `evaluatePostgresSchemaCompatibility()` checks all
    `version > supportedVersion` rows with `BOOL_AND` and fails closed if any newer row
    declares `min_compatible_version IS NULL`, `<= 0`, or `> supportedVersion` (e.g.,
    upgrading from v22 to v23+ requires drained `Recreate` because lock order changed).
    Additive expand migrations allow mixed-version `RollingUpdate` fleets without running
    older DDL over newer schemas.
  - **Semantic catalog fingerprint:** validates sequence bounds/`CACHE 1`, column types/
    nullability/defaults, primary keys, index predicates/keys (including exact 3-key
    unique `bunqueue_jobs_live_unique_key_idx` — live duplicates fail closed without
    deleting data), trigger transition tables, and PL/pgSQL bodies. Matching clusters skip
    DDL without locking live job tables; drifted current-version objects repair
    transactionally without `CASCADE`.
  - Complete v29 table/index definitions live in [Data Model](../data-model.md#postgresql-17-19-schema).

### Health, partition readiness, heartbeat recovery & operation gate

- **Keyed storage health (`storageHealth.ts`):** tracks lifecycle, event stream, queue
  refresh, per-job `projection-refresh:<jobId>`, heartbeat, recovery, DLQ, retention, and
  cron independently (clearing only the succeeded key). Tracks active `event-stream` and
  `maintenance:heartbeat` queries against `postgresHealthStallMs` (`5 s` at defaults,
  floored at `1 s`), refreshing `touchFlight('event-stream')` per completed SQL round-trip
  so healthy WAN multi-step drains never trip false stalls while silent TCP blackholes
  (`iptables -j DROP`) flip `/ready` to `503` within seconds.
- **TCP degraded-storage shedding (`server/tcp/storageGuard.ts`):** on healthy -> degraded
  transitions, sheds pre-existing persistent TCP sockets (marking `abandonJobsOnClose = true`
  so remote leases stay intact instead of hanging on dead-DB release loops) and fast-fails
  storage commands with `'Storage unavailable'` so client pools reconnect to healthy peers.
- **Broker heartbeat & purge reclaim (`brokerHeartbeat.ts`, `brokerSessions.ts`):**
  `lockPostgresBrokerSession()` takes `FOR KEY SHARE` so concurrent `UPDATE heartbeat_at`
  never hits `55P03` convoys behind claims/renewals, while `register`/`unregister`/`purge`
  take `FOR UPDATE`/`DELETE` to serialize revocation. Each heartbeat is client-bounded at
  `min(heartbeatInterval, postgresHealthStallMs)`; timeouts switch to a fresh 1-connection
  probe. If a peer purged a partitioned broker's row without a takeover and the broker is
  not draining/closing, `reclaimPurgedPostgresBrokerSession()` atomically mints a fresh
  UUIDv7 `brokerSessionId` (with idempotent pending reclaim token and pre-rotation worker
  cleanup); genuine `brokerId` takeovers throw `PostgresBrokerSessionFencedError` and
  permanently stop maintenance.
- **Dual-lane `PostgresOperationGate` (`operationGate.ts`):** bounds concurrency (`16`
  active, `128` queued per lane) with a `critical` lane always dequeued before `normal`.
  Work-draining/lease-preserving ops (`ack*`, `fail*`, `extendLock`, `heartbeat*`,
  `updateProgress`, `moveToDelayed`, `moveActiveToWait`, `moveToWaitingChildren`,
  `discard`, `releaseClientJobs`, `unregisterWorkerDurable`, `heartbeatWorkerDurable`,
  `addLogDurable`) enter `critical` so intake saturation never starves active settlements.
  Honors `AbortSignal` across `push`/`pushBatch`/`pushFlow` (checked pre-`BEGIN`, post-lock,
  per 1,000-row chunk, and pre-`COMMIT`) so shed TCP clients never admit ghost jobs after
  partition heal. `closeAndDrain()` rejects new ops, drains admitted ops (long-polls hold
  admission only per claim attempt), stops projection retries, and awaits running flights.
- **HTTP `/health` (`httpHealth.ts`):** short-circuits `503` when degraded, coalesces
  probes into one single-flight durable query, and falls back to snapshot counts after
  `500 ms` so probes never exceed healthcheck timeouts under gate saturation.
- **Graceful shutdown (`shutdownCoordinator.ts`, `leaseRelease.ts`):** `beginDrain()`
  prevents heartbeats on open sockets from transferring `lease_broker_id` onto the draining
  broker, drains only this session's active leases, and `releasePostgresBrokerLeases()`
  preserves actively renewed unexpired leases (`lease_renewals > 0 AND lease_until > now`)
  for surviving brokers. Client disconnect cleanup (`clientReleaseSessions`, pruned past
  `max(lockTimeoutMs * 2, 120_000)` ms / `10_000` sessions) snapshots immutable
  `(jobId, leaseToken)` pairs once and retries only unsettled entries; `seenWorkerClients`
  (`LRUMap(8192)`) skips `removeClientWorkers` deletes for producer-only clients.

## Transaction, Ordering & Hot-Path SQL Model

Core transactions (`admission`, `claim`, `ACK`, `ACKB`, `FAIL`, `renewPostgresLeases`,
`recoverExpiredPostgresLeases`, `logs`) retry with jittered exponential backoff strictly
on rollback-certain SQLSTATEs (`40001`, `40P01`, `55P03`), never on ambiguous network
errors. All batch writers transmit native `BYTEA[]` arrays (`tx.array(..., 'BYTEA')`) and
pin `UPDATE bunqueue_jobs ... FROM unnest(...)` with `AND job.id = ANY($ids)` to prevent
full-namespace scans under stale statistics.

### Admission

1. **Lock order:** shared `queue-lifecycle` advisory lock (canonical queue order) ->
   `group.maxSize` capacity lock (when set) -> `dependency-completion` advisory locks
   (sorted union) -> `admission` custom-ID/unique-key advisory locks (sorted union).
   All advisory keys are length-prefixed, domain-separated 64-bit `hashtextextended(..., 0)`
   hashes deduplicated and acquired in ascending physical order.
2. **Batch & single fast path (`batchAdmissionSql.ts`, `directAdmissions.ts`):**
   independent single and batch admissions free of `dependsOn`/`parentId`/`groupMaxSize`
   coalesce advisory locks, `clock_timestamp()` sampling, and `group_order` allocation into
   one `MATERIALIZED` preamble CTE and coalesce `INSERT ... ON CONFLICT DO NOTHING`,
   `bunqueue_queue_state` registration, and `bunqueue_completions` probing into a second
   CTE (chunks `<= 1,000`). Any ID/unique-key conflict rolls back and falls back cleanly to
   serial `admitPostgresJob` (`serialAdmission.ts`), preserving custom-ID generation reuse,
   `reject`/`extend`/`replace` dedup, and post-decision dependency reconciliation without
   reordering `pushed` events.
3. **Flows (`PUSHF`):** validates the complete graph before acquiring one outer lock plan,
   retires completion generations once, registers queues once, and emits one set-based
   `pushed` event batch in one all-or-nothing transaction.

### Claims

1. Ensures `bunqueue_queue_state` exists and takes `FOR SHARE` for default-policy
   ungrouped claims (`exclusiveQueueHints` caches known policy/grouped queues to skip
   wasted `FOR SHARE` rollback-retry cycles) or `FOR UPDATE` for rate/concurrency/grouped
   or `minWaiting > 0` claims.
2. Refreshes DB-clock rate windows, expires pending TTL jobs (skipping empty transactions
   via a 1-row autocommit probe on `bunqueue_jobs_ttl_pending_idx`), and runs
   `repairResolvedPostgresDependencyConsumers` via a `WITH RECURSIVE` loose index scan over
   `bunqueue_dependencies_pkey`.
3. **Filters & capacity:** counts all `state = 'active'` rows (matching SQLite slot
   ownership); enforces `minWaiting` (bounded `LIMIT $minWaiting` check), `minWaitMs`
   (`run_at <= now - minWaitMs`), capability `tags` (`job.tags @> $pullTags` via partial
   GIN index; grouped uses `BOOL_AND(tags_match) OVER (...)` strict FIFO prefix), and
   64-bit `BIGINT` `weight` budgets (`filterRowsByQueueRateBudget` / `SUM(weight) OVER (...)`,
   admitting an oversize head solo on an empty window).
4. **Ordering, non-blocking group batching & locking:** ungrouped jobs run first
   (priority DESC, LIFO partition, FIFO `run_at ASC, id ASC` using sort-free
   `bunqueue_jobs_fifo_ready_idx` when no LIFO job is ready, locking directly with
   `FOR UPDATE OF job SKIP LOCKED`). Grouped jobs select via `capacities AS MATERIALIZED`
   + `CROSS JOIN LATERAL` on `bunqueue_jobs_group_ready_idx` (ascending intra-group
   priority, `run_at`, `group_order`, `id`, round-robin `last_served`, recording
   `last_worker_concurrency` for `getGroupStatus` `'maxed'` detection) with outer `LIMIT`
   applied *after* `FOR UPDATE OF job SKIP LOCKED`. When `PULLB` supplies `group.batch`
   (`minSize`, `timeoutMs`) without `affinity`, `claimSelectionGroupBatch.ts` /
   `claimSelectionGroupBatchTags.ts` evaluate every eligible group's FIFO prefix, skip
   below-threshold groups without head-of-line blocking, pick one winning group in
   `last_served NULLS FIRST, group_id` order, and lock up to `capacity` rows exclusively
   from that group; `groupBatchWake.ts` (`nextPostgresGroupBatchWakeMs`) and
   `concurrencyWake.ts` (`nextPostgresGroupConcurrencyExpiryMs` + `pg_notify`) compute
   DB-clock remaining-ms wake hints for below-threshold timeouts and temporary concurrency
   expiries across HA peers.
5. Stamps opaque `lease_token`, `lease_until`, `lease_duration_ms`, `lease_broker_id`,
   `lease_broker_session_id`, and `job.processedBy` inside `payload` (stateless
   `workerName` authoritative cross-broker; anonymous lockless claims never leak
   `brokerId`). `moveActiveToWait` preserves earlier `runAt` (`preserveEarlierRunAt: true`)
   and resets `lease_renewals = 0` to keep FIFO head order.

### Completion, failure, metrics, streams & fencing

- **Fenced transitions & incremental checkpoints:** `ACK`, `ACKB`, `FAIL`,
  `renewPostgresLeases`, `changeDelay`, `updateProgress`, `checkpointPostgresResult`
  (`checkpointResult.ts`), and active `Cancel`/`Discard` lock the job row and require the
  exact live `lease_token`. `checkpointPostgresResult` updates `bunqueue_jobs.result`
  (checked against `state = 'active'`, exact `lease_token`, and unexpired `lease_until`)
  and appends an internal `'checkpoint'` journal event so peer HA brokers refresh their
  snapshots without emitting spurious client events; `codec.ts` decodes non-completed
  `result` into `job.checkpointResult` for retry resume and clears it on completion.
  `ACKB` (unique IDs) locks rows in ascending ID order, validates all
  tokens before writing, and commits completions, parent promotions (`dependencyPromotion.ts`
  immutable lock plan), events, and metrics set-based (invalid token rolls back whole
  batch; repeat successors take a non-blocking shared `queue-lifecycle` try-lock).
- **Group admin, maintenance, repair & HA pause events:** `groupQueries.ts`,
  `groupJobQueries.ts`, `groupMaintenance.ts`, and `groupRepair.ts` implement
  authoritative `GetGroups*`, `GetGroupStatus`, `GetGroupJobs`,
  `GetCountsPerPriorityForGroup`, `GetGroupMeta`/`RemoveGroupMeta`,
  `DeleteGroup`/`DeleteGroups`, `RemoveOrphanedJobs`, `RepairMaxedGroup`, and
  `RepairStalledKey`. `groups.ts` appends `groups:paused` / `groups:resumed` journal
  events (with `groupId`) on state changes so HA peers broadcast them to subscribers
  without triggering full-queue snapshot invalidation (`events.ts`).
- **Commit-deferred metrics (`metricSchema.ts`, `metricWrites.ts`):** open transactions
  stage deltas and minute-throttled `prune_before` cutoffs into transaction-private
  `bunqueue_metric_pending` *before* writing `bunqueue_events`. Inside `COMMIT`, the
  `DEFERRABLE INITIALLY DEFERRED` `bunqueue_apply_metric_pending` trigger prunes expired
  buckets (`ORDER BY queue, metric_type, minute FOR UPDATE OF bucket SKIP LOCKED`) and
  folds totals in canonical queue order (`failParentOnFailure` and lease recovery flush
  failed metrics sorted once at transaction end), eliminating `55P03` partition convoys and
  `40P01` cross-queue deadlocks while keeping `prevTS` monotonic.
- **Destructive commands & `removeUnprocessedChildren.ts`:** discover candidates unlocked,
  acquire sorted dependency-completion locks -> candidate/consumer row locks -> revalidate.
  Producers with surviving external consumers are protected (`Cancel` returns current
  state error; bulk `clean`/`drain`/DLQ skip; `obliterate` acquires exclusive
  `queue-lifecycle` lock first and rejects if external consumers exist). `Cancel` of a
  completed job clears `bunqueue_completions.result` to `NULL` while keeping payload-free
  proof and emitting a minimal `removed` event. `removeUnprocessedChildren` runs a
  fixed-point pass in one transaction, deleting safe pending children and detaching
  protected shared children while leaving active/terminal rows intact.
- **Multi-level flow failure propagation & legacy repair (`flowFailurePropagation.ts`,
  `flowFailureRepair.ts`, `flowFailureMaintenance.ts`):** climbs one level per transaction
  (preventing lower-to-upper advisory lock inversions), with a keyset recovery sweep
  (`100` rows x `<= 10` pages per 15 s recovery tick) finishing interrupted chains. Each
  broker runs one bounded primary-key pass over `bunqueue_dependencies` (`250 ms` between
  1,000-edge slices, zero steady-state cost once clean) to insert missing records for
  parents stranded by older versions.
- **Tombstone pruning (`completionLifecycle.ts`):** runs a lockless
  `hasCompletionRetentionOverflow()` pre-check, commits `<= 1,000` deletions per batch
  under `completion-retention` advisory lock using `SET LOCAL enable_nestloop = off` on the
  candidate anti-join (reset immediately after; `OFFSET 0` subplans on delete recheck) for
  stats-independent ~15 ms plans, emits one batched `completions-pruned` outbox event with
  the pruned IDs (receiving brokers call targeted `evictPrunedCompletions` without
  full-queue reloads), and defers cleanly on `POSTGRES_MAINTENANCE_CONTENDED` without
  degrading `/ready`.
- **Job streams (`jobStreams.ts`, `jobStreamHub.ts`):** `appendPostgresJobStreamChunk()`
  runs as one autocommit atomic CTE (live check, job advisory lock, `seq` allocation,
  insert, 1,024-chunk / 2 MiB trim with per-store `LRUMap` fast-path hint, and
  `NOTIFY bunqueue_job_streams`). `PostgresJobStreamHub` performs a guaranteed pre-`done`
  `REPEATABLE READ` final read on terminal events; expired terminal streams sweep after
  5 min.
- **Batched crons (`crons.ts`, `cronBatch.ts`):** `drainDuePostgresCrons()` filters
  `next_run > 0`, inlines `clock_timestamp()` (1 SQL round-trip when idle), and drains up
  to `max(limit, 1000)` due crons in 100-row `FOR UPDATE SKIP LOCKED` batched transactions
  with automatic rollback and per-cron serial fallback on `uniqueKey`/poison-pill conflicts.
  Startup reconciliation elects the oldest live `(started_at, broker_id, session_id)` row.

### Lease deadlines

`leaseDeadline.ts` is the sole authority mapping lease lengths to `bunqueue_jobs.lease_until`
(`BIGINT` in `[0, 8640000000000000]`):

- **Claim (`postgresClaimLeaseUntil`):** shortens `lockTtl` (default `leaseDurationMs`) to
  `job.stallTimeout` when finite, while storing the clamped requested lease length
  (`postgresStoredLeaseMs` in `[1, POSTGRES_NEVER_EXPIRES_MS]`) into
  `bunqueue_jobs.lease_duration_ms` (cleared to `NULL` on every exit from `active`).
- **Explicit renewal (`ExtendLock`, positive `JobHeartbeat` duration):** grants the
  requested duration without shortening to `stallTimeout` and without overwriting
  `lease_duration_ms`.
- **Durationless heartbeat (`JobHeartbeat` with omitted/`0` duration, `JobHeartbeatB`):**
  uses `Math.max(lease_duration_ms, remainingSpan)` so short worker leases are never
  inflated to `leaseDurationMs`, long worker leases are never shrunk, `updateProgress()`
  advancing `lastHeartbeat` never shortens the lease, and explicit `ExtendLock` extensions
  are preserved.
- **Timeout ceiling:** neither claim nor renewal outlives `processingDeadline(job)`
  (`src/domain/job/timeoutRule.ts`); claim leases are `>= 1 ms`; `Infinity` / overflow
  clamps to `POSTGRES_NEVER_EXPIRES_MS = 8640000000000000`; deadlines before epoch clamp
  to `0`. Fractions round up; `stallTimeout <= 0` stalls immediately; `NaN` means unset.

### Recovery

`recoverExpiredPostgresLeases()` scans expired `active` rows every
`min(15000, max(500, floor(leaseDurationMs / 2)))` ms (15 s cap) on partial
`bunqueue_jobs_lease_idx` with `FOR UPDATE SKIP LOCKED` under child/parent relationship
locks. Retryable jobs return to `waiting`/`delayed`; exhausted attempts enter DLQ once;
`preventOverlap` cron jobs are discarded rather than requeued. All lease, TTL, retry, and
DLQ timestamps use PostgreSQL `clock_timestamp()` for clock-skew immunity.

## Distributed Coordination & Local Projections

- **Commit-ordered event journal (`eventJournal.ts`, `eventCommitGc.ts`):** statement
  triggers register `(namespace, transaction_id)` in `bunqueue_event_commits`; a deferred
  constraint trigger takes a namespace advisory lock and assigns a `CACHE 1` `commit_seq`.
  Brokers LISTEN on `bunqueue_jobs_changed` as a wake-up hint and poll via
  `journal.commit_seq >= cursor.commitSeq AND (journal.commit_seq, event.id) > (cursor.commitSeq, cursor.id)`
  (bounded at 4,096 events; `PostgresEventCommitGc` deletes up to 8 x 10,000-row batches
  with 25 ms adaptive drain and exponential error backoff up to 60 s). `PostgresEventStream.close()`
  unblocks waiters in `try/finally`.
- **Event retention & prune watermarks (`eventRetention.ts`, `eventCatchupCursors.ts`):**
  statement-level triggers record transaction-private insert/delete deltas in
  `bunqueue_event_retention_deltas` (zero shared counter locks). Inline retention takes a
  non-blocking per-queue lock, consolidates deltas, deletes only oldest excess rows, and
  records cumulative `pruned_commit_seq` / `self_pruned_commit_seq` watermarks (plus
  folding `pg_notify` into the same CTE when under cap). Contended sweeps defer on a
  bounded 250 ms retry timer without degrading health. `eventCatchupCursors.ts` reloads a
  queue once per unseen watermark/self-prune frontier and evicts obliterated queues via
  `forget(queue)`. PostgreSQL requires `maxQueueEvents >= 1`.
- **Zero-reload projections & horizon fencing (`directEvents.ts`, `projectionRefreshes.ts`,
  `queueLoads.ts`, `queueRefreshes.ts`, `snapshot.ts`):**
  - `PostgresQueueSnapshot` stores jobs with `result` stripped (`BoundedResultCache` is
    the sole owner of completion results; `completedBytes` and `evictedCompleted` keep
    memory bounded and counts exact; `snapshotBudget.ts` fails closed before decoding if
    `maxSnapshotJobs` or `maxSnapshotPayloadBytes` would be exceeded).
  - `PostgresDirectEvents` (TLA+/TLC verified `PgDirectEventProjection.tla`: 199.59M
    generated / 45.53M distinct states, 0 errors; `invalidationEpochs` `LRUMap(4096)`)
    applies authoritative local and journal job payloads directly without redundant
    `loadJobProjections()` queries, falling back to coalesced `projectionRefreshes` (capped
    at 1,000 IDs/query) on remote interleavings, missing payloads, or active queue loads.
  - `queueLoads.ts` fences overlapping full-queue `REPEATABLE READ` refreshes by snapshot
    `commit_seq` horizon and per-job records (own commits, events above horizon, later
    direct reads), so busy queues install on their first load without reverting own writes
    (#158/#161), while older horizons are dropped.
  - Authoritative point/status queries (`IsPaused`, `GetResult`, `WaitJob`, `GetJob`
    cache-miss result fallback, `GetJobCounts`, `Stats`, `DashboardOverview`,
    `listClusterBrokers`, `getQueueLimitStatus` with clamped `rateLimitTtl`) query
    PostgreSQL directly. `waitForPostgresJobCompletion` (`waitCompletion.ts`) re-checks
    durable state on `completed` events so stale events never resolve retried or cancelled
    generations (#162).
  - `renewLeaseBatch()` queues non-blocking `projectionRefreshes.request()` when a
    concurrent event supersedes an already-renewed lease ticket, preventing heartbeat
    blocking under `updateProgress()` contention.
  - `savePostgresWorker` guards updates with `WHERE last_seen <= excluded.last_seen` so
    stale broker registrations cannot overwrite newer heartbeats from peers.

## Feature Parity, Failure Modes & Boundaries

- **Supported:** complete TCP/HTTP lifecycle, priority/FIFO/LIFO, delays, retries/backoff,
  TTL, custom IDs, unique-key `reject`/`extend`/`replace`, groups, `PUSHF` dependencies &
  flow failure policies, repeat successors, pause, weighted rate/concurrency limits, stall/
  lease recovery, DLQ policies, crons, workers, job logs, job streams, metrics, and event
  trimming.
- **Intentional boundaries:** server-only (embedded uses memory/SQLite); S3 backup is
  SQLite-only; MySQL is unsupported; local compatibility snapshots may lag remote commits
  briefly while durable point/control reads hit PostgreSQL directly.
- **Failure modes:** initialization/schema/bound errors fail startup before listeners
  bind; degraded storage sets `bunqueue_storage_degraded = 1`, flips `/health`/`/ready`
  to `503`, sheds TCP sockets, and redacts raw PostgreSQL errors on client surfaces; dead
  brokers are fenced strictly by lease expiry and session UUIDs, never trusted to release
  resources on crash.

## Validation

Requires `BUNQUEUE_TEST_POSTGRES_URL` (fails fast if unset); `scripts/test-postgres.ts`
runs every `test/postgres-*.test.ts` and `test/repro-postgres-*.test.ts` file (enforced
by `test/postgres-runner-coverage.test.ts`):

```bash
BUNQUEUE_TEST_POSTGRES_URL=postgres://... bun run test:postgres            # full PG 17/18.6/19.0 CI matrix
BUNQUEUE_TEST_POSTGRES_URL=postgres://... bun run test:postgres:smoke      # boot, schema, lifecycle, public SDKs
BUNQUEUE_TEST_POSTGRES_URL=postgres://... bun run test:postgres:destruction # kill/failover, races, schema repair
BUNQUEUE_TEST_POSTGRES_URL=postgres://... bun run test:postgres:pressure   # 10-broker soak + extreme contention
BUNQUEUE_TEST_POSTGRES_URL=postgres://... bun run test:postgres:battle     # full suite + 100-run fast-check + soak
BUNQUEUE_TEST_POSTGRES_URL=postgres://... bun run test:postgres:fast-check # 23 property campaigns (BUNQUEUE_POSTGRES_FC_SEED)
BUNQUEUE_TEST_POSTGRES_URL=postgres://... bun run test:postgres:ten-broker # 10-process, 40-consumer SIGKILL soak
```

- **CI matrix:** runs the full suite against `postgres:19.0-alpine`, `postgres:18.6-alpine`,
  and `postgres:17-alpine`, plus 4-broker public API suites (`Queue`, `Worker`, `Flow`,
  `QueueEvents`, 256-way custom-ID/waiter races, broker `SIGKILL` survivor recovery) and
  all 18 polyglot SDK conformance checks in `bun run test:sandbox:sdk`.
- **Database-free unit tests:** `test/postgres-config.test.ts`,
  `test/postgres-storage-adapter-pattern.test.ts`, `test/postgres-queue-loads.test.ts`,
  `test/repro-postgres-timers-*.test.ts`, and `test/repro-postgres-direct-projection-clears-health.test.ts`
  run inside `bun test` without a database.
- **Native benchmarks:** run natively via `bun run bench:postgres:versions` (never in
  containers/VMs). See [Native PostgreSQL 15-18 Benchmark](../benchmarks/postgres-versions-2026-08-26.md),
  [PostgreSQL 18 Performance Analysis](../benchmarks/postgres-performance-analysis-2026-08-26.md),
  and [Hot-Path Optimization Verification](../benchmarks/postgres-hot-path-optimizations-2026-09-03.md).

## Related Docs

- [Executable PostgreSQL Multi-Broker Example](../../examples/postgres-multibroker/README.md)
- [Data Model](../data-model.md) (full PostgreSQL v29 tables, columns, and indexes)
- [Persistence](./persistence.md), [Architecture](../architecture.md), [Test Isolation](../testing.md)
- [Configuration & Entrypoint](./configuration.md), [TCP Server Handlers](./tcp-server-handlers.md),
  [Shared Timers & Durations](./shared-timers.md)
