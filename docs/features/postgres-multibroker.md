# PostgreSQL 17–19 Multi-Broker Persistence

> **Category:** Persistence · **Source:** `src/infrastructure/persistence/postgres.ts`, `src/infrastructure/persistence/postgres/`, `src/application/postgresQueueManager.ts`, `src/application/postgres-queue-manager/`, `src/infrastructure/server/storageAdapter.ts`, `src/infrastructure/server/storageManager.ts`, `src/infrastructure/cloud/queueAdapter/`, `docker-compose.postgres.yml`, `docker-compose.postgres-5nodes.yml`

## Purpose

The PostgreSQL backend is an optional, database-authoritative server runtime for
deployments that need more than one bunqueue broker. Every broker connects to the
same PostgreSQL database and namespace. CI validates majors 17, 18.6, and the
pinned/recommended 19.0 release; the minimum supported version is 17.
PostgreSQL transactions, row locks,
advisory locks, lease fencing, and `FOR UPDATE SKIP LOCKED` coordinate job
admission and delivery so one job generation is owned by at most one live lease.

This backend does not replace the existing SQLite engine. Memory and SQLite
remain the defaults, keep their synchronous hot path, and continue to power
embedded mode. PostgreSQL is selected only by explicit server configuration or a
PostgreSQL URL. An explicit `memory` driver also ignores an inherited SQLite
data path when its `QueueManager` is constructed, while the SQLite Strategy
continues to receive that path unchanged. MySQL is not implemented.

## Runtime selection

`resolveServerConfig()` resolves the backend via `selectStorage()` (`src/config/storage.ts:30-48`), where config-file fields take precedence over environment variables:

1. Config-file `storage.driver`, when explicitly set.
2. Config-file `storage.url` implies `postgres`.
3. Config-file `storage.dataPath` implies `sqlite`.
4. Env `BUNQUEUE_STORAGE_DRIVER`, when explicitly set.
5. Env `BUNQUEUE_POSTGRES_URL` implies `postgres`.
6. Env data path (`BUNQUEUE_DATA_PATH` / `BQ_DATA_PATH` / `DATA_PATH` / `SQLITE_PATH`) implies `sqlite`.
7. With neither URL nor data path, the server remains in-memory.

`storageAdapter.ts` is the engine extension boundary. Each backend is a Strategy
registered once in an immutable `StorageAdapterRegistry`; `ServerStorageManager`
is the lifecycle Facade used by bootstrap. Its owner map makes shutdown
idempotent, coalesces concurrent calls, and retains ownership after a transient
adapter error so shutdown can be retried. The PostgreSQL Strategy waits for
schema and event-stream initialization before TCP or HTTP listeners open. The
registry rejects duplicate or unsupported drivers, while the strategies reject:

- PostgreSQL without a URL;
- PostgreSQL combined with a SQLite data path;
- SQLite without a data path when `driver: 'sqlite'` is explicit; and
- S3 snapshot backup for memory or PostgreSQL, because that facility snapshots a
  local SQLite file.

The supported server settings are:

| Config path                        | Environment variable                            | Default                                      |
| ---------------------------------- | ----------------------------------------------- | -------------------------------------------- |
| `storage.driver`                   | `BUNQUEUE_STORAGE_DRIVER`                       | inferred (`memory`, `sqlite`, or `postgres`) |
| `storage.url`                      | `BUNQUEUE_POSTGRES_URL`                         | none                                         |
| `storage.namespace`                | `BUNQUEUE_POSTGRES_NAMESPACE`                   | `default`                                    |
| `storage.brokerId`                 | `BUNQUEUE_BROKER_ID`                            | host/PID/random ID                           |
| `storage.poolSize`                 | `BUNQUEUE_POSTGRES_POOL_SIZE`                   | `4` (runtime minimum `2`)                    |
| `storage.leaseDurationMs`          | `BUNQUEUE_POSTGRES_LEASE_DURATION_MS`           | `30000` (runtime minimum `1000`) ¹           |
| `storage.pollIntervalMs`           | `BUNQUEUE_POSTGRES_POLL_INTERVAL_MS`            | `250` (runtime minimum `25`) ¹               |
| `storage.statementTimeoutMs`       | `BUNQUEUE_POSTGRES_STATEMENT_TIMEOUT_MS`        | `30000` ²                                    |
| `storage.lockTimeoutMs`            | `BUNQUEUE_POSTGRES_LOCK_TIMEOUT_MS`             | `5000` ²                                     |
| `storage.idleTransactionTimeoutMs` | `BUNQUEUE_POSTGRES_IDLE_TRANSACTION_TIMEOUT_MS` | `30000` ²                                    |
| `storage.maxConcurrentOperations`  | `BUNQUEUE_POSTGRES_MAX_CONCURRENT_OPERATIONS`   | `16`                                         |
| `storage.maxQueuedOperations`      | `BUNQUEUE_POSTGRES_MAX_QUEUED_OPERATIONS`       | `128`                                        |
| `storage.maxSnapshotJobs`          | `BUNQUEUE_POSTGRES_MAX_SNAPSHOT_JOBS`           | `100000`                                     |
| `storage.maxSnapshotPayloadBytes`  | `BUNQUEUE_POSTGRES_MAX_SNAPSHOT_PAYLOAD_BYTES`  | `268435456`                                  |

`runtimeConfig.ts` resolves `leaseDurationMs` and `pollIntervalMs` as before: a
non-finite value uses the default, a value below the runtime minimum is raised to
it, and fractions are floored. It also enforces an upper bound and rejects a
larger value at startup with a `RangeError` that names the setting, for example
`PostgreSQL storage leaseDurationMs must be at most 9007199254740991 ms (got 1e+20)`.
The session timeouts follow the server configuration's rule instead (²):

- ¹ `leaseDurationMs` and `pollIntervalMs` accept up to `Number.MAX_SAFE_INTEGER`
  (`POSTGRES_MAX_INTERVAL_MS`), the largest whole millisecond count a JavaScript
  number represents exactly. Every value up to it is honoured. Periods longer
  than the native timer limit (2^31 - 1 ms, about 24.8 days) are armed through
  [`src/shared/timers.ts`](./shared-timers.md) instead of collapsing into a 1 ms
  loop, and lease deadlines are clamped as described under
  [Lease deadlines](#lease-deadlines).
- ² The three session timeouts, when set, must be a finite number of
  milliseconds from 1 to `2147483647` (`POSTGRES_MAX_SESSION_TIMEOUT_MS` in
  `postgres/sessionLimits.ts`, shared with the settings table; PostgreSQL's own
  limit for `statement_timeout`, `lock_timeout`, and
  `idle_in_transaction_session_timeout`); fractions are floored and an unset value
  uses the default. Anything else (`0`, a negative or sub-millisecond value, `NaN`,
  an infinity, a larger value) throws a `RangeError` that names the setting, for
  example `PostgreSQL storage statementTimeoutMs must be a finite number of
milliseconds between 1 and 2147483647 (got 0)`, before any connection exists.
  Programmatic `PostgresStorageConfig` and the server configuration
  (`src/config/settings.ts`) therefore accept exactly the same values. Before,
  the runtime raised a value below 1 to 1 ms, which failed nearly every
  statement, and silently replaced `NaN` with the default; PostgreSQL itself
  refused a value above the limit only when the pool connected
  (`invalid value for parameter "statement_timeout"`). PostgreSQL's own `0` =
  disabled is deliberately not offered.

## Components

### Store and runtime

`PostgresQueueStore` is the database operation facade. Its focused modules own
admission, claims, outcomes, recovery, mutations, queue control, queries,
dependencies, flow-failure policies, repeat successors, cron state, worker
registrations, job logs, metrics, DLQ maintenance, and lease renewal/release.
`admissionStore.ts` isolates single/batch/flow admission from the facade;
`leaseStore.ts` exposes scalar and set-based renewal without growing the main
facade, while `leaseRenewal.ts` owns the fenced SQL transaction and
`leaseDeadline.ts` turns every claim and renewal length into a valid `lease_until`;
`maintenanceSchedule.ts` owns the periodic maintenance cadences;
`admissionResult.ts` is its typed decision contract, while
`serialAdmission.ts` reconciles final dependency state and the original
transactional-outbox payload after feature-bearing batch decisions;
`completionOutcome.ts`, `completionLifecycle.ts`, and `completionQueries.ts`
separate terminal writes, generation retention, and reads; and
`dependencyDestruction.ts`, `destructiveMutations.ts`, and
`queueDestruction.ts` share the dependency-safe removal protocol.
`getJobs(ids)` (`getPostgresJobs` in `queries.ts`) is a set lookup with no
`ORDER BY`: duplicate IDs collapse, missing IDs are absent, and rows come back in
plan order (index order or heap order), not in input order. Its callers index the
result by ID. Shared dependency-lock helpers live in `postgres/dependencyLocks.ts`,
and `postgres-queue-manager/waitCompletion.ts` isolates PostgreSQL `WaitJob`
waiting and abort handling.
The high-volume path is split further: `batchAdmission.ts`, `batchAdmissionSql.ts`,
`claimSelection.ts`, `claimBatch.ts`, `batchCompletion.ts`, `batchEvents.ts`, and
`completionEvents.ts` keep candidate selection, bulk SQL, event retention, and
metric aggregation out of the single-job implementations. Independent single-job
admissions (`insert`, when free of `dependsOn`, `parentId`, and `groupMaxSize`)
share the `admitPostgresJobsBatchWithAdmissions` CTE fast path with automatic
rollback-and-fallback to `admitPostgresJob` on `PostgresBatchAdmissionConflict`
(`customId` / live `unique_key` collisions). `batchAdmissionSql.ts` coalesces the
canonical advisory-lock hierarchy (`queue-lifecycle` shared → `dependency-completion` →
`admission`), `clock_timestamp()` sampling, and FIFO `group_order` allocation into
one `MATERIALIZED` preamble CTE, coalesces `INSERT INTO bunqueue_jobs ... ON CONFLICT
DO NOTHING`, `bunqueue_queue_state` registration, and the `bunqueue_completions`
tombstone probe into a second CTE (for chunks `<= 1,000`), and rebases implicit
`createdAt`/`runAt`/`lastHeartbeat` timestamps from the transaction clock via
`resolvePostgresPushClock` (`directAdmissions.ts`) without a pre-transaction
`now()` round-trip; `tryPrunePostgresQueueEventsInline` (`eventRetention.ts`)
similarly folds `pg_notify` into the inline retention CTE whenever the queue is
within `maxQueueEvents` (or retention is contended), and `batchEvents.ts` batches
multi-queue notifications via `unnest`. `metricWrites.ts`
and `metricSchema.ts` own canonical-order exact bucket and lifetime-total
updates for both single and batch terminal paths: open transactions stage
increments and optional expired-bucket prune cutoffs (`prune_before`) into
transaction-private `bunqueue_metric_pending` rows keyed by
`(namespace, transaction_id, queue, metric_type, minute)`, while the
`DEFERRABLE INITIALLY DEFERRED` `bunqueue_apply_metric_pending` constraint
trigger executes expired-bucket pruning (`ORDER BY queue, metric_type, minute
FOR UPDATE OF bucket SKIP LOCKED`) and folds all pending rows into
`bunqueue_metric_buckets` and `bunqueue_metric_totals` inside PostgreSQL
`COMMIT` (after `event-commit(ns)`). Neither metric increments nor bucket
pruning ever acquire mid-transaction locks on `bunqueue_metric_buckets` or
`bunqueue_metric_totals`, eliminating both cross-broker `55P03` partition lock
convoys and AB-BA `40P01` prune/commit deadlocks. Its commit-time upserts keep
`prevTS` monotonic (using exact floor-minute arithmetic matching JS
`Math.floor`) when an older transaction commits after a newer one, and retain
the matching latest-minute `prevCount` even when bucket history is disabled.
`getPostgresQueueMetrics` (`telemetry.ts`) constructs the bounded bucket series
directly without argument spreading and bounds-checks every bucket index against
`maxMetricDataPoints`, matching SQLite telemetry reads.
`removePostgresChildDependency` (`relationships.ts`) requires `parentRow.state === 'waiting-children'`
before unlinking (preventing resurrection of active, completed, or failed parents),
deletes matching `bunqueue_flow_failures`, and records an `updated` event for the
detached child. `movePostgresJobToWaitingChildren` (`mutations.ts`) persists
`manuallyParked = true` so `promotePostgresCompletionConsumers` and
`repairResolvedPostgresDependencyConsumers` (`dependencyPromotion.ts`)
do not immediately re-promote a manually parked parent on the next claim;
`updatePostgresJobParent` clears `manuallyParked` when attaching an unfinished
child so the parent wakes normally once that child finishes. `changePostgresPriority` and `changePostgresDelay` (`mutations.ts`)
keep ready states (`waiting`/`prioritized`/`delayed`) for already-promoted jobs with
`dependsOn`, and `retryPostgresTerminalJob` (`destructiveMutations.ts`) locks both the
job and its dependency-completion identities via `lockPostgresDependencyCompletions`
before row locks, then checks unresolved `bunqueue_dependencies` before returning
`waiting-children`.

`rateLimit.ts` is the single PostgreSQL normalization policy for both the
manager snapshot and durable queue state: a non-positive or non-finite duration
uses the same effective one-second window as SQLite, while a non-positive or
non-finite TTL means a permanent limit. `logs.ts` locks the owning job row inside `runPostgresTransactionWithRetry` before
insertion, retention, or clearing so transient PostgreSQL `40001`/`40P01`
serialization/deadlock errors retry automatically. That row is the serialization point shared
with job deletion, so concurrent writers retain the exact configured window and
cannot commit an orphan log.

`groupClaims.ts` owns durable round-robin cursor assignment and fixed-window
budget consumption, while `groups.ts` owns database-authoritative per-group
depth/configuration/TTL queries and sorted group-capacity advisory locks.
`admission.ts` and `batchAdmission.ts` assign the immutable `group_order`
sequence before insert chunking. A `group.maxSize` admission takes its capacity
lock before identity locks, making the count-and-insert decision atomic across
brokers, batches, and flows.
`groupStateRetention.ts` reclaims bounded inactive policyless state without
deleting explicit overrides or live effective windows. Their state lives in
`bunqueue_jobs.group_order` and `bunqueue_group_state`; no broker-local cache
decides a multi-broker group claim.

This is a deliberate combination of small patterns rather than one generic SQL
abstraction:

- **Strategy + Registry** select memory, SQLite, or PostgreSQL at the server
  composition root and allow a fake adapter to test lifecycle behavior without a
  database;
- **Facade** keeps transports dependent on one stable manager/store surface while
  feature modules remain independently replaceable;
- **transaction scripts / Unit of Work** receive an explicit `PostgresContext`
  and, where needed, one `TransactionSQL`, so related rows, metrics, and events
  commit or roll back together;
- **Lock Plan + Command** acquires dependency-evidence and parent locks before a
  completion locks child rows, then exposes one immutable promotion command for
  the remainder of that transaction;
- **transactional outbox + deferred commit sequencer + Observer** use
  `bunqueue_events` as the durable record, assign namespace-local order at
  pre-commit, and use LISTEN/NOTIFY only as a wake-up;
- **Snapshot read model + projection reconciler** isolate synchronous
  compatibility reads from the database-authoritative write model. Manager and
  queue snapshots use `REPEATABLE READ READ ONLY`; journal events request
  generation-fenced authoritative projections instead of mutating cached job
  state from an unversioned payload. The bounded startup accumulator, projection
  scheduler, and deferred-write checkpoint remain separately testable; and
- **reentrant lifecycle gate** gives every database-backed manager operation one
  shutdown admission boundary. Nested calls reuse their admitted scope, while
  deferred synchronous writes and late cleanup have explicit acceptance rules.

New PostgreSQL features should be added as focused transaction/query modules and
exposed through `PostgresQueueStore`, without adding backend conditionals to TCP
handlers or changing the SQLite critical path. SQL remains explicit in hot
modules so query plans, locks, and rollback boundaries stay visible in tests and
reviews.

`PostgresQueueStoreRuntime` owns the Bun `SQL` pool, schema initialization,
broker registration, LISTEN/NOTIFY event stream, health state, and periodic
maintenance. `connectPostgresWithPoolerFallback()` (`connection.ts`) connects
with session timeout startup parameters on direct PostgreSQL and automatically
falls back once to pooler-safe startup parameters (`application_name` only plus
best-effort post-connect `SET` timeouts on the initial connection, re-applied on
subsequent connect retries once `poolerFallback` is latched; under
transaction poolers like PgBouncer `pool_mode = transaction`, operators should
configure role/database or pooler-level timeouts) whenever PgBouncer, AWS RDS
Proxy, or a managed pooler rejects startup timeout parameters (`08P01`,
`test/repro-postgres-pgbouncer-startup-params.test.ts`). During broker boot,
`runPostgresStartupWithRetry()` (`startupRetry.ts`, wrapped via
`PostgresQueueStoreRuntime.runStartupStep()`) retries transient PostgreSQL
connection, primary-failover, and standby read-only failures
(`ERR_POSTGRES_CONNECTION_CLOSED`, `ERR_POSTGRES_CONNECTION_REFUSED`,
`ERR_POSTGRES_CONNECTION_FAILED`, `ERR_POSTGRES_CONNECTION_TIMEOUT`,
`ERR_POSTGRES_IDLE_TIMEOUT`, `ERR_POSTGRES_LIFETIME_TIMEOUT`, POSIX
`ECONNREFUSED`/`ECONNRESET`/`ETIMEDOUT`/`EPIPE`, SQLSTATE `08000`/`08001`/
`08003`/`08004`/`08006`/`25006`/`57P01`/`57P02`/`57P03`, and PgBouncer `08P01`
backend-down errors, walking `error.cause` up to depth 4 and staying strictly
disjoint from `40001`/`40P01`/`55P03` transaction retries so there is zero
nested retry amplification) across all idempotent startup stages
(`connectPostgresWithPoolerFallback`, `initializePostgresSchema`,
`warmPostgresCronTable`, `registerPostgresBroker`, `reconcilePostgresCronsOnStartup`,
`events.start`, `loadManagerSnapshot`, and `finalizeLifetimeMetrics`) using jittered backoff
(`[200, 400, 800, 1500, 2000, 2000, 2000]` ms, up to `8` attempts within a
single shared `min(statementTimeoutMs, 15_000)` ms budget anchored at `initializeOnce()`
across both runtime and manager boot) while failing immediately on
attempt 1 for non-retryable errors (`PostgresBrokerIdentityInUseError`, auth
`28P01`, schema incompatibility, uncoded errors) and aborting retry sleeps and
startup maintenance steps cleanly via `abortStartup()` when `close()` or
`shutdownPostgres()` runs (so shutdown resolves cleanly without poisoning health
while `initialize()`/`waitUntilReady()` callers receive `PostgreSQL operation aborted`,
and admitted post-init hydration lets a healthy first attempt of `snapshot-load` /
`lifetime-metrics` finish while still aborting any retry sleep immediately)
(`test/repro-postgres-startup-failover-connection-retry.test.ts`). Health failures are keyed by lifecycle, event stream, queue
refresh, heartbeat, recovery, DLQ/worker/event pruning, and cron subsystem. A
success clears only its own key, so an unrelated timer cannot make a persistently
failed subsystem appear healthy. Periodic sweeps (`dlq`, `event-retention`,
`completion-retention`, `group-state-retention`), expired-lease `recovery`, and
periodic `flow-failure-recovery` ticks (`flowFailureMaintenance.ts`) run through
`PostgresPostCommitMaintenance` (`runtimeMaintenance.ts`), transient non-fenced
`heartbeat` errors schedule a `postgresRetryDelayMs` retry, PostgreSQL pool
`connectionTimeout` is bounded to `5` seconds (`connection.ts`), and
`PostgresStorageHealthTracker` (`storageHealth.ts`) tracks active
`event-stream` and `maintenance:heartbeat` in-flight queries against a bounded
stall threshold (`postgresHealthStallMs`, `5 s` at defaults, floored at `1 s`
and bounded by `leaseDurationMs` and `statementTimeoutMs`), and
`PostgresEventStream` refreshes `touchFlight('event-stream')` via its optional
`onDrainProgress` callback after each completed SQL round-trip across
`drainLoop()`, `scanPruneWatermarks()`, `convergeEventRetention()`,
`tryTrimPostgresQueueEvents()`, `prunePostgresQueueEvents()`, and
`synchronizedRetainedEventCount()` (`events.ts`, `runtime.ts`, `telemetry.ts`,
`eventRetention.ts`) so healthy multi-step drains under elevated WAN latency do
not falsely trip stall degradation while genuinely hung queries still fail at
the exact `stallThresholdMs` bound
(`test/repro-postgres-event-drain-stall-and-completion-lock.test.ts`). Thus
`/ready` flips to `503` within seconds during a silent TCP packet-drop partition
(`iptables -j DROP`, where already-open sockets otherwise block on Linux
`tcp_retries2` without rejecting) and clears back to `200 OK` automatically
after partition heal or a brief PostgreSQL restart (staying inside standard
Kubernetes readiness probe windows) instead of waiting for the next 15-second or
60-second sweep tick (`test/repro-postgres-partition-readiness.test.ts`); in
parallel, the TCP server's PostgreSQL degraded-storage guard
(`src/infrastructure/server/tcp/storageGuard.ts`) sheds pre-existing persistent
TCP connections on healthy → degraded transitions (with per-socket
`abandonJobsOnClose = true` so remote PostgreSQL leases stay intact instead of
blocking on dead-DB release loops, logging the internal degradation `reason`
from `status.error` on the server without changing client responses) and
fast-fails subsequent storage-dependent TCP commands with `'Storage unavailable'`
plus socket close so persistent pools reconnect immediately to healthy peers
instead of hanging until the 30-second `Command timeout`
(`test/repro-tcp-degraded-storage-shedding.test.ts`).
`PostgresBrokerHeartbeatController` (`brokerHeartbeat.ts`) bounds each broker
heartbeat attempt client-side at
`min(postgresBrokerHeartbeatMs, postgresHealthStallMs)` (`5 s` at defaults) so
a half-open TCP socket stuck in kernel retransmission backoff during a brief
network partition cannot wedge `PostgresMaintenanceFlights` past
`postgresBrokerStaleMs`; after a client-side timeout, retries switch to a fresh
single-connection probe (`createPostgresConnection(..., { max: 1, includeSessionTimeouts: !ctx.poolerFallback })`,
closed with `{ timeout: 0 }` in `finally`) and cancel the timed-out attempt via
`AbortSignal` while preserving clean-shutdown cancellation without fake timeout
errors. When a longer partition causes a peer's `purgeStalePostgresBrokers` sweep
to delete the broker's row while NO replacement broker has taken over `brokerId`
and the broker is neither closing nor draining, `reclaimPurgedPostgresBrokerSession`
(`brokerSessions.ts`) atomically inserts a new row with a fresh UUIDv7
`brokerSessionId` (using transaction-local `SET LOCAL lock_timeout`/`statement_timeout`,
`SELECT ... FOR UPDATE`, `ON CONFLICT DO NOTHING`, pre-commit and post-commit CAS
eligibility/abort checks, an idempotent pending reclaim token reused across
ambiguous-commit timeout retries and cleaned up by `unregisterPostgresBroker` on
shutdown, pre-rotation `bunqueue_workers` cleanup, and `retiredBrokerSessionIds`
lease accounting) so the broker heals back to `200` healthy; genuine `brokerId`
takeovers (`session_id` matching neither `previousSessionId` nor this controller's
pending token) and draining/closing sessions still throw
`PostgresBrokerSessionFencedError`, permanently fence queued maintenance flights,
and stop maintenance permanently
(`test/repro-postgres-broker-partition-recovery.test.ts`,
`test/repro-postgres-broker-heartbeat-controller.test.ts`). Schema creation is serialized with the
transaction-scoped 64-bit advisory identity `bunqueue:schema`. Because that
advisory lock is cluster-wide across namespaces and concurrent broker startups,
`initializePostgresSchema` (`schemaInitialization.ts`) raises `lock_timeout`
transaction-locally via `set_config('lock_timeout', ..., true)` to
`min(statementTimeoutMs, 5000)` ms for the schema initialization transaction
(`pg_advisory_xact_lock`, `hasCurrentSchema`, and any migration DDL) whenever
the configured runtime `lockTimeoutMs` is below that floor, leaving
default/larger values untouched and restoring the session `lock_timeout`
automatically on commit or rollback, and retries transient rollback-certain
PostgreSQL contention (`40001`, `40P01`, `55P03`) via
`runPostgresTransactionWithRetry` (`POSTGRES_STARTUP_TRANSACTION_ATTEMPTS = 5`,
capped by `statementTimeoutMs`). `registerPostgresBroker` (`brokerSessions.ts`)
likewise retries transient `40001`/`40P01`/`55P03` contention up to 5 times
capped by `statementTimeoutMs` while still rejecting active duplicate `brokerId`
(`PostgresBrokerIdentityInUseError`) immediately on attempt 1. During startup
maintenance (`runtimeMaintenance.ts`), `sweepPostgresEventRetention`
(`telemetry.ts`) uses non-blocking `tryTrimPostgresQueueEvents` so a booting
broker skips queues already being trimmed by a peer; startup-only
`reconcilePostgresCronsOnStartup` retries transient connection/failover errors
within the shared startup budget (so `skipMissedOnRestart` is not lost when this
broker is the only booting node) while deferring `40001`/`40P01`/`55P03` peer
lock contention when another booting peer already holds `cron-startup`; and
`runStartupMaintenanceStep` logs and defers both `40001`/`40P01`/`55P03`
contention and transient startup connection/failover errors
(`isRetryablePostgresStartupConnectionError`) for the six periodic-maintenance
steps (`recoverExpiredPostgresLeases`, `repairPostgresDlq`,
`tryPrunePostgresCompletionTombstones` which also skips immediately via
`pg_try_advisory_xact_lock` when a peer holds the `completion-retention` lock,
`prunePostgresGroupStates`, `sweepPostgresEventRetention`,
`prunePostgresEventCommits`) while honoring
`startupAbort` between steps and still propagating non-retryable fatal errors. While holding
that lock, a broker first checks `bunqueue_schema_migrations` and the semantic
catalog fingerprint. It skips all DDL only when its own
`POSTGRES_SCHEMA_VERSION` is already present (28 in this release) and every
guarded object matches, so a broker joining a healthy live cluster does not
request locks on active job tables.

The v28 migration drops 5 unused, redundant, or HOT-blocking indexes
(`bunqueue_workers_queue_idx`, `bunqueue_workers_broker_idx`,
`bunqueue_group_state_rotation_idx`, `bunqueue_job_streams_created_idx`, and
`bunqueue_event_prune_watermarks_pending_commit_idx`). Background maintenance also
eliminates unnecessary round-trips and scans: `prunePostgresGroupStates()` inlines
`clock_timestamp()` and partitions inactive rows so policyless groups delete
directly without an intermediate `UPDATE`, `sweepPostgresEventRetention()` discovers
over-cap queues from `bunqueue_event_retention_state` + `bunqueue_event_retention_deltas`
instead of scanning `bunqueue_events`, and `drainDuePostgresCrons()` inlines
`clock_timestamp()` so idle 4 Hz polls cost 1 SQL round-trip instead of 2.

The v27 migration adds `bunqueue_job_streams (namespace, job_id, seq, event, payload, created_at, PRIMARY KEY (namespace, job_id, seq))` (defined in `jobStreamSchema.ts`, catalog-fingerprinted in `schemaFingerprint.ts`) plus a lazy cross-broker `PostgresJobStreamHub` (`jobStreamHub.ts`) using lightweight `NOTIFY bunqueue_job_streams` wakeups (`<1 KiB` JSON) and single-snapshot `REPEATABLE READ, READ ONLY` `getPostgresJobStream()` reads with a guaranteed pre-`done` final PostgreSQL read on terminal job events so cross-broker streams never lose the final chunk even when `removeOnComplete: true`. `appendPostgresJobStreamChunk()` (`jobStreams.ts`, `jobStreamQueries.ts`) executes as a single autocommit atomic CTE (validating live job existence, allocating the next `seq` under a transaction-scoped job advisory lock, inserting the chunk, trimming over-cap rows, and sending `pg_notify` in one round-trip) with a bounded per-store `LRUMap` `(lastSeq, upperBoundBytes)` hint that skips the `SUM(octet_length(payload))` window scan when provably under the `1,024`-chunk / `2 MiB` caps while falling back atomically on miss or cap proximity. Stream rows are bounded per job (`1,024` chunks / `2 MiB`), cleared on explicit removal/cancellation/obliteration/clean, and lazily swept past the 5-minute post-terminal TTL (preserving active, waiting, delayed, prioritized, and waiting-children jobs) by `pruneExpiredPostgresJobStreams()` during periodic maintenance.

The v26 migration adds `bunqueue_jobs.tags TEXT[] NOT NULL DEFAULT '{}'` and
partial GIN index `bunqueue_jobs_tags_gin_idx` (`WHERE state IN ('waiting',
'prioritized', 'delayed')`, both fingerprinted in `schemaFingerprint.ts`) plus
automatic keyset-paginated live-row backfill (`backfillPostgresJobTags` in
`jobTags.ts`) decoding pre-existing `payload` tags during `v25 -> v26` upgrade
or column repair with zero data loss. `admission.ts` and `batchAdmission.ts`
persist job tags on `PUSH`/`PUSHB`/`PUSHF`, `claimReadiness.ts` applies
`job.tags @> $pullTags` when `tags` is active on `minWaiting` and group-claim
probes, and `claimSelectionTags.ts` handles tag-filtered ungrouped (`@>`) and
grouped (`BOOL_AND(ready.tags_match) OVER (PARTITION BY group_id ORDER BY
group_position)` strict intra-group FIFO prefix) selection while leaving
unfiltered SQL paths and query plans untouched.

The v25 migration adds `bunqueue_jobs.weight BIGINT NOT NULL DEFAULT 1` and
widens `bunqueue_queue_state.rate_limit` and `bunqueue_queue_state.rate_count`
from `INTEGER` to `BIGINT` (all fingerprinted in `schemaFingerprint.ts`) so
weighted token/credit rate limits (including TPM budgets `> 2^31 - 1`) enforce
exact 64-bit budgets with automatic zero-data-loss upgrade from v24:
`claimBatch.ts` filters queue candidates in strict claim order via
`filterRowsByQueueRateBudget()` (admitting an oversize head `weight > limit`
solo on an empty window and accumulating `rate_count += totalWeight` in
`BIGINT`), `selectGroupedCandidates` (`claimSelection.ts`) computes per-group
`SUM(weight) OVER (PARTITION BY group_id ORDER BY group_position)` prefix weight
with an oversize head branch on empty group windows, and `groupClaims.ts`
accumulates `claimed_weight` in `BIGINT`.

The v24 migration adds nullable `bunqueue_jobs.lease_duration_ms BIGINT`
(fingerprinted in `schemaFingerprint.ts`) so claims persist the worker's
requested `lockTtl` (`postgresStoredLeaseMs`) independently of `stallTimeout`
clamping and `job.lastHeartbeat`, and every transition out of `'active'` clears
it to `NULL`.

The v23 migration adds `bunqueue_metric_pending` (including `prune_before`) and
its `DEFERRABLE INITIALLY DEFERRED` `bunqueue_apply_metric_pending` constraint
trigger (`metricSchema.ts`, fingerprinted in `schemaFingerprint.ts`,
`schemaInitialization.ts`, and `schemaCompatibility.ts`) so neither metric
updates nor expired-bucket pruning lock global bucket/total rows across network
round-trips.

The v22 migration adds three partial indexes on `bunqueue_jobs`
(`bunqueue_jobs_completed_recent_idx`, `bunqueue_jobs_non_completed_idx`, and
`bunqueue_jobs_fifo_ready_idx`) to eliminate startup temp-disk sorts and allow
`selectUngroupedCandidates` (`claimSelection.ts`) to run a pure index-ordered
FIFO claim path whenever no ready LIFO job exists in the queue. Both ungrouped
and grouped PostgreSQL claims also enforce stateless `PullFilterOptions`
(`minWaitMs`, `minWaiting`, and capability `tags` on schema v26): `claims.ts`
acquires the exclusive `FOR UPDATE` queue-state lock and runs a bounded
`LIMIT $minWaiting` (`COUNT(*)::bigint`, filtered by `job.tags @> $pullTags`
when `tags` is active via `claimReadiness.ts`) ready non-expired count check
before candidate selection when `minWaiting > 0` so concurrent pulls serialize
cleanly without over-draining below the threshold, ungrouped selection filters
`job.run_at <= now - minWaitMs` (and `job.tags @> $pullTags` via
`claimSelectionTags.ts` when `tags` is set), and grouped selection computes
per-group `MAX(run_at) OVER (...)` and `BOOL_AND(tags_match) OVER (...)` prefix
watermarks so a young or tag-mismatched head job blocks later jobs in the same
group while allowing eligible groups to be claimed. Completed-row
and unpinned completion-result caches in `PostgresQueueSnapshot` (`snapshot.ts`,
`snapshotBytes.ts`, `batchSnapshot.ts`), `loadAllPostgresJobs`, `loadQueuePostgresJobs`,
`loadPostgresCompletionResults`, and `assertPostgresSnapshotBudget` are bounded
by both count (`maxCompletedJobs` / `maxJobResults`) and payload bytes
(`maxCompletedPayloadBytes = min(16 MiB, floor(maxSnapshotPayloadBytes / 4))`)
while keeping per-queue completed totals exact via `evictedCompleted` and
`completedCount`. `BoundedResultCache` (`this.results`) is the sole owner of
completion results in `PostgresQueueSnapshot`: `put()` strips `result`
(`stripSnapshotResult`, without mutating caller rows) before inserting into
`this.jobs`, `estimateStoredJobBytes()` budgets only row overhead plus
`job.data`, `buildClaimedSnapshotRow()` and `buildAppliedEventRow()` never carry
stale `current?.result`, `apply()` routes results through `put()` once
(preserving existing cached results on completed events without an own `result`
field), and `hydrate(rows, completedCountsByQueue, results)` / `replaceQueue()`
skip `row.result` via `put(row, true)` whenever authoritative completion rows
are provided so older completed rows never churn `BoundedResultCache` and each
result is walked once. In the same repeatable-read snapshot transactions,
`loadPostgresManagerSnapshot` and `loadPostgresQueueReadModel` (`readModels.ts`)
call `loadAllPostgresJobs(..., false)` and `loadQueuePostgresJobs(..., false)`
(`queries.ts`) so completed retention budgets only `octet_length(payload)` and
projects `NULL::bytea AS result` instead of transferring `bunqueue_jobs.result`
twice alongside `bunqueue_completions`. `decodePostgresJob()` and
`decodePostgresEvent()` (`codec.ts`) rebind `dlqEntry.job` to the shared
normalized `job` reference (when the IDs match) so DLQ entries do not retain a
second deep copy of `job.data`. During graceful broker shutdown (`bootstrap.ts`,
`shutdownCoordinator.ts`, `queries.ts`, `leaseRenewal.ts`, `leaseRelease.ts`),
`beginDrain()` prevents heartbeats on open sockets from stealing `lease_broker_id`
onto the draining broker, `countOwnedActiveLeases()` drains only this broker
session's active leases via `bunqueue_jobs_broker_session_lease_idx`, and
`releasePostgresBrokerLeases()` preserves actively renewed unexpired leases
(`lease_renewals > 0 AND lease_until > now`) after graceful drain so live workers
finish cleanly via surviving brokers. `PostgresQueueManagerState` (`state.ts`,
`batchSnapshot.ts`, `terminalDelivery.ts`, `operations.ts`, `control.ts`,
`services.ts`) also calls `detachClientJob` whenever a job's lease token is
forgotten, terminals commit, or projections/queue reloads report the job
inactive, forgets every snapshot job's lease token via `forgetToken()` before
synchronous `obliterate()` removes rows, skips allocating empty 0-lease
`clientReleaseSessions` entries in `getClientReleaseSession()`, prunes idle
`clientReleaseSessions` (`inFlight === null`) past
`max(lockTimeoutMs * 2, 120_000)` ms (`CLIENT_RELEASE_SESSION_MIN_TTL_MS`) or
above `10_000` sessions (`MAX_CLIENT_RELEASE_SESSIONS`) via
`pruneClientReleaseSessions()`, cleans up idle release sessions in
`forceReleaseClientJobs()`'s `.finally()` and synchronous `enqueueWrite` error
paths (`clearIdleReleaseSession()`), clears `clientReleaseSessions` in
`shutdownPostgres()` (`operations.ts:10-29,202-268`), and hooks
`WorkerManager.onRemove()` (`workerManager.ts`) to clean `workerRegistrationSeq`
on explicit unregister, client disconnect, and stale-worker sweeps, preventing
unbounded broker-memory retention across pooled connections, ephemeral queues,
and multiple brokers.

The v17 migration upgrades the shared commit sequencer to the same
domain-separated lock encoding as runtime writers. The additive v16 migration
adds broker-session fencing to broker, lease, and
worker rows. The v15 migration backfills durable queue identity; the prior v14
migration adds queue/recent completion indexes, and the v13 journal migration
still upgrades v12 in place. Initialization rejects a
newer recorded version and verifies every correctness-critical journal table,
column, index, function, and enabled trigger before taking the fast path;
detected drift is repaired under the same advisory lock. Verification compares
sequence type and settings, column types/defaults/nullability, ordered index
keys and predicates, trigger transition-table bindings, and normalized function
bodies. The guard also verifies that `bunqueue_jobs_live_unique_key_idx` is a
valid, ready, non-expression, three-column `btree` with the exact live-state
predicate and unique enforcement. Same-name semantic drift is repaired by a
transactional drop/recreate at the end of the migration. If live duplicate keys
already exist, unique-index creation fails closed: the transaction restores the
previous index and data, records no new migration, and startup remains blocked
until an operator resolves the inconsistency. An unchanged schema keeps the
no-DDL path and preserves existing index object IDs. The v19 group fingerprint
adds the exact `BIGINT CACHE 1` admission sequence, `group_order`, every group-
state column/default/nullability rule, the semantic three-column primary key,
and both group indexes to this fast-path decision. The v21 retention guard also
requires canonical immediate primary-key constraints rather than merely
same-name unique indexes. If retention state or delta rows are malformed, the
initializer locks event writes and reconstructs these derived tables from the
authoritative journal in the same transaction before restoring their triggers.
Same-name but wrong-type, wrong-order, wrong-predicate, or wrong-cache objects
therefore cannot pass because the recorded version is already current.

Schema migration uses a fail-closed expand-and-contract boundary enforced by
`evaluatePostgresSchemaCompatibility()` (`schemaCompatibility.ts`) via the
`min_compatible_version INTEGER` column on `bunqueue_schema_migrations`
(`POSTGRES_MIN_COMPATIBLE_SCHEMA_VERSION = 28` for v28; upgrading from v22 to
v23-v28 is a fail-closed breaking bump requiring drained `strategy: Recreate` so
v22 eager `buckets -> event-commit` locks cannot mix with v23+ deferred
`event-commit -> buckets` locks). Existing current-version databases
that lack `min_compatible_version` and pass catalog verification backfill only
the `bunqueue_schema_migrations` column via `backfillMinCompatibleVersionColumn()`
without running `POSTGRES_SCHEMA` or acquiring `ACCESS EXCLUSIVE` locks on live
job/event tables. When every newer recorded row explicitly records
`1 <= min_compatible_version <= vN` (an additive expand migration), `vN` brokers
verify every required `vN` catalog object (never executing `vN` DDL over `vN+1`)
and join cleanly so Kubernetes `RollingUpdate` mixed-version fleets work with
zero downtime (`test/postgres-mixed-version-rolling-upgrade.test.ts`). Whenever
any newer migration is breaking (`min_compatible_version > vN`, `<= 0`, or
`NULL`) or alters a required `vN` object, initialization fails closed and rejects
the older binary; for breaking schema bumps, follow the coordinated procedure:
verify backup/PITR, drain and stop old brokers (`strategy: Recreate`), start and
verify one new broker, then start the remaining brokers at the same version.
Rollback across a breaking bump means roll-forward or a coordinated PITR restore
of the pre-upgrade database alongside the older binaries.

The primary client/runtime pair is Bun 1.4.5 (`>=1.4.0` supported) with its built-in `SQL` API and
PostgreSQL 19.0; the same integration suite also validates PostgreSQL 17 and
18.6. PostgreSQL 15 and 16 are no longer tested, and the minimum supported version is 17.
Nothing in the broker runtime reads the server version or rejects PostgreSQL 16
(`bunqueue doctor --pg` warns below 17), and the engine has no code path that depends
on the server major: an existing PostgreSQL 16 deployment keeps running as before,
without CI coverage.
There is no additional JavaScript PostgreSQL SDK: tagged
templates, binary protocol, prepared statements, connection pooling,
transaction-reserved connections, and the dedicated reconnecting LISTEN
connection come from Bun itself. Queue mutations remain set-based when one SQL
statement can express them; dependent read-modify-write steps stay inside
`SQL.begin()` so automatic rollback preserves atomicity. PostgreSQL 18 AIO is a
server setting mainly relevant to scans and maintenance, so bunqueue does not
override it or other cluster-wide durability settings.
Each pooled connection receives PostgreSQL-native `application_name`,
`statement_timeout`, `lock_timeout`, and
`idle_in_transaction_session_timeout` startup parameters through Bun's
`connection` option. A blocked query therefore fails within an operator-visible
deadline and the same pool remains usable after the blocker ends.
Core admission, claim, ACK, ACKB, and FAIL transactions replay the complete
callback at most once, with jitter, only for PostgreSQL SQLSTATE `40001`,
`40P01`, or `55P03`, which guarantee rollback. Connection failures, constraint
errors, statement cancellation, and message-only matches are never replayed
because their commit outcome or repeatability is not safe to infer. Admission
uses a fresh job/timeline copy for every attempt.
The Bun SQL pool uses a 10-second connection timeout, a 30-second idle timeout,
and a 3,600-second maximum connection lifetime. These fixed lifecycle guards are
not public configuration fields.

The storage choice is entirely server-side. TypeScript, Python, Go, and Rust
clients continue to use the same TCP protocol and require no database
driver or PostgreSQL credentials. CI and the isolated SDK gate run all 18 shared
conformance checks for every official SDK against both the unchanged SQLite
backend and PostgreSQL 18.6. Each PostgreSQL run receives an isolated namespace,
and the harness strips storage/auth variables from each driver, proves broker
exit, and only then removes its rows.

### Manager adapter

`PostgresQueueManager` subclasses the normal manager surface so the unchanged TCP
and HTTP transports can use it. Database mutations are asynchronous and
authoritative. Its constructor contract is isolated in
[`postgres-queue-manager/config.ts`](../../src/application/postgres-queue-manager/config.ts)
so lifecycle collaborators can be assembled with fakes without growing the
mutable manager state. A local snapshot serves synchronous compatibility reads
and is refreshed from durable events; point reads and handler paths that require
current distributed state use the durable methods exposed by the PostgreSQL
manager.
That includes `IsPaused`: after `Pause` or `Resume` returns, the TCP handler
reads `queue_state` from PostgreSQL instead of consulting the eventually
consistent compatibility snapshot. This provides read-your-write behavior to
all network SDKs even when the local broker is concurrently replaying its own
notification. Memory and SQLite retain the original synchronous lookup.
The snapshot is eventually consistent, including for the broker's own writes,
with one guarantee added for issue
[#158](https://github.com/egeominotti/bunqueue/issues/158). A full-queue
refresh installs the `REPEATABLE READ` read model it loaded when it started, so
one that started before the broker's own commit (for example a terminal
`fail()`) could land afterwards and briefly report the job `active` again and
missing from the broker's own DLQ. After each own commit, and before the change
is installed locally, the broker records the changed job for every refresh of
the affected queue still loading, as it does for each received event. That
refresh installs everything else and leaves the job's local state alone,
whichever path then installs the change: the post-commit reload, a direct read,
or a background retry. A queue-wide own commit (a drain, for example) records
nothing: it journals at least one event, so the operation's own post-commit
refresh has a higher journal horizon than any refresh that loaded without it, and
such an older refresh is dropped if it finishes later
([#161](https://github.com/egeominotti/bunqueue/issues/161)). The event stream
notes below list the writes this covers and the exceptions.
TCP `GetResult` and both branches of `WaitJob` use an asynchronous result port.
The PostgreSQL implementation reads the indexed completion record directly,
while memory and SQLite delegate to their existing synchronous result lookup.
A `WaitJob` hold waits through `QueueManager.waitForJobResult`; on memory and
SQLite it answers with the result carried by the waking `completed` event (a
job removed on completion keeps no result to read), while the PostgreSQL
manager delegates to `waitForPostgresJobCompletion` (`waitCompletion.ts`), which
honors the optional `AbortSignal` to unblock cancelled callers promptly and
re-checks authoritative completion records after every `completed` event.
WaitJob on the ID of a completed job removed by `Cancel` finds no row but finds
the tombstone, so it answers `completed: true` with no result (memory and SQLite
answer `Job not found`). When a `completed` event arrives without a durable
completion record, `waitCompletion.ts` also checks authoritative `getJobState`
and ignores the event if the job is still in a live unfinished state
(`waiting`/`prioritized`/`delayed`/`waiting-children`/`active`), preventing a
delayed earlier-generation `completed` event from falsely resolving a retried
or reused generation. This preserves the issue #162 `Cancel` contract
(`test/postgres-waitjob-cancel-stale-result.test.ts`).
For a live PostgreSQL wait, the manager registers its cancellable event waiter
before rechecking the completion table. This prevents both a result-cache race
after a remote broker completes the job and the check-before-subscribe gap; the
waiter is cancelled immediately when the durable recheck already finds the
completion.
Queue refresh, terminal retry, removal, and custom-ID generation reuse clear an
obsolete cached completion result before a non-completed generation becomes
visible.
Dependency-free `PUSHB` validation bypasses the compatibility job/completion
views entirely. Batches with external dependencies issue only the existing
set-based PostgreSQL existence probe; memory and SQLite retain their local
membership validation. Dashboard count, per-queue stats, and queue-summary
reads aggregate the PostgreSQL compatibility snapshot once per response instead
of rescanning all jobs once for every queue.
Events observed during initial snapshot loading are captured by a dedicated
256-event accumulator and replayed after hydration. Manager hydration reads
jobs, completion results, crons, queue policies, and lifetime metrics from one
`REPEATABLE READ READ ONLY` snapshot. If the accumulator overflows, the partial
capture is discarded and hydration retries once from durable state; a second
overflow cannot starve readiness because every affected queue retains one dirty
marker for authoritative projection repair. Terminal lifetime counters are
finalized under the journal's namespace commit lock. The finalizer records the
durable `commit_seq` baseline before detaching the startup buffer, so a
pre-fence event delivered late is ignored and a post-fence commit is counted
exactly once. Queue refreshes likewise read jobs, results, existence, policy,
and the journal horizon from one MVCC snapshot.

Before decoding a manager or queue read model, `snapshotBudget.ts` weighs the
exact rows visible to that same `REPEATABLE READ` transaction. It sums job
payload, DLQ, and retry bytes from `bunqueue_jobs` once and completion result
bytes once from `bunqueue_completions` (`selected_completions`), plus cron and
queue-policy payloads, without double-counting `bunqueue_jobs.result`. Exceeding
`maxSnapshotJobs` or `maxSnapshotPayloadBytes` rejects startup/refresh with an
explicit health error; no partial projection is installed and no data is
silently truncated. This is a fail-safe for the synchronous compatibility view,
not a retention policy for authoritative PostgreSQL rows.

After readiness, durable journal events never directly overwrite local job or
lease state. A coalescing projection scheduler reloads the current job and, for
removed rows, its completion tombstone. Per-job generations and a monotonic
queue-refresh `supersedeSeq` discard an older in-flight read or cross-broker
direct mutation ticket (even when the job's queue was initially absent locally)
whenever a direct local claim or authoritative queue refresh wins. An
authoritative queue refresh (`replacePostgresQueueSnapshot`) also supersedes
every older per-job projection for that queue immediately before installing its
MVCC snapshot and prunes stale entries from `activeTokens` for any job in that
queue that is no longer active or has rotated its lease token, so neither a
stale read nor a remote ACK can leave ghost snapshots or dead tokens behind. Completion projections obtain
their owning queue from the durable completion row rather than trusting an
optional request hint. Generation identities are unique for each flight and
their map entries are reclaimed as soon as refresh or local supersession
settles, so fencing metadata does not grow with historical job IDs.
A failed projection is reported through storage health and retried after
`postgresRetryDelayMs` (`pollIntervalMs`, capped at 1 s, on a `safeTimeout`),
while the already committed public operation keeps its database-defined success
result. A fresh request never waits behind a failed batch's retry timer: it runs
at once, and the failed requests ride along in the same batch, so one transient
failure cannot delay the projections of later events.
The failure is recorded under the per-job key `projection-refresh:<jobId>` and
every path that drops the pending retry must also settle that key. A successful
refresh clears it. So do the paths that install authoritative state themselves:
a consumed direct-mutation ticket (set-based lease renewal and batched
completion), a local claim, and an authoritative queue refresh that supersedes
the job. A cancelled or fenced-out ticket leaves the error visible because its
caller always follows with an authoritative repair refresh, and the newer
generation that fenced it reports its own outcome. A failed synchronous job read
(`getJob`, `getJobState`) still rejects, but it re-queues a background retry, so
readiness never stays degraded waiting for an unrelated later journal event.
Over TCP, `handleGetJob` (`src/infrastructure/server/handlers/query.ts:36-50`)
falls back to authoritative `await ctx.queueManager.getResultAsync(job.id)`
(`postgresStore.getResult`) when `state === 'completed'` and the local
`PostgresQueueSnapshot` result cache returns `undefined` (for example after
`BoundedResultCache` eviction or a superseded per-job refresh during queue
reload), and `Queue.getJob` / `Queue.getJobState` (`src/client/queue/operations/query.ts:129-178`)
propagate non-not-found server errors such as failover `Internal server error`
or `Not authenticated` instead of silently returning `null` or `'unknown'`.
Deferred compatibility writes
use a dedicated serial queue that retains up to 1,000 failures until an observed flush,
evicting the oldest retained failure above that cap to bound memory under sustained
outages without `drain()`. Deferred `drain` and
`obliterate` operations reconcile the local queue snapshot in `finally` even when
PostgreSQL rejects the write; `cancel` and `removeDlqJobDurable` supersede in-flight
per-job projection refreshes before removing snapshot entries; and `ack`, `fail`, and
active management transitions clear `activeTokens` only when the supplied token still
matches the current active token.
Concurrent flush callers at the same sequence share one checkpoint and observe
the same failure set; shutdown drains that queue and remains coalesced but
retryable. A failed authoritative queue refresh keeps its invalidation dirty and
retries with bounded exponential backoff (`queueRefreshes.ts`): the first wait is
`postgresRetryDelayMs` (`pollIntervalMs`, capped at 1 s), later waits double up
to 1 s, and a queue invalidated again while it loads waits the same capped delay
before reloading, so a stream of queue invalidations cannot run full loads back
to back. This prevents a
transient read error after journal pruning from leaving only the retained event
subset in the local snapshot. Per-queue refresh failures remain visible through
storage health until that queue succeeds. Every wait is a cancellable
`safeTimeout`, so shutdown ends a pending wait at once instead of sleeping out a
long poll interval, then awaits only the loads already running before closing the
pool.
Periodic maintenance is single-flight per subsystem, while unrelated subsystems
may proceed concurrently. Store shutdown closes timer admission and awaits every
admitted maintenance flight before releasing broker leases or the SQL pool.
Keyed post-commit maintenance serializes each subsystem and coalesces only work
that has not started. A late success or failure can neither overlap nor report
for a newer entry; current failures therefore remain visible and retryable
without an ABA generation race. Unrelated subsystems may still run in parallel.
A failed flight keeps a retry entry that only the shared retry timer starts,
`postgresRetryDelayMs` later (`pollIntervalMs`, capped at 1 s, so a long poll
interval cannot leave a repair pending for minutes);
new work for the same subsystem replaces the retry and runs at once. A failing
operation is therefore retried once per delay rather than back to back.
Shutdown closes maintenance admission before the SQL pool, skips work submitted
after that boundary, and drains stale in-flight outcomes without allowing them
to replace a newer generation. A dedicated
reentrant lifecycle gate rejects every new database-backed manager operation
once shutdown starts and drains operations admitted earlier through their final
database transition. Projection retries stop before this drain and any
already-running projection is awaited before the store closes, so a committed
admission, claim, mutation, or query cannot be
surfaced as a connection failure. An async scope can call another gated manager
method without deadlocking, but descendants that escape the admitted scope are
rejected after it settles. Claims hold admission only for each database attempt,
not for the surrounding long-poll wait, so an empty 60-second pull never delays
shutdown. Each wait lasts `min(remaining, pollIntervalMs)` on a `safeTimeout`
and ends early on a wake-up hint or abort. A cancelled pull (its client
disconnected, or the server started its shutdown drain) claims nothing, as in
the core engine: `claimUntil` checks the signal on entry and again inside the
admitted operation, right before each claim, so a cancellation that lands during
readiness, the deferred write flush or operation admission still claims nothing
(`test/postgres-drain-claim-guard.test.ts`, a stubbed test that needs no
database). Before, the loop made one claim attempt first. A claim already
running when the signal aborts completes and is delivered; the server's pull
handler holds a drained empty pull until its timeout. Disconnect release was already durable here: it rewrites the row
to `waiting`/`prioritized` with `started_at = NULL` and unchanged attempts, so a
restart agrees with the live broker. The manager's overrides apply
the base engine's argument rules (`src/domain/job/options.ts`), because they do not
call the base methods: `pull`/`pullBatch` and the locked variants treat NaN, non-number,
or `<= 0` waits as no wait and honour any positive wait including `Infinity` on direct
manager calls (`pullTimeoutArgument`; wire TCP/HTTP `PULL`/`PULLB` retain the 60 s cap
via `validatePullTimeout`), a `lockTtl` and every
`extendLock`/`renewJobLock` duration must be a finite number (`assertLockDuration`;
any sign, as on 2.9.10), and `changeDelay`/`moveToDelayed` take any finite delay
(`delayArgument`) and apply `now + max(0, delay)`, as this engine did on 2.9.10 (a
negative delay is "now"; the SQLite engine keeps the past run time). `push`/`pushBatch` store `normalizeJobInput`'s form
of the options, and the INTEGER `priority` column receives the priority within the
INTEGER range (`postgresPriorityColumn`; the payload keeps the exact value). The job
setters follow `src/domain/job/mutations.ts` in the same way: `updateProgress` stores
`normalizeProgress`'s value (never refused), `updateJobData` refuses only data that is
not JSON serializable (`validateUpdatedJobData`), `clearLogsDurable` applies
`keepLogsArgument` (refusing NaN or text), and `changePriority` applies
`priorityChange` (any finite priority, grouped jobs included, and a boolean
`lifo`) before it reports "not changed", as in the base engine. A direct caller
(the cloud adapter, an embedded manager) therefore gets the same error as a TCP
client, and nothing is claimed, renewed, delayed, reprioritized or stored. Synchronous compatibility
mutations acquire admission together with
their deferred SQL enqueue; after shutdown, disconnect cleanup may clear only
its local tracking state. The same gate (`PostgresOperationGate`, `operationGate.ts`) permits 16 active and 128 queued
PostgreSQL operations per priority lane by default (`normal` and `critical`).
Work-draining, lease-preserving, and active-job operations (`ack`, `ackBatch`,
`ackBatchWithResults`, `fail`, `failWithReason`, `extendLock`, `heartbeatDurable`,
`heartbeatBatchDurable`, `updateProgress`, `moveToDelayed`, `moveActiveToWait`,
`moveToWaitingChildren`, `discard`, `releaseClientJobs`, `unregisterWorkerDurable`,
`heartbeatWorkerDurable`, and `addLogDurable`, plus `handleMoveToWait` trying
active-only `moveActiveToWait` (`onlyActive: true` in `changePostgresDelay`,
matching SQLite so stale tokens never mutate already-`waiting` or `delayed` rows)
first when a lease token is supplied) enter the `critical`
lane (`criticalQueued`), which is bounded independently at `maxQueuedOperations`
and always dequeued before `queued` (`normal` intake/query traffic). Saturation
of normal intake therefore sheds new pushes/pulls/queries without starving or
rejecting active job settlement and lease renewals, while both lanes remain
strictly bounded during a real database outage and drain cleanly on
`closeAndDrain()`; nested work retains its admitted scope and cannot deadlock
behind its own capacity slot. `PostgresOperationGate.run()` also accepts an
optional `AbortSignal` that rejects pre-aborted callers immediately, ejects
aborted queued waiters (releasing capacity and resolving pending drains without
invoking their callbacks), and re-checks abort state before invoking work after
dequeue. `handlePush`, `handlePushBatch`, and `handlePushFlow`
(`src/infrastructure/server/handlers/{core,flow}.ts`, shared by TCP, HTTP, and
WebSocket routes via `ctx.connectionSignal`) reject pre-aborted callers
immediately (before `validatePushDependencies`/`validatePushBatchJobs`) and
forward `ctx.connectionSignal` through `PostgresQueueManagerDelivery` (`push`,
`pushBatch`, `pushFlow`), `PostgresAdmissionStore` (`insert`, `insertMany`,
`insertFlow`), `admitPostgresJob` / `admitPostgresJobsBatch`, and
`runPostgresTransactionWithRetry`. Abort state is checked after `postgresReady`
and `postgresStore.now()`, before `ctx.sql.begin`, inside `BEGIN` right before
invoking the transaction callback, after `databaseNow(tx)` and admission lock
acquisition before mutating any rows, per 1,000-row chunk in `insertRows`,
immediately after `operation(tx)` before `ctx.sql.begin` commits (so any abort
mid-transaction rolls back cleanly instead of issuing `COMMIT`), and
before/during transaction retry backoff sleep (with exponential base backoff
capped at `1,000 ms`, jittered up to `2,000 ms`), preventing TCP clients shed by
`storageGuard.ts` during a PostgreSQL partition from admitting ghost jobs once
the partition heals.
Startup hydration and every accepted deferred write
are drained before the pool closes. Completion retention is
reconciled at startup and periodically. DLQ maintenance likewise performs a
set-based overage scan, re-reads each current policy under a queue-state share
lock, and safely repairs interrupted retention across concurrent brokers.
DLQ auto-retry separately discovers the bounded failed-consumer set before it
takes locks, then acquires queue-policy rows, the sorted union of consumer and
dependency identities, and failed rows in that order. It revalidates current
edges, database time, policy, and retry eligibility after all waits. A custom-ID
dependency reused concurrently therefore either remains protected by its old
completion proof or makes the consumer `waiting-children`; stale evidence can
never make the consumer runnable. Four concurrent maintenance brokers converge
to one retry and one event.
The base memory/SQLite maintenance timers are stopped immediately; only the
PostgreSQL runtime owns lease recovery, DLQ, cron, broker, and worker maintenance
for this manager.

Client disconnect release is a retryable generation session. It snapshots each
`(jobId, token)` once, removes an item only after PostgreSQL has returned a
definitive result, and preserves both pending entries and the cumulative release
count across transport retries. Concurrent callers share the same in-flight
session. A transient failure therefore cannot turn the next retry into a false
zero-success response or orphan the remaining active jobs.

Cloud commands and snapshots use a second Strategy/Registry boundary under
`infrastructure/cloud/queueAdapter/`. The PostgreSQL Strategy never falls back
to synchronous compatibility reads for shared data. Its snapshot read model
loads bounded jobs, queue configuration/counts, lifetime terminal totals,
results, logs, workers, crons, and active leases inside one
`REPEATABLE READ READ ONLY` transaction. Webhooks and process telemetry remain
broker-local by definition.
Cloud job pages use the local manager's half-open `[start, end)` contract for
both engines; the command boundary normalizes finite non-negative `offset` and
`limit` values without changing SQLite query semantics. PostgreSQL storage and
endpoint diagnostics remain in local logs, while both normal command failures
and `snapshot:get` responses apply the shared server sanitizer before leaving
the process.

Process shutdown is coordinated outside the storage engine. The first signal
owns a memoized cleanup task; later signals share it. Timers and listeners stop
before the active-job drain, the shutdown event precedes the bounded final Cloud
flush, and storage closes last. A transient storage rejection is retried once;
permanent failure exits non-zero instead of recursively entering the
`unhandledRejection` handler and stranding the broker.

The handler routers accept `Response | Promise<Response>` where a PostgreSQL
operation needs I/O. SQLite handler calls remain synchronous, preserving the
existing behavior and latency boundary. Worker/cron views used by
`DashboardOverview`, the HTTP dashboard, `GET /queues/:queue/workers`, and the
periodic WebSocket/SSE stats snapshot use the durable registries in PostgreSQL
mode; a broker therefore reports registrations created through another broker
instead of its process-local compatibility maps.

Progress mutation has the same omission contract as SQLite: the PostgreSQL row
is locked, a supplied string replaces `progressMessage`, and an omitted
`message` preserves the prior value. Progress, the effective message, heartbeat,
payload, and outbox event commit in the same transaction. The SQLite mutation
path is unchanged.

## Transaction and ordering model

### Admission

Admission runs in one transaction. It uses namespace-scoped advisory transaction
locks for custom IDs and unique keys, row-locks an existing generation, verifies
dependency and parent ownership, retires a replaceable terminal generation, and
inserts the job, dependencies, and durable event atomically. TTL-based unique-key
expiry uses the PostgreSQL clock. Dependency-completion locks are acquired in
canonical ID order before evidence is read or an edge is inserted. The server
performs a set-based authoritative dependency preflight so event-stream lag on
the receiving broker cannot reject a parent committed elsewhere. Existence is
asserted again inside the admission transaction under those locks; if a parent
was removed after preflight, the transaction rolls back instead of publishing
an orphan `waiting-children` job. Bulk and flow admission pre-lock the complete
union with one set-based statement and defer the final existence assertion until
all planned rows are visible in the transaction, preserving reverse-order
same-batch parents while rejecting a planned parent that deduplicates to another
ID. A child completion and a concurrent new consumer therefore have only two
legal outcomes: the edge is visible to that completion, or admission observes
its committed proof.
Single and bulk admission also acquire the complete union of custom-ID and
deduplication advisory keys in one canonical set-based order. A reversed batch
therefore cannot form a primary-key or unique-index deadlock with another batch
or a simultaneous single admission.
Before those identity locks, single, serial-batch, set-based batch, flow, and
cron admission acquire shared transaction-scoped queue-lifecycle advisory locks
in canonical queue order. Ordinary producers remain mutually concurrent. A
queue registry row is inserted only after a generation was actually inserted,
so a duplicate custom ID cannot create a phantom queue. Schema v15 backfills the
registry from existing job rows.
Single and serial-batch admission resolve live-ID and unique-key outcomes before
retiring the requested generation. Returning another deduplication owner leaves
the candidate's completion-only proof or retained terminal row byte-for-byte
intact. Once the exact candidate is committed to insertion, retirement may
exclude only consumers actually inserted earlier by the same transaction;
pre-existing consumers still reject reuse. After every serial decision, one
set reconciliation derives each surviving inserted row from final completion
evidence. It can promote or demote reverse-order consumers, replaces only their
initial timeline state, and patches the payload of the already-recorded
`pushed` event in place. Event IDs and causal `pushed`/`removed` order never
change. Validated flows still retire their all-or-nothing planned set before
insertion because flow inputs do not deduplicate and any rejection rolls the
transaction back. A deduplication replacement that discovers a different owner
uses a non-blocking dependency-identity probe; if another admission owns that
identity, replacement returns the existing generation as a duplicate.

Bulk admission uses one transaction and therefore publishes all accepted jobs or
none. Independent jobs without dependencies or parents use chunked multi-row
inserts plus one set-based event write. This fast path includes new custom IDs
and deduplication keys, including their TTL metadata. Any primary-key or live
unique-key conflict makes the inserted-row count incomplete before completion
retirement, rolls the complete attempt back, and retries through the normal
serial admission rules. The retry
preserves custom-ID generation reuse and deduplication reject/extend/replace
semantics without partial rows, duplicate timeline entries, or duplicate events.
Duplicate input IDs, dependencies, and parent links use the serial path directly.
Flow admission validates the complete graph before writing it. After acquiring
the complete queue, dependency, parent, and admission lock plan, it samples one
post-lock database timestamp and does not reacquire those per job. Completion
generations are retired once for the full planned set, queue identities are
registered once, and all ordered `pushed` records use the set-based event writer
with retention and wakeups amortized per queue. The graph remains one
all-or-nothing transaction; a retry recreates every job and timeline before the
batched durable writes.

After a batch commits, the manager fetches only the distinct affected job IDs in
one set query and merges those authoritative rows into its compatibility
snapshot. It does not reload, sort, and decode every earlier job in the queue.
An in-flight per-ID watch skips a query row when a newer event for that exact job
has already updated or removed it; unrelated or already-committed local events do
not restart the database read. This keeps repeated fixed-size pushes linear in
total admitted jobs while remote events remain the source of cross-broker
snapshot updates.

### Claims

A claim first ensures that the queue has a durable `bunqueue_queue_state` row.
The transaction then takes `FOR SHARE` when pause/rate/concurrency policy is at
its default and no grouped claim is requested, allowing independent ungrouped
claimers to run concurrently while still blocking a policy update until their
transactions finish. A configured rate or concurrency limit, or any grouped
claim (`includeGroups`), takes `FOR UPDATE`, preserving exact shared capacity,
group concurrency/rate windows, and round-robin cursor accounting. Paused queues
can be rejected under the shared lock.

Within that lock, a claim:

1. refreshes normalized rate-limit state using database time (invalid or
   non-positive duration means the default one-second window; invalid or
   non-positive TTL means no automatic expiry);
2. expires pending TTL jobs and promotes resolved dependencies;
3. calculates rate/concurrency capacity only when the corresponding policy is
   configured, counting all `active` rows (including expired leases not yet
   swept by `recoverExpiredPostgresLeases`, matching `getCounts().active`,
   `getGroupActiveCount()`, and SQLite/in-memory slot ownership so waiting
   siblings cannot leapfrog an unrecovered head job);
4. serves ungrouped candidates first, then uses the grouped query path to take
   FIFO positions round-robin across groups;
5. locks a narrow ID/order tuple with `FOR UPDATE SKIP LOCKED` before applying
   the batch limit, then fetches payloads only for locked IDs; and
6. writes payloads, opaque tokens, owner, broker ID, lease deadlines, and pulled
   events with set-based statements before commit. During claim preparation
   (`claimBatch.ts`), `job.processedBy` is stamped (when resolved, or cleared on
   anonymous lockless re-claim) and recorded as `worker` on the active
   `JobTimelineEntry` inside the existing `payload_base64` update, requiring
   zero PostgreSQL schema migration (`POSTGRES_SCHEMA_VERSION` stays `27`).
   `PostgresQueueManagerDelivery` resolves `processedBy` via
   `resolveProcessedBy(owner, workerName)` on locked pulls
   (`pullWithLock` / `pullBatchWithLock`), where the `workerManager.get(owner)?.name`
   fallback when `workerName` is omitted is broker-local (a legacy client
   registered on Broker A pulling without `workerName` from Broker B falls back
   to `owner`, while stateless `workerName` on `PULL`/`PULLB` is authoritative
   cross-broker), and passes only `normalizeWorkerName(workerName)` on lockless
   `pull` / `pullBatch` so anonymous lockless claims never leak the internal
   `brokerId` into `job.processedBy`.

Ungrouped candidate ordering remains deterministic: higher priority first, then
the LIFO partition, then FIFO by ready time and ID. Grouped jobs use ascending
BullMQ Pro priority followed by durable `(run_at, group_order, id)` FIFO ties
within each group and round-robin by durable
`last_served`; ungrouped work has
precedence. Group concurrency is unlimited unless the Worker supplies a
`group.concurrency` default, and fixed-window group limiting is disabled unless
it supplies `group.limit`. Stored group-specific values override only those
enabled defaults. A grouped claim takes the exclusive queue-state row,
calculates active rows (`state = 'active'`) and remaining fixed-window budget, fences candidates
with `FOR UPDATE SKIP LOCKED`, then advances `group_sequence`, every selected
group's `last_served`, and rate counts in the same transaction as the leases and
events. Rechecking eligibility on the locked row prevents double delivery.
`PostgresQueueManagerOperations.moveActiveToWait` calls `changeDelay` with
`{ preserveEarlierRunAt: true }` so `changePostgresDelay` keeps
`preserveReadyRunAt(stored.job.runAt, Math.min(runAt, now))` and resets
`lease_renewals = 0` when leaving `active`; aborted mid-`PULL`/`PULLB` returns,
unstarted `Worker.close()` releases, and manual active-to-wait moves therefore
preserve FIFO head order ahead of newer waiting siblings
(`test/repro-postgres-move-active-to-wait-fifo.test.ts`).

Every destructive command uses one shared protocol: discover candidate IDs
without row locks, acquire their dependency-completion advisory locks in sorted
order, lock candidate and live-consumer rows in sorted order, revalidate the
command predicate, and delete only producers whose consumers are also deleted
atomically. Single-job cancel/remove/DLQ removal returns `false` for a protected
producer; for `Cancel` of a pending producer that a live job depends on (memory and
SQLite remove it), `cancelWithOutcome` reads the unchanged pending state, retries
once, sees the same state and answers `Job cannot be cancelled: not in queue
(current state: waiting)` (or the producer's other pending state), so `removeAsync()` and
`job.remove()` reject with it (`test/postgres-cancel-outcome.test.ts`);
clean, TTL, drain, DLQ limit, and DLQ expiry skip protected rows;
cancel of a completed row (issue #155) needs no protection check, because its
consumers resolve from the completion tombstone it keeps: under the same locks it
deletes the row, its logs and dependency edges and clears the tombstone's result
(`NULL`, read back as `undefined` by every completion read, and skipped by
`getChildrenValues`), leaving payload-free dependency evidence with the original
completion time, the end state of a removeOnComplete completion without its
result. Its `removed` event carries no job, only the ID, queue, `state:
'completed'` and `removed: true`, so the removal writes no new copy of the
payload; every consumer (snapshot `apply`, which drops the job by ID, terminal
metrics, the `EventsManager` broadcast and therefore telemetry and Cloud) needs
nothing more, and a non-null state keeps it from invalidating the whole queue.
Events recorded before the removal (`pushed`, the `completed` event with the
return value) stay in `bunqueue_events` until its retention trims them, as for a
removeOnComplete job. An active or failed row is still refused;
`obliterate` rejects the transaction if another queue still has a live consumer.
DLQ limit/expiry deletion runs as its own canonical transaction after the
terminal transition commits, avoiding a row-lock-to-advisory-lock inversion.
`obliterate` first acquires the matching exclusive queue-lifecycle advisory
lock, then ensures and locks the queue-state sentinel, discovers candidates
inside that same transaction, and only then takes dependency identities and job
rows. Admissions committed before the exclusive lock are removed; admissions
that begin afterward wait and survive. This order also prevents the inverse
queue-state/job wait cycle.

`removeUnprocessedChildren` has a focused transaction script in
[`removeUnprocessedChildren.ts`](../../src/infrastructure/persistence/postgres/removeUnprocessedChildren.ts).
It discovers direct waiting, prioritized, delayed, and waiting-children
candidates, then locks their sorted dependency identities, the flow parent, all
candidate rows, and every live consumer before revalidation. A fixed-point pass
protects a candidate required by any surviving external consumer and propagates
that protection through candidate-to-candidate dependencies. The same
transaction deletes only the safe pending generations, detaches protected shared
children, removes the current parent's dependency edges, updates the parent once,
and emits the exact durable event batch. Active and terminal children retain
their state, lease token, result, completion proof, and DLQ data. Repeating the
command is therefore idempotent, and another broker cannot observe an orphaned
consumer between detach and deletion.

### Completion, failure, and fencing

ACK, FAIL, lease renewal, delay changes, and active-job removal lock the job row
and validate the exact lease token. ACK/FAIL is rejected after lease expiry or
when another broker has recovered the row. Completion results, retry/DLQ state,
flow failure propagation, repeat successor admission, metrics, and the event are
committed with the state transition. `dependencyPromotion.ts` first builds an
immutable completion-scoped lock plan. After completion evidence is persisted,
it promotes every newly ready parent with set-based payload, timeline, state,
version, and durable event writes in the same transaction. This applies to ACK,
ACKB, `removeOnComplete`, and multi-parent fan-in; pull-time promotion remains an
idempotent repair path rather than the normal visibility boundary.

Dynamic parent attachment, detach, terminal failure, and expired-lease recovery
share the child's dependency-completion advisory key. Once that key is held, the
transaction reads the current `parent_id`, acquires all flow-parent keys in
canonical order, and only then locks job rows. Attachment either commits before
that parent read and is included in failure propagation, or waits until the
terminal transition finishes; there is no unlocked child-to-parent TOCTOU path.

Flow failure policies climb a nested flow one level per transaction
([`flowFailurePropagation.ts`](../../src/infrastructure/persistence/postgres/flowFailurePropagation.ts)).
When a child's `failParentOnFailure` fails a parent that carries its own policy
and has a parent, the terminal transaction also commits that parent's record in
`bunqueue_flow_failures` toward the next parent; the record is pending while the
next parent's dependency edge on it exists. After commit, the same broker applies
it in a new transaction that takes the locks of a terminal child failure (the
failed parent's dependency-completion key, the next parent's flow key, then the
two rows), so no transaction acquires a higher level's keys while it holds a
lower level's keys and rows. Applying the record removes the edge or fails the
next parent, which may commit the record of the level above, and so on. Every
applier (the committing broker, a retry of its post-commit work, or the recovery
sweep of any broker at startup and on each lease-recovery tick) serializes on the
dependency-completion key and revalidates the record, the edge, the failed row and
the parent state, so a level is applied exactly once and a crash between two
levels is finished by the next sweep. A parent without a policy or without a
parent writes no record and keeps the previous writes and events.

The record is written only while that edge exists (one `INSERT ... SELECT ...
WHERE EXISTS` in the same transaction, no extra lock), so a parent that a
sibling already failed gets no record. A sibling that fails or releases the next
parent concurrently (its own transaction holds the next parent's flow key, which
the lower level does not) can still win the race: a record whose edge is gone and
whose parent is `failed`, `completed` or missing is dropped by the applier or by
the sweep, because the parent's failure, completion or removal already removed
every value really applied to it (a sibling's `continueParentOnFailure` can
release the parent, which then runs and completes before the lower level's
record commits). This
ordering differs from SQLite, which applies the levels under one in-process flow:
in PostgreSQL a sibling's `failParentOnFailure` or `continueParentOnFailure` that
commits between "mid failed" and the next-level apply wins, and mid's `fail`
record is then dropped (the next parent is already failed or running); an
`ignore`/`continue` record that loses to a sibling's `continueParentOnFailure`
stays as a recorded failure value of the released parent, as a direct
application to a still-linkable parent would store it.

The sweep reads candidates (pending or orphaned) with a keyset on
`(created_at, parent_id, child_id)`, 100 per page and at most 10 pages per run
(startup or one lease-recovery tick), so neither a tick nor broker readiness
waits on a whole backlog. Each broker keeps its keyset cursor in memory: the
next run continues after the last record read, and past the end it wraps to the
oldest record and stops at its own starting point, so every record, including
one older than the cursor, is reached within about ⌈candidates / 1,000⌉ + 1
runs. With the default 30 s lease a run happens every 15 s, so one broker drains
a crash backlog of 100,000 pending records in about 25 minutes (every live
broker sweeps in parallel); normal operation leaves few or none. Each record is
applied on its own, so records that keep failing cannot starve newer ones. A restarted broker starts from the oldest record. Failures are logged
once and reported to the `flow-failure-recovery` maintenance health entry as one
`AggregateError` that names the first failing parent/child pair and its cause; a
startup sweep failure is reported, not fatal.

Each broker process also repairs parents that older versions left stuck
([`flowFailureRepair.ts`](../../src/infrastructure/persistence/postgres/flowFailureRepair.ts),
[`flowFailureRepairEdges.ts`](../../src/infrastructure/persistence/postgres/flowFailureRepairEdges.ts),
rule in [Flow Producer](./flow-producer.md#startup-repair-of-parents-stuck-by-older-versions)):
a `waiting-children` parent with an edge on a `failed` child linked to it, with a
policy and no `bunqueue_flow_failures` record. It makes one full pass over
`bunqueue_dependencies` in primary-key order `(job_id, dependency_id)`, from the
first edge to the last, in slices of at most 10 pages of 100 edges: one slice at
startup before the recovery sweep (so a small table is repaired before the broker
is ready), then the rest on the `flow-failure-repair` maintenance flight, driven by
`PostgresFlowFailureMaintenance`
([`flowFailureMaintenance.ts`](../../src/infrastructure/persistence/postgres/flowFailureMaintenance.ts)).
That loop arms one timer at a time: each slice starts
`POSTGRES_FLOW_FAILURE_REPAIR_SLICE_MS` (250 ms) after the previous one finished,
or when a retry is due. The work per slice is bounded by edges read, not by
matches found:

```sql
WITH edge AS MATERIALIZED (
  SELECT job_id, dependency_id FROM bunqueue_dependencies
  WHERE namespace = $ns AND (job_id, dependency_id) > ($after_parent, $after_child)
  ORDER BY job_id, dependency_id LIMIT 100
)
SELECT edge.job_id AS parent_id, edge.dependency_id AS child_id,
  (parent.id IS NOT NULL AND child.id IS NOT NULL AND NOT EXISTS (
    SELECT 1 FROM bunqueue_flow_failures f
    WHERE f.namespace = $ns AND f.parent_id = edge.job_id
      AND f.child_id = edge.dependency_id)) AS candidate
FROM edge
LEFT JOIN bunqueue_jobs parent ON parent.namespace = $ns AND parent.id = edge.job_id
  AND parent.state = 'waiting-children'
LEFT JOIN bunqueue_jobs child ON child.namespace = $ns AND child.id = edge.dependency_id
  AND child.state = 'failed' AND child.parent_id = edge.job_id
  AND child.failure_reason IS NOT NULL
  AND (child.failure_reason <> 'unknown' OR child.error LIKE 'Child job %')
ORDER BY edge.job_id, edge.dependency_id
```

Candidates are read by primary key and filtered with the shared rule without
locks (the policy lives in the payload), so a child without a policy costs no
transaction. Each remaining match runs one transaction with the locks of a
terminal failure of that child (its dependency-completion key, its parent's flow
key, the child row, the parent row `FOR UPDATE`), re-checks the rule, the edge and
the absence of a record, and inserts the record with `ON CONFLICT DO NOTHING`.
Brokers that find the same edge serialize on those keys; the second sees the
record (or the applied result) and writes nothing. The record is then pending
(its edge exists) and the same broker applies it through the regular applier
after commit, exactly once across brokers; a crash before that leaves it to the
recovery sweep. Edge failures (a failed repair transaction, or a candidate row whose
payload cannot be decoded, so a bad row never stalls the pass on its page) are
collected per edge, logged once and reported as one `AggregateError` (to
`flow-failure-recovery` for the startup slice, to `flow-failure-repair`
afterwards), and a failed startup slice never skips the sweep. The error stays
recorded until a pass completes cleanly: every later slice of the failed pass,
the wait for the retry and every slice of the retry pass rethrow it, so the
`maintenance:flow-failure-repair` health entry is not cleared by a slice that
merely read no failing edge. A database error that interrupts a slice is kept the
same way and marks the pass as not clean. After a pass with errors the next pass
starts 60 s later, and the wait doubles after each further failed pass up to one
hour (`postgresFlowFailureRepairRetryMs`), so an edge that keeps failing costs at
most one full pass an hour per broker; a clean pass resets the backoff.

Coverage and cost. The pass keeps its position in memory and every broker process
starts a new pass at the first edge, so coverage does not depend on how long
earlier processes lived: any broker that stays up for one pass reads every edge.
About 4,000 edges/s per broker is a ceiling, reached only when slices take no
time: a pass takes ⌈edges / 1,000⌉ × (250 ms + slice duration), so at least
about 25 s for 100,000 edges and 4 minutes for 1,000,000. Slices never overlap
and never run back to back: a slice holds one pool connection while it runs (ten
primary-key range reads of 100 edges with two primary-key joins each, one read by
primary key of the candidate rows, and a short transaction per match), and the
next one waits 250 ms after it finished, however long it took. Every broker makes
its own pass: brokers starting together scan the same edges, which costs duplicate
reads but never a duplicate repair, so ten brokers restarting on a 1,000,000-edge
table each spend at least about 4 minutes of reads. A pass that ends without an
error stops the repair for that process: no timer stays armed, so the
steady-state cost is zero. Shutdown and a fenced broker session stop the loop
with the rest of the maintenance (`stopMaintenance`), and a slice that is running
then does not re-arm. That is safe because a stuck
parent comes only from an older version: in a rolling upgrade, a parent that an
older broker strands after a newer broker finished its pass is repaired by the
startup pass of the newer broker that replaces that older one. A pass with errors
starts over from the first edge after `POSTGRES_FLOW_FAILURE_REPAIR_RETRY_MS`
(60 s). The lease-recovery tick runs only the recovery sweep.

Mixed versions during a rolling upgrade: an older broker neither applies the next
level after commit nor runs the sweep, so a chain it fails stops at one level as
before. A mid-level parent that an older broker fails writes no record; the
repair pass of the newer broker that next starts writes it and finishes the chain. An older broker's
`getIgnoredChildrenFailures()` / `getFailedChildrenValues()` read has no edge
filter and can briefly report a pending `ignore`/`continue` record that a newer
broker committed. There is no schema change and no version bump.

A unique-ID `ACKB` locks rows in deterministic ID order, validates every lease
before the first write, and then persists completions, retained/deleted rows,
events, and queue metric additions with set-based statements. One invalid token
rolls back the complete batch. Duplicate IDs retain the public positional
semantics through the serial compatibility path. Repeat successors remain a
rare per-job step inside the same transaction. The manager applies returned
completion rows directly to its local snapshot; it does not reload the complete
queue after every ACK batch.

If the deferred event sequencer exceeds `lock_timeout`, PostgreSQL aborts the
transaction with `55P03`; the bounded core replay uses the same IDs and lease
tokens. Exhaustion returns the error with the job still active and no completion,
completed event, or metric increment. Local ACKB logs retain bounded `name`,
`code`, SQLSTATE, `where`, `routine`, request ID, and batch size diagnostics while
the protocol response remains redacted.

Repeat ACKs discover the successor queue only after they already own completion
locks. They therefore use a sorted non-blocking shared lifecycle try-lock rather
than waiting behind `obliterate`. A conflict rolls back the entire ACK for safe
retry: the original transition and repeat successor can never split, and the
late lock cannot deadlock the exclusive deletion transaction.

Completion evidence is generation-scoped. Reusing a terminal custom ID first
locks that identity and retires its old completion row; reuse is rejected while
a live consumer still owns that proof. `removeOnComplete` tombstones without a
live consumer are retained newest-first up to `maxCompletedJobs`, while live
dependency proofs are pinned outside that cap. The compatibility snapshot keeps
at most `maxCompletedJobs` completed job rows (with `result` stripped from
`this.jobs` so `BoundedResultCache` is the sole owner of cached completion
results and evictions release payloads immediately without double-budgeting
`completedBytes`) and an independent `maxJobResults` LRU result cache; durable
child-result reads still query PostgreSQL when that cache is zero or an entry
was evicted. To keep job counts
accurate past `maxCompletedJobs`, `loadPostgresManagerSnapshot` reads
`countPostgresCompletedByQueue` inside the same repeatable-read snapshot,
`PostgresQueueSnapshot` tracks `evictedCompleted` per queue across hot-cache
evictions (cleared on queue replacement/removal/completed-state purge), and
authoritative count queries (`GetJobCounts`, `Stats`, `DashboardOverview`,
`DashboardQueue`, HTTP `/health`, `/stats`, `/dashboard`, `/dashboard/queues/:q`,
and WS/SSE `buildStatsSnapshot`) use `getQueueJobCountsDurable` and
`getStatsDurable` against `bunqueue_jobs` while reconciling the local snapshot.
`PostgresQueueManagerQueries.getStatsDurable(signal?)` forwards `signal` into
`runPostgresOperation(..., 'normal', signal)` and checks abort before running
`getCounts()`, and HTTP `GET /health` (`src/infrastructure/server/httpHealth.ts`)
short-circuits immediately to `503` when storage is already degraded, coalesces
concurrent probes into one single-flight durable query per broker, and aborts
and falls back to snapshot counts after `500 ms` so unauthenticated probes
neither starve `'critical'` lease settlements nor exceed `bunqueue healthcheck`'s
`5 s` probe timeout under `PostgresOperationGate` saturation.

Tombstone pruning commits at most 1,000 removals per transaction and repeats
until the configured bound is reached. The broker performs this convergent sweep
before startup readiness, after removed completions, and every 60 seconds as a
repair path. Post-commit failures retain a coalesced retry and degraded storage
health; a later broker startup also repairs durable backlog left by a shutdown or
configuration reduction. Every batch rechecks live dependency consumers after
its ordered identity locks, so pinned proofs remain outside the bound.

Each batch runs under the namespace's `completion-retention` advisory lock, so
its plan must not depend on table statistics. A namespace the statistics do not
cover yet (new, or grown since the last `ANALYZE`) is estimated at about one
row; with nested loops the candidate scan then rescanned the namespace's jobs
once per completion and per dependency (10.4 s on 290 completions in CI) while the
other brokers' sweeps failed with `lock_timeout`. The candidate `SELECT`, which
reads the whole namespace anyway, is therefore planned with
`SET LOCAL enable_nestloop = off` (hash or merge anti-joins, the same plan good
statistics produce) and reset with `SET LOCAL enable_nestloop TO DEFAULT` before
anything else in the transaction; the `DELETE` recheck of at most 1,000 IDs keeps
each condition a per-row `OFFSET 0` subplan, so every probe uses the full
primary-key or `bunqueue_dependencies_dependency_idx` key. Neither changes which
tombstones are removed, and no index or migration is involved.
`test/postgres-completion-prune-plan.test.ts` analyzes the tables before seeding
a namespace and bounds the prune (about 15 ms; 12.9-17.3 s before the fix).

Lease renewal increments `lease_renewals`, updates the payload heartbeat, and
transfers both `lease_broker_id` and `lease_broker_session_id` to the broker
session that received the heartbeat. A heartbeat batch locks the broker session
once, locks all matching jobs in deterministic ID order, and performs one
set-based `UPDATE ... FROM unnest(...)`; successful returned projections are
applied locally without a second database read only while their pre-write
generation ticket, active state, and opaque token still match. A terminal
transition, journal request, or newer direct mutation invalidates that ticket;
the delayed response is discarded and the affected jobs share one authoritative
projection query. Failed fences use the same coalesced repair. Reserving the
ticket drops any pending background retry for that job, so consuming it also
clears the job's `projection-refresh` storage-health key: a renewal that lands
inside the retry window of a transient refresh failure restores readiness
instead of leaving `/health` and `/ready` at 503 until the job's next event. This
matters when a pooled worker pulls through one broker and renews through another.
Disconnect cleanup releases only a never-renewed lease owned by that exact client;
a remotely renewed lease remains fenced. Both awaited and deferred disconnect
paths snapshot every `(jobId, leaseToken)` before their first await or queued
write. A callback for an old custom-ID generation can therefore never discover
and release the token of a reused generation; local token cleanup also uses an
exact-token comparison. Graceful broker shutdown releases only leases owned by
its exact internal session, so it cannot release a successor process's work.

### Lease deadlines

`leaseDeadline.ts` is the only place a lease length becomes a `lease_until`
value. That column is a `BIGINT`: claims and renewals bind it through a `BIGINT`
array, which rejects a fraction, `NaN`, or an infinity, and every reader decodes it
with `numeric()`, which rejects anything beyond `Number.MAX_SAFE_INTEGER`.

- A claim (`postgresClaimLeaseUntil`) shortens the requested `lockTtl`
  (`leaseDurationMs` when none is given) to the job's `stallTimeout`, since the job
  must heartbeat within it, while persisting the clamped requested lease length
  (`postgresStoredLeaseMs` in `[1, POSTGRES_NEVER_EXPIRES_MS]`) into
  `bunqueue_jobs.lease_duration_ms` (cleared to `NULL` on every transition out of
  `'active'`). An explicit renewal (`postgresLeaseUntil`, `ExtendLock`, or
  `JobHeartbeat` with a positive duration) grants the requested duration (or
  `leaseDurationMs` when direct store callers pass `NaN`), not shortened to
  `stallTimeout`, without overwriting `lease_duration_ms` (matching SQLite
  `readonly JobLock.ttl`). A durationless heartbeat (`JobHeartbeat` with omitted
  or `0` duration, `JobHeartbeatB`, `jobHeartbeat`, `jobHeartbeatBatch`) uses
  `Math.max(lease_duration_ms, remainingSpan)` so short worker `lockDuration`
  values (for example `4_000 ms` on a `30_000 ms` broker) are never inflated to
  `leaseDurationMs`, long worker `lockDuration` values (for example `30_000 ms`
  on a `1_000 ms` broker) are never shortened to `leaseDurationMs`,
  `stallTimeout`-capped claims expand to the worker's exact claimed
  `lockDuration`, `updateProgress()` advancing `job.lastHeartbeat` never shrinks
  the lease span, and explicit longer `ExtendLock` deadlines are never shrunk
  within `job.timeout` (`test/repro-postgres-heartbeat-preserves-lease.test.ts`,
  `test/repro-postgres-heartbeat-lease-inflation.test.ts`). Legacy active rows
  whose `lease_duration_ms` is `NULL` fall back to preserving their non-stall-capped
  `existingSpan` (expanding to `leaseDurationMs` only when `existingSpan` is absent
  or capped by a finite `stallTimeout`). Neither claim nor renewal outlives the
  job's processing deadline. A claim's lease is never less than 1 ms; a renewal
  of a job whose deadline is already due is not extended.
- The processing deadline is the shared rule of the SQLite scheduler and the
  Worker, `processingDeadline(job)` in `src/domain/job/timeoutRule.ts`, so the
  engines cannot drift: an absent, `0` or `NaN` timeout is no timeout, the
  deadline is `ceil(startedAt + timeout)`, a negative timeout is already due, and
  an infinite or overflowing deadline never comes. Recovery reports a timeout
  exactly when that deadline is due.
- A `stallTimeout` of `NaN` means none; `0` or less stalls at once, as the core
  stall check does.
- At this layer a requested length or renewal duration that is `NaN` (or not a
  number) uses `leaseDurationMs`, and fractions round up to whole milliseconds.
  The manager rejects such values first (see above); this covers stored payloads
  and direct store callers. `Infinity`, or any length past the deadline range, is
  a lease that never expires: it is stored as `8640000000000000`
  (`POSTGRES_NEVER_EXPIRES_MS`), the latest instant a JavaScript `Date`
  represents. Deadlines before the epoch are stored as `0` (already expired).

Every deadline is therefore a whole millisecond in `[0, 8640000000000000]`. A
stored fractional `timeout` or `stallTimeout`, or a `NaN` `stallTimeout`, can no
longer fail the claim of the queue head on every attempt (which blocked the whole
queue), and a huge TTL can no longer write a row that no broker can decode. The TCP protocol
validates `lockTtl` and renewal durations before they reach the store (see the
lease-duration rules in [Data Model](../data-model.md)); this layer also covers
in-process callers and payloads stored before that validation existed.

### Recovery

Expired active rows are recovered under row locks. Retryable jobs return to their
ready/delayed state; terminal attempts enter the DLQ exactly once. Cron-generated
jobs with overlap protection are discarded instead of requeued when their broker
dies, preserving `preventOverlap`. Recovery first locks candidate child
relationship keys, re-reads their current parents, locks the sorted parent set,
and then revalidates the active rows with `FOR UPDATE SKIP LOCKED`. All scheduling
and lease comparisons use the PostgreSQL clock so broker clock skew cannot cause
early cleanup or stale ACKs. PostgreSQL DLQ entry, attempt, retry, and expiry
timestamps are also derived from the transition's database timestamp. Age-based
maintenance therefore compares values from one clock even when brokers and the
database have different wall-clock offsets; the memory and SQLite constructors
retain their existing host-clock behavior.

## Distributed coordination

- Every runtime advisory identity is length-prefixed and domain-separated before
  `hashtextextended(..., 0)`. Batch admission, dependency completion, flow parent,
  and queue lifecycle plans deduplicate and sort the resulting physical `BIGINT`
  keys before acquiring blocking, try, shared, or exclusive locks. Distinct
  client-controlled IDs, deduplication keys, and queue names therefore cannot
  alias merely because their legacy 32-bit `hashtext` values collide.
- `bunqueue_events` is the transactional outbox. Statement triggers register one
  `(namespace, transaction_id)` commit envelope, and a deferred constraint trigger
  takes a namespace transaction advisory lock and allocates from the global
  `CACHE 1` event sequence immediately before commit. It stamps the compact
  envelope and any watermark, while the event rows remain immutable and replay
  joins through `transaction_id`. The lock orders same-namespace commits without
  a hot event-row rewrite; a rollback removes the envelope and may leave only a
  harmless sequence gap. Startup and periodic maintenance collect envelopes
  after their final event and watermark references disappear. GC deletes up to
  eight 10,000-row batches per database turn and reschedules after 25 ms while
  every batch remains full, instead of waiting another minute with a growing
  commit-envelope backlog.
- `bunqueue_event_prune_watermarks` records, in the pruning transaction, the
  highest removed physical event ID and a cumulative, monotonic pruned-commit
  frontier per affected queue. Brokers compare that frontier with a per-queue
  applied commit cursor and refresh the queue unless the cursor is strictly
  ahead of the pruned frontier. Equality is not proof of a complete view: one
  transaction that writes more queue events than the retained window prunes its
  own older events, so a reader that applied exactly that commit may hold only
  its retained tail. Such a commit is unobservable from events by
  construction, so the commit trigger also records it in the cumulative,
  per-queue `self_pruned_commit_seq`. Every later watermark inherits the
  per-queue maximum on insert and on conflict, and an uncommitted
  `prunes_current_transaction` marker is inherited the same way, so neither a
  superseding checkpoint nor a second prune inside the same transaction drops
  the evidence. `events.ts` delegates the reader side to
  `eventCatchupCursors.ts`, which remembers the newest watermark and self-prune
  frontier already accounted for per queue, so each such commit refreshes that
  queue once instead of on every scan, and an already-current broker with no
  unhandled self-prune does not reload it. The memo keeps three numbers per
  queue name observed by the process, alongside that queue's applied-commit
  cursor; when `events.ts` applies a `queue-obliterated` event, it calls
  `queueCursors.forget(queue)` to evict both entries so ephemeral queues cannot
  leak per-queue catch-up state, while a later recreated queue still fails closed
  against newer prune watermarks. It
  is seeded at startup because `PostgresQueueManagerState` loads a full snapshot
  of every queue immediately afterwards. Because a reader can also miss history
  that a newer commit pruned, a drain that loaded journal entries always
  re-scans watermarks against its pre-batch position before applying them
  instead of relying on a notification having armed the scan. That trades
  latency for correctness: the watermark query costs roughly one row per queue
  in the namespace, so a busy namespace with thousands of queues pays it on
  every non-empty drain instead of once per poll interval. Idle brokers are
  unaffected, since an empty journal batch does not arm the scan.

  This bookkeeping depends on the commit-sequencer trigger, so it was introduced
  in PostgreSQL schema version 18. A broker built against version 17 refuses to
  start against an upgraded database rather than reinstalling its own trigger
  and disabling the guarantee for every broker sharing that database; upgrade
  all brokers in a cluster together. Manual trim derives the frontier from the deleted event envelopes instead
  of treating its own transaction as pruned history.

- PostgreSQL schema version 19 adds `bunqueue_group_order_seq`,
  `bunqueue_jobs.group_order`, `bunqueue_queue_state.group_sequence`,
  `bunqueue_group_state`, and exact ready/rotation indexes. A v18 binary refuses
  to start after this migration; upgrade every broker in a namespace together.
  Admission allocates grouped order in input order before 1,000-row insert
  chunks. Bounded cleanup resets inactive rotation positions and deletes only
  rows with no job, override, or live effective rate window; queue obliteration
  removes all group state transactionally.

- PostgreSQL schema version 20 adds durable group pause state and manual
  rate-limit deadlines. Group selection excludes both before locking jobs and
  orders each lane by ascending BullMQ Pro priority before FIFO ties (`0` is
  highest).

- PostgreSQL schema version 21 adds `bunqueue_event_retention_state`,
  `bunqueue_event_retention_deltas`, and statement-level insert/delete triggers.
  The triggers write exact transaction-private deltas, including when physical
  event IDs commit out of allocation order. Retention consolidates visible
  deltas under its existing per-queue lock; event writers never lock shared
  counter rows and cannot deadlock when transactions visit queues in opposite
  orders. Older binaries refuse the newer schema; upgrade all brokers together.

- Event retention reads the exact per-queue count and deletes only the oldest
  excess rows through the `(namespace, queue, id DESC)` index. Under-cap writes
  no longer walk the complete retained window.
  Inline pruning takes a non-blocking per-queue advisory lock, materializes the
  candidate IDs, and row-locks them in ascending order before deletion. A
  transaction that already owns another queue's event tuples never waits for a
  second retention lock, preventing both same-queue tuple cycles and inverse
  multi-queue lock orders. A skipped prune requests, after commit, a coalesced
  single-queue sweep with a fresh snapshot. Notification-driven sweeps also use
  a non-blocking advisory-lock attempt: a busy queue remains in the bounded
  pending set and arms one retry no later than 250 ms, so multiple brokers do
  not occupy pool connections for the full lock timeout. The retry timer gates
  only retention; durable journal replay continues while it is armed, and
  shutdown cancels it before awaiting an in-flight drain. Expected contention
  does not degrade storage health, while a real SQL failure remains unhealthy
  until a complete retry succeeds. Manual trim, startup recovery, and periodic
  crash repair retain their blocking exact sweeps. The retained window therefore
  converges exactly after concurrent commits without placing a namespace lock on
  the lifecycle hot path. A batch larger than the window publishes a durable
  watermark instead of storing a synthetic public event.
- Queue controls record their invalidation in the same transaction as pause,
  rate/concurrency limits, policy updates, drain, and obliterate. Catch-up
  therefore removes an obliterated queue even when its live notification was
  missed.
- `PostgresEventStream` LISTENs on `bunqueue_jobs_changed` and also polls the
  durable journal in `(commit_seq, id)` order. Notifications contain only wake-up
  hints; correctness does not depend on their payload or delivery. Drain requests
  coalesce into bounded state instead of an unbounded range queue. A retention
  miss is coalesced separately from journal work, while a complete failed or
  recovered durable scan updates runtime health independently of periodic
  maintenance. Job events carry the
  authoritative job/state payload. While the startup snapshot loads they are
  applied to it directly; afterwards each event requests an asynchronous
  affected-ID projection refresh that re-reads the job, so the event cursor can
  reach the journal head before the snapshot reflects that event. Terminal
  and retry events also carry the complete DLQ entry and retry state, including
  explicit `null` clearing. Queue-control or payload-less events schedule a full
  queue refresh. A full-queue refresh is fenced per job instead of being
  discarded whenever its queue changes while it loads
  ([#161](https://github.com/egeominotti/bunqueue/issues/161);
  `postgres-queue-manager/queueLoads.ts`). Its `REPEATABLE READ` read model
  includes a journal horizon: the newest `commit_seq` of the namespace visible
  to that snapshot. The commit sequencer assigns `commit_seq` under a namespace
  lock released only once the commit is visible, so the snapshot holds every
  journaled commit up to the horizon and none after it. While the refresh
  loads, it records the jobs that change:
  - every received event records its job with its `commit_seq`;
  - every own commit records its job as newer than any horizon, synchronously
    after the commit and before the local install
    ([#158](https://github.com/egeominotti/bunqueue/issues/158));
  - every projection or direct read installed while the refresh loads records
    its job as newer than any horizon, if that projection's load started after
    the refresh began: it may already hold a commit whose event has not arrived.

  When the read model arrives, a job recorded after the horizon keeps its local
  row, cached result and pending projection. Every other job comes from the
  read model, which holds every commit whose event reached the broker before the
  load started; a local row the read model lacks is removed, and the queue
  policy and existence are installed. An event delivered during the load for a
  commit at or below the horizon keeps nothing, because the read model already
  holds it; so a broker's own queue-wide commit, whose events arrive while its
  own post-commit refresh loads, is visible when the operation returns. Each kept
  job has a local install that read PostgreSQL after the refresh began, or one
  still pending, so a change it lacks reaches the broker through that change's
  own event or, for a change that journals no per-job event (a remote drain or
  DLQ prune), through the queue event that schedules another full refresh. This
  is why a projection whose load started before the refresh began records
  nothing: it may predate such a drain, and keeping it would leave the drained
  row in place.
  Own commits are recorded as follows:
  - a post-commit job reload (`jobRefreshes.ts`: `ack`, `fail`, `push`,
    progress, data, priority, delay, discard, relationship and client-release
    mutations) records the job under the queue the caller named and under the
    job's local queue before it loads; `ack`, `fail` and batched-completion
    repairs name the committed job's queue. Whatever then installs the job
    (this reload, a direct read, or the background retry after a failed or
    superseded reload) loads after the commit. The projection rule above records
    it under the row's queue for every refresh that began before that load, and
    a refresh that began later already holds the commit. This also covers a job
    not yet local whose caller named no queue (the ID-only mutations);
  - a claim, a batched completion, a DLQ removal, and a cancellation (using the
    queue of the removed row returned by PostgreSQL, so a job this broker has
    not seen yet is covered) record their job;
  - a queue-wide operation (flows, repeat jobs, drain, obliterate, promotion,
    retries, DLQ purge, cleaning and durable queue settings) records nothing.
    Every one of them journals at least one event in the transaction it
    commits, so a refresh that loaded without it has a lower horizon than the
    operation's own post-commit refresh, and the ordering below drops it if it
    finishes later.

  Installs are ordered by horizon: a read model older than one installed while
  it loaded is dropped; an equal horizon installs. Two refreshes of a queue can
  overlap (the background loop and a post-commit refresh); without this, the
  older one could land last and undo a remote drain, prune or policy change that
  the newer one installed after the change's invalidation was consumed. Snapshot
  order can differ from start order: a refresh that began first can take its
  snapshot last, install with the higher horizon, and keep a job recorded since
  its earlier begin, such as one a remote drain deleted after a read installed
  it. The drain's invalidation starts a later refresh, which is then dropped as
  older; because that refresh began after the installed one, the queue is
  refreshed again instead, and the new refresh removes the job. The manager
  remembers a queue's installed horizon and begin only while another refresh of
  that queue is in flight: a refresh that starts later takes its snapshot after
  that install. The ordering relies on the namespace's `MAX(commit_seq)` never
  decreasing. Envelope collection (`prunePostgresEventCommits`) removes an
  envelope only once its events and watermarks are gone, and the newest envelope
  always keeps an event because retention keeps each queue's newest events and
  only a later journaled transaction can delete them. If the maximum could
  decrease, events in the gap would only keep more jobs, but a newer read model
  could be dropped as older, leaving the queue's local view at the previous
  install until its next refresh. A refresh's records live only while it loads:
  one entry per job changed meanwhile, so a load that takes longer (a large
  queue, a slow or saturated database) holds more of them until it ends.

  A recorded change never schedules a reload by itself. Rejected writes (an
  `ack` or `fail` with a stale token or for an already finalized job) commit
  nothing and record nothing. Remaining exceptions:
  - Optimistic local setters change the snapshot before their deferred write
    commits: non-durable `pause`/`resume`, rate limit, concurrency, stall and
    DLQ configuration, and non-durable `drain`/`obliterate`. An older refresh
    can briefly revert them (for example `isPaused` returns `true`, then
    `false`) until the write commits and the queue is reloaded. The TCP
    `IsPaused` handler reads PostgreSQL instead.
  - Lease renewals record nothing: a renewal journals no event and changes only
    the lease expiry. A refresh whose read model predates a renewal can show the
    previous expiry in `getLockInfo` until the next renewal or event; PostgreSQL
    decides lease ownership and expiry.
  - A projection whose load started before a refresh began, but read PostgreSQL
    after that refresh's snapshot, can hold a newer remote state than the
    snapshot; the refresh then briefly installs the older row until that
    state's own event arrives. This predates #161, and no own write is
    affected.

  Liveness: a full-queue refresh installs on its first load however busy the
  queue is; it is dropped only if a read model with a higher horizon was
  installed while it loaded, and run again if it began after that one. Before
  #161 it applied only if no event or own
  commit for its queue arrived while it loaded: with changes at rate λ and a
  load time L, an attempt succeeded with probability about e^(-λL), so on a
  busy queue it could be retried indefinitely, and queue policy, remote drains
  and DLQ prunes, recovery after a startup event-buffer overflow, and the
  broker's own queue-wide durable operations could stay stale meanwhile.

  Transient refresh failures retain a dirty marker for bounded-backoff retry,
  while an affected-ID refresh leaves any ID changed by an in-flight event
  untouched. PostgreSQL requires `maxQueueEvents >= 1`; zero is rejected
  explicitly because multi-broker convergence requires a durable journal row.
  Memory and SQLite keep their existing zero-retention behavior.

- DLQ `maxEntries` eviction and `maxAge` expiry publish one transactional queue
  invalidation per affected queue, regardless of the number of rows removed.
  Every broker then replaces its compatibility snapshot from PostgreSQL instead
  of retaining locally stale failed jobs. DLQ creation and expiry use the same
  database clock, so a broker whose host clock is ahead cannot postpone purge or
  auto-retry decisions for the other brokers.
- `bunqueue_brokers` heartbeats identify active broker sessions in a namespace.
  A user-facing `brokerId` is stable, while every process owns a random internal
  session UUID. A second live process with the same ID fails startup. After the
  heartbeat is stale, takeover atomically installs a new session; the old
  process can no longer claim, renew, register workers, resurrect its heartbeat,
  delete the successor row, or release successor leases. `lockPostgresBrokerSession()`
  locks the broker row with `FOR KEY SHARE` so concurrent `heartbeatPostgresBroker()`
  updates (`UPDATE ... SET heartbeat_at = ...`, `FOR NO KEY UPDATE`) never block or
  hit `55P03` lock timeouts behind active claim, renewal, or worker transactions.
  Revocation still serializes against every in-flight operation: `unregisterPostgresBroker()`
  and `purgeStalePostgresBrokers()` execute `DELETE` (`FOR UPDATE`), and
  `registerPostgresBroker()` locks the `(namespace, broker_id)` row `FOR UPDATE`
  before its stale-takeover upsert so takeover waits for in-flight old operations
  and then fences the old session (`test/repro-postgres-broker-heartbeat-lock-convoy.test.ts`).
  Under a namespace advisory lock,
  startup cron reconciliation deterministically elects the oldest live
  `(started_at, broker_id, session_id)` session. Simultaneous broker startup
  therefore cannot make every process skip missed-schedule reconciliation.
  Heartbeats run every `max(1000, floor(leaseDurationMs / 3))` milliseconds as a
  single atomic `clock_timestamp()` `UPDATE`, bounded client-side at
  `min(heartbeatInterval, postgresHealthStallMs)` with fresh-probe fallback on
  timeout; stale takeover uses
  `max(leaseDurationMs, 3 × heartbeatInterval)` (10 seconds and 30 seconds at
  defaults). `listPostgresClusterBrokers()` (`brokerSessions.ts`, exposed via
  `PostgresQueueStore.listClusterBrokers()` and `PostgresQueueManagerQueries.getClusterStatusDurable()`)
  queries `bunqueue_brokers` with indexed `LEFT JOIN` counts from
  `bunqueue_jobs_broker_session_lease_idx` (`state = 'active'`) and
  `bunqueue_workers` (within `workerTimeoutMs()`) against PostgreSQL
  `clock_timestamp()`, exposing `{ mode: 'postgres', namespace, brokerId, staleThresholdMs, nodes }`
  on TCP `DashboardOverview` and HTTP `GET /dashboard` without schema migrations
  (`test/postgres-top-cluster.test.ts`). Expired processing leases are scanned every
  `min(15000, max(500, floor(leaseDurationMs / 2)))` milliseconds (15 seconds
  by default), in addition to the worker generation's own `lockDuration` expiry.
  The 15 s cap (`POSTGRES_MAX_RECOVERY_SCAN_MS`) keeps a long broker lease from
  delaying the recovery of shorter lock TTLs and job timeouts by half that lease;
  it changes nothing for leases up to 30 s. A scan is one indexed, `LIMIT`ed
  query on the partial `(namespace, lease_until)` index, single-flight per broker
  and row-locked with `SKIP LOCKED`, so scanning more often is cheap and safe. A
  scan scheduled from the earliest `lease_until` was rejected: it would need
  re-arming on every local and remote claim and renewal (remote ones are visible
  only through the journal), adding hot-path work for the same bound.
  `maintenanceSchedule.ts` arms these two periods, cron polling
  (`pollIntervalMs`), and the 60-second DLQ/worker/broker/retention sweeps with
  `safeInterval` (the legacy flow-parent repair is not a period: its loop arms one
  `safeTimeout` after each slice and none once its pass is done), and the durable journal poll uses `safeInterval` too. A lease or
  poll interval beyond the native timer limit (2^31 - 1 ms) is therefore honoured
  instead of ticking every millisecond.
- `bunqueue_workers` makes worker registration and heartbeat state visible to
  every broker. `savePostgresWorker` guards updates with
  `WHERE bunqueue_workers.last_seen <= excluded.last_seen RETURNING id` so a
  stale broker registration cannot clobber a newer heartbeat from another
  broker (returning `false` and rolling back local registration when the same
  `clientId` still matches), while same-broker reconnects update `clientId` and
  `name` cleanly in `WorkerManager.register`. `skipIfNoWorker` therefore
  evaluates the shared registry rather than one process's memory.
- queue pause, rate limit, concurrency, stall and DLQ policies are stored in one
  row per namespace/queue and serialized by row lock.
- job-log writers and retention operations lock the owning job row, serializing
  them with each other and with every job-removal transaction.
- all tenant-visible tables include `namespace`; independent installations may
  share a database without sharing jobs.

## PostgreSQL schema

The normalized schema is defined in `postgres/schema.ts` together with companion
modules `groupSchema.ts`, `eventJournalSchema.ts`, and `eventRetentionSchema.ts`,
and summarized in [Data Model](../data-model.md). The authoritative tables and
sequences are:

- `bunqueue_schema_migrations`: recorded schema version markers;
- `bunqueue_jobs`: job payload/state, scheduling fields, deduplication,
  parent/group links, lease fencing, terminal/DLQ state, and row version;
- `bunqueue_dependencies`, `bunqueue_completions`, `bunqueue_flow_failures`, and
  `bunqueue_repeat_links`: dependency and flow/repeat ownership. Completion
  rows have `(namespace, queue, job_id)` and
  `(namespace, completed_at DESC, job_id DESC)` indexes for queue invalidation
  and bounded newest-first retention;
- `bunqueue_queue_state`: shared pause, rate, concurrency, stall and DLQ policy;
- `bunqueue_group_state` and `bunqueue_group_order_seq` (`groupSchema.ts`):
  durable per-group rate/concurrency/pause state and the `BIGINT CACHE 1`
  group-admission ordering sequence;
- `bunqueue_crons`, `bunqueue_workers`, and `bunqueue_brokers`: distributed
  runtime coordination;
- `bunqueue_job_logs`, `bunqueue_metric_buckets`, `bunqueue_metric_totals`, and
  `bunqueue_metric_pending` (`metricSchema.ts`): durable observability plus
  transaction-private deferred-commit metric staging;
- `bunqueue_events`: ordered invalidation and event replay;
- `bunqueue_event_retention_state` and `bunqueue_event_retention_deltas`
  (`eventRetentionSchema.ts`): consolidated per-queue retained-event counts plus
  exact transaction-private changes used to avoid repeated window scans;
- `bunqueue_event_prune_watermarks`: per-queue proof that retained history has a
  gap requiring an authoritative refresh for brokers behind that watermark, plus
  the carried-forward frontier of commits that pruned their own events; and
- `bunqueue_event_commit_seq` and `bunqueue_event_commits`
  (`eventJournalSchema.ts`): the deferred commit sequence and immutable commit
  envelopes used by replay. The sequence is fixed at `CACHE 1`; a namespace
  advisory lock prevents connection-local allocation order from diverging from
  same-namespace commit order.

Job/options/results/policies are MessagePack `BYTEA` values (including
`job.processedBy`, written into `bunqueue_jobs.payload` on claim with zero
schema migration; `POSTGRES_SCHEMA_VERSION` stays `27`). Indexed scalar
columns are duplicated beside the payload for locking, filtering, and ordering.

## Feature parity and intentional boundaries

The PostgreSQL server path supports the public TCP/HTTP queue lifecycle,
priority/FIFO/LIFO ordering, delayed jobs, retries and backoff, TTL, custom IDs,
unique-key reject/extend/replace, groups, dependencies and flow failure policies,
repeat successors, pause, rate/concurrency limits, stall recovery, DLQ policies,
cron reconciliation, workers, logs, queue metrics, and event trimming.

Intentional boundaries:

- embedded `Queue`/`Worker` still use memory or SQLite; PostgreSQL is a server
  storage driver;
- S3 snapshot/restore is SQLite-only; PostgreSQL backup is an operator/database
  concern;
- MySQL is not supported;
- local snapshot reads may briefly lag a remote commit, while durable point and
  command reads query PostgreSQL. Dependency admission, worker/cron lists,
  dashboard overviews, per-queue worker HTTP reads, and streamed stats snapshots
  are among the explicitly durable server surfaces; and
- PostgreSQL performance is not represented by the existing native SQLite
  benchmarks. Container functional results must not be published as benchmarks.

## Failure modes

- Schema or connection initialization failure prevents network listeners from
  binding and closes the partially created pool.
- A lease or poll interval above `Number.MAX_SAFE_INTEGER`, or a session timeout
  outside 1 to `2147483647` ms (or `NaN`), fails store construction before any
  connection with a `RangeError` that names the setting.
- Lifecycle, event-stream, queue-refresh, per-job projection-refresh,
  heartbeat, recovery, DLQ, and cron health are tracked independently. Only a
  success from the same subsystem clears its prior failure; only a complete
  successful journal scan clears a prior journal failure. A per-job
  projection-refresh failure is cleared by any path that installs that job's
  authoritative state (refresh, consumed direct ticket, local claim, or queue
  refresh); until then every recorded failure keeps either a pending retry or
  a follow-up repair refresh. Any stored runtime error marks HTTP health/readiness
  and the WebSocket health snapshot degraded and sets
  `bunqueue_storage_degraded=1`, even when `diskFull` is false. Client-facing
  status, dashboard, MCP, and Cloud payloads redact the internal PostgreSQL
  diagnostic while the runtime retains it for local logs and debugging.
- Lost or malformed NOTIFY messages only delay a wake-up. Durable
  `(commit_seq, id)` polling catches every committed transaction, including a
  lower physical ID that commits after a higher one. `loadPostgresJournalEventsAfter`
  (`src/infrastructure/persistence/postgres/eventJournal.ts`) pairs the exact
  tuple predicate `(journal.commit_seq, event.id) > (cursor.commitSeq, cursor.id)`
  with the explicit lower bound `journal.commit_seq >= cursor.commitSeq` so
  PostgreSQL can seek directly into `bunqueue_event_commits_replay_idx` at the
  cursor instead of scanning retained commit history (issue #199).
- Bun reconnects the SQL pool, LISTEN subscription, and durable polling after
  backend termination. A command already using a terminated connection may
  still fail because its commit outcome is not safe to guess; the store never
  blindly replays such a write. Bounded internal replay is restricted to
  PostgreSQL's rollback-certain transaction SQLSTATEs. Callers retry ambiguous
  failures with the same custom ID or
  deduplication identity. A transaction interrupted after its job row write but
  before its event/commit rolls back every row and can then be retried exactly
  once.
- Shutdown attempts close broker rows, workers, leases, the event subscription,
  and the SQL pool independently. Concurrent callers share one attempt; a
  transient failure retains ownership so the next attempt can finish cleanup.
- A dead broker is not trusted to release anything; lease expiry plus fencing is
  the correctness boundary.
- Broker IDs must be unique within a namespace. A live duplicate fails fast;
  stale takeover is session-fenced and automatic after the liveness window.
- PostgreSQL URL and credentials are secrets and must be injected, not committed.

## Validation

Dedicated tests require `BUNQUEUE_TEST_POSTGRES_URL` and create a unique namespace
per case. `test:postgres` and `test:postgres:battle` select every
`test/postgres-*.test.ts` and `test/repro-postgres-*.test.ts` file; a test that needs
the URL must use one of those names, which `test/postgres-runner-coverage.test.ts`
enforces:

```bash
BUNQUEUE_TEST_POSTGRES_URL=postgres://... bun run test:postgres
BUNQUEUE_TEST_POSTGRES_URL=postgres://... bun run test:postgres:smoke
BUNQUEUE_TEST_POSTGRES_URL=postgres://... bun run test:postgres:destruction
BUNQUEUE_TEST_POSTGRES_URL=postgres://... bun run test:postgres:pressure
BUNQUEUE_TEST_POSTGRES_URL=postgres://... bun run test:postgres:battle
BUNQUEUE_TEST_POSTGRES_URL=postgres://... bun run test:postgres:fast-check
BUNQUEUE_TEST_POSTGRES_URL=postgres://... bun run test:postgres:ten-broker
```

The dedicated commands fail before launching Bun Test when the URL is absent or
blank, so they cannot report a false pass made entirely of skipped integration
cases. The ordinary repository-wide `bun test` command still skips PostgreSQL
cases when no database was requested. `smoke` exercises startup, schema,
lifecycle, multi-broker, and public Queue/Worker/Flow paths. `destruction`
combines connection/transaction termination, destructive dependency and queue
races, bounded core-transition rollback/replay, shutdown boundaries, schema
corruption, generated destructive histories, and broker `SIGKILL`. `pressure`
enables the ten-broker soak and combines it with batch, contention, 32-bit
collision fixtures, four-process, event, metric, and extreme public-API load.
`battle` runs the complete PostgreSQL suite with the ten-broker soak enabled and
raises every Fast Check campaign to 100 runs. Pressure/soak timings remain
functional diagnostics, never publishable benchmarks. Process-backed pressure
fixtures drain both broker output streams, prefix every line, retain bounded
head/tail diagnostics, and classify human or JSON log records incrementally.
The ten-broker campaign stops the processes and waits for stream EOF before it
reports bounded transaction retries or treats any ACKB failure as a failed
invariant, so the assertion cannot race the final log chunk or ignore JSON logs
written to stdout. A stream read error or missing EOF makes the diagnostic gate
fail closed after best-effort pipe cancellation; an incomplete capture can never
be reported as an authoritative zero-failure result.

The primary tests assert PostgreSQL reports version `19.0`; the same complete
suite also runs against the current PostgreSQL 18.6 and 17 Alpine images, with the
expected major supplied through `BUNQUEUE_TEST_POSTGRES_VERSION_PREFIX`.
`postgres-public-api-queue-worker.test.ts` and
`postgres-public-api-flow.test.ts`, and
`postgres-public-api-extreme.test.ts` launch four independent bunqueue processes
on one namespace and deliberately connect each public surface to a different
broker. They prove `Queue` admission, pagination, state and counts; `Worker`
execution, progress, results and logs; `QueueEvents`; cross-broker pause,
custom-ID idempotency, DLQ inspection/retry; and durable cross-queue
`FlowProducer` graphs with exact-once execution, dependency ordering, child
results, tree reads, and parent-result reads. The extreme campaign additionally
linearizes 256 simultaneous admissions for one custom ID, resolves 256 late
remote waiters after one `removeOnComplete` transaction, executes 32 concurrent
eight-way flows (288 jobs), and kills the broker owning an active public Worker
job before proving survivor recovery. A remote wait plus `GetResult` retains
the result when `removeOnComplete` deletes the job row, and the
completion-retention suite repeats the authoritative lookup with a zero-sized
local result cache. These files are part of the
normal `test:postgres` command and therefore run in every PostgreSQL 17–19 CI
matrix entry; they are not an opt-in soak.

The public Queue/Worker lifecycle checker retains every processor invocation's
token, attempt, stage and monotonic start/end timestamps. With no applied failure,
each ID must execute once. A repeated invocation is accepted only after the
specifically covered pre-log Progress error: a matching token-bearing Worker
failure, durable failed/retried events, the next attempt and its failure timeline
must agree. Repeated tokens, overlapping invocations, recovery/release events,
missing predecessors and other processor errors fail the checker. A repeatable-read
snapshot additionally requires one terminal row, one completion tombstone and
one durable completed event per original ID, with the exact result.

`test/repro-postgres-public-progress-retry.test.ts` holds a real PostgreSQL row
lock after public Worker claim, observes the blocked Progress request, and waits
for its configured SQL lock timeout. It proves rollback at attempt zero, an
applied failure, a new token at attempt one, then one result and log. This
regression distinguishes legal retry from an unexplained duplicate; it does not
identify the cause of historical CI43559077874, whose logs lacked that evidence.
`test/postgres-public-delivery-oracle.test.ts` checks that malformed delivery and
completion histories are rejected. Runtime retry, lease and heartbeat settings
are unchanged.
Concurrent brokers claim each job once under both ordinary and 16-consumer
high-contention campaigns, stale owners are fenced, broker/client shutdown is safe, remotely
renewed leases survive disconnect, shared limits and workers work, missed cron
slots reconcile once, protected cron leases do not resurrect, and durable TCP
maintenance commands retain lifecycle state. Batch tests additionally assert
atomic invalid-token rollback, primary-key conflict fallback, mixed FIFO/LIFO
ordering, custom-ID/deduplication bounded latency, no whole-queue reload after a
push batch, exact event retention, and deduplication-conflict fallback without a
partial fast-path commit. Opposite-order, same-ID batches from two brokers are
repeated to reject transaction deadlocks. Event-retention races hold two
transactions after their first prune, then request `Q1 -> Q2` and `Q2 -> Q1`;
both must commit and converge to the exact window. A deterministic blocker
also proves that notification-driven retention defers without degrading
health, coalesces its retry, reaches the exact window after release, and
cancels the timer during close. The unchanged 5,000-job, two-broker campaign
remains the black-box guard against retention lock convoys. A repeated
manual-trim versus obliterate race covers the
lifecycle/retention/event/watermark order. Public TCP tests compare zero and
negative rate-limit duration/TTL behavior with SQLite, while concurrent log
tests assert exact retention and no orphan on removal. Runtime tests keep a
failed maintenance key unhealthy across unrelated successes; configuration and
handler tests cover URL-safe Compose credentials and PostgreSQL diagnostic
redaction across thrown errors and non-throwing storage-health payloads. They
also cover durable failed-job `MoveToWait`, immediate broker-A-to-broker-B
dependency admission with a paused event stream, the preflight/removal TOCTOU,
reverse-order same-batch dependencies, and shared worker/cron data in HTTP,
dashboard, WebSocket, and SSE surfaces. The disposable unit-test image includes the PostgreSQL Compose
manifest, so that credential regression also runs inside the mandatory
network-isolated sandbox. Two controlled active-child races hold the parent
advisory key while explicit failure or expired-lease recovery runs, proving
neither terminal path can bypass a concurrently committed parent attachment. A
queue-state lock regression proves default-policy claims remain compatible with
an existing shared lock rather than requesting an exclusive one. Additional
deterministic regressions prove the destructive lock
order, result-cache invalidation after retry/clean/custom-ID reuse, and DLQ
snapshot convergence after bounded eviction or expiry, including a one-event
journal window. The multi-process topology harness retries broker startup when it loses the
race for its probed port pair, and only when the broker actually exited; see
`docs/testing.md`. `postgres-event-partial-commit-retention.test.ts` drains
journal entries before any watermark scan runs and proves three cases: a commit
that pruned its own older events still refreshes the reader, a later
superseding watermark cannot hide such a commit, and history pruned by a newer
commit is still repaired. It also asserts that a stable frontier stops
refreshing the queue after the first repair. Dependency regressions also prove same-transaction parent
promotion for single and batch completion, removed completion evidence,
priority/delay selection, concurrent fan-in, and both commit orders of the
completion-versus-admission race. Startup tests force more than 256 captured
events and prove a bounded authoritative retry; adapter tests prove explicit
memory ignores an inherited data path. `test/postgres-config.test.ts` separately proves SQLite remains
the inferred default and rejects ambiguous storage/backup configuration.
`test/postgres-connection-recovery.test.ts` terminates every pooled backend for
two live brokers, retries stable custom IDs through reconnect, and requires both
event projections to converge. Its transaction-reset case blocks event insert
after the job row has been written, terminates that exact backend, proves the
entire admission rolled back, and then admits the same generation once.
`test/postgres-schema-dedup-guard.test.ts` replaces the live-key index with
same-name weaker definitions and proves exact repair; duplicate live rows must
instead preserve data and fail every retry without partially applying DDL.
`test/postgres-core-transaction-retry.test.ts` holds the exact deferred commit
sequencer beyond one `lock_timeout` and proves single admission, batch claim,
single ACK, and terminal FAIL replay once with exact durable state. The companion
ACKB regression proves retry exhaustion is bounded and leaves no partial job,
completion, event, or metric transition. `test/postgres-advisory-lock-collisions.test.ts`
uses dependency-ID and queue-name pairs whose legacy hashes collide on every
supported PostgreSQL major; same logical identities still coordinate while the
distinct colliding identities remain independent.

Six dedicated fast-check files add 23 property campaigns (plus 2 deterministic
destructive regressions) over arbitrary JSON,
batch admission, custom-ID and deduplication races, ordering, dependency fan-in,
conflict fallback, competing claims, global concurrency/rate/group ownership,
generated lifecycle histories, retries/DLQ, lease fencing, TTL, progress-message
preservation, completion-proof retention, reverse-order generation reuse, logs,
destructive-adapter safety, and live or missed-LISTEN convergence when
admission/claim/completion batches, sequential commits, or generated
physical-ID/commit orders cross the event window. Failures print a shrinkable seed;
`BUNQUEUE_POSTGRES_FC_SEED` replays it and `BUNQUEUE_POSTGRES_FC_RUNS` deepens a
campaign. `postgres-storage-adapter-pattern.test.ts` tests Strategy resolution,
duplicate rejection, delegated lifecycle, concurrent shutdown coalescing, and
retry after an adapter failure with in-memory fakes.

Deterministic shutdown regressions pause PostgreSQL immediately after an
admission, claim, relationship mutation, or startup hydration commits and prove
that shutdown waits through the corresponding refresh. They also prove that an
empty long-poll does not own lifecycle admission, late synchronous writes fail
before reaching a closed pool, and disconnect cleanup remains harmless. Separate
multi-broker relationship regressions cover direct pending-child removal,
terminal/active retention, idempotent replay, exact events, and fixed-point
protection of shared dependency graphs.

`test/postgres-four-processes.test.ts` launches four independent bunqueue OS
processes with separate TCP/HTTP ports and SQL pools against one PostgreSQL 18.6
database and namespace. It proves exact delivery for 1,000 jobs produced and
consumed through all four endpoints, cross-broker ACK, global concurrency/rate
limits, pause/resume visibility, and authoritative counts on every broker. It
then sends `SIGKILL` to a broker holding 24 leases: the three survivors must
recover and complete all 120 jobs exactly once, while PostgreSQL fencing rejects
the crashed generation's stale batch ACK. The dedicated GitHub Actions matrix
runs the complete `test/postgres-*.test.ts` and `test/repro-postgres-*.test.ts`
set against `postgres:19.0-alpine`, `postgres:18.6-alpine`, and `postgres:17-alpine`.
The `postgres:15-alpine` and `postgres:16-alpine` entries were removed: PostgreSQL 15 and 16 are no longer tested.

A separate manual Kubernetes campaign on 2026-08-27 used a fresh kind v0.33.0
cluster with Kubernetes 1.33.1, four broker Pods built from the sanitized Git
snapshot, and one disposable `postgres:18.6-alpine` StatefulSet. The functional
phase admitted, claimed, and cross-broker-acknowledged 1,000 jobs exactly once,
then executed a four-job public `FlowProducer` graph with leaf Workers connected
to different Pods. The failure phase held 24 leases on one Pod, deleted it with
zero grace, and completed all 120 jobs through the three survivors after lease
recovery. PostgreSQL rejected every stale token from the deleted session, and
the Deployment restored four Ready brokers with distinct current sessions.
Final database evidence was 1,124 completed jobs, no other job states, zero
deadlocks, and zero temporary bytes. This validates Kubernetes orchestration and
the shared-database failure path; it is not a benchmark or a database-HA test.
The public deployment guide records the tested `initContainer`, Downward API
broker identity, probes, shutdown budget, and coordinated upgrade constraints.

`test/postgres-ten-processes.test.ts` is the opt-in scale and failure campaign.
It launches ten independent broker OS processes with private TCP/HTTP ports and
four SQL pool slots each, then connects 40 TCP consumers to one PostgreSQL
database. The steady phase streams 20,000 jobs with 512-byte payloads from ten
producers while every consumer drains concurrently. The failure phase holds 200
leases across two brokers, pauses the queue globally, sends `SIGKILL` to both
owners, waits for the eight survivors to recover every lease, proves both stale
token sets are fenced, resumes through another broker, and completes all 5,000
jobs. The explicit `BUNQUEUE_POSTGRES_TEN_BROKER_SOAK=1` gate keeps this
minute-long production-timing campaign out of the normal version-matrix job;
the package command above sets the gate.

Timer and duration safety has database-free repros that run in the ordinary
`bun test` suite and PostgreSQL-backed ones in `test:postgres`:

- `test/repro-postgres-timers-config.test.ts`: the duration bounds, their
  `RangeError` messages, and the unchanged minimums and defaults.
- `test/repro-postgres-timers-runtime.test.ts`: with a 6.5e9 ms lease and a 2^31
  ms poll interval, heartbeat, recovery, cron and journal polling stay silent
  instead of ticking every millisecond; a long event wait stays pending until
  woken and a `NaN` wait returns at once.
- `test/repro-postgres-timers-retries.test.ts`: post-commit maintenance waits
  for its retry delay (also beyond the native limit), still retries and reports
  recovery after a short delay, and projection refreshes retry once per delay.
- `test/postgres-timers-units.test.ts` (a `fast-check` property over arbitrary
  doubles, infinities, `NaN` and non-numbers: every claim deadline is a safe
  integer at least 1 ms ahead and at most the never-expires instant) and
  `test/postgres-timers-queue-refreshes.test.ts` (cancellable refresh waits).
- `test/postgres-timers-lease-safety.test.ts`: stored fractional/`NaN` timeouts
  no longer block the queue head; `timeout: 0` means no timeout for claims,
  renewals, and recovery; any lock TTL or renewal duration, and the longest
  configured lease, write a readable deadline.
- `test/postgres-timers-manager.test.ts`: a `NaN` pull timeout performs one
  claim with no wait and an infinite one polls until aborted; a long pull with a
  poll interval beyond the native limit waits instead of re-claiming yet still
  wakes for a new job; shutdown cancels a pending queue-refresh wait.
- `test/repro-postgres-timers-session-timeouts.test.ts`: a programmatic session
  timeout of `0`, a negative or sub-millisecond value, `NaN`, an infinity or a
  value above `2147483647` throws a `RangeError` naming the setting (a store is
  refused before it connects; before, a live pool ran with `1ms`), while unset
  values keep their defaults and whole values from 1 are kept.
- `test/repro-postgres-timers-retry-cap.test.ts` and
  `test/postgres-timers-retry-cap.test.ts`: with a 60 s poll interval,
  post-commit maintenance, a queue refresh and a projection load are retried
  within about 1 s, and a fresh projection request is not queued behind a failed
  batch's retry.
- `test/postgres-timers-timeout-rule.test.ts`: claim and renewal leases end at
  exactly the shared `processingDeadline` for every stored timeout shape, and
  neither the lease module nor recovery keeps a copy of the rule. The
  lease-safety file also pins that a claim is capped by the stall timeout and a
  renewal is not (2.9.10's renewal; `test/repro-compat-job-pg-lease.test.ts`).
- `test/postgres-timers-direct-validation.test.ts`: direct `pull*`,
  `extendLock`, `renewJobLock`, `changeDelay` and `moveToDelayed` calls with
  `NaN` or an infinite lease or delay reject with the base engine's messages and
  change nothing, while every finite value keeps the base engine's result (a lease
  of 0 is granted, a `NaN` or negative wait means no wait, a delay of `0` means now).
- `test/postgres-timers-setter-validation.test.ts`: pins 2.9.10-compatible setter
  parity with an in-memory `QueueManager`. `changePriority` (plain, grouped, and
  missing jobs) rejects `NaN` while accepting finite values (`-1`, `1.5`, `2.5`,
  `2_097_152`, `5e9`), `updateProgress` normalizes `NaN`/`'50'`/`true` without
  throwing, `updateJobData` rejects unserializable payloads (circular / BigInt)
  while accepting oversized payloads, and `clearLogsDurable` rejects `NaN` while
  accepting finite numbers (`1_000_001`, `2.5`, `-1`).

### Native diagnostic benchmark

The 2026-08-25 native macOS engineering campaign used PostgreSQL 18.6 with
`fsync=on`, `synchronous_commit=on`, and `full_page_writes=on`. Each sample used
a fresh database/file, broker process, ports, namespace, and queue. The deep
matrix ran 180 measured samples across 56 scenarios: 500-25,000 job scale,
1-128 worker concurrency, push batches of 1-500, payloads of 0-16 KiB, one/two/
four PostgreSQL brokers, plain/custom-ID/deduplicated/prioritized admission, and
streaming latency distributions. Streaming scenarios used five repetitions;
the rest used three, plus per-topology warm-ups.

The optimized and baseline campaigns each submitted 696,000 jobs. Both had
exact accepted/invoked ID conservation, zero duplicate invocations, and zero
deadlocks. PostgreSQL scenario throughput improved by a 3.01x geometric mean;
the SQLite control geometric mean was 1.00x. PostgreSQL temporary spill fell
from 6,176 files/54.97 GiB to zero. Selected post-change medians:

| Scenario                                  | Baseline | Optimized | Change |
| ----------------------------------------- | -------: | --------: | -----: |
| PG1 lifecycle, 10,000 jobs                |      577 |     1,542 |  2.67x |
| PG2 lifecycle, 10,000 jobs                |      618 |     1,867 |  3.02x |
| PG1 lifecycle, 25,000 jobs                |      309 |     1,108 |  3.59x |
| PG1 enqueue, batch size 1                 |       24 |       881 | 37.49x |
| PG1 custom-ID enqueue, batch size 100     |       31 |     8,414 |   268x |
| PG1 deduplication enqueue, batch size 100 |       31 |     8,244 |   267x |
| PG2 streaming lifecycle, batch size 100   |    1,110 |     2,672 |  2.41x |

Rates are jobs/s. The optimized scale matrix measured PostgreSQL two-broker
medians of 2,281 jobs/s at 2,000 jobs and 1,867 jobs/s at 10,000 jobs. At fixed
64 total worker slots and 10,000 jobs, one/two/four brokers measured
1,524/1,858/1,136 jobs/s: two brokers were optimal on this host, while four
added database contention. A native `pgbench` 18.6 prepared TPC-B-like baseline
with eight clients and four threads measured 8,243 TPS, 0.971 ms average latency,
and zero failed transactions.

The host was not globally quiesced (observed one-minute load 3.51-12.01), so
these are local diagnostics rather than publishable cross-project claims.

An additional `pg_stat_statements` profile used two managers, 16 concurrent
claim loops, 100-job batches, and 20,000 jobs. After the claim-lock and index
work, admission measured 10,205 jobs/s, processing 9,278 jobs/s, and the complete
lifecycle 4,860 jobs/s before the final per-ID snapshot guard. The final profile
measured 11,749 admission, 9,782 processing, and 5,338 lifecycle jobs/s with
exact delivery, zero deadlocks, and zero temporary files. Relative to the same
profile before claim optimization, processing rose from 3,200 jobs/s (3.06x)
and lifecycle throughput rose from 2,378 jobs/s (2.24x). Queue-state lock SQL
fell from 88,426 ms of aggregate execution/wait time to 3.5 ms; affected-ID
reads fell from roughly 380 to exactly 200 for 200 push batches; and narrow
indexed candidate selection eliminated the 2.12 GiB temporary spill observed
during the intermediate wide-row plan.

A separate safe-settings matrix ran 21 fresh native PostgreSQL 18.6 instances
(three repetitions across seven configurations, 420,000 jobs total) without
disabling `fsync`, `synchronous_commit`, or `full_page_writes`. Median lifecycle
throughput ranged from 4,744 jobs/s at defaults to 5,041 jobs/s with
`shared_buffers=512MB` (+6.3% on this host). Eight AIO workers measured only
+0.9%; `io_method=sync`, `jit=off`, and `wal_compression=lz4` remained within a
4% band. Those small differences are host/workload-specific and do not justify
hard-coded server settings. PostgreSQL should be tuned from production working
set and I/O evidence; the SQL/locking improvements are the material result.

The final end-to-end subset repeated 60 measured samples across 18 scale,
concurrency, broker, streaming, payload, feature, and SQLite-control scenarios
(423,000 jobs per compared campaign). Against the already optimized first pass,
PostgreSQL gained another 1.16x geometric-mean throughput. PG1/PG2 at 25,000
jobs measured 1,569/2,078 jobs/s (1.42x/1.97x), four brokers at fixed 64 total
slots measured 2,428 jobs/s (2.14x), and PG2 streaming measured 2,761 jobs/s.
All samples preserved exact delivery with zero duplicates and zero deadlocks.
The two SQLite controls measured 0.96x geometric mean on the non-quiesced host;
no SQLite source or execution path changed. A final five-sample focused rerun
measured 8,635 custom-ID and 8,212 deduplicated admissions/s, removing the
redundant-refresh regression visible before the per-ID guard.

After adding durable prune watermarks, a fresh native five-sample run at 10,000
jobs per sample rechecked the complete lifecycle with one warm-up and a new
database, broker set, namespace, ports, and queue for every sample. Median
enqueue/process/lifecycle rates were 11,548/2,396/1,986 jobs/s for one PostgreSQL
broker and 11,114/3,505/2,638 jobs/s for two. Lifecycle coefficients of variation
were 0.5% and 0.6%; every sample accepted, invoked, uniquely invoked, and
completed all 10,000 IDs with zero duplicates. The unchanged SQLite control
measured 4,439/926/767 jobs/s with 1.5% lifecycle variation. This is native local
diagnostic evidence, not a cross-project benchmark.

The final commit-envelope implementation repeated that exact one-warm-up,
five-sample protocol after fixing physical-ID/commit-order inversions. Median
enqueue/process/lifecycle rates were 10,841/2,260/1,868 jobs/s for one PostgreSQL
broker and 10,503/3,233/2,474 jobs/s for two; lifecycle variation was 0.4%/1.4%.
Compared with the first correct hot-row sequencer, lifecycle throughput improved
16.8%/26.0%. The remaining roughly 6% versus the earlier unsafe-ID journal is the
measured cost of commit-order correctness. SQLite remained on its existing path
at 4,431/921/763 jobs/s. Every sample still completed 10,000 unique IDs with zero
duplicates and balanced two-broker work (approximately 50/50).

The compatibility-final candidate repeated the protocol after bounded queue
refresh retry and per-queue health reporting were complete. Median
enqueue/process/lifecycle rates were 9,006/1,876/1,552 jobs/s for one PostgreSQL
broker and 8,914/2,953/2,218 jobs/s for two; lifecycle variation was 1.5% and
3.9%. SQLite measured 4,154/866/717 jobs/s with 1.7% variation on its unchanged
path. Every sample again accepted, invoked, uniquely invoked, and completed all
10,000 IDs with zero duplicates. Two-broker samples split work 4,992/5,008 or
5,008/4,992. The host remained non-quiesced, so these are local diagnostics.

After canonical admission locking was complete, a focused native regression
campaign ran two stores submitting the same 10,000 custom-ID jobs in opposite
order, in 20 concurrent pairs of 500-job batches. One warm-up and five measured
samples each used a fresh PostgreSQL 18.6 cluster/process, Bun process, port,
namespace, and queue set. Median time was 2,271.9 ms: 4,402 unique durable jobs/s
or 8,803 attempted admissions/s, with a 4,257-4,443 unique-jobs/s range and 1.7%
variation. Every sample persisted exactly 10,000 rows with zero errors and zero
deadlocks. Durability remained fully enabled; the non-quiesced host makes this
local engineering evidence rather than a publishable cross-project claim.

The post-review candidate repeated the native lifecycle protocol after the
authoritative dependency and server-surface fixes. SQLite/PG1/PG2 median
lifecycle rates were 773/1,840/2,413 jobs/s with 0.4%/0.4%/0.9% variation;
PostgreSQL admission medians were 10,330 and 9,865 jobs/s. All 15 measured
10,000-job samples preserved exact accepted/invoked/unique ID sets, zero
duplicates, exact terminal counts, and balanced two-broker work. Every sample
again used a fresh native PostgreSQL 18.6 cluster, broker set, ports, namespace,
and queue with durability enabled. These are local non-quiesced diagnostics.

The final dependency-safe deletion and generation-retention candidate repeated
that full protocol. SQLite/PG1/PG2 median lifecycle rates were
767/1,785/2,362 jobs/s with 0.7%/0.5%/1.3% variation; PostgreSQL admission
medians were 9,735 and 9,507 jobs/s. All 15 measured samples again completed the
exact 10,000 accepted IDs once, with zero duplicates, exact terminal counts, and
work on both PostgreSQL brokers. Every measured sample used fresh native storage,
processes, ports, namespaces, and queues with PostgreSQL durability enabled; the
non-quiesced host still makes these local engineering diagnostics only.

After the final generation-lifecycle review fixes, the same protocol measured
SQLite/PG1/PG2 median lifecycle rates of 759/1,792/2,335 jobs/s with
0.5%/0.6%/1.0% variation. PostgreSQL admission medians were 9,922 and 9,465
jobs/s. All 15 measured samples preserved the exact 10,000 accepted, invoked,
unique, and terminal IDs with zero duplicates; the two PostgreSQL brokers split
work 5,024/4,976 or 5,040/4,960. Every sample again used fresh native storage,
processes, ports, namespaces, and queues with durability enabled. These remain
local, non-quiesced engineering diagnostics rather than publishable claims.

The final queue-lifecycle, durable Cloud read-model, and post-commit maintenance
candidate repeated the campaign after all correctness fixes. SQLite/PG1/PG2
median lifecycle rates were 766/1,733/2,276 jobs/s with 1.1%/0.9%/1.9%
variation; PostgreSQL admission medians were 9,622 and 9,372 jobs/s. Every one
of the 15 measured 10,000-job samples retained exact accepted, invoked, unique,
and terminal ID sets with zero duplicates. Both PostgreSQL brokers participated
in every two-broker sample, with distributions between 5,152/4,848 and
5,024/4,976. Each sample again used fresh native storage, processes, ports,
namespaces, and queues with PostgreSQL 18.6 durability enabled. These results
remain local engineering diagnostics from a non-quiesced host.

The event-retention race fix repeated the same native protocol on the final
worktree. SQLite/PG1/PG2 lifecycle medians were 750/1,525/2,492 jobs/s with
0.1%/0.4%/1.8% variation; enqueue medians were 4,321/9,121/8,492 jobs/s. All
150,000 measured jobs again preserved exact ID conservation, zero duplicates,
exact terminal counts, and participation by both PostgreSQL brokers.
PostgreSQL durability remained fully enabled, and every sample used fresh
processes, databases, ports, namespaces, and queues.

The shutdown-drain and DLQ-repair candidate repeated the full native campaign
after the final lifecycle changes. SQLite/PG1/PG2 lifecycle medians were
722/1,366/2,357 jobs/s with 1.4%/1.0%/2.1% variation; enqueue medians were
4,207/7,708/7,960 jobs/s, while PostgreSQL processing medians were 1,641 and
3,376 jobs/s. All 150,000 measured jobs retained exact accepted, invoked,
unique, and terminal ID sets with zero duplicates. Both PostgreSQL brokers
participated in every two-broker sample, with fully durable PostgreSQL 18.6 and
fresh storage, processes, ports, namespaces, and queues. The non-quiesced host
makes these local engineering diagnostics rather than publishable claims.

After extending shutdown admission to every PostgreSQL manager surface and
making direct-child removal atomic, the candidate repeated that protocol once
more. SQLite/PG1/PG2 lifecycle medians were 738/1,462/2,530 jobs/s with
0.6%/2.3%/1.6% variation; enqueue medians were 4,309/8,639/8,425 jobs/s, while
PostgreSQL processing medians were 1,756 and 3,617 jobs/s. Relative to the
immediately preceding candidate, PostgreSQL lifecycle medians increased by
7.0% with one broker and 7.3% with two. All 150,000 measured jobs again retained
exact accepted, invoked, unique, and terminal ID sets with zero duplicates, and
both PostgreSQL brokers participated in every two-broker sample. Each sample
used a fresh native PostgreSQL 18.6 cluster, broker process set, ports,
namespace, and queue with full durability. These remain local non-quiesced
engineering diagnostics, not publishable cross-project claims.

### Native PostgreSQL 15–18 compatibility benchmark

The 2026-08-26 compatibility campaign ran PostgreSQL 15.19, 16.15, 17.11,
and 18.6 natively on the same host. It used fresh clusters and independent
one/two/four-process broker topologies for every sample, one discarded warm-up
and seven measured 10,000-job samples per cell. All 840,000 measured IDs were
accepted, invoked, and completed exactly once with zero duplicate invocations,
deadlocks, or PostgreSQL temporary spill.

Lifecycle medians ranged from 6,550–6,945 jobs/s with one broker,
8,004–8,494 with two, and 7,168–7,788 with four. PostgreSQL 18.6 led the
one- and four-broker medians; PostgreSQL 15.19 led the two-broker median by
0.7%, within overlapping confidence intervals. The topology effect was larger
than the version spread: two brokers improved every major by 18.2–23.9%, while
four brokers were 7.6–12.8% slower than two at a fixed 16 consumers.

See the complete
[Native PostgreSQL 15–18 Engineering Benchmark](../benchmarks/postgres-versions-2026-08-26.md)
for methodology, CV and Student-t CI95, command-tail latency, WAL per job,
broker fairness, integrity totals, limits, reproduction controls, and the raw
artifact digest. PostgreSQL 15 was part of that campaign and has since left the
tested matrix; the benchmark runner now defaults to majors 17, 18, and 19.

### PostgreSQL 18 bottleneck tuning

The follow-up PostgreSQL 18 analysis retained four narrow hot-path changes.
Journal catch-up reads scale from 1,000 to a bounded maximum of 4,096 events;
authoritative projection repair issues at most 1,000 IDs per query; and exact
completion metrics use one canonical queue order and one CTE for bucket plus
lifetime-total updates. Claim no longer performs an autonomous queue-state
sentinel insert because the locked claim transaction already creates a missing
row. TTL expiry remains autonomous to preserve destruction/job versus
queue-state lock order.

At four brokers and batch 100, the code candidate did not establish a
throughput win: lifecycle medians were 6,740 and 6,776 jobs/s with overlapping
CI95 intervals. It did reduce median-of-sample `ACKB` p95 from 165.8 to
108.9 ms and transaction count by 4.7%, while `PULLB` p95 and WAL/job increased.
The strongest throughput result came from configuration: at pool 4 and 250 ms
polling, batch 250 improved the four-broker lifecycle median from 7,478 to
8,362 jobs/s (+11.8%) versus batch 100, with non-overlapping CI95 intervals and
41.7% fewer commits. Larger commands increased p95 latency, WAL/job, and
temporary spill, so batch 100 remains a latency-oriented option.

See
[PostgreSQL 18 Multi-Broker Performance Analysis](../benchmarks/postgres-performance-analysis-2026-08-26.md)
for the `pg_stat_activity` bottleneck evidence, 100,000-job diagnostics, batch
and pool sweeps, `work_mem` comparison, rejected changes, exact integrity
totals, caveats, and raw artifact hashes.

The subsequent profile-driven PostgreSQL-only work batches fenced heartbeats,
replaces per-event retained-window scans with exact transactional counters, and
bounds `PUSHB`/dashboard snapshot work. See
[PostgreSQL 18 Hot-Path Optimization Verification](../benchmarks/postgres-hot-path-optimizations-2026-09-03.md)
for the controlled before/after evidence, rejected high-water design, scope,
and correctness boundaries.

### PostgreSQL 18 ten-broker functional diagnostic

The opt-in native test extends the functional topology to ten bunqueue
processes sharing one PostgreSQL 18.6 database. Its checked workload uses four
consumer connections per broker, 20,000 steady-state jobs, 5,000 recovery jobs,
250-job batches, a four-connection broker pool, 250 ms polling, and the
production 30-second lease. It kills two owners holding 200 active leases and
asserts exact ID conservation, exclusive delivery, stale-token rejection,
survivor health, eventual database completion, one retry per recovered lease,
and zero new PostgreSQL deadlocks.

The test emits a `POSTGRES_TEN_BROKER_SOAK` JSON record containing timings,
per-broker claims, and database-stat deltas. Exploratory 2026-08-27 samples
informed the test shape, but their raw native-host records were not retained;
their numerical throughput, RTO, WAL, temporary-I/O, and statement-attribution
values are therefore deliberately excluded from published evidence. A future
performance publication must retain the raw JSON, environment manifest,
PostgreSQL settings/stat snapshots, sample order, integrity totals, and hashes
before quoting measurements. Until then this suite is functional/fault
evidence, not a capacity benchmark.

### Enterprise multi-broker hardening (pruning, deadlocks, crons, event stream, GC, rate-limit status)

- **Targeted prune eviction without full-queue reload storms, non-blocking lock contention deferral, and batched prune outbox writes** (`completionLifecycle.ts`, `postCommitMaintenance.ts`, `store.ts`, `runtimeMaintenance.ts`, `dlqLifecycle.ts`, `events.ts`, `batchSnapshot.ts`, `projectionRefreshes.ts`, `snapshot.ts`, `state.ts`): `prunePostgresCompletionTombstones()` and its non-blocking counterpart `tryPrunePostgresCompletionTombstones()` run a lockless `hasCompletionRetentionOverflow()` pre-check on `bunqueue_completions_recent_idx`, exit as soon as `batch.selected < limit` (eliminating the wasted second empty-pass transaction), and batch all per-queue `completions-pruned` outbox inserts into one `INSERT INTO bunqueue_events ... FROM unnest(...) WITH ORDINALITY ... RETURNING id, queue` plus one batched `SELECT pg_notify(...) FROM unnest(...)` carrying `retentionRequested: true` and the pruned job IDs instead of serial per-queue `recordPostgresEvent()` calls or queue-wide invalidations (`queue-completions-pruned` / `queue-dlq-pruned`). Post-commit (`store.ts`), periodic, and startup (`runtimeMaintenance.ts`) sweeps call `tryPrunePostgresCompletionTombstones()` (`pg_try_advisory_xact_lock`); when a peer already holds the namespace-global `completion-retention` lock, `PostgresPostCommitMaintenance` treats `POSTGRES_MAINTENANCE_CONTENDED` as non-degrading, clears stale prior errors, and schedules a deferred retry on `retryDelayMs` so healthy peers never hit `55P03` lock timeouts or flip `/ready` to `503` while still converging once the lock releases (`test/repro-postgres-event-drain-stall-and-completion-lock.test.ts`). Receiving brokers evict only those IDs locally (`evictPrunedCompletions` / `evictPrunedDlq`) with per-job refresh superseding and startup-buffer replay, eliminating the full-queue `REPEATABLE READ` reload storms and gigabytes of temporary spill under sustained multi-pod retention (`test/repro-postgres-completion-prune-no-queue-reload.test.ts`, `test/repro-postgres-enterprise-wave-a.test.ts`). Repeat `ackBatch()` in `terminalDelivery.ts` likewise refreshes only the affected IDs and new repeat successor IDs grouped by queue (`refreshJobs(ids, queue)`) instead of reloading full queues.
- **Cross-queue `40P01` metric deadlock elimination, deferred-commit partition isolation, & throttled commit-time bucket GC** (`outcomes.ts`, `recovery.ts`, `flowFailures.ts`, `metricSchema.ts`, `metricWrites.ts`, `schema.ts`, `schemaCompatibility.ts`, `schemaFingerprint.ts`, `schemaInitialization.ts`, `transactionRetry.ts`): `failParentOnFailure` and lease-expiry recovery defer per-queue `'failed'` metric writes and flush them once in canonical sorted queue order via `recordPostgresMetricAdditions()` at transaction end (with `recoverExpiredPostgresLeases()` wrapped in `runPostgresTransactionWithRetry`), eliminating cross-queue `40P01` deadlocks. `recordPostgresMetricAdditions()` stages both per-transaction deltas and optional minute-throttled `prune_before` cutoffs (cached once per 60 s minute bucket per `(namespace, queue, type, limit)` in a `PostgresContext`-scoped `WeakMap` committed only after `runPostgresTransactionWithRetry` commits) into `bunqueue_metric_pending`, and the `DEFERRABLE INITIALLY DEFERRED` `bunqueue_apply_metric_pending` trigger (schema v23) executes expired-bucket pruning (`ORDER BY queue, metric_type, minute FOR UPDATE OF bucket SKIP LOCKED`) and bucket/total upserts inside PostgreSQL `COMMIT` after `event-commit(ns)`, preventing both `idle in transaction` partitioned-peer `55P03` lock convoys and AB-BA `40P01` prune/commit deadlocks (`test/repro-postgres-metric-deferred-commit.test.ts`).
- **Grouped claim `SKIP LOCKED`, group-state retention, and batched cron isolation** (`claimSelection.ts`, `groupStateRetention.ts`, `crons.ts`, `cronBatch.ts`): `selectGroupedCandidates()` applies `LIMIT` after `FOR UPDATE OF job SKIP LOCKED` rather than inside the `selected` CTE so row-locked top candidates never under-claim parallel pulls; `groupStateRetention.ts` adds `AND NOT EXISTS (live job)` to `UPDATE bunqueue_group_state SET last_served = NULL` so concurrent inserts never have `last_served` cleared; `processPostgresCrons()` / `drainDuePostgresCrons()` filters `next_run > 0` (preventing exhausted crons from refiring infinitely) and drains up to `maxDrain = Math.max(limit, 1000)` due crons per flight in keyset-paginated `(next_run, name)` chunks (`chunkSize = Math.min(limit, 100)`), running a single `runPostgresTransactionWithRetry` batched transaction per chunk (`ORDER BY name ASC FOR UPDATE SKIP LOCKED`, `admitPostgresJobsBatchWithAdmissions`, and `UPDATE bunqueue_crons ... FROM unnest(...)`) with automatic rollback and per-cron serial fallback (`processCronNamesSerially`) on intra-batch `uniqueKey` conflicts or poison-pill errors (`reconcilePostgresCronsOnStartup()` skips `max_limit`-exhausted rows while preserving overdue restart reconciliation; `test/repro-postgres-enterprise-wave-a.test.ts`).
- **Event-stream teardown, per-step liveness refresh, sticky-503 prevention, commit-GC backoff, rate-limit status, and lease-renewal contention resilience** (`events.ts`, `storageHealth.ts`, `runtime.ts`, `telemetry.ts`, `eventRetention.ts`, `eventCommitGc.ts`, `queries.ts`, `leaseRenewal.ts`, `application/postgres-queue-manager/lease.ts`): `PostgresEventStream.close()` wraps `subscription.unlisten()` in `try/finally` so pending waiters always unblock even during PostgreSQL failover; `drainLoop()` and `convergeEventRetention()` refresh `PostgresStorageHealthTracker.touchFlight('event-stream')` after each completed SQL round-trip (including inside `tryTrimPostgresQueueEvents()` / `prunePostgresQueueEvents()` / `synchronizedRetainedEventCount()`) so multi-step drains under elevated WAN latency never falsely trigger `stallThresholdMs` degradation while genuinely hung queries still fail at the exact threshold (`test/repro-postgres-event-drain-stall-and-completion-lock.test.ts`); `drain()` clears stale `event-stream` health errors on idle catch-up polls; `PostgresEventCommitGc` applies exponential error backoff (`250 ms` × `2^(n-1)`, capped at `idleDelayMs`, default `60 s`) instead of hot-looping at 40 qps during outages; `renewPostgresLeases()` wraps its fenced renewal transaction in `runPostgresTransactionWithRetry()` so transient `40001`/`40P01`/`55P03` rollbacks retry instead of dropping active renewals; `PostgresQueueManagerLease.renewLeaseBatch()` queues non-blocking `projectionRefreshes.request()` when a concurrent `updateProgress()`/event supersedes the direct projection ticket of an already-renewed lease instead of blocking `JobHeartbeat`/`JobHeartbeatB` on a synchronous `refreshJobs()` round-trip (while unrenewed/stale tokens still synchronously repair via `refreshJobs()`, `test/repro-postgres-lease-renewal-contention.test.ts`); and `PostgresQueueManagerQueries.getQueueLimitStatus()` returns `rateLimitTtl: 0` when a rate limit is null/expired and clamps `rateLimitTtl` to `[0, duration]` under negative host clock skew (`test/repro-k8s-drain-events-gc-ratelimit.test.ts`, `test/repro-postgres-workflow-enterprise-wave-c.test.ts`).
- **Hot-path SQL, binary `BYTEA[]` transport, and zero-reload direct event projections** (`directEvents.ts`, `directAdmissions.ts`, `startup.ts`, `state.ts`, `delivery.ts`, `terminalDelivery.ts`, `claimSelection.ts`, `claimSelectionTags.ts`, `groupClaims.ts`, `claims.ts`, `expiry.ts`, `eventRetention.ts`, `batchEvents.ts`, `batchAdmission.ts`, `claimBatch.ts`, `batchCompletion.ts`, `leaseRenewal.ts`, `dependencyPromotion.ts`, `context.ts`): `PostgresDirectEvents` coordinates locally committed writes (`push`, `pushBatch`, `claim`, `ack`, `ackBatch`) with commit-ordered journal events so neither the originating broker nor peer brokers issue redundant `loadJobProjections()` queries when an event already carries an authoritative job/state payload (or a `removeOnComplete` completion payload), falling back to `projectionRefreshes` on concurrent remote interleavings, invalidations, or missing payloads (verified in TLC `PgDirectEventProjection.tla`: `199,586,662` generated / `45,533,897` distinct states, depth `30`, `0` errors; remote events during an active `queueLoads.isLoading(queue)` refresh fall back to `projectionRefreshes` to preserve #161 read-model fencing; `test/repro-postgres-profiling-hotpaths.test.ts`). Batch writers send native `BYTEA[]` arrays via `tx.array(..., 'BYTEA')` instead of Base64-encoded `TEXT[]` + `decode()`, pin every `UPDATE bunqueue_jobs ... FROM unnest(...)` with `AND job.id = ANY($ids)` to prevent stale-statistics full-namespace scans, select ungrouped claim candidates directly with `FOR UPDATE OF job SKIP LOCKED` (eliminating the self-join CTE) and grouped candidates via `capacities AS MATERIALIZED` + `CROSS JOIN LATERAL` on `bunqueue_jobs_group_ready_idx` (`AND job.group_id IS NOT NULL`) + ordered `selected AS MATERIALIZED` with a `LATERAL` `FOR UPDATE SKIP LOCKED` outer `LIMIT`, drive `repairResolvedPostgresDependencyConsumers` from a `WITH RECURSIVE` loose index scan over `bunqueue_dependencies_pkey` joined by primary key to `bunqueue_jobs` (avoiding full-queue scans when no live dependency rows exist), bound `PostgresDirectEvents.invalidationEpochs` with an `LRUMap(4096)` advancing a monotonic floor epoch on eviction, skip `removeClientWorkers` SQL deletes on disconnects of producer-only `clientId`s via a bounded `seenWorkerClients` `LRUMap(8192)` in `PostgresQueueManagerServices` (`test/repro-postgres-round2-profiling-optimizations.test.ts`), stage `bunqueue_metric_pending` before `bunqueue_events` so the deferred metric trigger runs before the `event-commit` advisory lock is held longer than necessary, collapse inline event retention into one CTE (`tryPrunePostgresQueueEventsInline`), skip empty TTL transactions in `expirePendingPostgresJobs()` via a 1-row autocommit probe on `bunqueue_jobs_ttl_pending_idx`, and cache per-context `exclusiveQueueHints` in `claims.ts` to skip wasted `FOR SHARE` rollback+retry cycles on rate-limited, concurrency-limited, or grouped queues.

## Related docs

- [Executable PostgreSQL multi-broker example](../../examples/postgres-multibroker/README.md):
  disposable PostgreSQL 18.6, three active brokers, four asserted public-SDK
  scenarios, bounded HTTP/polling/scenario waits, behaviorally enforced shared
  concurrency and fixed-window rate limits, priority/delay scheduling, and
  multi-phase application plus container/network/volume/image teardown. A
  forced-timeout campaign and focused fake-Docker regressions prove the failure
  path. The user-facing walkthrough and validation report start at
  `/examples/postgres-multibroker/`.
- [Persistence](./persistence.md): unchanged SQLite engine.
- [Configuration & Entrypoint](./configuration.md): driver resolution and
  bootstrap selection.
- [TCP Server Command Handlers](./tcp-server-handlers.md): async durable handler
  adapters.
- [Data Model](../data-model.md): PostgreSQL tables, indexes, and lease fields.
- [Shared Timers & Durations](./shared-timers.md): the timers behind the
  runtime cadences, retry delays, and long-poll waits.
- [Architecture](../architecture.md): single-broker SQLite and multi-broker
  PostgreSQL deployment topologies.
