# Architecture Overview

bunqueue is a job queue for the [Bun](https://bun.sh) runtime (`>= 1.4.0`). Its default
engine combines **sharded in-memory priority queues** with a **write-behind SQLite store**
(WAL + native MessagePack). An optional server-only **PostgreSQL 17-19** engine (19.0
pinned and recommended) makes the database authoritative for active-active multi-broker
deployments. Both server engines expose a binary **TCP** protocol on port `6789` and an
**HTTP / REST / SSE / WebSocket** API on port `6790`. The SQLite engine also runs
in-process behind the BullMQ-style SDK, powers the **Workflow/Saga engine**, and fronts a
native **MCP server** (79 primary tools).

Zero external runtime dependencies ship in `package.json`: MessagePack
(`src/shared/msgpack/`), cron parsing (`Bun.cron`), SQLite (`bun:sqlite`), PostgreSQL
(`Bun.SQL`), TLS, heaps, skip-lists, and locks are built on native TypeScript and Bun
primitives (`@modelcontextprotocol/sdk` is an optional peer for `bunqueue-mcp`).

- **Single server composition root:** bare `bunqueue` and `bunqueue start` both validate
  CLI/file/env settings via `resolveServerConfig` (`src/config/settings.ts`) and boot
  through `bootServer()` (`src/infrastructure/server/bootstrap.ts`).
- **Canonical client parity:** `bunqueue-client` is generated from `src/client` (differing
  only at runtime I/O boundaries); see [Canonical Client Parity](./features/client-runtime-parity.md).
- **Optional agent journal:** `bunqueue/agents` (`src/agents/`) provides provider-independent
  turn/progress/effect journaling in a dedicated SQLite file without coupling to queue or
  workflow internals ([Agent Integrations](./features/agent-integrations.md)).
- **Container packaging & harness:** Alpine (default), Debian, slim, and distroless images
  ship from one release commit ([Docker Images](./features/docker-images.md)); contributor
  gate tooling lives in [Agent Harness Reliability](./features/agent-harness.md).

```
Producers ──add()──┐                          ┌──process()── Consumers
                   ▼                          ▼
            ┌──────────────────────────────────────┐
            │  Transports: embedded · TCP · HTTP    │
            └──────────────────┬───────────────────┘
                               ▼
                       ┌──────────────┐
                       │ QueueManager │  N shards + global indexes
                       └──────┬───────┘
                ┌─────────────┼──────────────┐
                ▼             ▼              ▼
          In-memory     SQLite (WAL)    Background tasks
          priority Qs   write-behind    (scheduler, stall,
                        + recovery       DLQ, cleanup, locks)
```

## Technology Stack & Rationale

| Choice | Where | Why |
| --- | --- | --- |
| **Bun runtime (`>=1.4.0`)** | `package.json`, `src/require-bun.ts`, `src/bun-only.ts` | Native TCP/TLS (`Bun.listen`), `bun:sqlite`, `Bun.randomUUIDv7()`, `Bun.s3`, single-binary compile; import-time Bun guards reject Node. |
| **`bun:sqlite` (WAL)** | `src/infrastructure/persistence/sqlite/` | Embedded ACID persistence with concurrent readers and zero external daemon. |
| **Bun `SQL` + PostgreSQL 17-19** | `src/infrastructure/persistence/postgres/` | Optional multi-broker authority via row/advisory locks, `SKIP LOCKED`, DB-clock leases, and commit-ordered events. |
| **Bun `cron`** | `src/infrastructure/scheduler/cronParser.ts` | Native 5-field calendar/timezone/DST evaluation plus 6-field seconds adapter. |
| **Native MessagePack** | `src/shared/msgpack.ts`, `src/shared/msgpack/` | Zero-dep binary codec: single-pass validated decode (zero per-frame `DataView`, depth/UTF-8 bounds, safe `__proto__`), `<= 64`-char inline ASCII encode, direct `bin` encoding, and zero-decode `PUSH`/`PUSHB` `RawMsgpackData` pass-through (`rawData.ts`, `rawScan.ts`, `tcpDecode.ts`). |
| **Native TCP + TLS + `SIGHUP`** | `src/infrastructure/server/tcp.ts`, `tlsReload.ts` | Length-prefixed binary frames (~100k+ ops/s); live all-or-nothing TLS cert reload on `SIGHUP` (`SO_REUSEPORT`, keeping open sockets). |
| **4-ary heaps & chunked temporal indexes** | `src/shared/minHeap.ts`, `src/domain/queue/priorityQueue.ts`, `temporalIndex.ts` | Cache-local 4-ary priority/delayed heaps and sorted 128-entry `Float64Array` temporal chunks with reverse job-ID deletion. |

## Layered Architecture

Dependencies point **inward**: `domain` depends only on `shared`; `application` depends on
`domain`; `infrastructure`, `client`, `cli`, and `mcp` depend on `application` + `domain`.

```
shared  ←──────────── (utilities used by all layers)
  ▲
domain        Pure business logic — no I/O (Shard, PriorityQueue, DlqShard, types)
  ▲
application   Use cases: QueueManager, stateless operations/, managers, background tasks
  ▲
infrastructure  External edges: SQLite/PostgreSQL, TCP/HTTP servers, cron, S3, Cloud
  ▲
client · cli · mcp   Facades: SDK (Queue/Worker/Flow/Workflow), CLI/TUI, MCP server
```

- **`domain/`:** pure, synchronous entities (`Shard`, column-backed `IndexedPriorityQueue`,
  lazy `GroupScheduler`, `groupSchedulerBatch.ts`, `DlqShard`, `UniqueKeyManager`,
  `LimiterManager`, `GroupLimiterManager`, `groupLimiterStatus.ts`, `ExpiryWakeTimers`,
  `DependencyTracker`, `TemporalManager`, `WaiterManager`, `ShardCounters`,
  `jobStreamStore.ts`, `CompactJob` with lazy `_rawData` pass-through and direct
  `MSGPACK_ENCODE` slab serialization), `domain/relay/` (`RelayStore`, `topicMatcher.ts`),
  shared `src/domain/job/options.ts` validation, `src/domain/types/errors.ts`
  (`ErrorCode`, `BunqueueError`, `GroupMaxSizeExceededError`),
  `src/domain/types/jobs/telemetry.ts`, `timeoutRule.ts`, `cancellation.ts`, and
  `flowFailureRepair.ts`.
- **`application/`:** thin `QueueManager` façade inheriting capability modules under
  `queue-manager/` (including `groupAdmin.ts` and `relay.ts`), stateless hot-path algorithms under
  `operations/` (`push*`, `pull*`, `pullClaimHelpers.ts`, `ack*`, `checkpointResult.ts`,
  `groupMaintenance.ts`, `jobCancel.ts`, `completedRemoval.ts`, `jobMoveOperations.ts`,
  `jobFieldsUpdate.ts`, `jobClaim.ts`) wired via `ContextFactory`, `RelayManager` (lock-independent
  namespace-partitioned pub/sub coordinator), `EventsManager` (bounded per-queue replay ring
  backing `lastEventId`), plus `dlqManager.ts`/`dlqRetry.ts`, `completedCleanup.ts`,
  `completedRetry.ts`, `emptyQueueCleanup.ts`, `clientOwnership.ts`/`clientTracking.ts`,
  `orphanRecovery.ts`, `flowChildFailure.ts`, `repeatJobs.ts`, `DependencyResultTracker`,
  and `QueueStatsAggregator`.
- **`infrastructure/`:** `StorageAdapterRegistry` + `ServerStorageManager` selecting
  `SqliteStorage` (`persistence/sqlite/`, including `relay.ts`) or `PostgresQueueStore` +
  `PostgresQueueManager` (`persistence/postgres/` including `checkpointResult.ts`,
  `concurrencyWake.ts`, `claimSelectionGroupBatch*.ts`, `groupBatchWake.ts`, `groupQueries.ts`,
  `groupJobQueries.ts`, `groupMaintenance.ts`, `groupRepair.ts`, `delayMutations.ts`,
  `retryTerminalBatch.ts`, `relay.ts`, `relayAdmin.ts`, `relayHub.ts`, `relaySchema.ts`,
  `relaySchemaFingerprint.ts`; `application/postgres-queue-manager/` including `groups.ts`,
  `limitViews.ts`, and `relay.ts`), TCP/HTTP listeners (`http*.ts`, `httpSecurity.ts`,
  `ws/httpWebSocket.ts`, `tcp/security.ts`, `handlers/groupAdmin.ts`,
  `handlers/relay.ts`, `tcp/relaySubscriptions.ts`, `jobStreamSse*.ts`, `tlsReload.ts`,
  `shutdownCoordinator.ts`), `CronScheduler`, `S3BackupManager`,
  `CloudAgent` (with `cloud/queueAdapter/` Strategy), and `QueueCountsScheduler`.
- **`client/`:** thin façades (`Queue`, `JobScheduler`, `Relay`, `Worker`, `SandboxedWorker`,
  `QueueEvents`, `QueueEventsProducer`, `FlowProducer`, `QueueGroup`, `Bunqueue`,
  `ConcurrencyPool`, `AsyncFifoQueue`, `LockManager`, `Workflow`/`Engine`,
  `Forwarder`, `TcpPool`) with split `runtime/` and `types/` directories,
  `telemetry*.ts` (`MetricNames`, `TelemetryAttributes`, `Gauge`, `withDetachedContext`, `trace`
  zero-dependency OpenTelemetry producer/consumer instrumentation),
  `jobClone.ts`, `worker/{poolLease,checkpointHook,workerTtl}.ts`,
  `sandboxed/runtime/ttl.ts`, unified `client/jobWait.ts`, and dedicated TCP
  event/stream/relay subscriptions.
- **`shared/`:** `fnv1a`/`uuid`/`shardIndex`, `RWLock`/`AsyncLock` (`lockTimeoutMs`),
  `Semaphore`, `LRUMap`/`BoundedSet`/`BoundedMap`/`TtlMap`, `MinHeap`, `SkipList`,
  `Histogram`, `Logger`, `storageHealth.ts`, `webhookValidation`, `ssrfFetch.ts`, `timers.ts`
  (`safeTimeout`/`safeInterval`/`safeDeadline`/`clampTimerDelay`), and `durations.ts`.
- **`cli/`:** `commandRegistry.ts`-driven CLI verbs, `globalOptions.ts`, `healthEndpoint.ts`,
  and zero-dep `top/` live TUI.
- **`mcp/`:** `bunqueue-mcp` over stdio or opt-in Streamable HTTP (`serverFactory.ts`,
  `httpTransport.ts`, `httpSecurity.ts`, `httpSessions.ts`), registering **79 primary tools**
  plus 3 opt-in workflow tools, 5 resources, 2 templates, and 3 prompts over `McpBackend`
  (`backend/embedded/`, `backend/tcp/`), with opt-in toolsets, confirmation guards, and
  SystemOne decision models.

### Structural Boundaries

Every TypeScript source file under `src/` is capped at **300 lines**, public entry points
remain thin façades (`<= 50` lines), and public types live in dedicated `types/` modules
(enforced by `test/source-architecture.test.ts`, which also forbids `:line` references
into thin façades):

| Public façade | Focused implementation | Dedicated contracts |
| --- | --- | --- |
| `application/queueManager.ts` | `application/queue-manager/`, `operations/`, `background/` | `application/types/` |
| `client/queue/queue.ts` | `client/queue/runtime/`, `client/queue/operations/` | `client/queue/types/` |
| `client/worker/worker.ts` | `client/worker/runtime/`, `processor*.ts`, `ackBatcher.ts`, `workerPull.ts` | `client/worker/types/` |
| `client/sandboxed/worker.ts` | `client/sandboxed/runtime/`, `wrapper.ts`, `queueOps.ts` | `client/sandboxed/types/` |
| `infrastructure/persistence/sqlite.ts` | `infrastructure/persistence/sqlite/`, `writeBuffer*.ts`, `schema.ts` | `infrastructure/persistence/types/` |
| `infrastructure/persistence/postgres.ts` | `infrastructure/persistence/postgres/` | `infrastructure/persistence/postgres/types.ts` |
| `application/postgresQueueManager.ts` | `application/postgres-queue-manager/` | `application/postgres-queue-manager/state.ts` |
| `infrastructure/server/storageManager.ts` | `infrastructure/server/storageAdapter.ts` | `config/types.ts` |

## Component Diagrams & Transport Model

```
┌──────────────────────────────────────────────────────────────────────────────┐
│                                  CLIENTS                                     │
│  Queue · FlowProducer · Workflow Engine · Worker · CLI · MCP (stdio/HTTP)    │
│        │                                                       ▲             │
│        ▼  embedded? in-process call ───────────────────────────│             │
│   ┌─────────┐                                            ┌─────────┐         │
│   │ TcpPool │◄────────── msgpack frames (TCP/TLS) ──────►│ TcpPool │         │
│   └────┬────┘                                            └────┬────┘         │
└────────┼──────────────────────────────────────────────────────┼──────────────┘
         │ :6789 TCP                                            │
┌────────┼─────────────────────── SERVER ───────────────────────┼──────────────┐
│        ▼                                                      ▼              │
│  ┌───────────┐   handleCommand()   ┌───────────┐   :6790  ┌────────────────┐ │
│  │ TcpServer │◄───── dispatch ────►│ QueueMgr  │◄────────►│ HttpServer     │ │
│  │ (frames,  │   (auth, routers,   │           │  REST    │ /jobs /stats   │ │
│  │ pipelining│    handlers)        │           │  SSE/WS  │ /metrics /hlth │ │
│  └───────────┘                     └─────┬─────┘          └────────────────┘ │
│                                          │                                   │
│   ┌──────────────────────────────────────┴───────────────────────────────┐   │
│   │  N Shards (power of 2, cap 64): shardIndex(queue) = fnv1a & MASK     │   │
│   │  Shard[0..N-1]: PQueue, GroupScheduler, DLQ, Dedup, Limiter, RWLock  │   │
│   │  processingShards[0..N-1] + processingLocks[0..N-1]                  │   │
│   │  Global indexes: jobIndex · completedJobs · depCompletions ·         │   │
│   │  jobResults · removedResults · customIdMap · jobLogs · jobLocks      │   │
│   └──────────────────────────────────┬───────────────────────────────────┘   │
│                                      ▼                                       │
│   WriteBuffer (10 ms / 100 jobs) ─► SQLite (WAL, msgpack) + Background Tasks │
└──────────────────────────────────────────────────────────────────────────────┘
```

In PostgreSQL multi-broker mode, each broker replaces the in-memory-authoritative manager
and SQLite write buffer with a `PostgresQueueManager` backed by a shared database:

```
Clients ──► Broker A (TCP/HTTP) ──┐
                                  ├──► PostgreSQL 17-19
Clients ──► Broker B (TCP/HTTP) ──┘    jobs · leases · limits · cron · events
                 ▲                         │
                 └──── LISTEN/NOTIFY + durable event cursor ────┘
```

- **Unified dispatch:** TCP and HTTP decode requests into typed commands and route them
  through `handleCommand`. Each client socket carries a 64 MiB ordered write queue
  (resumed on `drain`, cleared on reconnect) and an abort signal that cancels long-poll
  waiters on disconnect or server shutdown drain.
- **Transport-level subscriptions:** `SubscribeEvents` (`tcp/eventSubscriptions.ts`, supporting
  optional `lastEventId` replay from `EventsManager`'s bounded per-queue ring buffer or
  PostgreSQL commit-ordered `bunqueue_events` with live-arrival deduplication),
  `SubscribeJobStream` (`tcp/jobStreamSubscriptions.ts`, `application/jobStreamManager.ts`,
  `postgres/jobStream*.ts`), and `RelaySubscribe`/`RelayUnsubscribe` (`tcp/relaySubscriptions.ts`)
  maintain socket-owned subscriber registries, sending unsolicited `type: 'event'` /
  `type: 'stream'` / `type: 'streamEnd'` / `type: 'relayMessage'` / `type: 'relayLag'` frames
  strictly after the subscription ACK.

## Deployment Modes

- **(a) Embedded (in-process):** `new Queue('q', { embedded: true, dataPath: './q.db' })`
  runs `QueueManager` inside the app process (no sockets/serialization; single writer per
  SQLite file).
- **(b) Standalone SQLite server:** `bunqueue start` runs TCP `:6789`, HTTP `:6790`, cron,
  S3 backup, Cloud uplink, and graceful shutdown.
- **(c) Multi-broker PostgreSQL server:** two or more `bunqueue start` processes with
  `storage.driver: 'postgres'`, unique broker IDs, and one PostgreSQL 17-19 namespace
  (server-only; not used in embedded mode).
- **(d) Distributed producer/consumer:** separate `Queue` and `Worker` processes against
  one or more brokers over TCP/TLS.
- **(e) Edge store-and-forward:** `embeddedQueue.forward({ to, queue })` drains local
  persistent jobs to a remote broker using deterministic `fwd:<queue>:<localId>` IDs
  ([Store-and-Forward](./features/store-and-forward.md)).

## Request Data Flows

### PUSH (`Queue.add`)

1. Client calls `QueueManager.push()` (embedded) or sends `PUSH`/`PUSHB` over `TcpPool`.
2. TCP server authenticates and routes to `pushJob()` / `pushJobBatch()`
   (`operations/push.ts`, `operations/pushBatch.ts`).
3. `operations/pushContext.ts` reference-counts the target queue (closing races against
   empty-queue cleanup) and acquires ascending shard write locks.
4. Under the lock, `pushAdmission.ts` inspects custom-ID, dedup, dependency, and parent
   state without mutating RAM.
5. **Persistence-before-RAM boundary:** durable inserts, terminal ID retirements, dedup
   replacements, active-key transfers, and parent links commit in one immediate SQLite
   transaction (`sqlite/admission.ts`) before RAM publication; plain buffered inserts
   enter `WriteBuffer`. On storage error, old durable and RAM state stay untouched.
6. Heap/wait-set membership, `jobIndex`, counters, and ownership publish together;
   `pushed` (and deferred `job:waiting-children`) emit after unlock.
7. PostgreSQL mode executes an authoritative database transaction and refreshes the
   accepting broker's local projection before acknowledging.

### PUSHF (`FlowProducer`)

1. Client preallocates IDs and compiles all roots into one validated `PUSHF` graph.
2. Broker validates bounds, IDs, queues, edge symmetry, and acyclicity before mutation.
3. SQLite mode locks custom-ID and affected queue shards in ascending order, commits all
   nodes in one immediate transaction (when `dataPath` is set), and publishes all heaps
   and dependency edges atomically before releasing locks so no leaf runs against a
   partial graph. Legacy `PUSH` + `UpdateParent` remains supported for older SDKs.
4. PostgreSQL mode commits the complete graph, dependency edges, and `pushed` events in
   one transaction.

### PULL (`Worker` poll)

1. Worker sends `PULL`/`PULLB` (with optional lease TTL/owner, `minWaitMs`, `minWaiting`,
   `tags`).
2. `operations/pull.ts` acquires the queue shard lock and runs `pullStateTransition.ts`.
   Ungrouped queues pop from the primary 4-ary heap; queues with grouped work lazily build
   `GroupScheduler` (serving ready ungrouped work first, then round-robin priority/FIFO
   group lanes checking per-group pause, concurrency, manual deadlines, and rate limits).
3. Inside the same synchronous critical section, the job moves into `processingShards[p]`,
   `jobIndex` flips to `processing`, group/concurrency slots record ownership, and a lease
   token is issued. If empty, long-poll parks in queue-scoped `WaiterManager`.
4. `pullFinalization.ts` persists active state (`markActiveBatch` for `PULLB` with scalar
   fallback), updates worker counters, and emits events (`broadcastBatch` for `PULLB`),
   skipping delivery if a management op claimed the job in the meantime.

### ACK (success)

1. `ackJob()` / `ackJobBatch()` (`operations/ack.ts`) validates the lease token against
   `jobLocks` and extracts the job under `processingLocks[p]`, checking retired timeout
   generations so a late ACK for an already timed-out generation is reported as ignored.
2. Removes from `processingShards`, records completion in `completedJobs`/`jobResults` (or
   memory-only `removedResults` + payload-free `dependency_completions` proof when
   `removeOnComplete` is set), and commits SQLite via `markCompletedBatch` (result-free)
   or `commitCompletionWrites` (`ackResultWrites.ts` for result-bearing batches).
3. Releases concurrency/group slots, emits `job:completed` (`broadcastBatch` for `ACKB`),
   schedules repeat successors, and resolves waiting dependents.

### FAIL (error)

1. `failJob()` validates the lease token and retired timeout generation (late post-timeout
   failures are silently ignored).
2. If `attempts < maxAttempts` and not `UnrecoverableError`, re-enqueues with backoff
   delay (`delayed`); otherwise commits the DLQ entry (`commitFailedJob`) with
   `FailureReason` and propagates any parent flow-failure policy (`flowChildFailure.ts`).

### Relay Pub/Sub Flow (`Relay`)

1. A `Relay` client registers a `(namespace, nodeId)` with `leaseDuration` and `inboxMaxLength`,
   attaches a live inbox stream (in-process listener in embedded mode or dedicated `RelaySubscribe`
   socket in TCP mode), and runs unref'd heartbeat and expired-node sweep timers.
2. `subscribe(pattern, listener)` registers a local endpoint before calling the broker so any
   concurrent live arrivals buffer until an exact-topic unexpired retained message (`retained: true`)
   finishes delivering; live frames matching `retained.mid` are skipped.
3. `publish(topic, data, { retain? })` allocates a monotonic `mid`, updates optional retained state,
   matches live nodes' `*`/`>` subscription patterns, appends per-node inbox entries (trimming
   overflow oldest-first and incrementing `dropped`), and notifies subscribers:
   - **Memory / SQLite WAL:** `RelayManager` operates completely outside queue shard locks and
     commits atomically to SQLite v41 `relay_*` tables (`persistRelayPublish`) before notifying
     local/TCP listeners.
   - **PostgreSQL 17-19 HA:** `publishPostgresRelay` commits transactionally into v31
     `bunqueue_relay_*` tables under canonical `node_id COLLATE "C"` row locks and emits
     `pg_notify('bunqueue_relay_events', ...)`; `PostgresRelayHub` arms `LISTEN` strictly before
     its initial inbox drain (with a `250 ms` fallback poll) to deliver across brokers with zero
     missed publishes.
4. Client `RelayRuntime` serializes listener invocation and flushes coalesced `RelayAck(upToSeq)`
   updates; on `NodeNotRegistered`, it automatically re-registers, replays subscriptions, and
   emits `'recovered'` ([Native Relay](./features/relay.md)).

### MCP tool call (`bunqueue-mcp`)

1. Arrives over stdio or Streamable HTTP (`Host`/`Origin` 403 -> path 404 -> bearer 401 ->
   method 405 -> per-session `McpServer`).
2. Validates arguments with zod schemas mirroring broker bounds, enforces opt-in toolsets
   and confirmation/decision-model guards, and dispatches through `McpBackend` (embedded
   `QueueManager` or TCP `TcpConnectionPool` with 45 s timeout; flows via `PUSHF`;
   opt-in workflow tools via SQLite/PG `SignalCoordinator`). Offline task grading lives in
   [MCP Evaluation](./features/mcp-evaluation.md).

## Sharding Model & Lock Hierarchy

Queues partition across `SHARD_COUNT` shards (next power of two `>= hardwareConcurrency`,
capped at `64`, default `4`; `SHARD_MASK = SHARD_COUNT - 1`):

```ts
shardIndex(queue) = fnv1a(queue) & SHARD_MASK; // queue -> shard
processingShardIndex(jobId) = fnv1a(jobId) & SHARD_MASK; // active job -> processing shard
```

Per-shard FIFO `RWLock`s (`src/shared/rwLock.ts`, bounded by `LOCK_TIMEOUT_MS = 5000`)
keep same-queue mutations serialized while distinct queues run concurrently. **Strict lock
hierarchy** (read bare indexes first, never invert order, always release in `finally`,
never `await` inside a synchronous critical section):

```
1. jobIndex  ->  2. completedJobs  ->  3. shards[N]  ->  4. processingShards[N]
```

`Semaphore` bounds worker concurrency; lease tokens, `stalledCandidates`, and
`RetiredTimeoutGeneration` records prevent stale workers from double-completing jobs
([Concurrency & Locking](./features/concurrency-and-locking.md)). `RelayManager` is decoupled
from this hierarchy and never acquires queue `shards[N]` or `processingShards[N]` locks.

## Persistence, Multi-Broker & Shutdown

- **SQLite write-behind (default):** WAL mode (`synchronous=NORMAL`, `busy_timeout=5000`,
  `mmap_size=256 MB`), double-buffered `WriteBuffer` (10 ms / 100 jobs, `PendingSegment`
  ID index), exponential retry (`100 ms -> 30 s`, 10 attempts), per-row conflict isolation,
  trigger-maintained `completed_job_counts`, `queue_event_counts`, resumable migrations
  (`SCHEMA_VERSION = 41`, adding 4 namespace-partitioned `relay_*` tables), and startup
  recovery before listeners bind. See [Persistence](./features/persistence.md),
  [Native Relay](./features/relay.md), and [Data Model](./data-model.md#sqlite-schema).
- **PostgreSQL 17-19 multi-broker:** selected by `ServerStorageManager` via
  `StorageAdapterRegistry`. PostgreSQL transactions (`POSTGRES_SCHEMA_VERSION = 31`) own
  admission, `FOR UPDATE SKIP LOCKED` claims, DB-clock lease fencing, dependency-safe
  removal (`removeUnprocessedChildren.ts`), commit-ordered outbox replay (`(commit_seq, event_id)`
  + `pg_notify` hints, also serving `SubscribeEvents.lastEventId`), and HA Relay tables +
  `PostgresRelayHub` (`LISTEN bunqueue_relay_events` + 250 ms fallback poll), while
  each broker maintains a bounded `REPEATABLE READ` local projection (`queueLoads.ts`,
  `projectionRefreshes.ts`, `operationGate.ts`). See
  [PostgreSQL 17-19 Multi-Broker Persistence](./features/postgres-multibroker.md) and
  [Native Relay](./features/relay.md).
- **Graceful teardown & TLS reload (`shutdownCoordinator.ts`, `tlsReload.ts`):**
  `SIGINT`/`SIGTERM` run one shared shutdown sequence: stop intake & pull delivery ->
  drain active jobs while serving existing sockets up to `shutdownTimeoutMs` -> close TCP/
  HTTP listeners -> close storage (retrying transient close once). With TLS enabled,
  `SIGHUP` atomically swaps both listeners via `SO_REUSEPORT` without dropping open
  connections.

### Workflow Execution Path

Client-layer orchestrator over `__wf:steps` (`Queue`/`Worker`) backed by local SQLite or
multi-pod PostgreSQL (`src/client/workflow/`):

```
Workflow graph -> register/seal -> WorkflowExecutor -> Engine.start -> persist + wf:step
  -> node admission (cursor + in-flight / PG node lease)
  -> runner / loops / waitFor / sleep / subWorkflow -> persist + advance
  -> on failure/cancel: reverse compensation pass (bounded, resumable)
```

Executions bind to a SHA-256 `definitionHash`, journal non-deterministic branch/loop/item
decisions before effects, and fence overlapping pods with renewed PostgreSQL leases. See
[Workflow Engine](./features/workflow-engine.md).

## Background Tasks & Memory Bounds

`startBackgroundTasks()` (`application/background/lifecycle.ts`) schedules maintenance:

| Task | Default interval | Purpose |
| --- | --- | --- |
| Cleanup + monitoring | `10 s` | Evict bounded caches, orphan recovery, client-ownership prune, storage checks |
| Job timeout deadline | per active `startedAt + timeout` | Fail/requeue at earliest registered processing deadline |
| Stall check & lock expiry | `5 s` | Two-phase stall detection and expired lease reclamation |
| Dependency resolution | `30 s` (fallback; event-driven primary) | Promote waiting flow parents |
| DLQ maintenance | `60 s` | Age-based auto-purge and opt-in auto-retry |
| Cron scheduler | event-driven | Fire recurring cron/interval jobs |
| S3 backup | `6 h` (`S3_BACKUP_INTERVAL`) | Flush -> `VACUUM INTO` -> integrity check -> gzip/SHA-256 -> S3 upload |
| Stats log | `5 min` | Periodic queue/memory/worker telemetry line |

Bounded in-memory collections (cleanup evicts ~10% when full):

| Collection | Max | Eviction |
| --- | --- | --- |
| `completedJobs` | 50,000 | FIFO batch (hot projection only; exact counts live in `completed_job_counts`) |
| `depCompletions` recent tier | 50,000 | Exact FIFO (pinned live-edge proofs excluded from cap) |
| `jobResults` / `jobLogs` | 10,000 each | LRU (paired `jobResultQueues`/`jobLogQueues` follow same eviction) |
| `removedResults` | 1,000 | 60 s TTL + FIFO (memory-only, for post-ACK `WaitJob` on `removeOnComplete`) |
| `customIdMap` | 50,000 | LRU |

## Performance & Verification Summary

- **Throughput & durability trade-offs:** 4-ary heaps, sharded locks, double-buffered
  SQLite writes, UUIDv7 string ordering, MessagePack framing, and client `AddBatcher`
  coalescing sustain ~186k jobs/s embedded buffered `addBulk`, ~159k jobs/s TCP `PUSHB`,
  ~61k/27k ops/s sequential `durable: true` (embedded/TCP), and ~2.7k-3.2k workflows/s.
  Buffered TCP/embedded adds carry a `<= 10 ms` process-crash window eliminated per job
  by `durable: true` (always on for `PUSHF`). See [Benchmarks](./features/benchmarks.md)
  and `docs/benchmarks/`.
- **Validation & battle-testing:** local gates run `bun run test:sandbox` (disposable
  networkless unit, TCP, and embedded containers), `bun run test:sandbox:sdk` (4 SDKs x
  SQLite + PostgreSQL 18.6), `bun run test:model` (`fast-check` state machine with
  `SIGKILL` recovery), TLA+/TLC protocol models, fail-closed compiler-discovered
  `test:core-e2e`, and disposable Proxmox Debian 13 KVM VMs for Linux validation. See
  [Test Isolation and Reproducibility](./testing.md) and
  [Core Public API E2E](./features/core-public-api-e2e.md).

| Adversarial suite | File | Proves |
| --- | --- | --- |
| Model-based state machine | `model-based/queue-model` | Generated histories match spec across API, counts, SQLite/DLQ, leases, deps, limiters, and `SIGKILL` recovery. |
| Protocol fuzzing | `repro-fuzz-protocol` | Corrupt frames, lying lengths, >64 MB frames, torn buffers, and pre-auth commands never crash or leak. |
| Chaos & crash recovery | `repro-chaos-fault-injection`, `repro-chaos-crash-recovery` | Worker death/lease reclaim, monotonic cron under DST, zero durable loss under `SIGKILL`, recovery attempt accounting. |
| Race & concurrency | `repro-race-concurrency` | N concurrent PULLs -> 1 delivery; concurrent same-ID PUSH -> 1 job; stale ACK vs lock-expiry never double-completes. |
| Soak, stress & upgrade | `repro-chaos-soak`, `repro-stress-degradation`, `repro-upgrade-restart`, `repro-longrunning-semantics` | Bounded WAL/collections under socket kills, slowloris isolation, graceful `SIGTERM` buffer flush, zero cron drift. |

## Module Map

### Engineering tooling & verification
- [Test Isolation and Reproducibility](./testing.md) — Disposable sandboxes, Proxmox Debian 13 VM gates, TLA+/TLC, model campaigns, CI, and benchmarks.
- [Documented Feature Verification](./features/documented-feature-verification.md) — Shared TCP/embedded contracts across Queue, Worker, Cron, DLQ, and Workflows.
- [Documented Guide and Core Engine Audit](./features/documented-guide-audit.md) — Executable guide contracts against real embedded and TCP SQLite brokers.
- [Core Public API End-to-End Matrix](./features/core-public-api-e2e.md) — Compiler-discovered fail-closed E2E coverage across all core client methods.
- [TypeScript SDK Certification & Profiling](./features/sdk-client-certification.md): Compiler-discovered unpacked-tarball certification (406 entries across 7 runtime cells) and multi-runtime CPU/heap profiling with 5-cycle post-GC leak-proofs.
- [Agent Harness](./agents/README.md) & [Agent Harness Reliability](./features/agent-harness.md) — Session contract, `./init.sh`, state files, and gate helpers.
- [Documentation Tooling](./features/documentation-tooling.md) — Astro site, SEO/discovery validators, `bun check`/`bun fmt`, OG pipeline, and diagram primitives.
- [Benchmarking and Performance Evidence](./features/benchmarks.md) — Native measurement contract and maintained runner catalogue.
- [Model-Based Queue Verification](./features/model-based-testing.md) — `fast-check` state machine with shrinking and `SIGKILL` recovery.
- [Production Readiness End-to-End Test](./features/production-readiness-testing.md) — Durable mixed workload with restarts and observability checks.
- [MCP Evaluation](./features/mcp-evaluation.md) — Offline functional MCP task harness and catalog measurements.

### Core engine & job operations
- [Core Queue Engine](./features/core-queue-engine.md) — `QueueManager` coordinator, shard ownership, global indexes, and context dispatch.
- [Data Structures](./features/data-structures.md) — 4-ary priority/delayed heaps, temporal chunks, bounded/LRU/TTL maps, and histogram.
- [Concurrency & Locking](./features/concurrency-and-locking.md) — `RWLock`, `Semaphore`, job leasing, and stall detection.
- [Shared Timers & Durations](./features/shared-timers.md) — Chunked timers past `2^31 - 1` ms and duration/integer validation.
- [Job Lifecycle](./features/job-lifecycle.md) — Push/pull/ack/fail state machine and persistence-before-RAM publication.
- [Job Options Validation](./features/job-options-validation.md) — Canonical option/argument validator and engine guards.
- [Job Queries & Queue Control](./features/job-queries-and-control.md) — Queries, single-job mutations, and queue pause/resume/drain/clean/obliterate.
- [Dead Letter Queue](./features/dead-letter-queue.md) — Terminal sink, inspection, manual/auto retry, and auto-purge.
- [Deduplication & Unique Jobs](./features/deduplication-and-unique.md) — Custom job-ID idempotency and TTL unique keys (`reject`/`extend`/`replace`).
- [Rate Limiting & Concurrency](./features/rate-limiting-and-concurrency.md) — Server- and worker-enforced queue rate limits and concurrency caps.
- [Job Groups](./features/job-groups.md) — Round-robin priority/FIFO groups, atomic `maxSize`, and per-group limits.

### Persistence, scheduling & orchestration
- [Persistence (SQLite)](./features/persistence.md) — WAL store, `WriteBuffer`, MessagePack serialization, migrations, and recovery.
- [PostgreSQL 17-19 Multi-Broker Persistence](./features/postgres-multibroker.md) — Database-authoritative backend, `SKIP LOCKED` claims, fencing, and event replay.
- [Scheduler & Cron](./features/scheduler-and-cron.md): Event-driven cron/interval firing with crash-safe persisted slots and standalone `JobScheduler`.
- [Background Tasks](./features/background-tasks.md) — Timeouts, stall/lock recovery, DLQ/dependency maintenance, cleanup, and startup recovery.
- [FlowProducer & Job Dependencies](./features/flow-producer.md) — Atomic `PUSHF` DAGs, parent/child failure policies, and `DependencyResultTracker`.
- [Workflow Engine](./features/workflow-engine.md) — Saga orchestration over `__wf:steps` with SQLite/PostgreSQL durability and reverse compensation.
- [Native Relay (Topic Pub/Sub)](./features/relay.md): Lock-independent topic pub/sub (`*`/`>`), retained messages, durable inboxes, PostgreSQL HA `LISTEN/NOTIFY`, and `RelayBroker.tla` verification.

### Transports, client SDKs, observability & interfaces
- [Wire Protocol Specification](./protocol.md), [TCP Wire Protocol & Framing](./features/tcp-protocol.md), [TCP Server Command Handlers](./features/tcp-server-handlers.md) — Binary framing, auth, category routers, and server bootstrap.
- [HTTP / REST / SSE / WebSocket API](./features/http-api.md) — Port 6790 REST, real-time streams, health, and metrics.
- [Security: TLS, Auth, CORS](./features/security-tls-auth.md) — TLS + `SIGHUP` reload, bearer auth, CORS, webhook SSRF guard, and HMAC signing.
- [Client Transport](./features/client-transport.md), [Client SDK: Queue](./features/client-queue-sdk.md), [Client SDK: Worker](./features/client-worker-sdk.md) — Pooled TCP transport, `Queue`/`QueueEvents`, `Worker`/`SandboxedWorker`.
- [Public API Completeness](./features/public-api-completeness.md), [Canonical Client Parity](./features/client-runtime-parity.md), [Polyglot SDK Quality Contract](./features/polyglot-sdks.md), [Rust Client SDK](./features/rust-sdk.md) — Multi-runtime parity and 4-language SDK contracts.
- [Simple Mode](./features/simple-mode.md), [Store-and-Forward](./features/store-and-forward.md) — All-in-one wrapper and edge forwarder.
- [Webhooks, Events & Job Logs](./features/webhooks-and-events.md), [Worker Registry](./features/workers-management.md), [Stats, Metrics & Monitoring](./features/stats-and-monitoring.md), [S3 Backup](./features/backup-s3.md), [Docker Images](./features/docker-images.md), [bunqueue Cloud](./features/cloud-integration.md) — Observability, backups, and operations.
- [Native MCP Server](./features/mcp-server.md) — `bunqueue-mcp` stdio/Streamable HTTP server exposing **79 primary tools**, 5 resources, 2 templates, and 3 prompts.
- [Agent Integrations](./features/agent-integrations.md), [CLI](./features/cli.md), [Configuration & Entrypoint](./features/configuration.md) — `bunqueue/agents`, CLI/TUI, and config resolution.

See also the data dictionary in [`./data-model.md`](./data-model.md).
