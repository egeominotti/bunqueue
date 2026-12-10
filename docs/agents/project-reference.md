# Project Reference (agents)

Reference material moved verbatim from the root `CLAUDE.md` when it became a short
routing page (the repository map at the end comes from `AGENTS.md`); this
introduction is new. The mandatory rules (gates, tooling, the 300-line ceiling, the lock
hierarchy) stay in [`CLAUDE.md`](../../CLAUDE.md) and [`AGENTS.md`](../../AGENTS.md);
this page is the on-demand detail. The authoritative engineering reference is
[`docs/README.md`](../README.md), [`architecture.md`](../architecture.md) and
[`data-model.md`](../data-model.md): when this summary and those documents disagree,
those documents and the code win, and this page is corrected in the same change-set.

Client APIs (Simple Mode, Workflow Engine, Client SDK, job and worker options) are in
[client-reference.md](./client-reference.md); debug endpoints and profiling in
[debugging.md](./debugging.md); publishing and release posts in [release.md](./release.md).

High-performance job queue server for Bun. Memory or SQLite persistence, optional PostgreSQL 17-19 multi-broker persistence, cron jobs, priorities, job groups, DLQ, workflows, MCP server, and S3 backups.

## Architecture Flow

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                              CLIENT                                          │
│  Queue.add() ─────┐                              ┌───── Worker (processor)  │
│  Queue.addBulk() ─┤                              │                          │
│                   ▼                              ▼                          │
│            ┌──────────┐                   ┌──────────┐                      │
│            │ TcpPool  │◄─── msgpack ────► │ TcpPool  │                      │
│            └────┬─────┘                   └────┬─────┘                      │
└─────────────────┼──────────────────────────────┼────────────────────────────┘
                  │ TCP :6789                    │
┌─────────────────┼──────────────────────────────┼────────────────────────────┐
│                 ▼           SERVER             ▼                            │
│          ┌───────────┐                  ┌───────────┐                       │
│          │ TcpServer │                  │ TcpServer │                       │
│          └─────┬─────┘                  └─────┬─────┘                       │
│                │                              │                             │
│                ▼                              ▼                             │
│   ┌────────────────────────────────────────────────────────────┐           │
│   │                    QueueManager                             │           │
│   │  ┌─────────────────────────────────────────────────────┐   │           │
│   │  │              N Shards (auto-detected)                │   │           │
│   │  │  ┌─────────┬─────────┬─────────┬─────────┐          │   │           │
│   │  │  │ Shard 0 │ Shard 1 │   ...   │ Shard N │          │   │           │
│   │  │  │┌───────┐│┌───────┐│         │┌───────┐│          │   │           │
│   │  │  ││PQueue ││PQueue ││         ││PQueue ││          │   │           │
│   │  │  │└───────┘│└───────┘│         │└───────┘│          │   │           │
│   │  │  └─────────┴─────────┴─────────┴─────────┘          │   │           │
│   │  └─────────────────────────────────────────────────────┘   │           │
│   │                           │                                 │           │
│   │  ┌────────────────────────┼────────────────────────────┐   │           │
│   │  │  jobIndex (Map)        │   completedJobs (Set)      │   │           │
│   │  │  customIdMap (LRU)     │   jobResults (LRU)         │   │           │
│   │  └────────────────────────┼────────────────────────────┘   │           │
│   └───────────────────────────┼─────────────────────────────────┘           │
│                               │                                             │
│   ┌───────────────────────────┼─────────────────────────────────┐           │
│   │                           ▼                                 │           │
│   │  ┌─────────────┐    ┌──────────┐    ┌─────────────┐        │           │
│   │  │ WriteBuffer │───►│ SQLite   │◄───│ Recovery /  │        │           │
│   │  │ (10ms batch)│    │ WAL Mode │    │ SQL queries │        │           │
│   │  └─────────────┘    └──────────┘    └─────────────┘        │           │
│   │     Persistence (or PostgreSQL 17-19 multi-broker mode)    │           │
│   └─────────────────────────────────────────────────────────────┘           │
│                                                                             │
│   ┌───────────────────────────────────────────────────────────┐             │
│   │  Background Tasks                                          │             │
│   │  • Scheduler (cron, delayed jobs)    • Stall detector     │             │
│   │  • DLQ maintenance (retry, expire)   • Lock expiration    │             │
│   │  • Cleanup (memory bounds)           • S3 backup          │             │
│   └───────────────────────────────────────────────────────────┘             │
└─────────────────────────────────────────────────────────────────────────────┘
```

**Request Flow:**

1. **PUSH**: Client → TcpPool → TcpServer → QueueManager → Shard[hash(queue)] → PriorityQueue → WriteBuffer → SQLite
2. **PULL**: Client → TcpServer → QueueManager → Shard → PriorityQueue.pop() → Job (state: active)
3. **ACK**: Worker → optional client-side AckBatcher → TCP handler (`handlers/core.ts`) → QueueManager.ack → `operations/ack/completion.ts` → shard/index/storage, jobResults (LRU) + completedJobs (Set)
4. **FAIL**: Client → TCP handler (`handlers/core.ts`) → QueueManager.fail → `operations/ack/failure.ts` → shard/index/storage → retry (backoff) OR → DLQ (max attempts)

## Directory Structure

```
src/
├── agents/           # Optional provider-independent agent journal, turn, and effect helpers
├── cli/              # CLI interface (commands/, client.ts, globalOptions.ts, output/)
├── client/           # Embedded/TCP SDK (Queue, Worker, FlowProducer, QueueGroup, Forwarder)
│   ├── bunqueue/     # Simple Mode (Bunqueue all-in-one wrapper)
│   ├── queue/        # Queue operations, DLQ, stall detection, auto-batching
│   ├── queue-events/ # Dedicated TCP event subscription adapter
│   ├── sandboxed/    # Process-isolated SandboxedWorker
│   ├── tcp/          # Connection pool, pipelining, reconnection, long-poll router
│   ├── worker/       # Worker runtime, heartbeat, ack batching, rate/group limiters
│   └── workflow/     # Saga Workflow / Engine orchestrator + SQLite store
├── config/           # Config file loading, env/CLI resolution, and validation
├── domain/           # Pure business logic (types/, job/, queue/, response/)
│   └── queue/        # Shard, PriorityQueue, GroupScheduler, DlqShard, UniqueKeyManager
├── application/      # Use cases (queue-manager/, postgres-queue-manager/, operations/, managers)
│   ├── operations/   # push, pull, ack, query, queueControl, jobPromotion, flowPush
│   └── *Manager.ts   # DLQ, Events, Workers, JobLogs, Stats
├── infrastructure/   # External edges (persistence/{sqlite,postgres}, server/, scheduler/, backup/, cloud/)
├── mcp/              # Native MCP server (stdio + Streamable HTTP, 79 primary tools, resources, prompts)
└── shared/           # Utilities (hash, lock, rwLock, timers, durations, lru, skipList, minHeap)
```

## Code Guidelines

- **MAX 300 lines per file** - split if larger
- One concern per file (Single Responsibility)
- Export only what's needed

## Sharding (auto-detected from CPU cores)

Shard count is automatically calculated based on CPU cores (power of 2, max 64):

```typescript
// Calculated at startup based on navigator.hardwareConcurrency
// Examples: 4 cores -> 4 shards, 10 cores -> 16 shards, 20 cores -> 32 shards
const SHARD_COUNT = calculateShardCount(); // Power of 2, capped at 64
const SHARD_MASK = SHARD_COUNT - 1;
const shardIndex = (key: string) => fnv1a(key) & SHARD_MASK;
```

## Lock Hierarchy (acquire in order)

1. `jobIndex` -> 2. `completedJobs` -> 3. `shards[N]` (`shardLocks[N]`) -> 4. `processingShards[N]` (`processingLocks[N]`)

```typescript
// CORRECT: read bare index first, then acquire lock via parallel shardLocks[] (RWLock)
const completed = completedJobs.has(id);
await withWriteLock(shardLocks[idx], () => {
  /* mutate shards[idx] synchronously (no await inside) */
});
// Or manually with acquireRead() / acquireWrite():
const guard = await shardLocks[idx].acquireWrite();
try {
  /* mutate shards[idx] */
} finally {
  guard.release();
}
```

## Memory Bounds

| Collection     | Max Size          | Eviction                                      |
| -------------- | ----------------- | --------------------------------------------- |
| completedJobs  | 50,000            | FIFO 10% batch on insert at cap (`BoundedSet`) |
| jobResults     | 10,000            | LRU 1 entry on insert at cap (`LRUMap`)       |
| jobLogs        | 10,000            | LRU 1 entry on insert at cap (`LRUMap`)       |
| customIdMap    | 50,000            | LRU 1 entry on insert at cap (`LRUMap`)       |
| removedResults | 1,000 (60 s TTL)  | Expired first; 10% batch on insert at cap; memory only |

`completedJobs` and `removedResults` evict 10% batches on insert at cap, while `LRUMap` caches (`jobResults`, `jobLogs`, `customIdMap`) evict 1 entry at a time on insert. Periodic cleanup runs every 10s (purging expired `removedResults`, running orphan recovery, and pruning ended client deliveries).

## Environment Variables

Summary subset of server environment variables (full validated reference in [Configuration & Entrypoint](../features/configuration.md) and [PostgreSQL Multi-Broker Persistence](../features/postgres-multibroker.md)):

```bash
# Server
TCP_PORT=6789              HTTP_PORT=6790
HOST=0.0.0.0               BUNQUEUE_DATA_PATH=         # unset = in-memory; set e.g. ./data/bunq.db for SQLite
AUTH_TOKENS=token1,token2  CORS_ALLOW_ORIGIN=          # unset -> [] (empty header); set * to allow all origins
METRICS_AUTH=false          # Require auth for /prometheus scrape endpoint
LOG_LEVEL=info             LOG_FORMAT=text             # text | json
TCP_SOCKET_PATH=           # RESERVED, not wired: TCP always binds HOST:TCP_PORT
                           # (client ConnectionOptions.socketPath is not read either)
HTTP_SOCKET_PATH=          # Unix socket for HTTP (works)
TLS_CERT_FILE=             # PEM cert: native TLS on TCP+HTTP (with TLS_KEY_FILE); SIGHUP reloads
TLS_KEY_FILE=              # PEM private key (both or neither; partial = startup error)

# PostgreSQL multi-broker mode (server-only, optional)
BUNQUEUE_STORAGE_DRIVER=         # memory | sqlite | postgres (inferred from URL/dataPath if unset)
BUNQUEUE_POSTGRES_URL=           # postgres://... connection string
BUNQUEUE_POSTGRES_NAMESPACE=default
BUNQUEUE_BROKER_ID=              # unique broker identifier for cluster coordination

# Memory-only result of removeOnComplete jobs for late waits (memory/SQLite; 0 = off)
BUNQUEUE_REMOVED_RESULT_RETENTION_MS=60000  BUNQUEUE_MAX_REMOVED_RESULTS=1000

# Data path (priority: BUNQUEUE_DATA_PATH > BQ_DATA_PATH > DATA_PATH > SQLITE_PATH)
# Or set programmatically: new Queue('q', { embedded: true, dataPath: './data/q.db' })

# S3 Backup
S3_BACKUP_ENABLED=0        S3_BUCKET=my-bucket
S3_ACCESS_KEY_ID=          S3_SECRET_ACCESS_KEY=
S3_REGION=us-east-1        S3_ENDPOINT=
S3_BACKUP_INTERVAL=21600000  S3_BACKUP_RETENTION=7

# Timeouts
SHUTDOWN_TIMEOUT_MS=30000  STATS_INTERVAL_MS=300000
WORKER_TIMEOUT_MS=30000    LOCK_TIMEOUT_MS=5000
WEBHOOK_MAX_RETRIES=3      WEBHOOK_RETRY_DELAY_MS=1000

# Cloud (bunqueue.io dashboard)
BUNQUEUE_CLOUD_URL=        BUNQUEUE_CLOUD_API_KEY=
BUNQUEUE_CLOUD_INSTANCE_ID=    # REQUIRED for cloud mode
BUNQUEUE_CLOUD_INSTANCE_NAME=  # defaults to hostname
BUNQUEUE_CLOUD_INTERVAL_MS=15000  # validated only; cadence is adaptive (5-30s by snapshot size)
BUNQUEUE_CLOUD_USE_WEBSOCKET=true
BUNQUEUE_CLOUD_USE_HTTP=true
BUNQUEUE_CLOUD_REMOTE_COMMANDS=true   # opt out with false/0/no/off
BUNQUEUE_CLOUD_INCLUDE_JOB_DATA=true  # opt out with false/0/no/off
BUNQUEUE_CLOUD_REDACT_FIELDS=  # comma-separated
BUNQUEUE_CLOUD_EVENTS=         # event filter, comma-separated
BUNQUEUE_CLOUD_BUFFER_SIZE=720
BUNQUEUE_CLOUD_CIRCUIT_BREAKER_THRESHOLD=5
BUNQUEUE_CLOUD_CIRCUIT_BREAKER_RESET_MS=60000
BUNQUEUE_CLOUD_SIGNING_SECRET=  # HMAC signing
```

## TCP Protocol Commands

Summary of the 107 routed commands (normative wire spec in [Wire Protocol Specification](../protocol.md) and [Data Model](../data-model.md#commands)):

**Core:** `PUSH`, `PUSHB`, `PUSHF`, `PULL`, `PULLB`, `ACK`, `ACKB`, `FAIL`

**Auth / Negotiation / Events:** `Auth`, `Hello`, `SubscribeEvents`, `UnsubscribeEvents`

**Query:** `GetJob`, `GetState`, `GetResult`, `GetJobs`, `GetJobCounts`, `GetCountsPerPriority`, `GetJobByCustomId`, `GetProgress`, `Count`, `GetQueueLimits`, `GetDeduplicationJobId`

**Control / Management:** `Pause`, `Resume`, `IsPaused`, `ListQueues`, `Drain`, `Obliterate`, `Clean`, `Cancel`, `Progress`, `Update`, `ChangePriority`, `ChangeDelay`, `Promote`, `PromoteJobs`, `WaitJob`, `MoveToDelayed`, `MoveToWaitingChildren`, `MoveToWait`, `Discard`, `RemoveDeduplicationKey`, `RemoveJobDeduplicationKey`

**DLQ / Config:** `Dlq`, `GetDlqStats`, `RetryDlq`, `PurgeDlq`, `RemoveDlqJob`, `RetryCompleted`, `SetStallConfig`, `GetStallConfig`, `SetDlqConfig`, `GetDlqConfig`

**Flow:** `PUSHF`, `GetChildrenValues`, `UpdateParent`, `GetFailedChildrenValues`, `GetIgnoredChildrenFailures`, `RemoveChildDependency`, `RemoveUnprocessedChildren`

**Cron:** `Cron`, `CronDelete`, `CronList`, `CronGet`

**Logs:** `AddLog`, `GetLogs`, `ClearLogs`

**Monitor / Dashboard:** `Stats`, `Metrics`, `TrimEvents`, `Prometheus`, `StorageStatus`, `CompactMemory`, `DashboardOverview`, `DashboardQueues`, `DashboardQueue`, `Ping`, `Heartbeat`, `JobHeartbeat`, `JobHeartbeatB`, `ExtendLock`, `ExtendLocks`

**Workers:** `RegisterWorker`, `UnregisterWorker`, `ListWorkers`

**Webhooks:** `AddWebhook`, `RemoveWebhook`, `ListWebhooks`, `SetWebhookEnabled`

**Rate / Concurrency / Groups:** `RateLimit`, `RateLimitClear`, `SetConcurrency`, `ClearConcurrency`, `GetGroupJobsCount`, `GetGroupsJobsCount`, `GetGroupActiveCount`, `Set/Get/RemoveGroupRateLimit`, `GetGroupRateLimitTtl`, `Set/Get/RemoveGroupConcurrency`, `PauseGroup`, `ResumeGroup`, `IsGroupPaused`, `RateLimitGroup`

## CLI Usage

Summary subset (full CLI reference in [CLI](../features/cli.md)):

```bash
# Server (supports --tls-cert, --tls-key, --auth-tokens, --host, --config)
bunqueue start --tcp-port 6789 --data-path ./data/queue.db --tls-cert ./cert.pem --tls-key ./key.pem

# Local commands
bunqueue backup now|create|list|restore|status
bunqueue doctor | healthcheck [url] | version

# Client (global TLS flags: --tls, --tls-ca <path>, --tls-no-verify)
bunqueue push <queue> <json> [--priority N] [--delay ms]
bunqueue pull <queue> [--timeout ms]
bunqueue ack <id> [--result json]
bunqueue fail <id> [--error msg]
bunqueue job get|state|result|cancel|progress|update|priority|promote|delay|discard|logs|log|wait <id>
bunqueue queue list|pause|resume|drain|obliterate|clean|count|jobs|paused <queue>
bunqueue rate-limit set|clear <queue> ...
bunqueue concurrency set|clear <queue> ...
bunqueue dlq list|retry|purge <queue>
bunqueue cron list|add|delete
bunqueue worker list|register|unregister
bunqueue webhook list|add|remove
bunqueue stats|metrics|health|ping
```


## SQLite Schema (Key Tables)

Summary subset of the SQLite schema (complete DDL, indexes, and migrations in [Data Model](../data-model.md#sqlite-schema)):

```sql
-- jobs: id, queue, name, data, priority, state, run_at, attempts, ...
CREATE INDEX idx_jobs_queue_state_created ON jobs(queue, state, created_at, id);
CREATE INDEX idx_jobs_run_at ON jobs(run_at)
  WHERE state IN ('waiting','prioritized','waiting-children','delayed');

-- dlq: id, job_id, queue, entry (msgpack blob), entered_at
-- cron_jobs: name, queue, job_name, data, schedule, repeat_every, next_run, timezone
-- job_results: job_id, result, completed_at
```

Additional persisted SQLite tables: `flow_failures`, `dependency_completions`, `completed_job_counts`, `queue_state`, `group_state`, `queue_event_counts`, `queue_metrics_meta`, `queue_metric_buckets`, plus `migrations` and `migration_progress` bookkeeping.

## Testing

```bash
bun test --parallel=4                   # Run in each required OrbStack Machine
bun scripts/tcp/run-all-tests.ts        # Run in each required OrbStack Machine
bun scripts/embedded/run-all-tests.ts   # Run in each required OrbStack Machine
bun run test:sandbox                    # Additional container-isolated full gate
bun run test:sandbox:sdk                # Additional gate after SDK changes
bun run bench                           # Native macOS benchmarks only
```


## Performance

| Mode               | Throughput      | Data Loss Risk |
| ------------------ | --------------- | -------------- |
| Buffered (default) | ~100k jobs/sec  | Pending application buffer; typical flush interval 10 ms, longer during stalls/retries |
| Durable            | ~10k jobs/sec   | Bypasses the application admission buffer; host/storage power-loss limitations remain |
| Auto-batch (TCP)   | ~145k ops/s (concurrent), ~10k ops/s (sequential) | Inherits the selected PUSH/PUSHB admission durability |

These throughput figures are indicative historical measurements, not results of
this documentation review. SQLite uses WAL with `synchronous=NORMAL`; durable
admission does not promise unconditional power-loss safety. See
[Persistence](../features/persistence.md).


## Background Tasks

Summary of periodic and deadline-driven tasks (full detail in [Background Tasks](../features/background-tasks.md)):

| Task                 | Interval                           | Purpose                                                       |
| -------------------- | ---------------------------------- | ------------------------------------------------------------- |
| Cleanup + monitoring | 10s (`cleanupIntervalMs`)          | Memory cleanup, orphan removal, monitoring threshold checks   |
| Job timeout deadline | per active `startedAt + timeout`   | Fail/requeue jobs that exceed their processing timeout        |
| Stall check          | 5s (`stallCheckMs`)                | Two-phase detection of unresponsive jobs                      |
| Lock expiration      | 5s (`stallCheckMs`)                | Reclaim expired job leases                                    |
| Dependency           | event-driven (30s safety fallback) | Resolve flow/child job dependencies                           |
| DLQ maintenance      | 60s (`dlqMaintenanceMs`)           | Auto-retry and age-based expiration                           |
| Cron scheduler       | event-driven                       | Fire recurring cron and interval jobs                         |
| Worker cleanup       | `workerCleanupIntervalMs()`        | Prune stale worker registrations from `WorkerManager`         |
| S3 backup / stats    | `S3_BACKUP_INTERVAL` (6h) / 5 min  | Optional S3 SQLite snapshots and periodic stats log           |

## Repository map

Moved from the root `AGENTS.md` and expanded to cover all top-level runtime directories:

- `src/application/`: queue orchestration, operation modules, and PostgreSQL manager adapter.
- `src/domain/`: jobs, shards, priority queues, counters, and limiters.
- `src/infrastructure/`: SQLite and PostgreSQL persistence, TCP/HTTP servers, scheduler, S3 backup, and Cloud agent.
- `src/client/`: public Queue, Worker, SandboxedWorker, FlowProducer, Bunqueue, and Workflow APIs.
- `src/agents/`: optional provider-independent agent session, progress, and effect journaling (`bunqueue/agents`).
- `src/mcp/`: native MCP server (`bunqueue-mcp`) with stdio and Streamable HTTP transports.
- `src/config/`: config file loading, environment/CLI resolution, and startup validation.
- `src/shared/`: cross-cutting locks, timers, durations, hash, data structures, and serialization.
- `test/`: Bun unit, integration, regression, and reproduction tests.
- `docs/`: internal technical reference and Astro documentation site.
- `sdk/`: official external language SDKs and shared conformance fixtures.
