# Project Reference (agents)

On-demand technical summary for coding agents. Mandatory rules stay in [`CLAUDE.md`](../../CLAUDE.md) and [`AGENTS.md`](../../AGENTS.md); authoritative engineering specs live in [`docs/README.md`](../README.md), [`architecture.md`](../architecture.md), [`data-model.md`](../data-model.md), and [`protocol.md`](../protocol.md) (those and the code win on any disagreement). See also [client-reference.md](./client-reference.md), [debugging.md](./debugging.md), [release.md](./release.md), and [README.md](./README.md).

High-performance Bun job queue with Memory, SQLite WAL, or optional PostgreSQL 17-19 multi-broker persistence, cron schedulers, priorities, FIFO job groups, DLQ, saga workflows, MCP server, and S3 backups.

## Architecture & Request Flow

```text
Client (Queue / Worker / FlowProducer) --msgpack TCP :6789--> TcpServer
  --> QueueManager --> N Shards (IndexedPriorityQueue + TemporalManager)
                   --> Indexes (jobIndex, completedJobs, customIdMap, jobResults)
                   --> WriteBuffer (10ms) -> SQLite WAL  [or PostgreSQL 17-19]
                   --> Background Tasks (scheduler, stall/lock, DLQ, cleanup, S3)
```

1. **PUSH:** Client -> `TcpPool` -> `TcpServer` -> `QueueManager` -> `Shard[hash(queue)]` -> `PriorityQueue` -> `WriteBuffer` -> SQLite (or transactional PG).
2. **PULL:** Client -> `TcpServer` -> `QueueManager` -> `Shard` -> `PriorityQueue.pop()` -> active `Job` + lease.
3. **ACK:** Worker -> optional `AckBatcher` -> `handlers/core.ts` -> `operations/ack/completion.ts` -> shard/index/storage, `jobResults` + `completedJobs`.
4. **FAIL:** Client -> `handlers/core.ts` -> `operations/ack/failure.ts` -> shard/index/storage -> retry with backoff OR DLQ on max attempts.

## Code Guidelines, Sharding & Lock Hierarchy

- **File cap:** keep source files <= 300 lines, single responsibility, minimal exports.
- **Sharding:** power-of-2 shard count derived from `navigator.hardwareConcurrency` (capped at 64): `shardIndex = fnv1a(queue) & (SHARD_COUNT - 1)`.
- **Lock hierarchy (strict acquire order, release in `finally`, no `await` inside sync shard sections):**
  `1. jobIndex` -> `2. completedJobs` -> `3. shards[N] (shardLocks[N] RWLock)` -> `4. processingShards[N] (processingLocks[N])`

```typescript
const completed = completedJobs.has(id);
await withWriteLock(shardLocks[idx], () => {
  /* synchronous mutation only */
});
```

## Memory Bounds

| Collection | Default Cap | Eviction |
| --- | --- | --- |
| `completedJobs` | 50,000 | FIFO 10% batch on insert at cap (`BoundedSet`) |
| `jobResults` | 10,000 | LRU 1 entry on insert at cap (`LRUMap`) |
| `jobLogs` | 10,000 | LRU 1 entry on insert at cap (`LRUMap`) |
| `customIdMap` | 50,000 | LRU 1 entry on insert at cap (`LRUMap`) |
| `removedResults` | 1,000 (60 s TTL) | Expired first; 10% batch at cap; memory-only |

Periodic cleanup runs every `10 s` (expired `removedResults`, orphan recovery, ended client deliveries).

## Quick Surfaces (Cross-Links)

- **Configuration & Env Vars:** `TCP_PORT=6789`, `HTTP_PORT=6790`, `HOST=0.0.0.0`, `BUNQUEUE_DATA_PATH` (priority `BUNQUEUE_DATA_PATH > BQ_DATA_PATH > DATA_PATH > SQLITE_PATH`), `AUTH_TOKENS`, `CORS_ALLOW_ORIGIN`, `METRICS_AUTH=false`, `HTTP_SOCKET_PATH` (`TCP_SOCKET_PATH` is reserved/unwired), `TLS_CERT_FILE`/`TLS_KEY_FILE` (both or neither; `SIGHUP` reloads), `BUNQUEUE_STORAGE_DRIVER`/`BUNQUEUE_POSTGRES_URL`/`BUNQUEUE_POSTGRES_NAMESPACE`/`BUNQUEUE_BROKER_ID`, `BUNQUEUE_REMOVED_RESULT_RETENTION_MS`/`BUNQUEUE_MAX_REMOVED_RESULTS`, S3 (`S3_BACKUP_*`), timeouts, and Cloud (`BUNQUEUE_CLOUD_*`). Full reference: [Configuration](../features/configuration.md) and [PostgreSQL Multi-Broker](../features/postgres-multibroker.md).
- **TCP Protocol (107 routed commands):** Core (`PUSH`, `PUSHB`, `PUSHF`, `PULL`, `PULLB`, `ACK`, `ACKB`, `FAIL`), Auth/Events (`Auth`, `Hello`, `SubscribeEvents`, `UnsubscribeEvents`), Query, Control, DLQ/Config, Flow, Cron, Logs, Monitor/Dashboard/Heartbeat/Lock, Workers, Webhooks, Rate/Concurrency/Groups. Normative spec: [Wire Protocol Specification](../protocol.md) and [Data Model](../data-model.md#commands).
- **CLI:** `bunqueue start`, local (`backup`, `doctor`, `healthcheck`, `version`), client (`push`, `pull`, `ack`, `fail`, `job`, `queue`, `rate-limit`, `concurrency`, `dlq`, `cron`, `worker`, `webhook`, `stats`, `metrics`, `health`, `ping`; global `--tls`, `--tls-ca`, `--tls-no-verify`). Full reference: [CLI](../features/cli.md).
- **SQLite Schema:** core tables `jobs`, `dlq`, `cron_jobs`, `job_results`, plus `flow_failures`, `dependency_completions`, `completed_job_counts`, `queue_state`, `group_state`, `queue_event_counts`, `queue_metrics_meta`, `queue_metric_buckets`, `migrations`, `migration_progress`. Complete DDL & migrations: [Data Model](../data-model.md#sqlite-schema).

## Testing, Persistence & Background Tasks

```bash
bun test --parallel=4                   # Proxmox Debian 13 VM / container
bun scripts/tcp/run-all-tests.ts        # Proxmox Debian 13 VM / container
bun scripts/embedded/run-all-tests.ts   # Proxmox Debian 13 VM / container
bun run test:sandbox                    # Disposable container full gate
bun run test:sandbox:sdk                # Required after any sdk/ change
bun run bench                           # Native macOS benchmarks only
```

- **Durability trade-off:** SQLite runs WAL + `synchronous=NORMAL`. Buffered admission (~10 ms `WriteBuffer`) maximizes throughput; `durable: true` bypasses the application buffer (host/storage power-loss limits still apply). See [Persistence](../features/persistence.md).
- **Background tasks:** cleanup + monitoring (`10 s`), per-job timeout deadline scheduler, stall & lock-expiration sweeps (`5 s`), event-driven dependencies (`30 s` fallback), DLQ maintenance (`60 s`), event-driven cron scheduler, worker cleanup, optional S3 backup (`6 h`), periodic stats (`5 min`). See [Background Tasks](../features/background-tasks.md).

## Repository map

- `src/application/`: queue orchestration (`queue-manager/`, `postgres-queue-manager/`), operation modules (`operations/`), and `*Manager.ts` services (DLQ, Events, Workers, JobLogs, Stats).
- `src/domain/`: pure business logic (`types/`, `job/`, `queue/`: `Shard`, `PriorityQueue`, `GroupScheduler`, `DlqShard`, `UniqueKeyManager`, `response/`).
- `src/infrastructure/`: SQLite & PostgreSQL persistence, TCP/HTTP servers, cron scheduler, S3 backup, and Cloud agent.
- `src/client/`: public `Queue`, `Worker`, `SandboxedWorker`, `FlowProducer`, `QueueEvents`, `QueueGroup`, `Forwarder`, `Bunqueue` (`bunqueue/`), and Workflow Engine (`workflow/`).
- `src/agents/`: optional provider-independent agent session, progress, and effect journaling (`bunqueue/agents`).
- `src/mcp/`: native MCP server (`bunqueue-mcp`, stdio + Streamable HTTP, 79 primary tools, resources, prompts).
- `src/cli/`: CLI parser, commands, and output formatters.
- `src/config/`: config file loading, env/CLI resolution, and startup validation.
- `src/shared/`: locks, timers, durations, hashing, data structures, and serialization.
- `test/`: Bun unit, integration, regression, model, and reproduction suites.
- `docs/`: internal technical reference and Astro user documentation site.
- `sdk/`: official external language SDKs and shared conformance fixtures.
