# Worker Registry & Management

> **Category:** Observability · **Source:** `src/application/workerManager.ts`, `src/domain/types/worker.ts`, `src/shared/workerTimeouts.ts`, `src/client/queue/workers.ts`, `src/infrastructure/server/handlers/monitoring/{workers,health}.ts`

## Purpose & Scope

`WorkerManager` is the server-side registry of connected consumers tracking worker identity, queues, concurrency, liveness (`lastSeen`), and advisory per-worker counters (`activeJobs`, `processedJobs`, `failedJobs`). It backs `skipIfNoWorker` crons, fleet visibility (dashboard, HTTP, CLI, MCP), and disconnect cleanup.

It is purely an observability/coordination registry: it does **not** schedule, lease, lock, or run jobs. Job-level stall detection and lock renewal (`JobHeartbeat` / `JobHeartbeatB`) belong to `QueueManager` ([Concurrency & Locking](./concurrency-and-locking.md), [Background Tasks](./background-tasks.md)). Memory/SQLite storage is in-memory only; PostgreSQL multi-broker mode stores registrations durably in `bunqueue_workers` with broker/client owner fencing ([PostgreSQL 17-19 Multi-Broker](./postgres-multibroker.md)).

## Public Interface & Surfaces

- **`WorkerManager` (`src/application/workerManager.ts`):** `register(name, queues, concurrency?, opts?)`, `unregister(id)`, `unregisterByClientId(clientId)` (O(1) via reverse `byClientId` index), `get(id)`, `heartbeat(id, stats?)`, `incrementActive`, `jobCompleted`, `jobFailed`, `list()`, `listActive()`, `getForQueue(queue)`, `getStats()`, `setDashboardEmit`, `stop()`.
- **Name validation (`src/domain/types/worker.ts`):** `validateWorkerName` / `normalizeWorkerName` trim optional worker display names and enforce `1..256` UTF-16 code units with no NUL (`\0`). Locked `PULL`/`PULLB` omitting `workerName` fall back to `workerManager.get(owner)?.name ?? owner` for `job.processedBy`.
- **Queue SDK (`src/client/queue/workers.ts`):** `queue.getWorkers()` and `queue.getWorkersCount()` return queue-scoped active workers (filtering `ListWorkers` by queue key over TCP).
- **Wire / HTTP / CLI / MCP:**
  - TCP: `RegisterWorker` (server injects `clientId`), `UnregisterWorker` (requires `workerId`), `ListWorkers` (adds derived `status: 'active' | 'stale'` and `uptime`), `Heartbeat` (worker-level only).
  - HTTP: `GET /workers`, `POST /workers`, `DELETE /workers/:id`, `POST /workers/:id/heartbeat`, `GET /queues/:queue/workers` (durable across brokers on PostgreSQL).
  - CLI: `bunqueue worker list | register | unregister`. MCP `unregister_worker` sends `workerId`.
- **Dashboard events:** `worker:connected`, `worker:disconnected`, `worker:heartbeat`, `worker:idle` (`activeJobs === 0`), `worker:error` (at cumulative failure thresholds `5/10/25/50/100`), `worker:removed-stale`.

## Runtime Behavior & Invariants

- **Idempotent re-registration:** supplying an existing `opts.workerId` updates `queues`, `concurrency`, `lastSeen`, `hostname`, `pid`, and `byClientId` in place while preserving cumulative counters.
- **Heartbeat & counters:** returns `false` (`Worker not found`) for unknown workers. Client-reported `activeJobs`/`processed`/`failed` are **absolute** values reconciled into O(1) aggregate counters (treat per-worker counters as advisory observability data; the live server pull/ack/fail path does not invoke `incrementActive`/`jobCompleted`/`jobFailed`). On PostgreSQL, `heartbeatWorkerDurable` and unregister fence by both `broker_id` and connection `client_id` (reconnecting workers must re-send `RegisterWorker` before heartbeating).
- **Liveness & stale reaping:** a worker is active when `now - lastSeen < WORKER_TIMEOUT_MS` (default `30_000` ms). The `safeInterval` cleanup runs every `WORKER_CLEANUP_INTERVAL_MS` (`60_000` ms) and reaps workers silent longer than `WORKER_TIMEOUT_MS * 3` (`90_000` ms), allowing a stale window before physical removal. `workers` has no hard cap beyond stale reaping.
- **`skipIfNoWorker` integration:** `CronScheduler` checks `workerManager.getForQueue(queue).length > 0`, so workers past `WORKER_TIMEOUT_MS` count as absent even before reaping.
- **Disconnect cleanup:** TCP, WebSocket, and SSE disconnect handlers call `unregisterWorkersByClientId(clientId)`. Client `Worker.run()` registers with `worker.workerName` (`opts.name ?? queueKey`), re-registers after reconnect, sends worker heartbeats, and unregisters on `close()`.
- **Locking:** single-threaded synchronous `Map` + counter updates; sits outside the shard lock hierarchy. `QueueManager.shutdown()` calls `workerManager.stop()`.

## Configuration

Read lazily via `src/shared/workerTimeouts.ts` (`parseDurationEnv`, validated up front by `resolveServerConfig` and `QueueManager` construction; malformed/non-positive values throw `ConfigError`):

| Env var | Default | Effect |
| --- | --- | --- |
| `WORKER_TIMEOUT_MS` | `30000` | Active vs stale threshold (whole ms `>= 1`; `timeouts.worker` in config file is ignored with warning). Reap cutoff = `3x`. |
| `WORKER_CLEANUP_INTERVAL_MS` | `60000` | `cleanupStale` `safeInterval` cadence (whole ms `>= 1`; honors values `> 2^31 - 1`). |

## Related Docs

- [Scheduler & Cron](./scheduler-and-cron.md) · [Client SDK: Worker](./client-worker-sdk.md) · [Concurrency & Locking](./concurrency-and-locking.md)
- [Stats & Monitoring](./stats-and-monitoring.md) · [Background Tasks](./background-tasks.md) · [PostgreSQL 17-19 Multi-Broker](./postgres-multibroker.md)
- [Data Model](../data-model.md) · [Protocol](../protocol.md)
