---
title: 'HTTP API: Monitoring, Workers & Dashboard'
description: 'HTTP REST endpoints for health probes, stats, Prometheus metrics, memory compaction, storage health, worker registration, and dashboard snapshots.'
---

All 18 operational endpoints covering health probes, metrics, memory compaction, storage health (11), worker registration (4), and aggregated dashboard snapshots (3).

## Health & Liveness Probes

All probe endpoints skip authentication and HTTP rate limiting:

| Method | Path | Auth | Response |
| --- | --- | --- | --- |
| `GET` | `/health` | No | Detailed JSON health check (returns `503` with `status: "degraded"` and `storage` details if storage is degraded). |
| `GET` | `/healthz` | No | `200` `text/plain` `"OK"` (Kubernetes liveness probe). |
| `GET` | `/live` | No | `200` `text/plain` `"OK"` (Kubernetes liveness probe alias). |
| `GET` | `/ready` | No | `200` `{ "ok": true, "ready": true }`, or `503` when storage is degraded. |

```bash
curl http://localhost:6790/health
```

```json
{
  "ok": true,
  "status": "healthy",
  "uptime": 86400,
  "version": "x.y.z",
  "queues": { "waiting": 150, "active": 12, "delayed": 30, "completed": 50000, "dlq": 3 },
  "connections": { "tcp": 8, "ws": 4, "sse": 2 },
  "memory": { "heapUsed": 45, "heapTotal": 64, "rss": 82 }
}
```

Memory values are in MB; `/health` reports `uptime` in **seconds**.

## Stats, Metrics & Diagnostics

| Method | Path | Auth | Description |
| --- | --- | --- | --- |
| `GET` | `/ping` | Yes | Returns `{ "ok": true, "data": { "pong": true, "time": 1700000000000 } }`. |
| `GET` | `/stats` | Yes | Full server counters, throughput rates, memory (MB), and internal collection sizes (`stats.uptime` is in **milliseconds**). |
| `GET` | `/metrics` | Yes | Lightweight JSON totals (`totalPushed`, `totalPulled`, `totalCompleted`, `totalFailed`). |
| `GET` | `/prometheus` | Optional | `text/plain; version=0.0.4` gauges, counters, and latency histograms. Public unless `METRICS_AUTH=true` (`503` if enabled with no `AUTH_TOKENS`). |
| `GET` | `/storage` | Yes | Storage health (`{ "ok": true, "data": { "diskFull": false, "error": null, "since": null } }`). |
| `POST` | `/gc` | Yes | Runs Bun GC and internal memory compaction (`compactMemory()`), returning `before` and `after` heap stats in MB. |
| `GET` | `/heapstats` | Yes | JSC heap breakdown: top 20 object types by count, internal collection sizes, and heap metrics. |

```bash
curl -H "Authorization: Bearer $TOKEN" http://localhost:6790/stats
curl -X POST -H "Authorization: Bearer $TOKEN" http://localhost:6790/gc
```

**`GET /stats` response shape:**

```json
{
  "ok": true,
  "stats": {
    "waiting": 150,
    "prioritized": 10,
    "delayed": 30,
    "active": 12,
    "dlq": 3,
    "completed": 50000,
    "waiting-children": 2,
    "totalPushed": 100000,
    "totalPulled": 99500,
    "totalCompleted": 98000,
    "totalFailed": 200,
    "uptime": 86400000,
    "cronJobs": 4,
    "cronPending": 4,
    "pushPerSec": 120,
    "pullPerSec": 118,
    "completePerSec": 117,
    "failPerSec": 1
  },
  "memory": { "heapUsed": 45, "heapTotal": 64, "rss": 82, "external": 2, "arrayBuffers": 1 },
  "collections": {
    "jobIndex": 1500,
    "completedJobs": 5000,
    "processingTotal": 12,
    "queuedTotal": 150,
    "temporalIndexTotal": 30
  }
}
```

**Storage health & backups:**
- In SQLite mode, `diskFull: true` means durable writes are rejected while existing in-memory work can continue in degraded state.
- In PostgreSQL mode, `error` and `since` report database or projection degradation and `/ready` returns `503` until authority is restored.
- Memory-only mode has no persistent storage health to report.
- Automated S3 backups are configured via server environment variables and report progress on `storage:backup-started`, `storage:backup-completed`, and `storage:backup-failed` events (see [S3 Backup](/guide/backup/)).

## Workers

Track external worker processes across queues:

| Method | Path | Body | Response & Event |
| --- | --- | --- | --- |
| `GET` | `/workers` | none | Returns `{ "ok": true, "data": { "workers": [...], "stats": { "total", "active" } } }`. |
| `POST` | `/workers` | `{ "name", "queues", "concurrency"?, "workerId"?, "hostname"?, "pid"?, "startedAt"? }` | Registers a worker. Broadcasts `worker:connected`. |
| `DELETE` | `/workers/:id` | none | Unregisters a worker (`404` if unknown). Broadcasts `worker:disconnected`. |
| `POST` | `/workers/:id/heartbeat` | `{ "activeJobs"?, "processed"?, "failed"? }` | Keeps registration alive and updates worker counters (body optional). |

```bash
curl -X POST http://localhost:6790/workers \
  -H "Content-Type: application/json" \
  -d '{"name": "email-worker-1", "queues": ["emails"], "concurrency": 10}'

curl -X POST http://localhost:6790/workers/w-1/heartbeat \
  -H "Content-Type: application/json" \
  -d '{"activeJobs": 3, "processed": 1500, "failed": 12}'
```

## Dashboard Snapshots

Aggregated read-only endpoints built to eliminate N+1 polling from UI dashboards:

| Method | Path | Query Params | Response Contents |
| --- | --- | --- | --- |
| `GET` | `/dashboard` | none | Single snapshot containing `stats`, `throughput`, `latency` (`averages: { pushMs, pullMs, ackMs }`, `percentiles: { push, pull, ack }` with `p50/p95/p99`), `memory`, `collections`, `workers` (capped at 100 + `truncated`), `crons` (capped at 100 + `truncated`), `storage`, and `timestamp`. |
| `GET` | `/dashboard/queues` | `limit` (`1..500`, default `100`), `offset` (default `0`) | Paginated queue rows `{ name, waiting, delayed, active, dlq, paused }` plus `total`, `limit`, `offset`, `timestamp`. |
| `GET` | `/dashboard/queues/:queue` | `includeJobs=true` (optional) | All 8 paused-aware state counts, lifetime `totalCompleted`/`totalFailed`, `paused`, `priorityCounts`, `dlqPreview` (up to 10 entries), and (when `includeJobs=true`) up to 10 job summaries per state (`waiting`, `active`, `delayed`, `paused`). |

```bash
curl "http://localhost:6790/dashboard/queues?limit=50&offset=0"
curl "http://localhost:6790/dashboard/queues/emails?includeJobs=true"
```

:::tip
For zero-polling live dashboards, pair initial `/dashboard` loads with `stats:snapshot`, `health:status`, and `queue:counts` subscriptions over [WebSocket Pub/Sub](/api/http/realtime-events/).
:::
