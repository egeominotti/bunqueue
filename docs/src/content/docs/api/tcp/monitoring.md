---
title: 'TCP Monitoring Commands: Stats, Metrics, Health'
description: 'bunqueue TCP monitoring commands: ping, hello, stats, metrics, Prometheus text, storage health, compaction, worker and job heartbeats, and dashboard snapshots.'
head:
  - tag: meta
    attrs:
      property: og:image
      content: https://bunqueue.dev/og/api/tcp/monitoring.png
---

<div class="bq-wrap bq-hero">
  <span class="bq-eyebrow">api reference · tcp · monitoring</span>
  <h1 class="bq-hero-h1 bq-bench-h1">Health, metrics <em>and heartbeats.</em></h1>
  <p class="bq-hero-sub">Health checks, protocol negotiation, server statistics and metrics, Prometheus output, storage health, memory compaction, worker and job heartbeats, and dashboard snapshots.</p>
</div>

Part of the [TCP protocol reference](/api/tcp/), which describes the framing, authentication, pipelining, and response envelope shared by every command on this page.

## Command Quick Reference

| Command | Key Fields | Response | Notes |
| --- | --- | --- | --- |
| [`Ping`](#ping) | none | `{ "ok": true, "data": { "pong": true, "time": N } }` | Liveness round-trip |
| [`Hello`](#hello) | `protocolVersion`, `capabilities?` | `{ "ok": true, "protocolVersion": 3, "capabilities": [...], "server": "bunqueue", "version": "..." }` | Protocol v3 negotiation |
| [`Stats`](#stats) | none | `{ "ok": true, "stats": { ... } }` | Live state totals, uptime (ms), rates |
| [`Metrics`](#metrics) | none, or `queue`, `type`, `start?`, `end?` | `{ "ok": true, "metrics": { ... } }` or `{ "ok": true, "data": { "meta", "data", "count" } }` | Global counters or per-queue minute buckets |
| [`TrimEvents`](#trimevents) | `queue`, `maxLength` | `{ "ok": true, "data": { "removed": N } }` | Retain newest `maxLength` events in queue journal |
| [`Prometheus`](#prometheus) | none | `{ "ok": true, "data": { "metrics": "..." } }` | Prometheus text exposition format |
| [`StorageStatus`](#storagestatus) | none | `{ "ok": true, "data": { "diskFull", "error", "since" } }` | Disk/database health |
| [`CompactMemory`](#compactmemory) | none | `{ "ok": true }` | Trigger internal memory compaction |
| [`Heartbeat`](#heartbeat) | `id`, `activeJobs?`, `processed?`, `failed?` | `{ "ok": true, "data": { "ok": true } }` | Worker liveness + counter update |
| [`JobHeartbeat`](#jobheartbeat) | `id`, `token?`, `duration?` | `{ "ok": true, "data": { "ok": true } }` | Prevent stall + optional lock renewal |
| [`JobHeartbeatB`](#jobheartbeatb) | `ids[]`, `tokens?[]` | `{ "ok": true, "data": { "ok": true, "count": N } }` | Batch active-job heartbeat |
| [`DashboardOverview`](#dashboardoverview) | none | `{ "ok": true, "data": { ... } }` | Full broker snapshot (uncapped workers/crons) |
| [`DashboardQueues`](#dashboardqueues) | none | `{ "ok": true, "data": { "queues": [...], "timestamp": N } }` | Unpaginated queues with `prioritized` count |
| [`DashboardQueue`](#dashboardqueue) | `queue`, `includeJobs?`, `jobsLimit?` | `{ "ok": true, "data": { ... } }` | Single queue detail (`jobsLimit`: default 10, max 50) |

## Monitoring & System Commands

### Ping

Connection liveness check.

```json
{ "cmd": "Ping" }
```

```json
{ "ok": true, "data": { "pong": true, "time": 1710000000000 } }
```

### Hello

Negotiate protocol version and capabilities (see [Protocol Negotiation](/api/tcp/#protocol-negotiation-hello)).

```json
{ "cmd": "Hello", "protocolVersion": 3, "capabilities": ["pipelining", "separate-job-name"] }
```

```json
{
  "ok": true,
  "protocolVersion": 3,
  "capabilities": ["pipelining", "separate-job-name"],
  "server": "bunqueue",
  "version": "x.y.z"
}
```

### Stats

Read high-level broker counters, uptime (ms), and per-second rates.

```json
{ "cmd": "Stats" }
```

```json
{
  "ok": true,
  "stats": {
    "waiting": 150,
    "active": 12,
    "delayed": 30,
    "dlq": 3,
    "completed": 50000,
    "failed": 200,
    "uptime": 86400000,
    "pushPerSec": 120,
    "pullPerSec": 118
  }
}
```

### Metrics

Without `queue`, returns broker-wide totals (`sqliteSizeMb` and `activeConnections` are retained as `0` for wire compatibility; `memoryUsageMb` reports JS heap usage):

```json
{ "cmd": "Metrics" }
```

```json
{
  "ok": true,
  "metrics": {
    "totalPushed": 100000,
    "totalPulled": 99500,
    "totalCompleted": 98000,
    "totalFailed": 200,
    "avgLatencyMs": 0.4,
    "avgProcessingMs": 12.8,
    "memoryUsageMb": 45.2,
    "sqliteSizeMb": 0,
    "activeConnections": 0
  }
}
```

With `queue` and `type` (`"completed"` or `"failed"`), returns durable one-minute buckets (newest first):

```json
{ "cmd": "Metrics", "queue": "emails", "type": "completed", "start": 0, "end": -1 }
```

```json
{
  "ok": true,
  "data": {
    "meta": { "count": 60, "prevTS": 1710000000000, "prevCount": 14 },
    "data": [12, 18, 15],
    "count": 60
  }
}
```

### TrimEvents

Keep only the newest `maxLength` lifecycle events in a queue's event journal and return the exact count removed.

```json
{ "cmd": "TrimEvents", "queue": "emails", "maxLength": 1000 }
```

```json
{ "ok": true, "data": { "removed": 240 } }
```

### Prometheus

Return metrics in Prometheus text exposition format.

```json
{ "cmd": "Prometheus" }
```

```json
{ "ok": true, "data": { "metrics": "# HELP bunqueue_jobs_waiting ..." } }
```

### StorageStatus

Read storage health (`diskFull`, `error`, `since`).

```json
{ "cmd": "StorageStatus" }
```

```json
{ "ok": true, "data": { "diskFull": false, "error": null, "since": null } }
```

### CompactMemory

Trigger internal memory compaction across shards and caches.

```json
{ "cmd": "CompactMemory" }
```

```json
{ "ok": true }
```

### Heartbeat

Refresh a registered worker's `lastSeen` timestamp and optional counters.

```json
{ "cmd": "Heartbeat", "id": "w-1", "activeJobs": 3, "processed": 1500, "failed": 12 }
```

```json
{ "ok": true, "data": { "ok": true } }
```

### JobHeartbeat

Reset stall detection on an active job and optionally renew its lock (`token`). A non-zero `duration` must be a finite number (`0` leaves lock TTL unchanged).

```json
{ "cmd": "JobHeartbeat", "id": "019ce9d7-...", "token": "tok-1", "duration": 30000 }
```

```json
{ "ok": true, "data": { "ok": true } }
```

### JobHeartbeatB

Batch heartbeat for multiple active jobs (positional `tokens` optional).

```json
{ "cmd": "JobHeartbeatB", "ids": ["id-1", "id-2"], "tokens": ["tok-1", "tok-2"] }
```

```json
{ "ok": true, "data": { "ok": true, "count": 2 } }
```

## Dashboard Commands

Aggregated read-only snapshots wrapped under `data`. Compared with HTTP `/dashboard` routes:

- `DashboardOverview` returns `crons` as a bare array and `workers.list` uncapped (no `truncated` flag).
- `DashboardQueues` returns all queues unpaginated and includes `prioritized`.
- `DashboardQueue` supports `jobsLimit` (default `10`, max `50`) when `includeJobs: true`.

### DashboardOverview

```json
{ "cmd": "DashboardOverview" }
```

```json
{
  "ok": true,
  "data": {
    "stats": { "waiting": 10, "active": 2, "delayed": 1, "completed": 500, "dlq": 0, "totalPushed": 513, "totalPulled": 502, "totalCompleted": 500, "totalFailed": 0, "uptime": 60000 },
    "throughput": { "pushPerSec": 5, "pullPerSec": 5, "completePerSec": 5, "failPerSec": 0 },
    "latency": { "averages": {}, "percentiles": {} },
    "memory": { "heapUsed": 42, "heapTotal": 64, "rss": 80 },
    "collections": {},
    "workers": { "total": 1, "active": 1, "list": [] },
    "crons": [],
    "storage": { "diskFull": false, "error": null, "since": null },
    "timestamp": 1710000000000
  }
}
```

### DashboardQueues

```json
{ "cmd": "DashboardQueues" }
```

```json
{
  "ok": true,
  "data": {
    "queues": [{ "name": "emails", "waiting": 10, "prioritized": 2, "delayed": 1, "active": 2, "dlq": 0, "paused": false }],
    "timestamp": 1710000000000
  }
}
```

### DashboardQueue

```json
{ "cmd": "DashboardQueue", "queue": "emails", "includeJobs": true, "jobsLimit": 20 }
```

```json
{
  "ok": true,
  "data": {
    "name": "emails",
    "counts": {},
    "paused": false,
    "priorityCounts": {},
    "dlqPreview": [],
    "jobs": {},
    "timestamp": 1710000000000
  }
}
```
