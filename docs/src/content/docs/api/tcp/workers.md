---
title: 'TCP Worker and Webhook Commands'
description: 'bunqueue TCP worker and webhook commands: register, unregister and list workers, and add, remove, list and toggle webhooks.'
head:
  - tag: meta
    attrs:
      property: og:image
      content: https://bunqueue.dev/og/api/tcp/workers.png
---

<div class="bq-wrap bq-hero">
  <span class="bq-eyebrow">api reference · tcp · workers</span>
  <h1 class="bq-hero-h1 bq-bench-h1">Workers and webhooks, <em>registered.</em></h1>
  <p class="bq-hero-sub">Register, unregister and list workers for monitoring, and manage the webhooks that receive job event notifications.</p>
</div>

Part of the [TCP protocol reference](/api/tcp/). Worker heartbeats ([`Heartbeat`](/api/tcp/monitoring/#heartbeat)) live with the monitoring commands.

## Command Quick Reference

| Command | Key Fields | Response | Notes |
| --- | --- | --- | --- |
| [`RegisterWorker`](#registerworker) | `name`, `queues[]`, `concurrency?`, `workerId?`, `hostname?`, `pid?`, `startedAt?` | `{ "ok": true, "data": { "workerId", ... } }` | Tied to TCP socket; auto-unregisters on disconnect |
| [`UnregisterWorker`](#unregisterworker) | `workerId` | `{ "ok": true, "data": { "removed": true } }` | Explicit worker deregistration |
| [`ListWorkers`](#listworkers) | none | `{ "ok": true, "data": { "workers": [...], "stats": { ... } } }` | Active and stale (`WORKER_TIMEOUT_MS`) workers |
| [`AddWebhook`](#addwebhook) | `url`, `events[]`, `queue?`, `secret?` | `{ "ok": true, "data": { "webhookId", ... } }` | Rejects literal localhost, private IPs, metadata hosts |
| [`RemoveWebhook`](#removewebhook) | `webhookId` | `{ "ok": true, "data": { "removed": true } }` | Delete webhook registration |
| [`ListWebhooks`](#listwebhooks) | none | `{ "ok": true, "data": { "webhooks": [...], "stats": { ... } } }` | Includes delivery counters and `enabled` flag |
| [`SetWebhookEnabled`](#setwebhookenabled) | `id`, `enabled` | `{ "ok": true }` | Toggle deliveries without deleting webhook config |

## Worker Commands

### RegisterWorker

Register a worker for monitoring. Registrations bind to the TCP connection and auto-unregister on socket close.

```json
{
  "cmd": "RegisterWorker",
  "name": "email-worker-1",
  "queues": ["emails"],
  "concurrency": 10,
  "workerId": "worker-stable-1",
  "hostname": "app-01",
  "pid": 12345,
  "startedAt": 1710000000000
}
```

```json
{
  "ok": true,
  "data": {
    "workerId": "worker-stable-1",
    "name": "email-worker-1",
    "queues": ["emails"],
    "concurrency": 10,
    "hostname": "app-01",
    "pid": 12345,
    "status": "active",
    "registeredAt": 1710000000000,
    "lastSeen": 1710000000000,
    "activeJobs": 0,
    "processedJobs": 0,
    "failedJobs": 0,
    "currentJob": null
  }
}
```

### UnregisterWorker

Explicitly remove a registered worker.

```json
{ "cmd": "UnregisterWorker", "workerId": "worker-stable-1" }
```

```json
{ "ok": true, "data": { "removed": true } }
```

### ListWorkers

List all registered workers (`status` is `"stale"` after `WORKER_TIMEOUT_MS`, default 30s without a heartbeat).

```json
{ "cmd": "ListWorkers" }
```

```json
{
  "ok": true,
  "data": {
    "workers": [
      {
        "id": "worker-stable-1",
        "name": "email-worker-1",
        "queues": ["emails"],
        "concurrency": 10,
        "hostname": "app-01",
        "pid": 12345,
        "status": "active",
        "registeredAt": 1710000000000,
        "lastSeen": 1710000010000,
        "activeJobs": 2,
        "processedJobs": 410,
        "failedJobs": 1,
        "currentJob": "019ce9d7-...",
        "uptime": 10000
      }
    ],
    "stats": { "total": 1, "active": 1 }
  }
}
```

## Webhook Commands

### AddWebhook

Register an HTTP callback for job events (`job.pushed`, `job.started`, `job.completed`, `job.failed`, `job.progress`). Registration blocks literal localhost, private IPs, and cloud metadata addresses; pair with network egress controls since DNS and redirects are not re-validated at delivery time.

```json
{
  "cmd": "AddWebhook",
  "url": "https://example.com/hooks/bunqueue",
  "events": ["job.completed", "job.failed"],
  "queue": "emails",
  "secret": "whsec_abc123"
}
```

```json
{
  "ok": true,
  "data": {
    "webhookId": "019ce9d7-7a10-7000-8000-4f2a9b1c3d5e",
    "url": "https://example.com/hooks/bunqueue",
    "events": ["job.completed", "job.failed"],
    "queue": "emails",
    "createdAt": 1710000000000
  }
}
```

### RemoveWebhook

Delete a registered webhook.

```json
{ "cmd": "RemoveWebhook", "webhookId": "019ce9d7-7a10-7000-8000-4f2a9b1c3d5e" }
```

```json
{ "ok": true, "data": { "removed": true } }
```

### ListWebhooks

List all registered webhooks with delivery statistics and `enabled` state.

```json
{ "cmd": "ListWebhooks" }
```

```json
{
  "ok": true,
  "data": {
    "webhooks": [
      {
        "id": "019ce9d7-7a10-7000-8000-4f2a9b1c3d5e",
        "url": "https://example.com/hooks/bunqueue",
        "events": ["job.completed", "job.failed"],
        "queue": "emails",
        "createdAt": 1710000000000,
        "lastTriggered": null,
        "successCount": 14,
        "failureCount": 0,
        "enabled": true
      }
    ],
    "stats": { "total": 1, "enabled": 1 }
  }
}
```

### SetWebhookEnabled

Enable or disable a webhook without deleting its configuration. Returns `{ "ok": false, "error": "Webhook not found" }` if unknown.

```json
{ "cmd": "SetWebhookEnabled", "id": "019ce9d7-7a10-7000-8000-4f2a9b1c3d5e", "enabled": false }
```

```json
{ "ok": true }
```
