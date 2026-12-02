---
title: 'TCP DLQ Commands: Inspect, Retry, Purge'
description: 'bunqueue TCP dead-letter queue commands: list entries with filters, read DLQ stats, retry, purge or remove failed jobs, and re-queue completed jobs.'
head:
  - tag: meta
    attrs:
      property: og:image
      content: https://bunqueue.dev/og/api/tcp/dlq.png
---

<div class="bq-wrap bq-hero">
  <span class="bq-eyebrow">api reference · tcp · dead letter queue</span>
  <h1 class="bq-hero-h1 bq-bench-h1">Failed jobs, <em>on the wire.</em></h1>
  <p class="bq-hero-sub">Inspect dead-letter entries with filters, read aggregate DLQ statistics, retry, purge or permanently remove failed jobs, and re-queue completed ones.</p>
</div>

Part of the [TCP protocol reference](/api/tcp/). To discard a job directly into the DLQ, see [`Discard`](/api/tcp/control/#discard); for retention and auto-retry settings, see [`SetDlqConfig` / `GetDlqConfig`](/api/tcp/control/#setdlqconfig--getdlqconfig).

## Command Quick Reference

| Command | Key Fields | Response | Notes |
| --- | --- | --- | --- |
| [`Dlq`](#dlq) | `queue`, `count?`, `filter?` | `{ "ok": true, "jobs": [...], "entries": [...] }` | Filter by `reason`, `olderThan`, `newerThan`, `retriable`, `expired`, `limit`, `offset` |
| [`GetDlqStats`](#getdlqstats) | `queue` | `{ "ok": true, "data": { "stats": { ... } } }` | Counts by reason, queue, pending retry, expiry, timestamps |
| [`RetryDlq`](#retrydlq) | `queue`, `jobId?`, `count?`, `filter?` | `{ "ok": true, "count": N }` | Re-queue failed entries back to `waiting` |
| [`PurgeDlq`](#purgedlq) | `queue` | `{ "ok": true, "count": N }` | Irreversibly clear all DLQ entries for `queue` |
| [`RemoveDlqJob`](#removedlqjob) | `queue`, `jobId` | `{ "ok": true, "data": { "removed": bool } }` | Permanently delete one DLQ entry without retrying |
| [`RetryCompleted`](#retrycompleted) | `queue`, `id?`, `count?`, `timestamp?` | `{ "ok": true, "count": N }` | Re-queue completed jobs back to `waiting` |

## DLQ Commands

### Dlq

List dead-letter entries for `queue`, optionally filtered by `count` or `filter` (`reason`, `olderThan`, `newerThan`, `retriable`, `expired`, `limit`, `offset`).

```json
{
  "cmd": "Dlq",
  "queue": "emails",
  "filter": { "reason": "max_attempts_exceeded", "limit": 50, "offset": 0 }
}
```

```json
{
  "ok": true,
  "jobs": [{ "id": "019ce9d7-...", "queue": "emails", "data": {} }],
  "entries": [{ "job": { "id": "019ce9d7-..." }, "enteredAt": 1710000000000, "reason": "max_attempts_exceeded", "error": "SMTP timeout", "retryCount": 0 }]
}
```

### GetDlqStats

Read aggregate DLQ health metrics for `queue`.

```json
{ "cmd": "GetDlqStats", "queue": "emails" }
```

```json
{
  "ok": true,
  "data": {
    "stats": {
      "total": 12,
      "byReason": { "max_attempts_exceeded": 8, "explicit_fail": 4 },
      "byQueue": { "emails": 12 },
      "pendingRetry": 0,
      "expired": 0,
      "oldestEntry": 1710000000000,
      "newestEntry": 1710003600000
    }
  }
}
```

### RetryDlq

Move matching DLQ entries back to `waiting` with reset attempt counters. Omit `jobId`, `count`, and `filter` to retry every entry.

```json
{ "cmd": "RetryDlq", "queue": "emails", "jobId": "019ce9d7-..." }
```

```json
{ "ok": true, "count": 1 }
```

When `filter` is provided, memory and SQLite retry all entries selected by `filter` (honoring `filter.limit` and `filter.offset`) and ignore `jobId` and `count`. PostgreSQL combines all three: narrowing to `jobId` if given, applying `filter`, and capping at `count` (falling back to `filter.limit`).

### PurgeDlq

Permanently delete every DLQ entry for `queue`.

```json
{ "cmd": "PurgeDlq", "queue": "emails" }
```

```json
{ "ok": true, "count": 12 }
```

### RemoveDlqJob

Permanently delete a single DLQ entry without retrying it. `removed: false` denotes an idempotent miss; storage or handler failures return `{ "ok": false, "error": "..." }`.

```json
{ "cmd": "RemoveDlqJob", "queue": "emails", "jobId": "019ce9d7-..." }
```

```json
{ "ok": true, "data": { "removed": true } }
```

### RetryCompleted

Re-queue completed jobs back to `waiting`. Filter optionally by `id`, non-negative `count`, or `timestamp` (only jobs with `completedAt <= timestamp`).

```json
{ "cmd": "RetryCompleted", "queue": "emails", "count": 100, "timestamp": 1710003600000 }
```

```json
{ "ok": true, "count": 24 }
```
