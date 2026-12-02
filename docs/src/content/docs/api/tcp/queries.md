---
title: 'TCP Query Commands: Jobs, States, Counts'
description: 'bunqueue TCP query commands: read a job by ID or custom ID, its state, result and progress, list jobs with filters and paging, and count by state or priority.'
head:
  - tag: meta
    attrs:
      property: og:image
      content: https://bunqueue.dev/og/api/tcp/queries.png
---

<div class="bq-wrap bq-hero">
  <span class="bq-eyebrow">api reference · tcp · queries</span>
  <h1 class="bq-hero-h1 bq-bench-h1">Ask about a job, <em>change nothing.</em></h1>
  <p class="bq-hero-sub">Read jobs by internal or custom ID, their state, result and progress, list them with filters and pagination, and count them by state or priority.</p>
</div>

Part of the [TCP protocol reference](/api/tcp/). Two related read-only commands live next to the limits they inspect: [`GetQueueLimits`](/api/tcp/control/#getqueuelimits) and [`GetDeduplicationJobId`](/api/tcp/control/#deduplication-introspection).

## Command Quick Reference

| Command | Key Fields | Response | Notes |
| --- | --- | --- | --- |
| [`GetJob`](#getjob) | `id` | `{ "ok": true, "job": { ..., "state", "returnvalue"?, "failedReason"? } }` | Error if job does not exist |
| [`GetState`](#getstate) | `id` | `{ "ok": true, "id", "state" }` | Returns `"unknown"` when missing |
| [`GetResult`](#getresult) | `id` | `{ "ok": true, "id", "result" }` | Served from the 10,000-entry result LRU cache |
| [`GetJobs`](#getjobs) | `queue`, `state?`, `limit?`, `offset?`, `asc?` | `{ "ok": true, "jobs": [...] }` | Filtered and sorted before pagination |
| [`GetJobCounts`](#getjobcounts) | `queue` | `{ "ok": true, "counts": { ... } }` | All 8 states (paused-aware) |
| [`GetCountsPerPriority`](#getcountsperpriority) | `queue` | `{ "ok": true, "queue", "counts": { "0": N } }` | Breakdown of queued jobs by priority |
| [`GetJobByCustomId`](#getjobbycustomid) | `customId` | `{ "ok": true, "job": { ... } }` | Lookup by push-time custom `jobId` |
| [`Count`](#count) | `queue` | `{ "ok": true, "count": N }` | `waiting` + `prioritized` + `delayed` |
| [`GetProgress`](#getprogress) | `id` | `{ "ok": true, "progress": N, "message": ... }` | Active job progress (0-100) |
| [`GetChildrenValues`](#getchildrenvalues) | `id` | `{ "ok": true, "data": { "values": { ... } } }` | Completed child results for flow parents |

## Query Commands

### GetJob

Retrieve a job by internal ID, enriched with `state`, `returnvalue`, and `failedReason`. Returns `{ "ok": false, "error": "Job not found" }` if absent.

```json
{ "cmd": "GetJob", "id": "019ce9d7-6983-7000-946f-48737be2b0f9" }
```

```json
{
  "ok": true,
  "job": {
    "id": "019ce9d7-6983-7000-946f-48737be2b0f9",
    "queue": "emails",
    "name": "welcome",
    "data": { "to": "user@test.com" },
    "state": "completed",
    "returnvalue": { "sent": true }
  }
}
```

### GetState

Return a job's current state: `waiting`, `prioritized`, `delayed`, `active`, `waiting-children`, `completed`, `failed`, or `unknown`.

```json
{ "cmd": "GetState", "id": "019ce9d7-..." }
```

```json
{ "ok": true, "id": "019ce9d7-...", "state": "active" }
```

### GetResult

Return the stored completion value passed to `ACK` (`null` if no result was stored or if evicted from the LRU cache).

```json
{ "cmd": "GetResult", "id": "019ce9d7-..." }
```

```json
{ "ok": true, "id": "019ce9d7-...", "result": { "sent": true } }
```

### GetJobs

List jobs in `queue` with optional `state` (single string or array of states), `limit` (default `100`), `offset` (default `0`), and `asc` (`createdAt`/ID sort order, default `true`).

```json
{ "cmd": "GetJobs", "queue": "emails", "state": ["waiting", "delayed"], "limit": 20, "offset": 0, "asc": true }
```

```json
{ "ok": true, "jobs": [{ "id": "019ce9d7-...", "queue": "emails", "state": "waiting" }] }
```

Filtering and deterministic ordering (`createdAt`, then job ID) happen before `offset`/`limit`. Pass the same `asc` flag across pages.

### GetJobCounts

Return counts for all 8 states. When the queue is paused, ready jobs are reported under `paused` instead of `waiting`/`prioritized`.

```json
{ "cmd": "GetJobCounts", "queue": "emails" }
```

```json
{
  "ok": true,
  "counts": {
    "waiting": 120,
    "prioritized": 5,
    "delayed": 12,
    "active": 4,
    "completed": 1500,
    "failed": 2,
    "waiting-children": 1,
    "paused": 0
  }
}
```

### GetCountsPerPriority

Return queued job counts grouped by priority number.

```json
{ "cmd": "GetCountsPerPriority", "queue": "emails" }
```

```json
{ "ok": true, "queue": "emails", "counts": { "0": 100, "10": 15 } }
```

### GetJobByCustomId

Look up a job by its push-time `jobId` / `customId` (same job view as `GetJob` without `state`). Returns an error if not found.

```json
{ "cmd": "GetJobByCustomId", "customId": "order-12345" }
```

```json
{ "ok": true, "job": { "id": "019ce9d7-...", "queue": "orders", "name": "charge", "data": {} } }
```

### Count

Return total queued jobs (`waiting` + `prioritized` + `delayed`, excluding active, completed, and failed).

```json
{ "cmd": "Count", "queue": "emails" }
```

```json
{ "ok": true, "count": 137 }
```

### GetProgress

Return current progress (`0..100`) and optional status message for a job.

```json
{ "cmd": "GetProgress", "id": "019ce9d7-..." }
```

```json
{ "ok": true, "progress": 75, "message": "Uploading artifacts" }
```

### GetChildrenValues

Return completed child values for a flow parent job. Keys use `<queue>:<childId>`, falling back to bare `<childId>` if the child record was removed.

```json
{ "cmd": "GetChildrenValues", "id": "parent-1" }
```

```json
{ "ok": true, "data": { "values": { "payments:child-1": { "paid": true } } } }
```
