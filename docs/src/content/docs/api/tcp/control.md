---
title: 'TCP Control Commands: Jobs, Queues, Limits'
description: 'bunqueue TCP control commands: cancel, update, promote and discard jobs, pause, drain and clean queues, and set rate, concurrency, group and per-queue config.'
head:
  - tag: meta
    attrs:
      property: og:image
      content: https://bunqueue.dev/og/api/tcp/control.png
---

<div class="bq-wrap bq-hero">
  <span class="bq-eyebrow">api reference · tcp · control</span>
  <h1 class="bq-hero-h1 bq-bench-h1">Steer jobs, queues <em>and limits.</em></h1>
  <p class="bq-hero-sub">Change individual jobs, pause, drain, clean and obliterate whole queues, and set rate limits, concurrency caps, job group controls and per-queue stall and DLQ configuration.</p>
</div>

Part of the [TCP protocol reference](/api/tcp/), which describes the framing, authentication, pipelining, and response envelope shared by every command on this page.

## Command Quick Reference

| Command | Key Fields | Response | Notes |
| --- | --- | --- | --- |
| [`Cancel`](#cancel) | `id` | `{ "ok": true }` | Removes queued or completed job (never `active` or `failed`) |
| [`Progress`](#progress) | `id`, `progress`, `message?` | `{ "ok": true }` | Updates progress (clamped `0..100`) |
| [`Update`](#update) | `id`, `data` | `{ "ok": true }` | Replaces job payload (no size limit) |
| [`ChangePriority`](#changepriority) | `id`, `priority`, `lifo?` | `{ "ok": true }` | Repositions a queued job |
| [`Promote`](#promote) | `id` | `{ "ok": true }` | Moves a delayed job to waiting |
| [`MoveToDelayed`](#movetodelayed) | `id`, `delay`, `token?` | `{ "ok": true }` | Moves an active job to delayed (`token` required if leased) |
| [`Discard`](#discard) | `id`, `token?` | `{ "ok": true }` | Sends job straight to DLQ (`token` required if leased) |
| [`WaitJob`](#waitjob) | `id`, `timeout?` | `{ "ok": true, "completed": true, "result"?: ... }` | Event-driven wait (`timeout` default 30s, max 600s) |
| [`Pause`](#pause) / [`Resume`](#resume) / [`IsPaused`](#ispaused) | `queue` | `{ "ok": true }` / `{ "ok": true, "paused": bool }` | Queue pause control |
| [`Drain`](#drain) / [`Clean`](#clean) / [`Obliterate`](#obliterate) | `queue`, (`grace`, `state?`, `limit?`) | `{ "ok": true, "count"?: N, "ids"?: [...] }` | Bulk removal & queue teardown |
| [`ListQueues`](#listqueues) | none | `{ "ok": true, "queues": [...] }` | All known queue names |
| [`RateLimit`](#ratelimit) / [`RateLimitClear`](#ratelimitclear) | `queue`, `limit`, `duration?`, `ttl?` | `{ "ok": true }` | Queue throughput cap |
| [`SetConcurrency`](#setconcurrency) / [`ClearConcurrency`](#clearconcurrency) | `queue`, `limit` | `{ "ok": true }` | Queue active-job cap |
| [`GetQueueLimits`](#getqueuelimits) | `queue`, `maxJobs?` | `{ "ok": true, "data": { "limits": { ... } } }` | Live limits and saturation status |
| [Job Groups (14)](#job-groups) | `queue`, `groupId`, ... | `{ "ok": true, "data": { ... } }` | Group counts, limits, pause, manual rate limit |
| [Deduplication (3)](#deduplication-introspection) | `queue`, `deduplicationId` or `id` | `{ "ok": true, "data": { ... } }` | Inspect and release dedup keys |
| [`SetStallConfig` / `GetStallConfig`](#setstallconfig--getstallconfig) | `queue`, `config?` | `{ "ok": true, "config"?: ... }` | Per-queue stall recovery settings |
| [`SetDlqConfig` / `GetDlqConfig`](#setdlqconfig--getdlqconfig) | `queue`, `config?` | `{ "ok": true, "config"?: ... }` | Per-queue DLQ retention & auto-retry |

## Job & Queue Control Commands

### Cancel

Remove a `waiting`, `prioritized`, `delayed`, `waiting-children`, or `completed` job (deleting payload and result while keeping a payload-free completion record so dependent jobs still run). `active` and `failed` jobs cannot be cancelled.

```json
{ "cmd": "Cancel", "id": "019ce9d7-..." }
```

```json
{ "ok": true }
```

When nothing was removed, the broker returns `{ "ok": false, "error": "Job not found or cannot be cancelled" }` if absent, or `{ "ok": false, "error": "Job cannot be cancelled: not in queue (current state: active)" }` (or `failed`) when the job exists in a non-cancellable state.

### Progress

Update active job progress (`0..100`, clamped; numeric strings/booleans are coerced via `Number(...)`; non-numeric text stores `0` and uses the text as `message` if none was supplied).

```json
{ "cmd": "Progress", "id": "019ce9d7-...", "progress": 60, "message": "Encoding video" }
```

```json
{ "ok": true }
```

### Update

Replace a job's JSON-serializable `data` payload in place (unlike `PUSH`, `Update` has no payload size cap).

```json
{ "cmd": "Update", "id": "019ce9d7-...", "data": { "to": "new@test.com" } }
```

```json
{ "ok": true }
```

### ChangePriority

Reposition a queued job with any finite `priority` (defaults to `0` if omitted) and optional `lifo` tie-breaker. Fails with `Job not found or not in queue` if the job is not queued.

```json
{ "cmd": "ChangePriority", "id": "019ce9d7-...", "priority": 50, "lifo": true }
```

```json
{ "ok": true }
```

### Promote

Move a delayed job to `waiting` immediately.

```json
{ "cmd": "Promote", "id": "019ce9d7-..." }
```

```json
{ "ok": true }
```

### MoveToDelayed

Move an active job to `delayed` (`delay` ms from now is required and finite; `token` is required if locked). Negative delays make the job immediately ready (past `runAt` on memory/SQLite; current time on PostgreSQL); extreme durations clamp at `4.32e15` ms.

```json
{ "cmd": "MoveToDelayed", "id": "019ce9d7-...", "delay": 60000, "token": "tok-1" }
```

```json
{ "ok": true }
```

### Discard

Move a job straight to the DLQ. Pass `token` if the job holds an active lease; unlocked or queued jobs may omit it.

```json
{ "cmd": "Discard", "id": "019ce9d7-...", "token": "tok-1" }
```

```json
{ "ok": true }
```

### WaitJob

Event-driven wait for a job to finish (`timeout` default `30000` ms, max `600000` ms; use `0` for an instant lookup). Returns immediately if already completed, including recent `removeOnComplete` jobs whose result is still retained (memory/SQLite: 60s / 1,000 entries; PostgreSQL: completion record).

```json
{ "cmd": "WaitJob", "id": "019ce9d7-...", "timeout": 30000 }
```

```json
{ "ok": true, "completed": true, "result": { "sent": true } }
```

### Pause

Stop workers from pulling new jobs from `queue`.

```json
{ "cmd": "Pause", "queue": "emails" }
```

```json
{ "ok": true }
```

### Resume

Resume pulling from a paused queue.

```json
{ "cmd": "Resume", "queue": "emails" }
```

```json
{ "ok": true }
```

### IsPaused

Check whether `queue` is paused.

```json
{ "cmd": "IsPaused", "queue": "emails" }
```

```json
{ "ok": true, "paused": false }
```

### Drain

Remove all `waiting`, `prioritized`, and `delayed` jobs from `queue` without affecting active jobs.

```json
{ "cmd": "Drain", "queue": "emails" }
```

```json
{ "ok": true, "count": 42 }
```

### Obliterate

Permanently delete all jobs and metadata for `queue`.

```json
{ "cmd": "Obliterate", "queue": "emails" }
```

```json
{ "ok": true }
```

### Clean

Remove jobs older than `grace` ms, filtered by optional `state` (`waiting`/`delayed`/`prioritized`/`paused` for queued jobs, `completed`, or `failed`) and `limit` (default `1000`).

```json
{ "cmd": "Clean", "queue": "emails", "grace": 86400000, "state": "completed", "limit": 500 }
```

```json
{ "ok": true, "count": 25, "ids": ["019ce9d7-..."] }
```

### ListQueues

Return all known queue names. For counts per queue, use `GetJobCounts` or HTTP `GET /queues/summary`.

```json
{ "cmd": "ListQueues" }
```

```json
{ "ok": true, "queues": ["emails", "orders"] }
```

## Rate Limiting & Concurrency Commands

### RateLimit

Limit throughput on `queue` to `limit` jobs per `duration` ms (default `1000`). Optional `ttl` auto-clears the limit after that many ms (non-finite or non-positive optional values fall back to defaults).

```json
{ "cmd": "RateLimit", "queue": "emails", "limit": 100, "duration": 60000, "ttl": 300000 }
```

```json
{ "ok": true }
```

### RateLimitClear

Remove the queue rate limit.

```json
{ "cmd": "RateLimitClear", "queue": "emails" }
```

```json
{ "ok": true }
```

### SetConcurrency

Cap concurrent active jobs on `queue` (already-active jobs count toward `limit`).

```json
{ "cmd": "SetConcurrency", "queue": "emails", "limit": 5 }
```

```json
{ "ok": true }
```

### ClearConcurrency

Remove the queue concurrency cap.

```json
{ "cmd": "ClearConcurrency", "queue": "emails" }
```

```json
{ "ok": true }
```

### GetQueueLimits

Read live rate-limit, TTL (`-2` when unset), concurrency cap, and saturation flag for `queue`.

```json
{ "cmd": "GetQueueLimits", "queue": "emails" }
```

```json
{
  "ok": true,
  "data": {
    "limits": {
      "rateLimit": { "max": 100, "duration": 60000 },
      "rateLimitTtl": 45120,
      "concurrencyLimit": 5,
      "maxed": false
    }
  }
}
```

## Job Groups

Group depth counts `waiting`, `prioritized`, and `delayed` jobs (excluding `active`). Group IDs must be non-empty strings up to 256 characters, and `max`, `duration`, and `concurrency` must be positive safe integers.

| Command | Request Fields | Response | Notes |
| --- | --- | --- | --- |
| `GetGroupJobsCount` | `queue`, `groupId` | `{ "ok": true, "data": { "count": N } }` | Pending backlog in one group |
| `GetGroupsJobsCount` | `queue`, `maxCount?` | `{ "ok": true, "data": { "count": N } }` | Total grouped backlog (`maxCount` accepted and ignored) |
| `GetGroupActiveCount` | `queue`, `groupId` | `{ "ok": true, "data": { "count": N } }` | Active jobs currently claimed for one group |
| `SetGroupRateLimit` | `queue`, `groupId`, `max`, `duration` | `{ "ok": true }` | Store per-group rate override (applies when `PULL`/`PULLB` sets `group.limit`) |
| `GetGroupRateLimit` | `queue`, `groupId` | `{ "ok": true, "data": { "limit": { "max", "duration" } \| null } }` | Read stored group rate override |
| `RemoveGroupRateLimit` | `queue`, `groupId` | `{ "ok": true, "data": { "removed": 0 \| 1 } }` | Delete group rate override |
| `GetGroupRateLimitTtl` | `queue`, `groupId`, `maxJobs?` | `{ "ok": true, "data": { "ttl": N } }` | Remaining ms in group's rate window |
| `SetGroupConcurrency` | `queue`, `groupId`, `concurrency` | `{ "ok": true }` | Store per-group concurrency override (applies when `PULL`/`PULLB` sets `group.concurrency`) |
| `GetGroupConcurrency` | `queue`, `groupId` | `{ "ok": true, "data": { "concurrency": N \| null } }` | Read stored group concurrency override |
| `RemoveGroupConcurrency` | `queue`, `groupId` | `{ "ok": true, "data": { "removed": 0 \| 1 } }` | Delete group concurrency override |
| `PauseGroup` | `queue`, `groupId` | `{ "ok": true, "data": { "changed": true } }` | Block new claims from this group |
| `ResumeGroup` | `queue`, `groupId` | `{ "ok": true, "data": { "changed": true } }` | Allow claims from this group again |
| `IsGroupPaused` | `queue`, `groupId` | `{ "ok": true, "data": { "paused": false } }` | Check whether group is paused |
| `RateLimitGroup` | `queue`, `groupId`, `duration` | `{ "ok": true }` | Install an immediate manual cooldown deadline (works even without worker group defaults) |

## Deduplication Introspection

| Command | Request Fields | Response | Notes |
| --- | --- | --- | --- |
| `GetDeduplicationJobId` | `queue`, `deduplicationId` | `{ "ok": true, "data": { "jobId": "..." \| null } }` | Resolve active owner of a queue dedup key |
| `RemoveDeduplicationKey` | `queue`, `deduplicationId` | `{ "ok": true, "data": { "count": N } }` | Unconditionally release a queue dedup key |
| `RemoveJobDeduplicationKey` | `id` | `{ "ok": true, "data": { "removed": true } }` | Release key only if `id` is still its registered owner |

## Queue Config Commands

### SetStallConfig / GetStallConfig

Manage per-queue stall detection (`enabled`, `stallInterval`, `maxStalls`, `gracePeriod`; numeric strings are coerced, non-numeric values are ignored).

```json
{ "cmd": "SetStallConfig", "queue": "emails", "config": { "enabled": true, "stallInterval": 30000, "maxStalls": 3, "gracePeriod": 5000 } }
```

```json
{ "cmd": "GetStallConfig", "queue": "emails" }
```

Responses: `{ "ok": true }` for set; `{ "ok": true, "config": { ... } }` for get.

### SetDlqConfig / GetDlqConfig

Manage per-queue DLQ retention and auto-retry (`autoRetry`, `autoRetryInterval`, `maxAutoRetries`, `maxAge` or `null`, `maxEntries`).

```json
{ "cmd": "SetDlqConfig", "queue": "emails", "config": { "autoRetry": true, "autoRetryInterval": 3600000, "maxAutoRetries": 3, "maxAge": 604800000, "maxEntries": 10000 } }
```

```json
{ "cmd": "GetDlqConfig", "queue": "emails" }
```

Responses: `{ "ok": true }` for set; `{ "ok": true, "config": { ... } }` for get.
