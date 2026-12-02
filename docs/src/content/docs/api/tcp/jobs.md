---
title: 'TCP Job Commands: PUSH, PULL, ACK, FAIL'
description: 'bunqueue TCP job commands: PUSH, PUSHB, PUSHF, PULL, PULLB, ACK, ACKB and FAIL, plus job logs, lock extension and job transitions.'
head:
  - tag: meta
    attrs:
      property: og:image
      content: https://bunqueue.dev/og/api/tcp/jobs.png
---

<div class="bq-wrap bq-hero">
  <span class="bq-eyebrow">api reference · tcp · jobs</span>
  <h1 class="bq-hero-h1 bq-bench-h1">Push, pull, <em>settle.</em></h1>
  <p class="bq-hero-sub">Add jobs one at a time, in batches or as an atomic flow graph, claim them with optional locks, acknowledge or fail them, manage logs and locks, and run job transitions.</p>
</div>

Part of the [TCP protocol reference](/api/tcp/), which describes the framing, authentication, pipelining, and response envelope shared by every command on this page.

## Command Quick Reference

| Command | Key Fields | Response | Notes |
| --- | --- | --- | --- |
| [`PUSH`](#push) | `queue`, `name`, `data?`, `priority?`, `delay?`, `maxAttempts?`, `backoff?`, `groupId?`, `durable?` | `{ "ok": true, "id": "..." }` | Single job admission (UUID v7 or custom `jobId`) |
| [`PUSHB`](#pushb) | `queue`, `jobs[]` | `{ "ok": true, "ids": [...] }` | Batch admission; intra-batch `dependsOn` via `customId` |
| [`PUSHF`](#pushf) | `jobs[]` (`id`, `queue`, `input`) | `{ "ok": true, "data": { "jobs": [...] } }` | Atomic multi-queue flow graph commit |
| [`PULL`](#pull) | `queue`, `timeout?`, `owner?`, `lockTtl?`, `detach?`, `group?` | `{ "ok": true, "job": ..., "token"? }` | Claim next job; `token` returned when `owner` is set |
| [`PULLB`](#pullb) | `queue`, `count`, `timeout?`, `owner?`, `lockTtl?`, `group?` | `{ "ok": true, "jobs": [...], "tokens"? }` | Batch claim (`count`: 1-1000) |
| [`ACK`](#ack) | `id`, `result?`, `token?`, `removeOnComplete?` | `{ "ok": true }` | Complete active job (no-op `already-finalized` on stale lease) |
| [`ACKB`](#ackb) | `ids[]`, `results?[]`, `tokens?[]`, `removeOnCompletes?[]` | `{ "ok": true }` | All tokens validated before mutation |
| [`FAIL`](#fail) | `id`, `error?`, `stack?`, `unrecoverable?`, `token?`, `removeOnFail?` | `{ "ok": true }` | Retry with backoff or move terminally to DLQ |
| [`AddLog`](#addlog) | `id`, `message`, `level?` | `{ "ok": true, "data": { "added": true } }` | Append job log (`info` default, `warn`, `error`) |
| [`GetLogs`](#getlogs) | `id`, `start?`, `end?` | `{ "ok": true, "data": { "logs": [...], "count": N } }` | Paginated logs (max 100 entries/job) |
| [`ClearLogs`](#clearlogs) | `id`, `keepLogs?` | `{ "ok": true }` | Clear all logs or keep newest `keepLogs` entries |
| [`ExtendLock`](#extendlock) | `id`, `duration`, `token?` | `{ "ok": true }` | Reset active lease TTL from now |
| [`ExtendLocks`](#extendlocks) | `ids[]`, `tokens[]`, `durations[]` | `{ "ok": true, "count": N }` | Batch positional lock extension |
| [`ChangeDelay`](#changedelay) | `id`, `delay`, `token?` | `{ "ok": true }` | Recompute `runAt` (or re-delay active job) |
| [`MoveToWait`](#movetowait) | `id`, `token?` | `{ "ok": true }` | Return active, delayed, or failed job to waiting |
| [`PromoteJobs`](#promotejobs) | `queue`, `count?` | `{ "ok": true, "count": N }` | Promote up to `count` (or all) delayed jobs |

## Core Commands

### PUSH

Add a single job to a queue.

**Request fields:**

| Field | Type | Default / Rules |
| --- | --- | --- |
| `cmd` | `"PUSH"` | Required |
| `queue` | `string` | Required; 1-256 chars `[a-zA-Z0-9_\-.:]+` |
| `name` | `string` | Required for protocol v3 clients (top-level `job.name`) |
| `data` | `any` | Optional JSON payload; max `10 * 1024 * 1024` JSON characters |
| `priority` | `number` | `0`. Ungrouped: any finite number (higher runs first). With `groupId`: integer `0..2097151` (lower runs first) |
| `delay` | `number` | `0` ms. Negative values make the job ready immediately with a past `runAt` |
| `maxAttempts` | `number` | `3`. `<= 1` runs once; fractions round up; `Infinity` caps at `2,147,483,647` |
| `backoff` | `number \| object` | `1000` ms, or `{ "type": "fixed" \| "exponential", "delay"?: 1000, "maxDelay"?: 3600000 }` (`maxDelay` `0..86400000`, `null` = omitted; unknown `type` runs exponential) |
| `ttl`, `timeout` | `number` | Non-negative ms (`timeout: 0` disables timeout) |
| `uniqueKey`, `jobId` | `string` | Queue-scoped dedup key / custom job ID (see [Custom-ID limits](/guide/queue/deduplication/#custom-id-limits)) |
| `dependsOn`, `tags` | `string[]` | Prerequisite job IDs / metadata tags |
| `groupId`, `groupMaxSize` | `string`, `number` | Job group ID and positive safe-integer pending-depth cap |
| `lifo`, `removeOnComplete`, `removeOnFail`, `durable` | `boolean` | All default `false`; `durable` bypasses SQLite's 10ms write buffer (PostgreSQL is always transactional) |
| `repeat` | `object` | `{ every?, pattern?, limit?, count?, startDate?, endDate?, tz?, immediately?, prevMillis?, offset?, jobId? }` |
| Flow fields | various | `parentId`, `childrenIds`, `failParentOnFailure`, `removeDependencyOnFailure`, `ignoreDependencyOnFailure`, `continueParentOnFailure` |
| Advanced fields | various | `stallTimeout`, `stackTraceLimit`, `keepLogs`, `sizeLimit`, `dedup` (`{ ttl?, extend?, replace? }`), `debounceId`, `debounceTtl`, `timestamp` (within `+/-4.32e15`) |

Numeric fields must be finite (numeric strings such as `"3"` are coerced; `repeat.every` must be positive; durations above `4.32e15` ms are clamped). Invalid fields fail with `{ "ok": false, "error": "..." }` naming the field.

**Example request & response:**

```json
{ "cmd": "PUSH", "queue": "emails", "name": "welcome", "data": { "to": "a@b.com" }, "priority": 10 }
```

```json
{ "ok": true, "id": "019ce9d7-6983-7000-946f-48737be2b0f9" }
```

### PUSHB

Batch push multiple jobs to a single queue. Each entry accepts all `PUSH` fields (using `customId` instead of `jobId`) and may reference another entry's `customId` in `dependsOn` in any order.

```json
{
  "cmd": "PUSHB",
  "queue": "emails",
  "jobs": [
    { "name": "welcome", "data": { "to": "a@b.com" }, "customId": "step-1" },
    { "name": "followup", "data": { "to": "a@b.com" }, "dependsOn": ["step-1"] }
  ]
}
```

```json
{ "ok": true, "ids": ["019ce9d7-...", "019ce9d8-..."] }
```

Preflight validation is all-or-nothing (`jobs[i]: ...`). PostgreSQL commits batches transactionally; on memory/SQLite, a post-validation runtime rejection (such as `groupMaxSize`) preserves the accepted prefix, so reconcile accepted IDs before retrying.

### PUSHF

Atomically commit a resolved, potentially multi-queue FlowProducer graph. Validated completely before mutation (types, symmetric edges, cycles, policy conflicts, max 10,000 jobs, `10 * 1024 * 1024` JSON chars/job, `64 * 1024 * 1024` chars/graph). Both SQLite and PostgreSQL commit the entire graph in one transaction before any leaf becomes visible.

```json
{
  "cmd": "PUSHF",
  "jobs": [
    { "id": "parent-1", "queue": "orders", "input": { "name": "finalize", "data": {}, "childrenIds": ["child-1"] } },
    { "id": "child-1", "queue": "payments", "input": { "name": "charge", "data": { "amount": 42 }, "parentId": "parent-1" } }
  ]
}
```

```json
{ "ok": true, "data": { "jobs": [{ "id": "parent-1", "queue": "orders" }, { "id": "child-1", "queue": "payments" }] } }
```

### PULL

Claim the next available job from a queue.

```json
{
  "cmd": "PULL",
  "queue": "emails",
  "timeout": 5000,
  "owner": "worker-1",
  "lockTtl": 30000,
  "group": { "concurrency": 2, "limit": { "max": 10, "duration": 1000 } }
}
```

- `timeout`: `0..60000` ms long-poll wait (default `0`).
- `owner`: enables lock-based leases; returns `token` alongside `job`.
- `lockTtl`: finite ms (default `30000`; `NaN` or infinite values are rejected before claiming).
- `detach`: boolean; skips disconnect auto-release for CLI pulls (ignored when `owner` is set).

```json
{ "ok": true, "job": { "id": "019ce9d7-...", "queue": "emails", "name": "welcome", "data": {} }, "token": "tok-1" }
```

Without `owner`, `token` is omitted. When no job is available, `job` is `null`.

### PULLB

Batch pull `count` (`1..1000`) jobs with optional `timeout` (`0..60000`), `owner`, `lockTtl`, and `group` defaults.

```json
{ "cmd": "PULLB", "queue": "emails", "count": 10, "timeout": 5000, "owner": "worker-1", "lockTtl": 30000 }
```

```json
{ "ok": true, "jobs": [{ "id": "019ce9d7-..." }], "tokens": ["tok-1"] }
```

(`tokens` is included only when `owner` is supplied.)

### ACK

Mark an active job completed and optionally store a `result`. Pass `token` if claimed with `owner`, and optional `removeOnComplete: true` to delete the job for this completion.

```json
{ "cmd": "ACK", "id": "019ce9d7-...", "result": { "sent": true }, "token": "tok-1" }
```

```json
{ "ok": true }
```

If a timeout or retired cron generation already finalized the lease, the broker returns a no-op success instead of a retryable error:

```json
{ "ok": true, "data": { "applied": false, "reason": "already-finalized" } }
```

### ACKB

Batch acknowledge `ids[]` with optional positional `results[]`, `tokens[]`, and `removeOnCompletes[]` (applied when `results` is provided). Every token is validated before any job completes; any invalid or missing token rejects the entire batch.

```json
{ "cmd": "ACKB", "ids": ["id-1", "id-2"], "results": [{ "ok": 1 }, null], "tokens": ["tok-1", "tok-2"] }
```

```json
{ "ok": true }
```

If any entry was finalized by a timeout after preflight, live entries commit and ignored input positions are reported in order:

```json
{ "ok": true, "data": { "ignoredIds": ["id-2"], "ignoredIndices": [1] } }
```

### FAIL

Mark an active job failed. Retries with backoff if attempts remain; moves to DLQ once exhausted or when `unrecoverable: true`. Optional `stack` lines are persisted server-side (capped at `job.stackTraceLimit`) and surfaced on `GetJob` and DLQ entries.

```json
{
  "cmd": "FAIL",
  "id": "019ce9d7-...",
  "error": "SMTP timeout",
  "stack": ["at send (mail.ts:42)"],
  "unrecoverable": false,
  "token": "tok-1",
  "removeOnFail": false
}
```

```json
{ "ok": true }
```

Late generations return `{ "ok": true, "data": { "applied": false, "reason": "already-finalized" } }`.

## Log Commands

### AddLog

Append a structured log entry (`level`: `"info"` default, `"warn"`, or `"error"`). Returns `{ "ok": false, "error": "Job not found" }` for unknown IDs.

```json
{ "cmd": "AddLog", "id": "019ce9d7-...", "message": "Connecting to SMTP", "level": "info" }
```

```json
{ "ok": true, "data": { "added": true } }
```

### GetLogs

Read job logs with optional inclusive `start` and `end` pagination indexes (capped at 100 stored entries per job). `count` reports total stored entries before slicing.

```json
{ "cmd": "GetLogs", "id": "019ce9d7-...", "start": 0, "end": 49 }
```

```json
{
  "ok": true,
  "data": {
    "logs": [{ "message": "Connecting to SMTP", "level": "info", "timestamp": 1710000000000 }],
    "count": 1
  }
}
```

### ClearLogs

Clear a job's logs, optionally retaining the newest `keepLogs` entries (omitted, `0`, or negative clears all; fractions truncate; non-numeric or `NaN` fails without mutating).

```json
{ "cmd": "ClearLogs", "id": "019ce9d7-...", "keepLogs": 10 }
```

```json
{ "ok": true }
```

## Lock Commands

### ExtendLock

Set a new lease duration (ms from now) on an active job. `duration` must be finite (`<= 0` expires immediately; omitting `duration` keeps the current TTL).

```json
{ "cmd": "ExtendLock", "id": "019ce9d7-...", "duration": 30000, "token": "tok-1" }
```

```json
{ "ok": true }
```

### ExtendLocks

Positional batch variant of `ExtendLock`. One invalid duration rejects the whole command (`durations[i]: ...`) before extending any lock.

```json
{ "cmd": "ExtendLocks", "ids": ["id-1", "id-2"], "tokens": ["tok-1", "tok-2"], "durations": [30000, 60000] }
```

```json
{ "ok": true, "count": 2 }
```

## More Job Transitions

### ChangeDelay

Recompute `runAt = now + delay` for a queued job (`waiting`, `prioritized`, `delayed`, `paused`) or re-delay an active job (`token` required if leased). `delay` must be finite; negative delays make the job immediately ready (past `runAt` on memory/SQLite; current time on PostgreSQL).

```json
{ "cmd": "ChangeDelay", "id": "019ce9d7-...", "delay": 15000, "token": "tok-1" }
```

```json
{ "ok": true }
```

### MoveToWait

Return a job to `waiting`: releases `active` (requires `token` if locked), promotes `delayed`, retries `failed` from DLQ, or no-ops on `waiting`/`prioritized`.

```json
{ "cmd": "MoveToWait", "id": "019ce9d7-...", "token": "tok-1" }
```

```json
{ "ok": true }
```

### PromoteJobs

Promote up to `count` delayed jobs (or all delayed jobs when `count` is omitted) in a queue to `waiting`.

```json
{ "cmd": "PromoteJobs", "queue": "emails", "count": 50 }
```

```json
{ "ok": true, "count": 12 }
```
