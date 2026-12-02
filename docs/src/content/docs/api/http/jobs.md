---
title: 'HTTP API: Jobs'
description: 'HTTP REST endpoints for pushing, pulling, acknowledging, failing, updating, waiting on, locking, and logging jobs in bunqueue.'
---

All 30 job lifecycle endpoints under `/queues/:queue/jobs*` and `/jobs/*`. See the [HTTP API Overview](/api/http/) for authentication, response envelopes, validation rules, and rate limiting.

## Enqueue & Dequeue

### Push a Job

`POST /queues/:queue/jobs`

```bash
curl -X POST http://localhost:6790/queues/emails/jobs \
  -H "Content-Type: application/json" \
  -d '{"data": {"to": "user@test.com"}, "priority": 10, "delay": 5000}'
```

All request body fields are optional:

| Field | Type | Default | Description |
| --- | --- | --- | --- |
| `data` | `any` | - | JSON-serializable payload (max `10 * 1024 * 1024` JSON chars). |
| `name` | `string` | `"default"` | Top-level `job.name`. |
| `priority` | `number` | `0` | Higher runs first. With `groupId`, integer `0..2097151` (ascending group priority). |
| `delay` | `number` | `0` | Delay in ms before ready. Negative values make the job ready immediately. |
| `maxAttempts` | `number` | `3` | Max attempts before DLQ (`attempts` accepted as alias; cap `2,147,483,647`). |
| `backoff` | `number \| object` | `1000` | Base delay in ms, or `{ "type": "fixed" \| "exponential", "delay": ms, "maxDelay": ms }` (`maxDelay` 0 to 1 day, default 1h). |
| `ttl` | `number` | - | Time-to-live from creation in ms (`>= 0`). |
| `timeout` | `number` | - | Active processing timeout in ms (`0` = none). |
| `uniqueKey` | `string` | - | Per-queue deduplication key; returns `200` with the existing job `id` on match. |
| `jobId` | `string` | - | Custom ID (broker-wide; namespace-wide on PostgreSQL). See [Custom-ID limits](/guide/queue/deduplication/#custom-id-limits). |
| `tags` | `string[]` | `[]` | Metadata tags. |
| `groupId` | `string` | - | Job-group ID (FIFO ties + round-robin across groups). |
| `lifo` | `boolean` | `false` | Last-in-first-out within the same priority. |
| `removeOnComplete` | `boolean` | `false` | Delete job immediately after completion. |
| `removeOnFail` | `boolean` | `false` | Delete job after terminal failure. |
| `durable` | `boolean` | `false` | SQLite: bypass the 10ms write buffer and commit synchronously. |
| `dependsOn` | `string[]` | `[]` | Prerequisite job IDs; enters `waiting-children` until all complete. |
| `repeat` | `object` | - | `{ every, limit }` or `{ pattern, tz?, startDate?, endDate?, immediately? }`. |

Unknown keys on this single-push route are ignored. To pass extended TCP [`PUSH`](/api/tcp/jobs/#push) fields (`stallTimeout`, `timestamp`, `keepLogs`, `stackTraceLimit`, `sizeLimit`, `dedup`, `debounceId`/`debounceTtl`, `groupMaxSize`, `parentId`, or flow failure policies), use [Push Jobs in Bulk](#push-jobs-in-bulk).

**Response (`200`):** `{ "ok": true, "id": "019ce9d7-6983-7000-946f-48737be2b0f9" }` (UUID v7).

### Push Jobs in Bulk

`POST /queues/:queue/jobs/bulk`

```bash
curl -X POST http://localhost:6790/queues/emails/jobs/bulk \
  -H "Content-Type: application/json" \
  -d '{"jobs": [{"data": {"to": "a@test.com"}, "priority": 5}, {"data": {"to": "b@test.com"}, "delay": 60000}]}'
```

Each entry forwards the full job option set (`customId` instead of `jobId`, and `maxAttempts` instead of `attempts`). `dependsOn` may reference another entry's `customId` in the same batch in any order. Validation is all-or-nothing (`jobs[i]: ...`). PostgreSQL batches are transactional; on memory/SQLite, a post-validation runtime error (such as a full group) can keep the accepted prefix.

**Response (`200`):** `{ "ok": true, "ids": ["id-1", "id-2"] }`

### Pull a Job

`GET /queues/:queue/jobs[?timeout=ms]`

```bash
curl "http://localhost:6790/queues/emails/jobs?timeout=5000"
```

- `timeout`: Long-poll wait in ms (`0` to `60000`, default `0`), parsed with `parseInt`. Invalid values return `200` with `"ok": false`.
- **Response (`200`):** `{ "ok": true, "job": { "id": "...", "queue": "emails", "data": {}, "priority": 10, "createdAt": 1700000000000, "runAt": 1700000000000, "attempts": 0, "maxAttempts": 3, "backoff": 1000, "progress": 0, "tags": [], "lifo": false, "removeOnComplete": false, "removeOnFail": false } }` or `{ "ok": true, "job": null }`.
- Paused or rate-limited queues return `null`. HTTP pulls are stateless (stall detection recovers unacknowledged jobs) and honor paused groups and manual group rate limits, while worker `group.concurrency` / `group.limit` options require TCP `PULL`/`PULLB`.

### Pull Jobs in Batch

`POST /queues/:queue/jobs/pull-batch`

```bash
curl -X POST http://localhost:6790/queues/emails/jobs/pull-batch \
  -H "Content-Type: application/json" \
  -d '{"count": 10, "timeout": 5000, "owner": "worker-1", "lockTtl": 30000}'
```

| Field | Type | Required | Range / Notes |
| --- | --- | --- | --- |
| `count` | `number` | Yes | `1` to `1000`. |
| `timeout` | `number` | No | `0` to `60000` (default `0`), honored with or without `owner`. |
| `owner` | `string` | No | Lock owner ID; when set, response also includes positional `tokens`. |
| `lockTtl` | `number` | No | Lock TTL in ms. |

**Response (`200`):** `{ "ok": true, "jobs": [...], "tokens": [...] }` (`tokens` present when `owner` is supplied).

## Inspect & Cancel

| Method | Path | Response (`200`) | Notes |
| --- | --- | --- | --- |
| `GET` | `/jobs/:id` | `{ "ok": true, "job": { ... } }` | Returns `404` if missing or deleted by `removeOnComplete`/`removeOnFail`. |
| `GET` | `/jobs/custom/:customId` | `{ "ok": true, "job": { ... } }` | Looks up by push-time custom ID (`jobId` / `customId`). |
| `GET` | `/jobs/:id/state` | `{ "ok": true, "id": "...", "state": "active" }` | `waiting`, `prioritized`, `delayed`, `active`, `waiting-children`, `completed`, `failed`, or `unknown`. |
| `GET` | `/jobs/:id/result` | `{ "ok": true, "id": "...", "result": ... }` | Served from the 10,000-entry result LRU cache. |
| `GET` | `/jobs/:id/children` | `{ "ok": true, "data": { "values": { "q:childId": ... } } }` | Completed child results for flow parent jobs (bare `childId` key if child was removed). |
| `DELETE` | `/jobs/:id` | `{ "ok": true }` | Cancels `waiting`, `prioritized`, `delayed`, `waiting-children`, or `completed` jobs (keeping a payload-free completion record for dependents and preserving already-recorded events). Returns `200` with `ok: false` if missing, `active`, `failed`, or dependency-protected on PostgreSQL. |

```bash
curl http://localhost:6790/jobs/019ce9d7-6983-7000-946f-48737be2b0f9
curl http://localhost:6790/jobs/custom/order-12345
curl -X DELETE http://localhost:6790/jobs/019ce9d7-6983-7000-946f-48737be2b0f9
```

## Acknowledge & Fail

### Acknowledge a Job

`POST /jobs/:id/ack`

```bash
curl -X POST http://localhost:6790/jobs/019ce9d7-.../ack \
  -H "Content-Type: application/json" \
  -d '{"result": {"sent": true}, "token": "lock-token"}'
```

Both `result` (stored in the 10,000-entry LRU cache) and `token` (for locked pulls) are optional.

- **Response (`200`):** `{ "ok": true }`, or `{ "ok": true, "data": { "applied": false, "reason": "already-finalized" } }` if the lease generation already timed out or was finalized.
- **Error (`400`):** `{ "ok": false, "error": "Job not found or not in processing state: <id>" }`.
- Side effects: frees the active slot, updates completion counters, broadcasts `job:completed` and coalesced `queue:counts`, resolves dependent jobs (`dependsOn`), and removes the job if `removeOnComplete` is `true`.

### Acknowledge Jobs in Batch

`POST /jobs/ack-batch`

```bash
curl -X POST http://localhost:6790/jobs/ack-batch \
  -H "Content-Type: application/json" \
  -d '{"ids": ["id-1", "id-2"], "results": [{"a": 1}, null], "tokens": ["tok-1", "tok-2"]}'
```

`ids` is required; `results` and `tokens` are optional positional arrays. Returns `{ "ok": true }`, or `{ "ok": true, "data": { "ignoredIds": [...], "ignoredIndices": [...] } }` when any lease generation was already finalized.

### Fail a Job

`POST /jobs/:id/fail`

```bash
curl -X POST http://localhost:6790/jobs/019ce9d7-.../fail \
  -H "Content-Type: application/json" \
  -d '{"error": "SMTP connection refused", "unrecoverable": false, "stack": ["at send (mail.ts:12)"]}'
```

| Field | Type | Description |
| --- | --- | --- |
| `error` | `string` | Error message stored on the job and DLQ entry. |
| `token` | `string` | Lock token when lock-based processing is used. |
| `unrecoverable` | `boolean` | Skip remaining retries and move straight to DLQ. |
| `stack` | `string[]` | Stack trace lines stored on the job and DLQ entry. |

**Response (`200`):** `{ "ok": true }`, or `{ "ok": true, "data": { "applied": false, "reason": "already-finalized" } }` for an already-finalized lease generation.

**Retry backoff schedule:**

| Mode | Formula | Jitter & Cap |
| --- | --- | --- |
| Numeric `backoff` (default `1000`) | `backoff * 2^attempt` | Random multiplier `0.5` to `1.5`, capped at 1 hour |
| `{ type: "exponential", delay, maxDelay? }` | `delay * 2^attempt` | Random multiplier `0.5` to `1.5`, capped at `maxDelay` (`0` to `86,400,000` ms, default 1h) |
| `{ type: "fixed", delay, maxDelay? }` | `delay` | `+/-20%` jitter, capped at `maxDelay` |

Once `attempts` reaches `maxAttempts`, the job moves to the queue's DLQ.

## Mutate, Reschedule & Wait

| Method | Path | Body | Broadcast / Behavior |
| --- | --- | --- | --- |
| `PUT` | `/jobs/:id/data` | `{ "data": { ... } }` | Replaces the full `data` object on queued, paused, waiting-children, or active jobs (or next repetition of a completed repeatable job). Broadcasts `job:data-updated`. |
| `PUT` | `/jobs/:id/priority` | `{ "priority": 100, "lifo": true }` | Repositions a `waiting` or `delayed` job (`lifo` optional). Not valid for `active` jobs. Broadcasts `job:priority-changed`. |
| `POST` | `/jobs/:id/promote` | none | Moves a `delayed` job to `waiting`. Returns `400` if not delayed. Broadcasts `job:promoted`. |
| `POST` | `/jobs/:id/move-to-wait` | `{ "token"?: "..." }` | Releases `active` (requires `token` if locked), promotes `delayed`, retries `failed` from DLQ, or no-ops on `waiting`/`prioritized`. |
| `POST` | `/jobs/:id/move-to-delayed` | `{ "delay": 60000, "token"?: "..." }` | Moves an `active` job to `delayed` (`delay` required; `token` required if locked). |
| `PUT` | `/jobs/:id/delay` | `{ "delay": 30000 }` | Recalculates `runAt = now + delay` for queued jobs or delays an unlocked `active` job (for locked active jobs, use `/move-to-delayed`). Broadcasts `job:delay-changed`. |
| `POST` | `/jobs/:id/discard` | none | Sends `waiting`, `prioritized`, `delayed`, `paused`, or unlocked `active` job straight to DLQ (locked active jobs return `400`; use TCP `Discard` with `token`). Broadcasts `job:discarded`. |
| `POST` | `/jobs/:id/wait` | `{ "timeout"?: 30000 }` | Event-driven wait until completion (default `30000` ms, max `600000` ms). Returns `{ "ok": true, "completed": true, "result": ... }` or `{ "ok": true, "completed": false }`. |

```bash
curl -X PUT http://localhost:6790/jobs/019ce9d7-.../priority \
  -H "Content-Type: application/json" -d '{"priority": 100}'

curl -X POST http://localhost:6790/jobs/019ce9d7-.../wait \
  -H "Content-Type: application/json" -d '{"timeout": 30000}'
```

## Heartbeats, Locks, Progress & Logs

### Progress

- `GET /jobs/:id/progress` -> `{ "ok": true, "progress": 75, "message": "Processing..." }`
- `POST /jobs/:id/progress` with `{ "progress": 75, "message": "Processing..." }` -> updates progress (0-100) and broadcasts `job:progress`.

### Heartbeats & Lock Extensions

| Method | Path | Body | Description |
| --- | --- | --- | --- |
| `POST` | `/jobs/:id/heartbeat` | `{ "token"?: "...", "duration"?: 30000 }` | Resets stall timer on an active job (both fields optional). |
| `POST` | `/jobs/heartbeat-batch` | `{ "ids": [...], "tokens"?: [...] }` | Batch heartbeat for multiple active jobs. |
| `POST` | `/jobs/:id/extend-lock` | `{ "duration": 30000, "token": "..." }` | Extends lock TTL on an active job. |
| `POST` | `/jobs/extend-locks` | `{ "ids": [...], "tokens": [...], "durations": [...] }` | Positional batch lock extension. |

### Job Logs

Stored in an LRU cache (max 100 entries per job, 10,000 jobs total).

- **Add log:** `POST /jobs/:id/logs` with `{ "message": "Connecting...", "level": "info" }` (`level`: `info` default, `warn`, or `error`).
- **Get logs:** `GET /jobs/:id/logs` -> `{ "ok": true, "data": { "logs": [{ "timestamp": 1700000001000, "level": "info", "message": "..." }], "count": 1 } }`.
- **Clear logs:** `DELETE /jobs/:id/logs` -> `{ "ok": true }`.

```bash
curl -X POST http://localhost:6790/jobs/019ce9d7-.../logs \
  -H "Content-Type: application/json" \
  -d '{"message": "SMTP connected", "level": "info"}'
```
