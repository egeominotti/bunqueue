---
title: 'TCP Cron Commands: Schedules on the Wire'
description: 'bunqueue TCP cron commands: create or update a cron or fixed-interval schedule with timezone, dedup and per-job options, then list, read and delete schedules.'
head:
  - tag: meta
    attrs:
      property: og:image
      content: https://bunqueue.dev/og/api/tcp/cron.png
---

<div class="bq-wrap bq-hero">
  <span class="bq-eyebrow">api reference · tcp · cron</span>
  <h1 class="bq-hero-h1 bq-bench-h1">Schedules, <em>on the wire.</em></h1>
  <p class="bq-hero-sub">Create or update cron and fixed-interval schedules with timezones, deduplication and per-job options, then list, read and delete them by name.</p>
</div>

Part of the [TCP protocol reference](/api/tcp/), which describes the framing, authentication, pipelining, and response envelope shared by every command on this page.

## Command Quick Reference

| Command | Key Fields | Response | Notes |
| --- | --- | --- | --- |
| [`Cron`](#cron) | `name`, `queue`, `data`, `schedule?` / `repeatEvery?`, `timezone?`, `jobOptions?` | `{ "ok": true, "cron": { ... } }` | Upserts by `name`; `schedule` wins if both `schedule` and `repeatEvery` are supplied |
| [`CronGet`](#cronget) | `name` | `{ "ok": true, "cron": { ... } }` | Returns `{ "ok": false, "error": "..." }` if not found |
| [`CronList`](#cronlist) | none | `{ "ok": true, "crons": [...] }` | Lists all registered cron schedules |
| [`CronDelete`](#crondelete) | `name` | `{ "ok": true }` | Returns `Cron job not found` if absent |

## Cron Commands

### Cron

Create or update a recurring schedule by `name`.

| Field | Type | Default / Rules |
| --- | --- | --- |
| `name`, `queue`, `data` | `string`, `string`, `any` | Required; reusing `name` updates the schedule |
| `jobName` | `string` | `"default"` (top-level `job.name` of spawned jobs) |
| `schedule` | `string` | Cron expression (e.g. `"*/5 * * * *"`) |
| `repeatEvery` | `number` | Positive safe integer in ms (max `4,320,000,000,000,000` ms) |
| `timezone` | `string` | IANA timezone (e.g. `"Europe/Rome"`, `"America/New_York"`) |
| `priority` | `number` | Any finite number |
| `maxLimit` | `number` | Maximum total runs before removal |
| `uniqueKey`, `dedup` | `string`, `object` | Spawned-job dedup key and `{ ttl?, extend?, replace? }` (`ttl` finite) |
| `skipMissedOnRestart` | `boolean` | `true` (skip ticks missed during downtime) |
| `immediately` | `boolean` | `false` (fire once upon creation) |
| `skipIfNoWorker` | `boolean` | `false` (skip tick when no worker is registered on `queue`) |
| `preventOverlap` | `boolean` | `true` (skip tick while prior spawned job is pending or active) |
| `jobOptions` | `object` | `maxAttempts`, `backoff`, `timeout`, `delay`, `stallTimeout`, `removeOnComplete`, `removeOnFail` |

Spawned-job options follow the same validation rules as [`PUSH`](/api/tcp/jobs/#push) (`jobOptions.` prefix on error messages; `maxAttempts <= 1` runs once; object-form `backoff` defaults `delay` to `1000` ms; unknown keys in `jobOptions` are ignored; failed validation stores nothing).

```json
{
  "cmd": "Cron",
  "name": "daily-cleanup",
  "queue": "maintenance",
  "data": { "task": "prune" },
  "schedule": "0 2 * * *",
  "timezone": "UTC",
  "preventOverlap": true,
  "jobOptions": { "maxAttempts": 3, "timeout": 60000 }
}
```

```json
{
  "ok": true,
  "cron": {
    "name": "daily-cleanup",
    "jobName": "default",
    "queue": "maintenance",
    "schedule": "0 2 * * *",
    "repeatEvery": null,
    "nextRun": 1710122400000,
    "executions": 0,
    "maxLimit": null,
    "timezone": "UTC",
    "priority": 0
  }
}
```

### CronGet

Read a single cron schedule by `name`.

```json
{ "cmd": "CronGet", "name": "daily-cleanup" }
```

```json
{
  "ok": true,
  "cron": {
    "name": "daily-cleanup",
    "jobName": "default",
    "queue": "maintenance",
    "schedule": "0 2 * * *",
    "repeatEvery": null,
    "nextRun": 1710122400000,
    "executions": 12,
    "maxLimit": null,
    "timezone": "UTC",
    "priority": 0
  }
}
```

### CronList

List all registered cron schedules.

```json
{ "cmd": "CronList" }
```

```json
{ "ok": true, "crons": [{ "name": "daily-cleanup", "queue": "maintenance", "schedule": "0 2 * * *", "nextRun": 1710122400000 }] }
```

### CronDelete

Delete a cron schedule by `name`. Returns `{ "ok": false, "error": "Cron job not found" }` if not registered.

```json
{ "cmd": "CronDelete", "name": "daily-cleanup" }
```

```json
{ "ok": true }
```
