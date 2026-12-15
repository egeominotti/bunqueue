# Scheduler & Cron

> **Category:** Scheduling · **Source:** `src/infrastructure/scheduler/{cron/,cronParser.ts}`, `src/domain/types/cron.ts`, `src/client/jobScheduler.ts`, `src/client/queue/{scheduler,schedulerMapping,schedulerTypes,schedulerTemplate,schedulerPagination}.ts`, `src/application/repeatJobs.ts`

## Purpose & Scope

Server-side engine for recurring jobs (`CronScheduler`) and completion-chained repeats (`Queue.add(..., { repeat })`). Supports 5–6 field POSIX cron expressions (optional leading seconds, optional IANA timezone) and fixed millisecond intervals (`repeatEvery`).

- **Memory / SQLite:** event-driven `MinHeap` ordered by `nextRun`, persisting `(executions, nextRun)` before pushing to prevent duplicate deliveries across restarts.
- **PostgreSQL multi-broker:** locks due `bunqueue_crons` rows in keyset-paginated batches and commits job admission plus slot advancement in one database transaction (see [PostgreSQL 17-19 Multi-Broker](./postgres-multibroker.md)).
- **Client surface:** `Queue.{upsert,remove,get,getAll,getCount}JobScheduler*`, standalone `JobScheduler` (`isJobScheduler`, `getScheduler` / `getSchedulersCount` aliases, `waitUntilReady`, `trace`, `close`/`disconnect`), and Simple Mode `Bunqueue.{cron,every,removeCron,listCrons}`.

Delegated: job enqueueing ([Job Lifecycle](./job-lifecycle.md)), SQLite `cron_jobs` DDL ([Persistence](./persistence.md)), delayed one-off job ordering ([Data Structures](./data-structures.md)), unique-key enforcement ([Deduplication](./deduplication-and-unique.md)), and worker presence registry ([Workers Management](./workers-management.md)).

## Public Interface & Parser

- **`CronScheduler` (`src/infrastructure/scheduler/cron/`):** `setPushCallback`, `setPersistCallback`, `setWorkerCheckCallback`, `setDashboardEmit`, `start`, `stop`, `add` (upsert), `remove` (O(1) lazy delete), `get`, `list`, `load` (restart recovery), `getStats`. Exposed on `QueueManager` as `addCron`, `removeCron`, `getCron`, `listCrons`.
- **`cronParser.ts`:** `validateCronExpression(expr, tz?)`, `getNextCronRun(expr, from?, tz?)`, `getNextIntervalRun(intervalMs, lastRun?)`, `expandCronShortcut(expr)` (`@yearly`/`@annually`, `@monthly`, `@weekly`, `@daily`/`@midnight`, `@hourly`), `describeCron(expr)`.
  - Uses Bun's native `Bun.cron.parse()` for the 5 calendar fields, timezone, and DST semantics plus a local parser for the optional leading seconds field (`0-59`, `*`, lists, ranges, steps). Rejects 7-field years, `L`/`W`/`#`/`+`/`?`, and expressions with no future occurrence. Caches up to `4,096` (`MAX_PARSED_CRON_CACHE`) frozen parsed entries in a bounded LRU `Map`.
  - **DST semantics:** spring-forward shifts missing fixed times forward by the gap (multi-minute patterns fire the first match after the jump); fall-back fires a fixed local time once at its first occurrence while `*` minute/hour patterns traverse both occurrences.
- **Client SDK (`Queue` & standalone `JobScheduler`):** `upsertJobScheduler`, `removeJobScheduler`, `getJobScheduler` (alias `getScheduler` on `JobScheduler`), `getJobSchedulers(start?, end?, asc?)` (zero-based inclusive, `end: -1` to end, `asc` default `false`, sorted by `(nextRun, id)`), `getJobSchedulersCount` (alias `getSchedulersCount` on `JobScheduler`), and `JobScheduler.isJobScheduler(id)` / top-level `isJobScheduler(obj)` type guard. `RepeatOpts` also supports `tz` (alias for `timezone`), `startDate`, `endDate`, `key`, and custom `QueueOptions.settings.repeatStrategy` callbacks; `SchedulerInfo<D>` / `JobSchedulerJson<D>` returns `iterationCount`, `tz`, `startDate`, `endDate`, and `template?: { data?, opts? }`. Client prefixes scheduler IDs with `prefixKey` (or `prefix`) because `cron_jobs.name` is a global primary key. Embedded `upsertJobScheduler` defaults timezone to `'UTC'` and throws on validation error; TCP resolves `null` on invalid template or `{ ok: false }` reply.
- **Surfaces:** TCP `Cron` / `CronGet` / `CronDelete` / `CronList` ([Protocol](../protocol.md)); matching HTTP routes; CLI `bunqueue cron list | add | delete`; MCP `bunqueue_{add,list,get,delete}_cron`. On PostgreSQL, `DashboardOverview` and WS/SSE snapshots read `listCronsDurable()`.
- **Dashboard events:** `cron:created`, `cron:updated`, `cron:deleted`, `cron:fired`, `cron:skipped` (`no-worker` | `overlap`), `cron:missed`.

## Data Model & Defaults (`src/domain/types/cron.ts`)

| Field | Default / Rule | Notes |
| --- | --- | --- |
| `name` | required (PK) | Global unique identifier |
| `jobName` / `queue` | required | Spawned job name stored separately from `data` |
| `schedule` / `repeatEvery` | one required | Valid `schedule` wins if both supplied; `repeatEvery` positive safe int `<= MAX_JOB_DURATION_MS` (`4.32e15`) |
| `timezone` / `priority` | `null` (`'UTC'` embedded) / `0` | IANA tz for `schedule`; spawned-job priority |
| `maxLimit` | `null` | `null` / `<= 0` = unlimited (mapped from `RepeatOpts.limit`) |
| `skipMissedOnRestart` | `true` | Recomputes past `nextRun` forward on restart |
| `skipIfNoWorker` | `false` | Skips fire without consuming `maxLimit` when queue has no registered workers |
| `preventOverlap` | `true` | Auto-derives `uniqueKey = cron:<name>` when no explicit key; tags job with scheduler origin |
| `jobOptions` | `null` | `CronJobOptions`: `maxAttempts`, `backoff`, `timeout`, `delay`, `stallTimeout`, `removeOnComplete`, `removeOnFail` (merged over queue `defaultJobOptions`) |
| `startDate` / `endDate` / `schedulerKey` | `null` | Optional earliest/latest firing bounds (`endDate` exhaustion sets `nextRun = 0`) and custom scheduler metadata key; stored inside SQLite `cron_jobs.job_options` BLOB (`__bqCronMeta`) and PostgreSQL `bunqueue_crons.payload` with zero DDL change |

## Execution, Recovery & Safety Contracts

### Validation & Upsert (`cron/validation.ts`, `cron/runtime.ts`)

- Rejects invalid `repeatEvery`, missing schedule/interval, invalid cron/IANA timezone, or invalid spawned-job options (`validateJobOptions` with `jobOptions.` prefix; negative `delay` keeps past `runAt` clamped to `±MAX_JOB_DURATION_MS`; object `backoff` without `delay` defaults to 1000 ms).
- Persisted cron definitions are validated as a full set before startup mutates recovery state or registers a PG broker (fail-closed on unsupported pre-2.9 Croner syntax; invalid job templates log a startup warning without blocking boot).
- Upsert **preserves `executions`**, clears `lastFiredAt`, bumps generation, and applies `immediately` **only on first creation** (never on upsert). With `preventOverlap`, `addCron` removes an existing queued job owned by the same deduplication key and scheduler name before saving.

### Tick & Fire (`cron/execution.ts`)

1. Serialized by `ticking`/`pendingTick` so overlapping ticks cannot race; uses one `setTimeout` chunked at `MAX_TIMER_DELAY_MS` (`2_147_483_647` ms via `clampTimerDelay`) plus a `60 s` `SAFETY_FALLBACK_MS` interval backstop.
2. Drains heap entries with `nextRun <= now` (`O(k log n)`), skipping stale generations and removing `isAtLimit` entries from `cronJobs` and `lastFiredAt`.
3. Computes `newExecutions` and `newNextRun` before pushing (interval crons anchor to the scheduled slot to prevent drift).
4. **Skip gating BEFORE incrementing `executions`:** checks `skipIfNoWorker` and overlap window (`interval * 0.8`, computed from `repeatEvery` or next-slot gap for pattern crons including 6-field sub-minute schedules, fallback `60 s`). Skips advance `nextRun` and emit `cron:skipped` without consuming `maxLimit` (note: a `skipIfNoWorker` cron with `maxLimit` and no worker defers indefinitely until a worker arrives or it is deleted).
5. **Persist before push:** calls `persistCron` first; on persist failure emits `cron:missed`, skips push, preserves the slot, and applies a `1,000 ms` `persistBackoffUntil` delay so retries cannot CPU-spin. On push failure after persist, emits `cron:missed` with no duplicate retry.
6. Re-inserts non-exhausted entries (`nextRun > 0`), deletes limit-reached entries (generation-guarded), calls `scheduleNext()`, and compacts `cronHeap` via `maybeCompactHeap()` whenever `cronHeap.size > max(31, cronJobs.size * 2)`.

### Protected `cron:` Lifecycle & Restart Recovery

- Every tick records its scheduler origin on the spawned job. Stall recovery, lock expiry, and client disconnect discard scheduler-owned `preventOverlap` ticks instead of requeuing them (retiring their lease token for idempotent late-ACK classification).
- **SQLite restart (`load`):** repairs any corrupted non-finite `nextRun` via `repairNextRun` (reschedule from now, log warning, emit `cron:missed`), advances past `nextRun` when `skipMissedOnRestart || skipIfNoWorker`, skips exhausted schedules (`nextRun <= 0`), and rebuilds the heap in `O(n)`.
- **PostgreSQL startup & runtime:** oldest live broker (elected via advisory lock) collapses overdue skipped schedules once; runtime maintenance drains due `next_run > 0` crons in keyset-paginated chunks (`<= 100` per `FOR UPDATE SKIP LOCKED` batched transaction, up to `max(limit, 1000)` per flight) with automatic rollback and serial per-cron fallback on conflict/poison-pill errors.

### Completion-Chained Repeats (`src/application/repeatJobs.ts`)

`Queue.add(..., { repeat })` schedules one future successor after each successful completion using the same native parser:
- Supports `pattern`/`every`, `tz`, `startDate`, `endDate`, `offset` (shifts cron tick via `from - offset`; for interval repeats applies to the first successor only, then anchors to `prevMillis`), `limit` (initial run + at most `limit` successors), `immediately` (first run only), and `repeat.jobId`. Rejects outer `JobOptions.jobId` and parent/dependency links.
- Interval repeats skip elapsed slots rather than catch-up looping. Successors copy job options (persisted in SQLite `extended_options`), reset execution fields, and link via `repeatChain` so `updateData()` on a completed generation patches its pending successor.

## Related Docs

- [Job Lifecycle](./job-lifecycle.md) · [Core Queue Engine](./core-queue-engine.md) · [Persistence](./persistence.md)
- [PostgreSQL 17-19 Multi-Broker](./postgres-multibroker.md) · [Shared Timers & Durations](./shared-timers.md)
- [Job Options Validation](./job-options-validation.md) · [Data Model](../data-model.md)
