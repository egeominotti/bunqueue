# Job Options Validation

> **Category:** Domain · **Source:** `src/domain/job/{options,optionBounds,optionNormalize,commandArguments,mutations}.ts`

## Purpose & Scope

Single shared validator and normalizer for job options and command arguments across every admission path (TCP/HTTP `PUSH`/`PUSHB`, atomic flows `PUSHF`, embedded and TCP `Queue.add`/`addBulk`, cron templates, MCP `add_job`/`add_jobs_bulk`, and job setters). Refuses only values that cannot safely execute (`NaN`, disallowed `Infinity`, non-numbers, negative `timeout`/`ttl`/`backoff.delay`, `backoff.maxDelay > 24 h`, out-of-range `timestamp`) while normalizing compatible numeric inputs via zero-allocation direct inline checks in `normalizeJobInput` (`optionNormalize.ts`).

- **Public API (`options.ts` / `optionNormalize.ts` / `commandArguments.ts`):** `validateJobOptions`, `assertJobOptions`, `normalizeJobInput`, `validateBackoffField`, `validateNumericField`, `validateDelayArgument`, `delayArgument`, `validateLockDuration`, `validatePullTimeout`, `pullTimeoutArgument`, `jobRunDelay`, `coerceNumericString`, `LOCK_NOT_EXTENDED_ERROR`, `MAX_JOB_DURATION_MS = 4_320_000_000_000_000` (~136,900 years), `MAX_JOB_ATTEMPTS = 2_147_483_647`.
- **Caller-named errors:** `WIRE_OPTION_NAMES` (`maxAttempts`, `dedup.ttl`, `debounceTtl`) on wire handlers; `CALLER_OPTION_NAMES` (`attempts`, `deduplication.ttl`, `debounce.ttl`) on SDK/flow/scheduler callers; `jobOptions.` prefix on cron templates; `jobs[i]:` prefix on bulk adds.
- **Client pre-validation:** `Queue.add`/`addBulk` validate before auto-batching (preventing one invalid add from failing sibling jobs in a `PUSHB`). Job methods taking durations (`changeDelay`, `moveToDelayed`, `extendLock`) validate arguments client-side before sending TCP frames. `upsertJobScheduler` throws on invalid schedules/templates in embedded mode and resolves `null` over TCP.
- **HTTP boundary:** `POST /queues/:queue/jobs` forwards its documented field allowlist (`name`, `data`, `priority`, `delay`, `maxAttempts`/`attempts`, `backoff`, `timeout`, `jobId`, `removeOnComplete`, `removeOnFail`, `durable`, `ttl`, `uniqueKey`, `groupId`, `dependsOn`, `tags`, `lifo`, `repeat`, `weight`) and ignores unknown keys; `POST /queues/:queue/jobs/bulk` forwards full `PUSHB` payloads; numeric query params use `parseInt`.

## Numeric & Non-Numeric Bounds

Numeric strings coerce before job-option rules and `ChangeDelay`/`MoveToDelayed`/`ClearLogs`/`ChangePriority`; raw wire command fields (`PULL`/`PULLB` `timeout`/`count`, lease durations, `validateNumericField`) reject strings.

| Field | Rule |
| --- | --- |
| `priority` | Any finite number (`group.priority` integer `0..2_097_151`; PG column clamps to INT while payload keeps exact value) |
| `delay` | Finite, clamped to `±MAX_JOB_DURATION_MS`; negative delay stores past `runAt = createdAt + delay` (immediately `waiting`, sorts ahead of later FIFO siblings; `effectiveJobDelay` projects `0`) |
| `ttl`, `timeout` | Finite `>= 0`, clamped to `MAX_JOB_DURATION_MS` |
| `stallTimeout`, `stackTraceLimit`, `keepLogs`, `sizeLimit` | Finite |
| `maxAttempts` (`attempts`) | Any number incl. `±Infinity`; `<= 1` -> `1`, fractions round up, capped at `2_147_483_647` |
| `backoff` | Finite `>= 0`, or `{ type, delay?, maxDelay?, jitter? }`: missing `delay` defaults to `1000` ms, `delay >= 0`, `maxDelay` in `0..86_400_000` ms, `jitter` in `0..1` (`'fixed'` fixed, `'exponential'` exponential, custom `type` delegates to `WorkerOptions.settings.backoffStrategy` or falls back to exponential) |
| `timestamp` | Finite within `±MAX_JOB_DURATION_MS` |
| `groupMaxSize` / `weight` | Positive safe integer (`weight` default `1`, omitted on wire/CompactJob when `1`) |
| `removeOnComplete` / `removeOnFail` | `boolean`, safe integer `>= -1` (`0` = immediate removal, `-1` = keep all, `N > 0` = keep newest `N`), or `{ age?: number >= 0, count?: int >= -1, limit?: int >= 1 }` (`age` in seconds, default `limit = 1000`); persisted via SQLite `extended_options` and PostgreSQL `payload` with zero schema migrations |
| `dedup.ttl`, `debounceTtl` / `repeat.every` | Finite clamped to `±MAX_JOB_DURATION_MS` / positive finite clamped to `MAX_JOB_DURATION_MS` |
| `ChangeDelay` / `MoveToDelayed` `delay` | Required finite, clamped to `±MAX_JOB_DURATION_MS` (SQLite keeps past `runAt`; PG clamps negative to `now`; `moveToDelayed(timestamp)` uses `max(0, timestamp - now)`) |
| `lockTtl`, `ExtendLock(s)` / `JobHeartbeat` `duration` | Any finite number (strings/`NaN`/`Infinity` rejected; omitted = default TTL; `JobHeartbeat` `0` = no change) |
| `PULL`/`PULLB` `timeout` / `minWaitMs` / `minWaiting` / `tags` | Wire timeout `0..60_000`; `minWaitMs`/`minWaiting` safe int `>= 0`; `tags` `<= 64` non-empty strings `1..256` chars, no `\0` |
| `Cron` `repeatEvery` | Positive safe integer `<= MAX_JOB_DURATION_MS` |
| Queue name / job name / `groupId` | Non-empty `<= 256` chars (queue: `/^[a-zA-Z0-9_\-.:]+$/`; `groupId`: no `\0`) |
| Job ID / `customId` | Well-formed Unicode (rejects lone UTF-16 surrogates) |
| `repeat` | Exactly one of `every` or `pattern`; valid cron/tz; incompatible with `jobId`, `parentId`, `dependsOn`, `childrenIds` |
| Atomic flows (`PUSHF`) | `<= 10_000` jobs, `<= 10 MiB` chars/job, `<= 64 MiB` chars total, plain-object data, no `repeat`/`dedup`/`debounce`, at most one failure policy |

## Setter Outcomes

Unified across `Queue`, `Queue` jobs, `FlowProducer` jobs, and DLQ jobs in both embedded and TCP modes (invalid arguments always throw):

| Setter | Behavior when target job cannot change |
| --- | --- |
| `changeDelay` / `changeJobDelay` | Resolves no-op (Worker processor `job.changeDelay` throws) |
| `updateData` / `updateJobData` | Throws `Job not found or cannot be updated` (prevents silent data loss) |
| `promote` / `promoteJob` | Resolves no-op |
| `updateProgress` / `updateJobProgress` | Resolves no-op (`normalizeProgress` never throws: numbers kept, `NaN` -> `0`, objects -> `0` + JSON message, numeric strings/bool/`null` -> `Number(v)`, other strings -> `0` + text; engine clamps `[0, 100]`) |
| `changePriority` / `changeJobPriority` | Resolves no-op |
| `extendLock` | Resolves `0` on `LOCK_NOT_EXTENDED_ERROR`; throws on other errors |
| `addJobLog` / `job.log` | Resolves `0` / `void` on `Job not found`; throws on other errors |
| `getJobLogs` | Resolves `{ logs: [], count: 0 }` on empty `{ ok: true }`; throws on `{ ok: false }` |

## Engine guards

Internal callers (`QueueManager` direct calls, legacy stored rows, cron spawns) remain safe even without wire pre-validation:

- **`createJob`:** never stores `NaN` or non-numbers in `createdAt`, `runAt`, `backoff`, `priority`, or `maxAttempts` (falls back to safe defaults so SQLite `NOT NULL` columns never drop rows); coerces `lifo` to boolean.
- **`isReady(job)`:** `!(job.runAt > now)`, ensuring corrupt `NaN` timestamps are pullable rather than hanging `GroupScheduler`.
- **`calculateBackoff`:** always returns finite `>= 0` (zero base stays `0`, exponent capped at `1023`, invalid `maxDelay` falls back to 1 h).
- **Pull waiters & direct `QueueManager.pull*`:** `pullTimeoutArgument` treats negative/`NaN`/non-number as `0` and honors arbitrary positive/`Infinity` waits via `safeTimeout`; pull wake timers ignore non-finite `nextRunAt`.
- **`isTimedOut(job, now)`:** delegates to `processingDeadline` (`timeoutRule.ts`): absent/`0`/`NaN` = no timeout, fractions round up, exact deadline is due.
- **Mutations (`src/domain/job/mutations.ts`):** `ChangePriority` accepts any finite priority (omitted = `0`) and normalizes `lifo`; `Update` requires JSON-serializable data (no size cap); `ClearLogs` applies `keepLogsArgument` (`<= 0`/omitted clears all, fractions floor, `NaN`/text rejected).
- **Persisted legacy rows:** invalid persisted cron templates log a startup warning (`assertPersistedCronsSupported`) without blocking boot; legacy `±Infinity` `run_at` rows recover as `delayed` and can be promoted.

## Related Docs

- [Shared Timers & Durations](./shared-timers.md) · [Job Lifecycle](./job-lifecycle.md) · [Job Queries & Control](./job-queries-and-control.md)
- [FlowProducer](./flow-producer.md) · [Scheduler & Cron](./scheduler-and-cron.md) · [Job Groups](./job-groups.md) · [Data Model](../data-model.md)
