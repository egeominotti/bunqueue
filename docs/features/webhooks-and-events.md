# Webhooks, Events & Job Logs

> **Category:** Observability · **Source:** `src/application/{webhookManager,eventsManager,completionWaiters,jobLogsManager,clientTracking,clientOwnership}.ts`, `src/domain/types/webhook.ts`, `src/shared/{webhookValidation,ssrfFetch}.ts`, `src/infrastructure/server/tcp/{connections,eventFanout,eventSubscriberIndex,eventSubscriptions,clientRelease}.ts`

## Purpose & Scope

Provides outbound/inbound observability and connection-scoped job ownership:
- **`WebhookManager`:** in-memory webhook registry, SSRF-validated HTTP delivery, linear retry backoff, HMAC-SHA256 signing, and O(1) counters.
- **`EventsManager` & `completionWaiters.ts`:** in-process scalar/batch pub-sub hub with a bounded per-queue ring buffer (`QueueEventRing`, default `1,000` events/queue) stamping monotonic `eventId = "${ts}-${seq}"` for `lastEventId` replay, feeding `QueueTelemetryJournal`, TCP `SubscribeEvents`, SSE/WS streams, `WaitJob`, and webhook triggers.
- **`jobLogsManager`:** bounded in-memory per-job log buffers (durable on PostgreSQL).
- **`clientOwnership` & `clientTracking`:** O(1) client-to-delivery tracking (`clientJobs` + reverse `clientJobOwners`) that releases unrenewed active jobs back to their queues on disconnect.

Delegated: event origin ([Job Lifecycle](./job-lifecycle.md)), SSE/WS routes ([HTTP API](./http-api.md)), and aggregate stats ([Stats & Monitoring](./stats-and-monitoring.md)).

## Interfaces, Commands & Events

- **`WebhookManager`:** `add(url, events, queue?, secret?)`, `remove`, `get`, `setEnabled`, `list`, `trigger`, `hasEnabledWebhooks` (O(1)), `getStats`, `setDeliveryPolicy`/`getDeliveryPolicy`, `setDashboardEmit`.
- **`EventsManager`:** `subscribe(cb, batchCb?)`, `broadcast`, `broadcastBatch`, `needsBroadcast`, `getEventsSince(queue, lastEventId)`, `setMaxHistoryPerQueue(max)`, `clearQueueHistory(queue)`, `waitForJobCompletion(jobId, timeoutMs, signal?)`, `waitForJobOutcome`, `clear()`. `QueueManager.waitForJobResult` and `capturedCompletionResult` wrap these for `WaitJob`.
- **`jobLogsManager`:** `addJobLog(jobId, message, ctx, level?)`, `getJobLogs`, `clearJobLogs(jobId, ctx, keepLogs?)`.
- **`clientOwnership` / `clientTracking`:** `registerClientJob`, `unregisterClientJob`, `detachClientJob`, `ownsCurrentDelivery`, `dropClient`, `pruneEndedClientDeliveries`, `releaseClientJobs`, `forceReleaseClientJobs`.
- **TCP / HTTP:** `AddWebhook`, `RemoveWebhook`, `ListWebhooks`, `SetWebhookEnabled` (`GET|POST /webhooks`, `DELETE /webhooks/:id`, `PUT /webhooks/:id/enabled`); `AddLog`, `GetLogs`, `ClearLogs` (`GET|POST|DELETE /jobs/:id/logs`); `SubscribeEvents`, `UnsubscribeEvents`.
- **Vocabularies:**
  - `WEBHOOK_EVENTS`: `job.pushed`, `job.started`, `job.completed`, `job.failed`, `job.progress` (`job.stalled` is legacy-only, never emitted, rejected on new webhooks).
  - `EventType`: `pushed`, `pulled`, `completed`, `failed`, `progress`, `stalled`, `removed`, `delayed`, `duplicated`, `retried`, `waiting-children`, `drained`, `paused`, `resumed`, `groups:paused`, `groups:resumed`, `cleaned`, `custom`.
  - Dashboard & WS events: `webhook:{added,removed,fired,failed,enabled,disabled}`, `groups:{paused,resumed,*}`.

## Control Flow & Contracts

### Event Broadcast, Telemetry & TCP Subscriptions

1. `broadcast` / `broadcastBatch` always stamp `eventId` and record into the per-queue `QueueEventRing` (when `maxHistoryPerQueue > 0`) before short-circuiting delivery when no subscribers, enabled webhooks, or completion waiters exist. Subscriber exceptions are isolated.
2. `QueueTelemetryJournal` subscribes to every broadcast to persist bounded per-queue event counts/history (`trimEvents`) and 1-minute terminal metrics (retryable `failed` events with `terminal: false` stay in the journal without incrementing failed metrics). Batch journal writes run before ordinary subscriber fan-out.
3. For `Completed`, `notifyCompletionWaiters` resolves all waiters for `jobId` with `{ completed: true, fromEvent: true, result: event.data }`, delivering return values even for `removeOnComplete` jobs. `clear()` on shutdown resolves outstanding waiters with `{ completed: true, fromEvent: false }`. `waitForJobCompletion`/`waitForJobResult` validate `timeoutMs` as finite `>= 0` (via `safeTimeout`), rejecting negative/`NaN`/`Infinity`/non-numbers synchronously.
4. `mapEventToWebhook` fires webhooks asynchronously for `pushed`/`pulled`/`completed`/`failed`; `updateJobProgress` triggers `job.progress` directly.
5. **TCP event fan-out & `lastEventId` replay:** `TcpConnectionRegistry` maintains one lazy `EventsManager` bridge while `EventSubscriberIndex` (queue -> sockets) is non-empty. Events encode once per matching queue and skip encoding entirely if no subscriber's `eventTypes` filter accepts them (TCP Workers subscribe with `eventTypes: ['stalled']`). Batch events concatenate matching frames per socket into one `SocketWriteQueue` write. When `SubscribeEvents` supplies a `lastEventId` other than `'$'` (`'0-0'`, `'<ts>-<seq>'`, max `128` chars), `handleEventSubscriptionWithReplay` attaches a temporary live buffer, queries `getEventsSinceAsync` (`EventsManager` ring in SQLite/memory or commit-ordered `loadPostgresQueueEventsSince` in PostgreSQL), acknowledges `SubscribeEvents`, then flushes replayed events and deduplicated live arrivals before registering the socket on the live index.

### Webhook Delivery & SSRF Protection

- POSTs JSON `{ event, timestamp, jobId, queue, data?, error?, progress? }` with headers `Content-Type`, `X-Webhook-Event`, `X-Webhook-Timestamp`, and optional `X-Webhook-Signature` (hex HMAC-SHA256 via `Bun.CryptoHasher`).
- Retries up to `maxRetries` total attempts with linear backoff `retryDelayMs * (attempt + 1)` and a 10 s `AbortSignal.timeout(10000)` per request. Delivery is best-effort and fire-and-forget; definitions are in-memory only (not persisted across restarts).
- **SSRF guard (`src/shared/ssrfFetch.ts`, `src/shared/webhookValidation.ts`, enabled by default via `validateWebhookUrls`):** enforces `http:`/`https:` unconditionally, rejects URLs > 2048 chars, localhost, private/loopback/link-local/CGNAT/reserved/multicast/RFC 6890 special-purpose IPv4 & IPv6 ranges (including embedded-IPv4 NAT64/6to4/Teredo), cloud metadata hosts (`169.254.169.254`, `*.internal`, `metadata.google.internal`, `metadata.goog`), and invalid/empty IP strings (fail-closed). At delivery time, resolves hostnames via `dns.promises.lookup(..., { all: true })`, fails closed on empty results, validates every IP, pins the socket connection to the validated IP (preventing DNS rebinding TOCTOU), rejects 3xx redirects without retrying, caps response reading, and scrubs URL credentials from logs and dashboard events. `AddWebhook` validates queue names and `secret` (`<= 1,024` chars); `SetWebhookEnabled` requires a strict boolean.

### Job Logs

`addJobLog` requires `jobId` in `jobIndex`, appends `{ timestamp, level, message }`, and caps per-job arrays at `maxLogsPerJob = 100` (`jobLogs` LRU holds at most `maxJobLogs = 10_000` jobs). `GetLogs` supports inclusive `[start..end]` slicing while returning total `count`. `clearJobLogs` drops all entries when `keepLogs <= 0`/omitted or retains the newest N.

### Client Tracking & Disconnect Release

- Every pull registers `{ clientId, delivery: jobIndexEntry }` via `registerClientJob` (one owner per delivery; identity-matched on the exact `jobIndex` object so a stale owner never touches a newer delivery). Every delivery-ending transition (`handleStalledJob`, lock expiry, timeout, management claims, stale-lease replacement, disconnect release, obliterate) calls `detachClientJob`; periodic `pruneEndedClientDeliveries` cleans cross-connection pooled ACK/FAIL entries.
- On TCP disconnect, `releaseClientJobsWithRetry` (`src/infrastructure/server/tcp/clientRelease.ts`) retries `releaseClientJobs(clientId, { preserveOnError: true })` up to 3 times (`100/200 ms` backoffs between attempts, no trailing sleep after the final attempt). `releaseClientJobs` runs `dropClient` in `finally` only when `!threw || !options?.preserveOnError`, so on `LockTimeoutError` under retry it keeps the client registered across attempts and into the lock-free `forceReleaseClientJobs` fallback (`src/infrastructure/server/tcp/connections.ts`, which filters via `isReleasable()` to skip stale and actively renewed `renewalCount > 0` deliveries, drops `jobLocks`, zeros `startedAt`/`lastHeartbeat`, and calls `dropClient` once finished). Standalone single-shot `releaseClientJobs()` callers (`preserveOnError` omitted) still call `dropClient` in `finally` to prevent map leaks.
- `releaseClientJobs` acquires **shardLocks -> processingLocks** (hierarchy order), re-checks `ownsCurrentDelivery` and `lock.renewalCount === 0` (protecting pooled workers heartbeating on another socket), releases resources, discards `cron:*` `preventOverlap` jobs, or requeues and persists `SqliteStorage.markReleased(job)` (updating `WriteBuffer` pending state if buffered) without charging an attempt or stall. After graceful shutdown drain, `TcpServer.stop()` calls `closeAll(true)` to leave remaining active jobs for startup recovery.
- **PostgreSQL:** disconnect release row-locks the exact generation, fences by immutable token, skips renewed leases (`lease_renewals > 0`), and preserves dependency-protected cron jobs.

## Configuration

| Env var / Option | Default | Accepts / Effect |
| --- | --- | --- |
| `WEBHOOK_MAX_RETRIES` | `3` | Whole `>= 1` total attempts (`webhooks.maxRetries` in file ignored with warning) |
| `WEBHOOK_RETRY_DELAY_MS` | `1000` | Whole ms `>= 0`; `abc`/`-1` -> `0` + warning (`webhooks.retryDelay` ignored) |
| `validateWebhookUrls` | `true` | Enables SSRF URL/DNS/IP validation |
| `maxLogsPerJob` / `maxJobLogs` | `100` / `10_000` | Per-job log cap / distinct-job LRU cap |

## Related Docs

- [Job Lifecycle](./job-lifecycle.md) · [Concurrency & Locking](./concurrency-and-locking.md) · [Background Tasks](./background-tasks.md)
- [HTTP API](./http-api.md) · [Stats & Monitoring](./stats-and-monitoring.md) · [PostgreSQL 17-19 Multi-Broker](./postgres-multibroker.md)
- [Configuration](./configuration.md) · [Data Model](../data-model.md)
