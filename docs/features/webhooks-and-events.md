# Webhooks, Events & Job Logs

> **Category:** Observability · **Source:** `src/application/webhookManager.ts`, `src/domain/types/webhook.ts`, `src/application/eventsManager.ts`, `src/application/completionWaiters.ts`, `src/application/jobLogsManager.ts`, `src/application/clientTracking.ts`, `src/application/clientOwnership.ts`, `src/infrastructure/server/tcp/connections.ts`, `src/client/events.ts`

## Purpose

This module provides the server's outbound and inbound observability surfaces for job activity. `WebhookManager` delivers HTTP callbacks (with optional HMAC signing and SSRF protection) when job lifecycle events occur; `EventsManager` is the in-process pub/sub hub that fans events out to local subscribers (SSE, dashboard, `WaitJob`) and feeds the webhook layer; `jobLogsManager` stores bounded per-job log lines; and `clientOwnership`/`clientTracking` own the client→job ownership map (one owner per delivery) that releases in-flight jobs back to their queues when a TCP/SSE connection drops. Together they answer "what happened to my jobs" without coupling the core queue engine to any transport.

## Responsibilities & Scope

Owns:

- Webhook registry (in-memory `Map<WebhookId, Webhook>`), URL validation, delivery with retries, HMAC-SHA256 signing, and per-webhook success/failure counters (`webhookManager.ts:32`).
- The canonical webhook event vocabulary and event→webhook mapping (`webhook.ts:16`, `eventsManager.ts:210`).
- In-process scalar/batch event broadcast to subscribers and event-driven
  completion waiters used by `WaitJob` (`eventsManager.ts`; the waiter
  registration, timeout and abort handling live in `completionWaiters.ts`).
- Bounded per-job log buffers (`jobLogsManager.ts:20`).
- Client-job ownership tracking (`clientOwnership.ts`) and disconnect-time release/requeue (`clientTracking.ts`).

Does NOT own:

- Event _emission_: the queue engine calls `eventsManager.broadcast(...)` and operations call `webhookManager.trigger(...)`; this module never decides when a job changes state. See [Job Lifecycle](./job-lifecycle.md) and [Core Queue Engine](./core-queue-engine.md).
- Transport/fan-out plumbing: SSE/WebSocket streaming, the `/webhooks/*` HTTP routes, and the `Stats`/`Metrics` payloads live in [HTTP / REST / SSE / WebSocket API](./http-api.md) and [Stats, Metrics & Monitoring](./stats-and-monitoring.md).

Every `EventsManager.broadcast` and `broadcastBatch` is also consumed by the
manager-owned `QueueTelemetryJournal`. That subscriber persists a bounded per-queue
lifecycle journal for `trimEvents`, even when no user listener or webhook is
registered. Terminal completed/failed events update a separate minute-metrics
store; retry-attempt failures stay in the journal but do not increment failed
metrics.

- Persistence: webhooks and job logs are in-memory only in the memory/SQLite
  engine. PostgreSQL mode persists job logs and lifecycle events, but webhook
  definitions/delivery remain process-local. See [Persistence](./persistence.md)
  and [PostgreSQL 17–19 Multi-Broker Persistence](./postgres-multibroker.md).
- Memory/SQLite disconnect release: `clientTracking` immediately releases eligible deliveries
  still owned by the disconnecting client under shard/processing locks, persisting
  the uncharged requeue. Renewed leases stay active to protect pooled workers;
  expiry/stall recovery handles them if heartbeats stop. Only the force-release
  fallback after cleanup failures expires heartbeat/start state. Stall
  classification belongs to [Background Tasks](./background-tasks.md). PostgreSQL
  uses transactional, token-fenced release; its force-release fallback queues
  another attempt for the retained lease session, with eventual lease expiry
  available if release cannot complete.

## Dependencies

Internal:

- `createWebhook` / `Webhook` / `WebhookPayload` / `WEBHOOK_EVENTS` from `src/domain/types/webhook.ts`.
- `validateWebhookUrl` from `src/shared/webhookValidation.ts` (SSRF guard).
- `EventType` / `JobEvent` from `src/domain/types/queue.ts`; `JobLogEntry` / `createLogEntry` from `src/domain/types/worker.ts`.
- `MapLike` (LRU) from `src/shared/lru` for the job-log store; `withWriteLock` + `shardIndex` for `clientTracking`. See [Concurrency & Locking](./concurrency-and-locking.md) and [Data Structures](./data-structures.md).
- `webhookLog` logger.

External / runtime (Bun):

- `Bun.CryptoHasher('sha256', secret)` for HMAC signing (`webhookManager.ts:23`).
- Global `fetch` + `AbortSignal.timeout(10000)` for delivery; `Bun.sleep` for retry backoff (`webhookManager.ts:172-199`).

## Public Interface

### Exported classes / functions / types

```ts
// webhookManager.ts
class WebhookManager {
  constructor(options?: { validateUrls?: boolean });           // default: validate ON; reads WEBHOOK_* (throws if invalid)
  setDeliveryPolicy(policy: WebhookDelivery): void;            // { maxRetries, retryDelayMs }, validated
  getDeliveryPolicy(): WebhookDelivery;
  setDashboardEmit(cb: (event: string, data: Record<string, unknown>) => void): void;
  add(url: string, events: string[], queue?: string, secret?: string): Webhook; // throws on bad URL
  remove(id: WebhookId): boolean;
  get(id: WebhookId): Webhook | undefined;
  setEnabled(id: WebhookId, enabled: boolean): boolean;
  list(): Webhook[];
  trigger(event: WebhookEvent, jobId: string, queue: string,
          extra?: { data?: unknown; error?: string; progress?: number }): Promise<void>;
  hasEnabledWebhooks(): boolean;                                // O(1) via running counter
  getStats(): { total: number; enabled: number };              // O(1)
}

// eventsManager.ts
type EventSubscriber = (event: JobEvent) => void;
type EventBatchSubscriber = (events: readonly JobEvent[]) => void;
class EventsManager {
  constructor(webhookManager: WebhookManager);
  get subscriberCount(): number;
  get completionWaiterCount(): number;
  subscribe(callback: EventSubscriber,
            batchCallback?: EventBatchSubscriber): () => void; // returns unsubscribe fn
  clear(): void;                                               // shutdown: resolves all waiters (no event)
  waitForJobCompletion(jobId: JobId, timeoutMs: number, signal?: AbortSignal): Promise<boolean>; // true=done, false=timeout/abort
  waitForJobOutcome(jobId: JobId, timeoutMs: number, signal?: AbortSignal): Promise<CompletionWaitOutcome>;
  needsBroadcast(): boolean;                                   // batch fast-path check
  broadcast(event: Partial<JobEvent> & { eventType; queue; jobId; timestamp; error? }): void;
  broadcastBatch(events: readonly JobEvent[]): void;
}

// completionWaiters.ts (CompletionWaitOutcome is re-exported by eventsManager.ts)
type CompletionWaitOutcome =
  | { completed: false }                                  // timeout or abort
  | { completed: true; fromEvent: true; result: unknown } // woken by `completed`: result = event.data
  | { completed: true; fromEvent: false };                // released by clear() at shutdown

// queue-manager/services.ts (QueueManager), used by WaitJob's hold
interface JobWaitResult { completed: boolean; result: unknown }
waitForJobResult(jobId: JobId, timeoutMs: number, signal?: AbortSignal): Promise<JobWaitResult>;
// result: the waking event's data; after a release without an event, getResultAsync(jobId);
// undefined on timeout/abort. The PostgreSQL manager overrides it with its
// waitForJobCompletion followed by the completion-record read (unchanged behavior).
capturedCompletionResult(jobId: JobId, eventResult: unknown): Promise<unknown>;
// The result WaitJob answers for a `completed` event it captured during its reads:
// eventResult on memory/SQLite; the completion record on PostgreSQL, whose late
// event can predate a Cancel that cleared the result (issue #162).

// jobLogsManager.ts
function addJobLog(jobId, message, ctx: JobLogsContext, level?: 'info'|'warn'|'error'): boolean;
function getJobLogs(jobId, ctx): JobLogEntry[];
function clearJobLogs(jobId, ctx, keepLogs?: number): void;

// clientOwnership.ts (registerClientJob/unregisterClientJob re-exported by clientTracking.ts)
interface ClientJobOwner { readonly clientId: string; readonly delivery: JobLocation | undefined }
function registerClientJob(clientId, jobId, ctx): void;        // on PULL; one owner per delivery
function unregisterClientJob(clientId | undefined, jobId, ctx): void; // on ACK/FAIL
function detachClientJob(jobId, ctx): void;                    // delivery ended without the owner's outcome
function ownsCurrentDelivery(clientId, jobId, ctx): boolean;   // release/force-release gate
function dropClient(clientId, ctx): void;                      // forget a disconnected client
function pruneEndedClientDeliveries(ctx): number;              // periodic cleanup

// clientTracking.ts
function releaseClientJobs(clientId, ctx): Promise<number>;    // on disconnect (locked)
function forceReleaseClientJobs(clientId, ctx): number;        // lock-free fallback
```

### TCP commands handled

| Command             | Fields                                         | Purpose                                                      |
| ------------------- | ---------------------------------------------- | ------------------------------------------------------------ |
| `AddWebhook`        | `url`, `events: string[]`, `queue?`, `secret?` | Register webhook (validates URL + events)                    |
| `RemoveWebhook`     | `webhookId`                                    | Delete webhook                                               |
| `ListWebhooks`      | -                                              | List webhooks + `getStats()`                                 |
| `SetWebhookEnabled` | `id`, `enabled`                                | Toggle delivery                                              |
| `AddLog`            | `id`, `message`, `level?`                      | Append a job log line                                        |
| `GetLogs`           | `id`, `start?`, `end?`                         | Read logs (inclusive slice)                                  |
| `ClearLogs`         | `id`, `keepLogs?`                              | Clear / trim logs                                            |
| `SubscribeEvents`   | `queue`, `eventTypes?`                         | Select one queue's live `JobEvent` stream on this connection |
| `UnsubscribeEvents` | -                                              | Stop that stream without closing the connection              |

Command shapes: `src/domain/types/commands/monitoring.ts:3-28` (logs and webhooks) and `src/domain/types/commands/extended.ts:3-7` (`ClearLogs`). Handlers: `src/infrastructure/server/handlers/monitoring/health.ts:25-64` (`AddLog`/`GetLogs`), `src/infrastructure/server/handlers/monitoring/webhooks.ts:13-101`, and `src/infrastructure/server/handlers/monitoring/operations.ts:23-42` (`ClearLogs`). Routing: `src/infrastructure/server/handler-routes/monitoring.ts:52-83`.

### HTTP endpoints (thin wrappers over the TCP commands)

- `GET /webhooks` · `POST /webhooks` · `DELETE /webhooks/:id` · `PUT /webhooks/:id/enabled` (`httpRouteResources.ts:85`).
- `GET /jobs/:id/logs` · `POST /jobs/:id/logs` · `DELETE /jobs/:id/logs` (`http-routes/jobAdvanced.ts:54-76`).

### Events

- **Webhook events** (`WEBHOOK_EVENTS`, `webhook.ts:16`): `job.pushed`, `job.started`, `job.completed`, `job.failed`, `job.progress`. `job.stalled` is a legacy member of the `WebhookEvent` type kept only for backward compatibility with stored webhooks; it is never emitted and is rejected on new webhooks (`webhook.ts:24`).
- **Internal `EventType`** (`src/domain/types/queue.ts:144-160`): `pushed`, `pulled`, `completed`, `failed`, `progress`, `stalled`, `removed`, `delayed`, `duplicated`, `retried`, `waiting-children`, `drained`, `paused`, `resumed`.
- **TCP event envelope**: `{ type: 'event', event: JobEvent }`, sent only to
  authenticated connections subscribed to `event.queue`. The frame is encoded
  once per event and written to that queue's subscribers in connection order,
  looked up through a per-queue index (`tcp/eventSubscriberIndex.ts`) instead
  of a scan of every connection. A batch of events (one per job of a pull or ack
  batch) reaches the bridge through the batch subscription path: each subscriber
  socket gets the batch's frames for its queue concatenated in batch order and
  written once (`broadcastEvents` in `tcp/connections.ts`), so the number of
  socket writes no longer grows with events × subscribers. Every TCP Worker
  subscribes to its queue's events for `stalled` only (`eventTypes:
  ["stalled"]`), so the pulled and completed events of the jobs it runs are
  neither written to nor decoded by any worker. The optional `eventTypes` filter
  (`tcp/eventFanout.ts`, validated in `tcp/eventSubscriptions.ts`) is stored on
  the connection: an event that no subscriber of its queue accepts is not
  encoded at all, a filtered socket gets only its accepted frames of a batch (in
  batch order, no write when there are none), and an unfiltered socket gets
  exactly the bytes it got before the filter existed.
- **Dashboard events** emitted via `setDashboardEmit`: `webhook:fired`, `webhook:failed`, `webhook:enabled`, `webhook:disabled` (from `WebhookManager`); `webhook:added` / `webhook:removed` are emitted by the handler through `queueManager.emitDashboardEvent` (`handlers/monitoring/webhooks.ts:31-64`).

## Data Models

See [data-model](../data-model.md) for full definitions. Most relevant here:

```ts
interface Webhook {
  // webhook.ts:31
  id: WebhookId;
  url: string;
  events: WebhookEvent[];
  queue: string | null; // null = all queues
  secret: string | null; // null = no HMAC signature
  createdAt: number;
  lastTriggered: number | null;
  successCount: number;
  failureCount: number;
  enabled: boolean;
}

interface WebhookPayload {
  // webhook.ts:66 (the JSON POST body)
  event: WebhookEvent;
  timestamp: number;
  jobId: string;
  queue: string;
  data?: unknown;
  error?: string;
  progress?: number;
}

interface JobEvent {
  // src/domain/types/queue.ts:163-177 (internal broadcast shape)
  eventType: EventType;
  queue: string;
  jobId: string;
  timestamp: number;
  data?: unknown;
  error?: string;
  progress?: number;
  prev?: string;
  delay?: number;
  terminal?: boolean; // failed only: false when the attempt will be retried
}

interface JobLogEntry {
  timestamp: number;
  level: 'info' | 'warn' | 'error';
  message: string;
} // src/domain/types/worker.ts:63-67
```

> Note: `src/domain/types/queue.ts:180-186` also declares a second, unused `Webhook` interface (with `EventType[]` events). The authoritative type used by `WebhookManager` is the one in `src/domain/types/webhook.ts`.

## Business Logic / Control Flow

### Event broadcast → webhook delivery

1. The queue engine builds a `JobEvent` and calls `eventsManager.broadcast(...)`.
   `PUSHB`, `PULLB`, and `ACKB` instead build an ordered array and call
   `broadcastBatch(...)`.
2. `broadcast` computes `hasSubscribers`, `hasWebhooks` (`webhookManager.hasEnabledWebhooks()`), and `hasWaiters` (only for `Completed`). **Fast path:** if all three are false it returns immediately, doing zero work (`eventsManager.ts:124-127`).
3. Subscribers are invoked in a try/catch; a throwing subscriber is swallowed so one bad listener can't break the fan-out (`eventsManager.ts:131-137`).
4. For `Completed`, all completion waiters for that `jobId` are resolved with the event and the map entry deleted (`notifyCompletionWaiters`). A `waitForJobOutcome` waiter resolves `{ completed: true, fromEvent: true, result: event.data }`: the event's `data` is the job's return value on every completion path (single `ACK` in `operations/ack/completion.ts`, `ACKB` with results in `ackHelpers.ts` `finalizeBatchAck`, where `ACKB` without results carries `undefined` and stores none, and a stall-retried late `ACK` in `queue-manager/delivery.ts`), so the waiter gets the result even for a job removed on completion, which keeps it nowhere else (issue #155). Both `broadcast` and `broadcastBatch` hand the event over.
5. If webhooks are enabled, `mapEventToWebhook` translates the `EventType` (`pushed→job.pushed`, `pulled→job.started`, `completed→job.completed`, `failed→job.failed`; everything else → `null`/no webhook) and calls `webhookManager.trigger(...)` fire-and-forget (`eventsManager.ts:191-233`).

The optional batch callback is an internal optimization used by the telemetry
journal and by the TCP event bridge. It receives the array once; regular subscribers are still called once
per event in input order, completion waiters resolve per completed ID, and
webhook mapping/delivery remains per event. Both callback forms isolate thrown
subscriber errors. The durable journal batch runs before ordinary subscriber
fan-out, so callbacks observe the complete batch's telemetry state rather than
a partially persisted prefix.

The TCP registry is one of those subscribers while at least one remote queue
subscription exists. It filters by the socket's selected queue and writes
through each socket's bounded `SocketWriteQueue`. A single event is framed once
for all matching sockets; a batch arrives through the batch callback, so TCP
subscribers receive the whole batch before per-event subscribers, completion
waiters and webhooks see any of it (none of those write to TCP sockets
synchronously, so no socket's byte order changes). Each socket then gets the
batch's frames for its queue in one write, in batch order; an event that cannot
be encoded is skipped alone. `QueueEvents` maps that internal shape to its typed public
payloads; TCP Workers reuse the same dedicated subscription for `stalled`.
`failed` is broadcast for every failed attempt with `terminal: !wasRetried`
(`operations/ack/failure.ts`); the lock-expiry and flow-parent DLQ paths send
no flag. The stall detector's DLQ move broadcasts only `stalled`
(`stallDetection.ts`); removing a waiting job broadcasts `removed`, while
drain, obliterate and clean broadcast no per-job event. `QueueEvents` reports
`terminal: event.terminal !== false`, so an event without the flag counts as
terminal; the client job waits skip `failed` events whose `terminal` is
`false`, re-read the job on `stalled` and `removed`, and re-read periodically
for the moves without a job event (see [Client SDK: Queue](./client-queue-sdk.md)).

`job.progress` is broadcast to internal subscribers, including the telemetry journal and live queue-event transports, by `updateJobProgress`. Because `mapEventToWebhook` intentionally has no progress mapping, the same operation separately calls `webhookManager.trigger('job.progress', ...)` (`src/application/operations/jobManagement.ts:79-123`).

### Webhook delivery

1. `trigger` builds the `WebhookPayload`, filters webhooks by `enabled && events.includes(event) && (queue === null || queue === eventQueue)`, then fires each `sendWebhook` fire-and-forget (`webhookManager.ts:127-151`).
2. `sendWebhook` POSTs JSON with headers `Content-Type: application/json`, `X-Webhook-Event`, `X-Webhook-Timestamp`, and (if a secret is set) `X-Webhook-Signature` = hex HMAC-SHA256 of the body (`webhookManager.ts:154-210`).
3. Up to `maxRetries` attempts (the count includes the first try), taken from the delivery policy in effect when the delivery starts. A 2xx response sets `lastTriggered`, increments `successCount`, emits `webhook:fired`, and returns. Non-2xx or thrown errors record `lastError`; between attempts it sleeps `retryDelayMs * (attempt + 1)` (linear backoff; `Bun.sleep` honours any validated delay). After exhausting retries it increments `failureCount`, emits `webhook:failed`, and throws (the throw is caught by the fire-and-forget caller).

### Job logs

`addJobLog` returns `false` if the job isn't in `jobIndex` (so logs can't be added to unknown/evicted jobs). Otherwise it appends `createLogEntry(message, level)` and trims the per-job array to the most recent `maxLogsPerJob` entries via `splice` (`jobLogsManager.ts:19-40`). `GetLogs` returns the full array unless `start`/`end` are supplied, in which case it slices `[start .. end]` inclusive and still reports the untrimmed `count` (`handlers/monitoring/health.ts:44-64`). `clearJobLogs` deletes the entry entirely when `keepLogs` is unset/≤0, else keeps the most recent N (`jobLogsManager.ts:47-60`).

### Client tracking & disconnect release

The `clientTracking` phases below describe memory/SQLite; the PostgreSQL
transactional/session implementation is described in Concurrency & Locking.

- `registerClientJob` (on PULL) and `unregisterClientJob` (on ACK/FAIL) maintain `clientJobs: Map<clientId, Set<jobId>>`, deleting the set when empty, together with its reverse index `clientJobOwners: Map<jobId, ClientJobOwner>` (`clientOwnership.ts`). Every mutation of the two maps goes through that module, so a job is in `clientJobs.get(c)` exactly when its owner record names `c`, and every operation is O(1) per job.
- **Delivery identity.** The owner record stores the `jobIndex` entry current at registration. Only a pull installs a `{ type: 'processing' }` entry and every pull installs a fresh object, so the record identifies one delivery: a later delivery of the same job id never matches it. `ownsCurrentDelivery(clientId, jobId)` is true only when the record names the client and the job's current `jobIndex` entry is that same processing object.
- **One owner per delivery.** `registerClientJob` detaches any previous owner of the job before recording the new one. `unregisterClientJob` removes only the caller's own claim, so a late outcome handled on one connection cannot detach a newer delivery owned by another.
- **Every delivery-ending transition detaches the owner** (`detachClientJob`): stall retry/DLQ (`handleStalledJob`, which cleanup's orphan recovery also uses), lock expiration (`processExpiredLockInner`), processing timeout (`retireTimedOutGeneration`), management claims (`releaseClaimedJobOwnership`: move to wait/delayed/waiting-children, discard), a stale-lease replacement in `createLock`, disconnect release itself (`releaseJobToQueue`) and obliterate. Before this, stall and orphan recovery and lock expiration left the job in the silent connection's set; when that connection finally closed, `releaseClientJobs` released the job's new delivery owned by another client and it ran twice (`test/repro-recovered-job-stale-client-release.test.ts`, `test/client-ownership-recovery.test.ts`).
- **Pruning.** An ACK/FAIL sent on another pooled connection than the pull unregisters the sender, not the owner. Cleanup's `pruneEndedClientDeliveries` drops every record whose delivery ended (its `jobIndex` entry is no longer the registered one), so with SQLite or in-memory storage ownership is bounded by live deliveries plus at most one cleanup interval of ended ones. Only a record whose current `jobIndex` entry is the registered processing delivery survives, so a registration that arrives after its delivery ended is pruned too. **PostgreSQL limitation:** PostgreSQL mode runs no cleanup and keeps no local `jobIndex`, so a record left by an outcome sent on another pooled connection lives until the pulling connection closes, as `clientJobs` entries already did.
- On disconnect, the TCP server calls `releaseClientJobsWithRetry` (3 attempts, exponential backoff 100/200/400 ms) → `releaseClientJobs`; on persistent lock failure it falls back to `forceReleaseClientJobs` (`src/infrastructure/server/tcp/connections.ts:115-146`, retry loop in `src/infrastructure/server/tcp/clientRelease.ts:4-22`). SSE disconnect calls `releaseClientJobs` directly (`sseHandler.ts:258-264`).
- `releaseClientJobs` runs in three phases: (1) collect lock-free, keeping only `processing` jobs that pass `isReleasable` (the client owns the current delivery and its lock, if any, has `renewalCount === 0`); (2) group by processing shard then queue shard; (3) acquire **shardLock → processingLock**, re-run `isReleasable` against the locked state and call `releaseJobToQueue` (`clientTracking.ts`). A stale registration (for example one a future transition forgot to detach) therefore cannot release a later delivery owned by another worker.
- `releaseJobToQueue` removes the job from the processing shard, deletes its lock, detaches its ownership, releases concurrency/uniqueKey/groupId resources, then either **discards** cron `preventOverlap` jobs (uniqueKey `cron:*` → deleted, not requeued, fixing the #73 "starts right away on reconnect" bug) or re-queues it with `startedAt=null` and re-indexed as `{ type: 'queue' }`.
- **The release is persisted.** Still under the shard and processing locks, `releaseJobToQueue` calls `SqliteStorage.markReleased(job)`: the row gets the queued state the live broker holds the job in (`queuedJobState`: `delayed` when `runAt > now`, else `prioritized` for `priority > 0`, else `waiting`), `started_at = NULL`, and unchanged `attempts`/`stall_count`. A job still in the WriteBuffer gets the same state through `setPendingState`, so its later insert is not `active`. Before this, the release lived only in memory: SQLite kept `active`, and startup recovery (`recoverActiveJobs`) charged an attempt and a stall the live broker never charged, sending an `attempts: 1` job to the DLQ after a restart (`test/client-release-persistence.test.ts`, `test/repro-sigterm-active-jobs-penalized.test.ts`). A failed write is logged (`Failed to persist released job`, with `jobId`/`queue`/`error`) and leaves the in-memory release in place; both callers share `persistRelease` (`operations/releasePersistence.ts`). The pull handoff's `requeueJob` (a dequeued job whose delivery is cancelled, or whose `pulled` publication throws after `markActive` stored it `active`) persists the same way, and drops the `active` timeline entry its dequeue appended (matched by `startedAt`), since no worker received the job (`test/pull-handoff-requeue-persistence.test.ts`).
- **Server shutdown does not release.** After the shutdown drain, `TcpServer.stop()` closes the remaining connections with `closeAll(true)`: their still-held jobs stay `active` and are left to the next process's startup recovery, as the drain bound documents ([TCP Server & Handlers](./tcp-server-handlers.md)). A `stop()` without a drain releases as before.

## Concurrency & Locking

The following lock/heartbeat mechanics describe the memory/SQLite
`clientTracking` implementation; PostgreSQL's transaction/session path follows
below.

- `releaseClientJobs` follows the project lock hierarchy: **shardLocks before processingLocks** (`clientTracking.ts`). Reads (phase 1) are lock-free; the release decision is repeated and the mutations happen under both locks.
- The `renewalCount > 0` guard prevents a **double-execute** race: with a pooled client, heartbeats travel on a different connection than the one that pulled, so the pulling socket closing does not mean the worker died; such jobs are left for lock-expiry/stall detection to reclaim (`isReleasable`, `clientTracking.ts`).
- `forceReleaseClientJobs` is intentionally lock-free and acts only on deliveries the client still owns (`ownsCurrentDelivery`): for each it drops `jobLocks[jobId]` (no stale token survives the disconnect) and sets `lastHeartbeat = 0` and `startedAt = 0` so the stall detector's grace gate passes on its next eligible tick. A job recovered from the client and delivered again keeps the new owner's lock and timers. It accepts that a concurrent stall/lock-expiry path may mutate the same job; worst case the write lands on an object no longer in the map (wasted, never corrupting) (`clientTracking.ts`).
- `releaseClientJobs` drops the client (`dropClient`: its `clientJobs` set and only its own owner records) in a `finally` block even on mid-flight lock failure, preventing an unbounded leak across disconnects that hit lock timeouts (`clientTracking.ts`).

The PostgreSQL adapter uses durable lease ownership. Disconnect release
row-locks the exact generation and only releases a still-live, never-renewed
token. Protected cron deliveries are discarded when destruction is safe;
dependency-protected IDs instead follow ordinary transactional release. A
heartbeat received by another broker increments `lease_renewals` and transfers
`lease_broker_id`, so loss of the original pull socket cannot double-deliver the
job. The PostgreSQL force-release override queues `runClientRelease` for the
retained session, rather than expiring local heartbeat/start timestamps;
repeated attempts remain token-fenced. If they cannot complete, lease expiry
still provides recovery. Broker shutdown releases its remaining untransferred
leases, using the same dependency-protected cron discard check.

- `EventsManager`/`WebhookManager` hold no locks; `broadcast` and
  `broadcastBatch` are synchronous and webhook delivery is async
  fire-and-forget.

## Edge Cases & Failure Modes

- **Egress boundary & SSRF protection:** `validateWebhookUrl` (`webhookValidation.ts`, enabled by default; disabled via `validateUrls: false`) normalizes trailing DNS root dots and rejects non-http(s) schemes, URLs > 2048 chars, localhost variants (`localhost`, `*.localhost`, `127.0.0.1`, `::1`), private/loopback/link-local/CGNAT/reserved/multicast/RFC 6890 special-purpose IPv4 (`10/8`, `172.16–31/12`, `192.168/16`, `169.254/16`, `100.64/10` including Alibaba IMDS `100.100.100.200`, `192.0.0/24`, `192.0.2/24`, `192.88.99/24`, `198.18/15`, `198.51.100/24`, `203.0.113/24`, `224/4`, `240/4`, `127/8`, `0/8`), IPv6 private/link-local/site-local/multicast/loopback/unspecified/RFC 6890 special-purpose (`100:0:0:1::/64` dummy, `2001:2::/48` BMWG, `2001:10::/28`–`2001:30::/28` ORCHID/TEREDO-special, `2001:db8::/32` & `3fff::/20` documentation, `5f00::/16` SRv6) and embedded-IPv4 transition addresses (`::ffff:0:0/96`, translated `::ffff:0:0:0/96`, compatible `::/96`, NAT64 `64:ff9b::/96` & `64:ff9b:1::/48`, 6to4 `2002::/16`, Teredo `2001:0::/32`), and cloud-metadata hosts (`169.254.169.254`, `metadata.google.internal`, `metadata.goog`, `*.internal`) (`test/repro-webhook-ssrf-special-ranges.test.ts`). At delivery time, `WebhookManager.sendWebhook` resolves non-literal hostnames with `dns.promises.lookup(..., { all: true })` and validates every IP through `validateWebhookIp` (when `validateUrls` is enabled), and unconditionally uses `redirect: 'manual'` to block 3xx SSRF redirects without retrying. Pair with network egress controls against sub-millisecond DNS rebinding.
- **Dead-event rejection:** `AddWebhook` requires `events` to be an array of valid `WEBHOOK_EVENTS` strings, so malformed payloads or dead events are rejected cleanly (`handlers/monitoring/webhooks.ts`).
- **Delivery is best-effort / fire-and-forget:** failures are logged and counted
  but never block job processing. There is no persistent retry queue, and
  webhook definitions are in-memory in both SQLite and PostgreSQL modes, so
  they are lost on broker restart.
- **Fixed 10 s per-request timeout** via `AbortSignal.timeout(10000)`; linear (not exponential) inter-attempt backoff.
- **`hasEnabledWebhooks` / `getStats` are O(1)** thanks to the `enabledCount` running counter maintained in `add`/`remove`/`setEnabled` (`webhookManager.ts:39`).
- **Completion-waiter memory safety:** `waitForJobCompletion` and `waitForJobOutcome` share `awaitCompletion` (`completionWaiters.ts`), which registers a timer that, on timeout or abort, marks the waiter `cancelled`, removes it from its set, and deletes empty sets, preventing a leak when `WaitJob` times out without completion. `clear()` resolves all outstanding non-cancelled waiters on shutdown, without an event: `waitForJobCompletion` resolves `true` and `waitForJobOutcome` resolves `{ completed: true, fromEvent: false }`. `QueueManager.waitForJobResult` preserves its legacy fallback: it reads the stored result (`getResultAsync`) only while the ID remains in `completedJobs`; otherwise it returns `undefined`. Shutdown clears this cache synchronously before promise callbacks run, so released waiters never query a closed SQLite database. A manual `clear()` with a cached completion still reads a result evicted from the result cache; cold SQLite completions remain available through normal completion queries, independently of this release fallback.
- **WaitJob registration race:** the handler temporarily subscribes to the matching job's `Completed` event before its first asynchronous job lookup. A completion observed during a job or completion read takes precedence over that read, including an `undefined` result and jobs removed with result retention disabled. A completed snapshot also requires confirmation through the current completion lookup: if its custom ID has been reused, the handler waits for the current generation, or reports a missing job after removal. For an unfinished job, it registers the abortable completion waiter before removing the temporary subscription, with no asynchronous gap between those operations. Every return or thrown read releases the temporary subscription; a finished hold also aborts its waiter. This preserves missing-job errors and shutdown result fallback while preventing a completion between the initial read and waiter registration from becoming a false timeout.
- **Wait timeout validation:** this is the public `QueueManager.waitForJobCompletion` path and `QueueManager.waitForJobResult` (TCP/HTTP `WaitJob` validate 0..600000 and MCP 100..30000 before calling them; `waitForJobResult` names itself in the error). `timeoutMs` must be a finite number >= 0: `0` resolves `false` on the next tick, and a timeout above 2^31 - 1 ms is honoured through `safeTimeout`. NaN, a negative value, `Infinity` (a waiter that could outlive any job) or a non-number throws a `RangeError`/`TypeError` synchronously, before a waiter is registered: `QueueManager.waitForJobCompletion: timeoutMs must be a finite number of milliseconds >= 0 (got NaN)`. Before, each of these resolved `false` after about 1 ms while the job was still running (`test/repro-server-runtime-wait.test.ts`). The check is a few comparisons on a path that already allocates a promise, closures and a timer.
- **Subscriber isolation:** exceptions thrown by scalar or batch subscribers
  are caught and ignored; a failed telemetry batch performs isolated scalar
  retries before returning.
- **Job-log bounds:** per-job cap is `maxLogsPerJob = 100` (`queue-manager/state.ts`); the `jobLogs` LRU itself holds at most `maxJobLogs = 10_000` distinct jobs (`application/types/config.ts`), evicting whole-job entries. Adding logs to a job not in `jobIndex` returns `false`.
- **Cron `preventOverlap`:** memory/SQLite disconnect release discards eligible
  `cron:*` deliveries rather than requeueing them (#73). PostgreSQL performs the
  same discard only when destruction is safe; dependency-protected IDs follow
  ordinary transactional release instead.

## Configuration

| Env var / config-file key | Default | Accepts       | Effect                                                                                                  |
| ------------------------- | ------- | ------------- | ------------------------------------------------------------------------------------------------------- |
| `WEBHOOK_MAX_RETRIES`     | `3`     | whole >= 1    | Delivery attempts per event, the first try included                                                     |
| `WEBHOOK_RETRY_DELAY_MS`  | `1000`  | whole ms >= 0 | Base inter-attempt delay; the wait before attempt n + 1 is `delay * n`; `abc` or `-1` means 0 (warning) |

The policy is a `WebhookDelivery` (`{ maxRetries, retryDelayMs }`,
`src/config/componentEnv.ts`). The constructor reads the env vars when the
manager is created (not at module load) through `readWebhookDelivery`, which
throws an error naming the variable for anything that is not a whole number in
range: `WEBHOOK_MAX_RETRIES=abc` or `0` meant no attempt was ever made, and a
misread delay (`1e3`, read as 1) changed the backoff. `WEBHOOK_RETRY_DELAY_MS=abc` or
`-1` made `Bun.sleep` resolve at once (every retry in an immediate burst); that is what
2.9.10 ran with, so it is kept as a 0 ms delay with a warning naming the variable
(upgrade compatibility). In embedded mode the error surfaces from the
`QueueManager` constructor; the server checks the same variables in
`resolveServerConfig`, so it never gets that far. `setDeliveryPolicy(policy)`
replaces the policy (validated with the same rules) and `getDeliveryPolicy()`
returns it; `bootServer` applies the resolved server values (env > default). The
config-file keys `webhooks.maxRetries` and `webhooks.retryDelay` are ignored, as
they always were, with a startup warning naming the env var to use. A delivery in
flight keeps the policy it started with.

Options (not env): `WebhookManager({ validateUrls })` defaults ON, wired from `config.validateWebhookUrls` in `queue-manager/state.ts`. Job-log bounds: `maxLogsPerJob = 100`, `maxJobLogs = 10_000` (config default). Webhook fetch timeout is a hardcoded 10 000 ms.

## Related Docs

- [Job Lifecycle (push / pull / ack / fail)](./job-lifecycle.md): where events originate and where client jobs are registered/unregistered.
- [Stats, Metrics & Monitoring](./stats-and-monitoring.md): consumes `EventsManager` subscribers for live counters.
- [HTTP / REST / SSE / WebSocket API](./http-api.md): `/webhooks/*` and `/jobs/:id/logs` routes; SSE fan-out with 0-client early-return.
- [Background Tasks](./background-tasks.md): stall detector that completes `clientTracking`'s force-release recovery.
- [Concurrency & Locking](./concurrency-and-locking.md): the shard→processing lock order used by `releaseClientJobs`.
- [Rate Limiting & Concurrency Control](./rate-limiting-and-concurrency.md): the resources released on disconnect.
- [PostgreSQL 17–19 Multi-Broker Persistence](./postgres-multibroker.md): durable
  events/logs and cross-broker lease release/fencing.
- [bunqueue Cloud Dashboard Integration](./cloud-integration.md): consumer of `setDashboardEmit` events.
- [architecture](../architecture.md) · [data-model](../data-model.md)
