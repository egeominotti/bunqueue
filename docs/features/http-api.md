# HTTP / REST / SSE / WebSocket API

> **Category:** Transport · **Source:** `src/infrastructure/server/http.ts`, `src/infrastructure/server/httpListener.ts`, `src/infrastructure/server/httpAuth.ts`, `src/infrastructure/server/httpRouter.ts`, `src/infrastructure/server/httpHealth.ts`, `src/infrastructure/server/httpEndpoints.ts`, `src/infrastructure/server/httpDashboardEndpoints.ts`, `src/infrastructure/server/httpRouteJobs.ts`, `src/infrastructure/server/httpRouteQueues.ts`, `src/infrastructure/server/httpRouteQueueConfig.ts`, `src/infrastructure/server/httpRouteResources.ts`, `src/infrastructure/server/sseHandler.ts`, `src/infrastructure/server/jobStreamSse.ts`, `src/infrastructure/server/wsHandler.ts`

## Purpose

This module is the HTTP-side transport for bunqueue, served on port `6790` by default via `Bun.serve`. It exposes the full queue/job/worker/cron/webhook control surface as a REST API, plus liveness/diagnostic endpoints, Prometheus and JSON metrics, and a dashboard aggregation API. It also runs two push channels, Server-Sent Events (`/events`) and WebSocket (`/ws`), for real-time job and dashboard event streaming. Every REST route is a thin adapter that translates `method + path + body` into the same internal `Command` objects the TCP server uses, then funnels them through the shared `handleCommand` dispatcher, so HTTP and TCP share identical business logic.

## Responsibilities & Scope

Owns:

- Bun HTTP server creation, binding (TCP port or Unix socket), and optional TLS termination (`createHttpServer`, `http.ts:47`; the listening socket itself, replaceable for a TLS certificate reload, is `createHttpListener` in `httpListener.ts`).
- Request routing: URL/method → internal `Command`, via pre-compiled regexes and four sub-routers (jobs, queues, queue-config, resources).
- Auth gate, CORS headers/preflight, and per-IP rate limiting on the HTTP edge.
- Diagnostic/observability endpoints: `/health`, `/healthz`, `/live`, `/ready`, `/stats`, `/metrics`, `/prometheus`, `/gc`, `/heapstats`, `/dashboard*`.
- SSE and WebSocket lifecycle: connection limits, subscriptions, event fan-out, heartbeats, periodic broadcasts, ring-buffer replay, backpressure handling, and client-job release on disconnect.

Does NOT own (delegated):

- Actual command execution and queue mutations: delegated to `handleCommand` / `QueueManager` ([Core Queue Engine](./core-queue-engine.md), [TCP Server Command Handlers](./tcp-server-handlers.md)).
- Command parsing for the WS typed-command path: delegated to `parseCommand`/`serializeResponse` from the [TCP Wire Protocol & Framing](./tcp-protocol.md) module.
- TLS file loading/validation and the reload orchestration: delegated to `readTlsMaterial` / `reloadServerTls` ([Security: TLS, Auth, CORS](./security-tls-auth.md)).
- The event source itself: `QueueManager.subscribe` / `setDashboardEmit` produce the events that SSE/WS merely forward ([Webhooks, Events & Job Logs](./webhooks-and-events.md)).
- Prometheus text generation: `QueueManager.getPrometheusMetrics()` ([Stats, Metrics & Monitoring](./stats-and-monitoring.md)).

## Dependencies

Internal:

- `handleCommand`, `HandlerContext` (`handler.ts` / `types.ts`): the command dispatcher and per-request context.
- `QueueManager`: `subscribe`, `setDashboardEmit`, `emitDashboardEvent`, `getStats`, `getQueueJobCounts`, `getPerQueueStats`, `getDlqEntries`, `getDlqStats`, `getStorageStatus`, `getMemoryStats`, `getPrometheusMetrics`, `releaseClientJobs`, `unregisterWorkersByClientId`, `workerManager`, `listCrons`.
- `parseCommand`, `serializeResponse`, `errorResponse`, `validateQueueName` (`protocol.ts`).
- `getRateLimiter()` (`rateLimiter.ts`): sliding-window per-client limiter.
- `checkAuth` (`httpAuth.ts`, bearer-token check with `constantTimeEqual`); `readTlsMaterial` (`tls.ts`); `settleOnce`, `TlsListenerSwap` (`tlsReload.ts`); `uuid` (`shared/hash.ts`); `throughputTracker`, `latencyTracker`; `pausedView` (`shared/pausedView.ts`); `VERSION`.

External/runtime:

- `Bun.serve` (server + native WebSocket), `Bun.gc`, `bun:jsc` `heapStats` (dynamic import in `heapStatsEndpoint`), `ReadableStream`/`TextEncoder` (SSE), `process.memoryUsage`/`process.uptime`. Zero third-party deps.

## Public Interface

Exported symbols:

- `createHttpServer(queueManager: QueueManager, config: HttpServerConfig)` (`http.ts:47`): returns `{ server, wsClients, sseClients, getWsClientCount(), getSseClientCount(), beginDrain(), stop(), prepareTlsReload(material) }`; `server` is a getter for the `Bun.serve` instance accepting connections now (a TLS reload replaces it). `beginDrain()` (server shutdown, before the active-job drain) aborts the server's drain signal, which every HTTP request and WebSocket message context carries, so `PULL`/`PULLB` (including a parked long poll) claim no job, and stops the Bun server from accepting connections; open WebSockets and in-flight requests keep being served, so a WebSocket worker can still ACK/FAIL/heartbeat. A drained pull with `timeout > 0` holds its empty answer until its timeout, until the HTTP client disconnects (`req.signal`) or the WebSocket closes (`ws.data.closed`), or until `stop()`; with `timeout` 0 it answers at once (see [TCP Server & Handlers](./tcp-server-handlers.md)). `stop()` aborts the stop signal (ending every held pull), unsubscribes from the event bus, stops WS broadcasts, closes all SSE streams, and stops the Bun server.
- `interface HttpServerConfig` (`http.ts`): `port?`, `hostname?`,
  `socketPath?`, `authTokens?: string[]`, `corsOrigins?: string[]`,
  `requireAuthForMetrics?: boolean`, `trustProxy?: boolean`,
  `getTcpConnectionCount?: () => number`, `tls?: TlsServerOptions`.
- `type HttpServer = ReturnType<typeof createHttpServer>`.
- `httpHealth.ts` owns `healthEndpoint` and `healthEndpointDurable` (with degraded fast-path, single-flight coalescing, and a 500 ms `AbortSignal` fallback budget for durable count reads); `httpEndpoints.ts` re-exports health endpoints and owns readiness, stats, and debug endpoints;
  `httpDashboardEndpoints.ts` owns dashboard aggregation; `httpRouter.ts`
  dispatches ordinary REST routes; `httpResponse.ts` owns shared JSON response
  construction. `http.ts` retains server lifecycle, authentication, special
  routes and WebSocket/SSE upgrades.
- `class SseHandler` (`sseHandler.ts:27`), `class WsHandler` (`wsHandler.ts:35`), and `interface WsData` (`types/ws.ts:1-10`).

### HTTP endpoints

Diagnostics / observability (handled in `fetch`/`routeRequest`, `http.ts`):

| Method · Path                                   | Auth        | Notes                                                                 |
| ----------------------------------------------- | ----------- | --------------------------------------------------------------------- |
| `OPTIONS *`                                     | no          | CORS preflight (`http.ts:94-96`)                                      |
| `GET /health`                                   | no          | health JSON + real TCP/WS/SSE counts; 503 immediately when degraded, 500 ms bounded single-flight durable counts fallback |
| `GET /healthz`, `GET /live`                     | no          | `200 "OK"` liveness (`http.ts:109-111`)                               |
| `GET /ready`                                    | no          | `{ ok, ready }`; 503 for disk-full or any persistent storage error    |
| `POST /gc`                                      | yes         | force `Bun.gc(true)` + `compactMemory` (`http.ts:117-120`)            |
| `GET /heapstats`                                | yes         | `bun:jsc` heap breakdown (`http.ts:121-126`)                          |
| `GET /prometheus`                               | conditional | text exposition; auth only if `requireAuthForMetrics` (`http.ts:173-191`) |
| `GET /stats`                                    | yes         | full stats + memory + per-sec rates (`httpRouter.ts:31`)              |
| `GET /metrics`                                  | yes         | JSON totals only (`httpRouter.ts:34`)                                 |
| `GET /dashboard`                                | yes         | aggregated overview (`httpRouter.ts:37`; includes optional `cluster` broker/lease summary in PostgreSQL mode) |
| `GET /dashboard/queues?limit&offset`            | yes         | paginated queue list, limit clamped 1–500 (`httpRouter.ts:40-47`)     |
| `GET /dashboard/queues/:queue?includeJobs=true` | yes         | single-queue detail (`httpRouter.ts:50-56`)                           |

Jobs (`routeJobRoutes`, `httpRouteJobs.ts:12-117`), with batch routes matched before generic `/jobs/:id`:

| Method · Path                                            | Command                                  |
| -------------------------------------------------------- | ---------------------------------------- |
| `POST /jobs/ack-batch`                                   | `ACKB`                                   |
| `POST /jobs/extend-locks`                                | `ExtendLocks`                            |
| `POST /jobs/heartbeat-batch`                             | `JobHeartbeatB`                          |
| `GET /jobs/custom/:customId`                             | `GetJobByCustomId`                       |
| `GET /jobs/:id` · `DELETE /jobs/:id`                     | `GetJob` · `Cancel`                      |
| `POST /jobs/:id/ack` · `POST /jobs/:id/fail`             | `ACK` · `FAIL`                           |
| `POST /jobs/:id/promote`                                 | `Promote`                                |
| `PUT /jobs/:id/data`                                     | `Update`                                 |
| `GET /jobs/:id/state` · `/result` · `/progress`          | `GetState` · `GetResult` · `GetProgress` |
| `POST /jobs/:id/progress`                                | `Progress`                               |
| `PUT /jobs/:id/priority`                                 | `ChangePriority`                         |
| `POST /jobs/:id/discard`                                 | `Discard`                                |
| `POST /jobs/:id/move-to-delayed` · `PUT /jobs/:id/delay` | `MoveToDelayed` · `ChangeDelay`          |
| `GET /jobs/:id/children`                                 | `GetChildrenValues`                      |
| `GET/POST/DELETE /jobs/:id/logs`                         | `GetLogs` · `AddLog` · `ClearLogs`       |
| `POST /jobs/:id/heartbeat`                               | `JobHeartbeat`                           |
| `POST /jobs/:id/wait`                                    | `WaitJob`                                |
| `POST /jobs/:id/extend-lock`                             | `ExtendLock`                             |
| `POST /jobs/:id/move-to-wait`                            | `MoveToWait`                             |
| `POST /jobs/:id/stream`                                  | `StreamChunk`                            |
| `GET /jobs/:id/stream` (`?afterSeq=`, `Last-Event-ID`, `?mode=json`) | SSE live stream (`SubscribeJobStream` semantics, `X-Accel-Buffering: no`, terminal `event: done`) or JSON `GetJobStream` |

`DELETE /jobs/:id` returns status `200` for every `Cancel` reply: `{ ok: true }`
when a pending or completed job was removed, otherwise `ok: false` with `Job not
found or cannot be cancelled` (missing job) or `Job cannot be cancelled: not in
queue (current state: <state>)` (active, failed); see
[TCP Server Command Handlers](./tcp-server-handlers.md).

Queues (`routeQueueRoutes`, `httpRouteQueues.ts:25-161`):

| Method · Path                                                                 | Command / action                                                                                                                                                                                                |
| ----------------------------------------------------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `GET /queues` · `GET /queues/summary`                                         | `ListQueues` · `getQueuesSummary()` (summary is a **bare JSON array** of `{ name, paused, counts: { waiting, prioritized, delayed, active, completed, failed } }`, no `ok` wrapper, `httpRouteQueues.ts:35-37`) |
| `POST /queues/:queue/jobs`                                                    | `PUSH`                                                                                                                                                                                                          |
| `GET /queues/:queue/jobs` (`timeout`, `minWaitMs`, `minWaiting`, `tags`, `workerName`) | `PULL` (long-poll; optional `workerName` stamps `job.processedBy`) |
| `POST /queues/:queue/jobs/bulk`                                               | `PUSHB`                                                                                                                                                                                                         |
| `POST /queues/:queue/jobs/pull-batch` (`count`, `timeout?`, `owner?`, `lockTtl?`, `minWaitMs?`, `minWaiting?`, `tags?`, `workerName?`) | `PULLB` (optional `workerName` stamps `job.processedBy`) |
| `GET /queues/:queue/jobs/list` (`state`/`status`/`states`, `limit`, `offset`, `asc=true\|false`) | `GetJobs` (default `asc=true`, invalid `asc` returns `400`) |
| `GET /queues/:queue/workers`                                                  | local `workerManager.getForQueue` for memory/SQLite; durable filtered registry for PostgreSQL                                                                                                                   |
| `GET /queues/:queue/counts` · `/count` · `/priority-counts` · `/paused`       | `GetJobCounts` · `Count` · `GetCountsPerPriority` · `IsPaused`                                                                                                                                                  |
| `POST /queues/:queue/pause` · `/resume` · `/drain` · `/obliterate`            | `Pause` · `Resume` · `Drain` · `Obliterate`                                                                                                                                                                     |
| `POST /queues/:queue/clean`                                                   | `Clean`                                                                                                                                                                                                         |
| `POST /queues/:queue/promote-jobs` · `/retry-completed`                       | `PromoteJobs` · `RetryCompleted`                                                                                                                                                                                |

Queue config / DLQ / limits (`routeQueueConfigRoutes`, `httpRouteQueueConfig.ts:21`):

| Method · Path                                  | Command / action                                                         |
| ---------------------------------------------- | ------------------------------------------------------------------------ |
| `GET /queues/:queue/dlq/stats`                 | `getDlqStats`                                                            |
| `GET /queues/:queue/dlq?limit&offset`          | `getDlqEntries` (paginated slice)                                        |
| `POST /queues/:queue/dlq/retry` · `/dlq/purge` | `RetryDlq` · `PurgeDlq`                                                  |
| `PUT/DELETE /queues/:queue/rate-limit`         | `RateLimit` · `RateLimitClear`                                           |
| `PUT/DELETE /queues/:queue/concurrency`        | `SetConcurrency` (accepts `concurrency` or `limit`) · `ClearConcurrency` |
| `GET/PUT /queues/:queue/stall-config`          | `GetStallConfig` · `SetStallConfig`                                      |
| `GET/PUT /queues/:queue/dlq-config`            | `GetDlqConfig` · `SetDlqConfig`                                          |

Resources (`routeResourceRoutes`, `httpRouteResources.ts:21`):

| Method · Path                                                             | Command                                                               |
| ------------------------------------------------------------------------- | --------------------------------------------------------------------- |
| `GET/POST /crons`, `GET/DELETE /crons/:name`                              | `CronList` · `Cron` · `CronGet` · `CronDelete`                        |
| `GET/POST /webhooks`, `DELETE /webhooks/:id`, `PUT /webhooks/:id/enabled` | `ListWebhooks` · `AddWebhook` · `RemoveWebhook` · `SetWebhookEnabled` |
| `GET/POST /workers`, `DELETE /workers/:id`, `POST /workers/:id/heartbeat` | `ListWorkers` · `RegisterWorker` · `UnregisterWorker` · `Heartbeat`   |
| `GET /ping` · `GET /storage`                                              | `Ping` · `StorageStatus`                                              |

### Streaming endpoints

- `GET /events` and `GET /events/queues/:queue`: SSE stream; optional `Last-Event-ID` header for replay (`http.ts:162-170`).
- `GET /ws` and `GET /ws/queues/:queue`: WebSocket upgrade (`http.ts:139-159`).

Both `WsHandler` (`wsHandler.ts`) and `SseHandler` (`sseHandler.ts`) delegate
their periodic broadcast intervals to `LazyBroadcastTimers`
(`src/infrastructure/server/ws/broadcastTimers.ts`), arming intervals and
`QueueCountsScheduler` lazily on first client connect and disarming all timers
whenever the last client disconnects or is pruned. When at least one client is
connected, they broadcast three periodic snapshot events built by
`ws/snapshots.ts:13-90`:
`stats:snapshot` every 5 s, `health:status` every 10 s, and `storage:status`
every 30 s (in addition to `queue:counts` coalesced on a 10 ms window and the
30 s SSE `:heartbeat` comment). The periodic `stats:snapshot` payload is
synchronous and process-local for memory/SQLite. PostgreSQL awaits its durable
worker and cron registries, so the snapshot and `GET /dashboard` expose
namespace-wide registrations. If either durable read fails, that interval is
skipped rather than publishing a stale local substitute. `health:status`
snapshots use the same disk-full-or-error degraded predicate as `/health` and
`/ready`.

### WebSocket protocol

Frame format (server → client): `{ event, ts, data }` (`wsHandler.ts:138-152`, `181`). Client commands over the socket:

- `{ cmd: "Subscribe", events: [...] }` / `{ cmd: "Unsubscribe", events: [...] }`: managed in `onMessage` before typed parsing (`wsHandler.ts:221-234`). Patterns validated against `VALID_WS_PATTERNS` (`ws/constants.ts:20-127`): exact names, prefix wildcards (`job:*`, `queue:*`, …), or `*`.
- Any other JSON is parsed as a normal `Command` and routed through `handleCommand`; an `Auth` command that succeeds flips `ws.data.authenticated` (`wsHandler.ts:236-249`).

## Data Models

See [data-model](../data-model.md) for full definitions. Key shapes here:

- `HandlerContext` (`types.ts:8`): `{ queueManager, authTokens: Set<string>, authenticated: boolean, clientId?, signal? }`. For HTTP, `clientId` is intentionally absent (stateless; `http.ts:202-211`). For WS, `clientId = ws.data.id`. Both carry `signal` and `drainSignal`, the server's drain signal (see `beginDrain()`), and `connectionSignal`: HTTP `AbortSignal.any([req.signal, stop])`, WS `ws.data.connectionSignal` (`AbortSignal.any([ws.data.closed, stop])`, built at upgrade). `WsData` (`types/ws.ts`) gains the optional `closed` controller and `connectionSignal`.
- `WsData` (`types/ws.ts:1-10`): `{ id, authenticated, queueFilter: string | null, subscriptions: Set<string> | null, closed?, connectionSignal? }`. `subscriptions === null` = legacy mode (receives every job event in the raw `JobEvent` shape).
- `SseClient` (`types/sse.ts:1-5`): `{ id, controller, queueFilter }`. `BufferedSseEvent` (`types/sse.ts:7-12`): `{ id, event, data, queue }` in the replay ring buffer.
- `JobEvent` (from `domain/types/queue`) is the input to both `broadcast` methods; `WS_EVENT_MAP` (`ws/constants.ts:5-18`) renames legacy `eventType`s (`pushed`→`job:pushed`, `pulled`→`job:active`, `drained`→`queue:drained`, …), defaulting unknown types to `job:<eventType>`.

## Business Logic / Control Flow

`fetch(req, server)` request pipeline (`http.ts`), short-circuiting in this order:

1. `OPTIONS` → `corsResponse` preflight.
2. Unauthenticated liveness: `/health`, `/healthz`, `/live`, `/ready`. These skip both auth and rate limiting.
3. Rate limiting: `resolveClientIp(req, server, trustProxy)` derives the key from `server.requestIP(req)` by default (proxy headers `X-Forwarded-For`/`X-Real-IP` honored only when `trustProxy: true` or `TRUST_PROXY=true`, truncated to 128 chars); if `getRateLimiter().isAllowed(ip)` is false → emit `ratelimit:hit`, return `429` with CORS.
4. Debug endpoints `POST /gc`, `GET /heapstats` → rate-limited, then `checkAuth` (emitting `auth:failed` on 401), then run.
5. `/ws*` → auth, `wsHandler.canAccept()` (else `503`), then `server.upgrade(...)`. `WsHandler` receives `requireAuth = authTokens.size > 0` so unauthenticated sockets cannot subscribe or receive broadcasts, and enforces per-socket rate limiting, 256-char `reqId` cap, and safe JSON serialization.
6. `/events*` → auth, build SSE response via `sseHandler.createResponse(queueFilter, corsOrigin, lastEventId)`, and disable Bun's per-request idle timeout (`server.timeout?.(req, 0)`) on `200` stream responses (`http.ts:170`).
7. `/prometheus` → conditional auth, return `text/plain; version=0.0.4`.
8. General `checkAuth` for everything else; failure emits `auth:failed`.
9. `routeHttpRequest`: stats/metrics/dashboard, then cascade through `routeJobRoutes` → `routeQueueRoutes` → `routeQueueConfigRoutes` → `routeResourceRoutes`, each returning a `Response` or `null` (no match). When a routed `200` response has `Content-Type: text/event-stream*` (such as `GET /jobs/:id/stream` in `jobStreamSse.ts`), `http.ts:212-214` calls `server.timeout?.(req, 0)` so long-lived job streams are exempt from the listener idle timeout, and `handleJobStreamHttpGet` (`jobStreamSse.ts:259-261`) immediately enqueues `:connected\n\n` in `ReadableStream.start()` whenever no initial snapshot chunks or terminal `done` frame are queued (`!doneQueued && lastSentSeq === afterSeq`) so HTTP `200` headers flush immediately before the first chunk. Fallthrough → `404`. Malformed percent-encoding (`URIError` from `decodeURIComponent`) returns `400 { ok: false, error: 'Malformed URL encoding' }` with CORS; any other thrown error returns `500` JSON with sanitized error text.
10. `createHttpListener` (`httpListener.ts`) configures `idleTimeout: 120` across all three `Bun.serve` listener modes (plain TCP, TLS, and Unix socket) and caps HTTP request bodies at `MAX_HTTP_BODY_BYTES = 16 MiB`. Both HTTP and WS `HandlerContext.signal` combine `drainController.signal` with `connectionSignal` (`req.signal` / `ws.data.connectionSignal`), so client disconnect immediately aborts parked `PULL`/`PULLB` long-polls and releases any raced job.

Every JSON POST/PUT route parses its body through `parseJsonBody(req, cors, allowEmpty)` (`httpEndpoints.ts`), which rejects non-object JSON payloads (`null`, primitives, arrays) with `400` and preserves empty-body `{}` only on optional-body routes (`allowEmpty = true`). `POST /workers/:id/heartbeat` returns `400` when command validation rejects invalid fields.

Auth (`checkAuth`, `httpAuth.ts`): no-op when `authTokens` is empty; otherwise extracts the `Authorization: Bearer <token>` header (a missing header reads as `''`) and compares against every configured token with `constantTimeEqual` (timing-safe). `validateAuthToken` (`httpAuth.ts`) never accepts a blank presented token and skips a blank configured one (`isBlankToken`, `src/config/auth.ts`), so an empty token cannot authenticate an anonymous request even if one reached the set. The `Auth` command used by TCP and WebSocket clients (`handleAuth`, `handler.ts`) applies the same rule to its `token`, which must also be a string.

Event fan-out is wired once in `createHttpServer` (`http.ts:59-72`): `queueManager.subscribe` forwards each `JobEvent` to both `wsHandler.broadcast` and `sseHandler.broadcast`; `setDashboardEmit` routes non-job events (worker/queue/dlq/cron/…) to both handlers' `emitEvent`. Periodic broadcasters are started for both channels.

SSE broadcast (`sseHandler.broadcast`): assigns a monotonic `id`, maps and serializes the event, buffers it in the replay ring, writes to matching clients, and schedules the affected queue for a count refresh. `QueueCountsScheduler` deduplicates queue names for 10 ms and obtains all pending counts with one batch aggregation before emitting `queue:counts`. `createResponse` registers the client, sends the retry/connected frames, and replays buffered events newer than `Last-Event-ID`. Stream cancellation deletes the client and releases its jobs/workers.

WS broadcast (`wsHandler.broadcast`): for each client, skips on `queueFilter` mismatch; legacy clients (`subscriptions === null`) get the raw `JobEvent` JSON, subscribed clients get `{ event, ts, data }` only if the event matches a subscribed pattern. It then schedules the same coalesced batch `queue:counts` refresh used by SSE. Scheduler timers are cancelled when broadcasts stop. Sends go through `safeSend`.

## Concurrency & Locking

The HTTP layer holds no shard locks itself; all locking happens inside `handleCommand`/`QueueManager` (see [Concurrency & Locking](./concurrency-and-locking.md)). Relevant connection-lifecycle behavior:

- **Stateless HTTP, no job ownership**: HTTP requests carry no `clientId`, so jobs pulled over REST are not tracked to a connection; orphaned/in-flight jobs are recovered only by stall detection (`http.ts:202-211`, see [Background Tasks](./background-tasks.md)).
- **WS/SSE own their pulled jobs**: on WS `close` (`http.ts:249-264`) and SSE stream `cancel` (`sseHandler.ts:258-264`), the handler calls `unregisterWorkersByClientId(clientId)` and `releaseClientJobs(clientId)` so jobs leased through that persistent connection are returned to the queue. WS additionally calls `getRateLimiter().removeClient(clientId)`.
- **WS idle/keepalive**: Bun auto-pings with a `120s` idle timeout and `maxPayloadLength` of 1 MiB (`http.ts:221-226`). SSE sends a `:heartbeat` comment every 30 s and prunes clients that error on write (`sseHandler.ts:118-136`).

## Edge Cases & Failure Modes

- **0-client early return** (perf invariant): both transport broadcast and typed-emit paths return immediately with no clients. With clients present, queue counts are batch-aggregated after a 10 ms coalescing window, so an event burst pays one shared O(total live jobs) pass rather than one queue/global scan per event.
- **Connection limits**: SSE caps at `MAX_SSE_CLIENTS = 1000` → `503 "Too many SSE connections"` (`sseHandler.ts:233-236`, `sse/constants.ts:2`); WS caps at `MAX_WS_CLIENTS = 1000` via `canAccept()` → `503` (`wsHandler.ts:48-50`, `http.ts:139-159`). WS upgrade failure → `400`.
- **WS backpressure & reply safety**: `safeSend` (`wsHandler.ts:53-65`) checks `ws.getBufferedAmount()`; above `WS_BACKPRESSURE_BYTES` (1 MiB) it increments `droppedMessages` and _skips_ the message (treats the client as alive but slow, does not disconnect). A `send` throw marks the client dead and removes it. Direct command replies in `onMessage` and `ws/subscriptions.ts` also guard `ws.send()` (and `http.ts` catches `onMessage` rejections) so disconnect races during async commands never escalate to `unhandledRejection`.
- **SSE backpressure & replay bounds**: SSE streams use `ByteLengthQueuingStrategy({ highWaterMark: SSE_MAX_BACKPRESSURE_BYTES })` (1 MiB, matching WS); `enqueueChunk` checks `controller.desiredSize < 0` and skips broadcast chunks while incrementing `droppedMessages` (and `replaySseEvents` stops replaying above the ceiling) instead of growing stream queues without bound. `sendHeartbeat` probes backpressured clients with a zero-byte `SSE_EMPTY_CHUNK` so closed backpressured streams are pruned without adding buffered bytes or inflating `droppedMessages`. Ring buffer holds the last `SSE_EVENT_BUFFER_SIZE = 1000` events; reconnects requesting older IDs silently miss the gap. Heartbeat = `SSE_HEARTBEAT_MS = 30000` ms, advertised `retry: 3000` ms (`SSE_RETRY_MS`).
- **Body parsing**: routes using `parseJsonBody` treat empty body as `{}` (backward compat for optional-body routes); malformed JSON → `400 "Invalid JSON body"`. Routes using `req.json()` directly (PUSH, bulk, cron/webhook/worker create) also catch and return `400`. Worker heartbeat tolerates a missing/invalid body (`httpRouteResources.ts:189`).
- **Query numbers read as 2.9.10 read them**: `GET /queues/:queue/jobs?timeout=` and `GET /queues/:queue/jobs/list?limit=&offset=` use `parseInt` (`http-routes/queueJobs.ts`): `5000ms` is 5000, `1e3` is 1, `10.0` is 10. The pull route always answers `200`; an invalid wait is reported by the PULL handler as `ok: false` (`timeout must be at most 60000`, `timeout must be at least 0`, `timeout must be a finite number` for an empty or non-numeric value). A 2.9.11 candidate answered `400` to these forms; that was reverted because working callers depended on the 2.9.10 results.
- **Push forwards a fixed field set**: `POST /queues/:queue/jobs` forwards `name`, `data`, `priority`, `delay`, `maxAttempts` (or its `attempts` alias), `backoff`, `timeout`, `jobId`, `removeOnComplete`, `removeOnFail`, `durable`, `ttl`, `uniqueKey`, `groupId`, `dependsOn`, `tags`, `lifo` and `repeat`, exactly as on 2.9.10, and ignores every other key. Forwarding every PUSH option (as a candidate did) made bodies that worked fail (an ISO `timestamp`, `stallTimeout: "30000"`, `groupMaxSize: 0`) and changed the meaning of others (`timestamp: 1000` became the creation time, `parentId` was stored). `POST /queues/:queue/jobs/bulk` forwards whole PUSHB jobs, every option included. Forwarded fields follow the PUSH rules. See [Job Options Validation](./job-options-validation.md).
- **State-filter aliasing (#95)**: `GET /queues/:queue/jobs/list` reads `state`, `status`, and `states`, each repeatable and comma-separated; previously only `state` was honored, so `?status=failed` silently returned the whole queue (`http-routes/queueJobs.ts:103-120`).
- **Paused-queue count consistency (#92)**: `dashboardQueueDetailEndpoint` runs `pausedView` so a paused queue reports ready jobs under `paused` (not `waiting`/`prioritized`), matching the per-state job lists (`httpDashboardEndpoints.ts:174-188`).
- **DLQ pagination robustness**: non-numeric `limit`/`offset` are ignored rather than producing an empty slice (`httpRouteQueueConfig.ts:44`).
- **Dashboard truncation**: workers and crons lists are capped at 100 items with a `truncated` flag (`httpDashboardEndpoints.ts:85-133`).
- **Storage diagnostic redaction**: non-disk storage failures remain visible as
  degraded state but their SQLSTATE/constraint/host/driver detail is replaced by
  `Internal server error` in health, readiness, dashboard, and command
  responses. SQLite disk-full keeps its existing actionable message.
- **Kubernetes `SIGTERM` drain readiness & settlement rate-limit exemption** (`httpEndpoints.ts`, `http.ts`, `wsHandler.ts`, `ws/constants.ts`): once `beginDrain()` starts, `readinessEndpoint()` returns `503 { ok: false, ready: false, draining: true }` even for probes arriving over existing HTTP/1.1 keep-alive connections so Kubernetes removes the draining pod from Endpoints immediately. Authenticated HTTP settlement routes (`POST /jobs/:id/ack`, `/fail`, `/heartbeat`, `/extend-lock`, `POST /jobs/ack-batch`, `/extend-locks`, `/heartbeat-batch`, `POST /workers/:id/heartbeat`) and authenticated WebSocket settlement commands (`ACK`, `ACKB`, `FAIL`, `JobHeartbeat`, `JobHeartbeatB`, `ExtendLock`, `ExtendLocks`, `MoveToWait`, `Heartbeat`, `UnregisterWorker`) bypass `ProtocolRateLimiter` so kube-proxy SNAT shared-IP bursts never drop ACKs or heartbeats and cause false stalls (`test/repro-k8s-drain-events-gc-ratelimit.test.ts`). Non-object JSON and unauthenticated WebSocket frames remain rate-limited before decoding/parsing.
- **CORS injection on out-of-pipeline responses**: `withCors` (`http.ts:80-86`) adds `Access-Control-Allow-Origin` to health/ready/prometheus/debug responses only if not already set, never overwriting (audit #16–20).
- **CORS default gotcha**: `HttpServerConfig.corsOrigins` defaults to `['*']` inside `createHttpServer` (`http.ts:50`), but the server entrypoint always passes the env-resolved array, which defaults to `[]` when `CORS_ALLOW_ORIGIN` is unset (`config/resolve.ts:165`). With `[]`, `getCorsOrigin()` yields an empty `Access-Control-Allow-Origin` string rather than `*`. See [Security: TLS, Auth, CORS](./security-tls-auth.md).
- **Empty auth tokens**: tokens must be non-empty. An empty or whitespace-only
  `auth.tokens` entry stops startup (`auth.tokens[0] must not be empty or
  whitespace-only (got "")`), and so does an `AUTH_TOKENS` value that yields no
  token (`,`, ` `); `AUTH_TOKENS` entries are trimmed and stray commas ignored. An
  empty token used to match the `''` a request without `Authorization` presents,
  so every anonymous request was authenticated. The check above refuses blank
  tokens as a second line of defense. See [Configuration](./configuration.md).
- **Metrics auth asymmetry**: `/metrics` and `/stats` always require auth (when
  tokens are set) because they run after the general `checkAuth`;
  `/prometheus` requires auth only if `requireAuthForMetrics`
  (`METRICS_AUTH=true`). When required but no token is configured it returns
  503, preventing a configuration mistake from making metrics public.
  `/health*` and `/ready` never require auth.
- **TLS fail-fast**: `readTlsMaterial(config.tls)` runs before binding so bad cert/key paths abort startup rather than serving plaintext (`createHttpListener`).
- **Replaceable TLS listener** (`httpListener.ts`): on a port, the TLS `Bun.serve` binds with `reusePort: true`, after a plain exclusive `Bun.serve` probe on a configured port other than `0` (a busy port still fails with `Failed to start server. Is port <port> in use?`). `prepareTlsReload(material)` binds a second `Bun.serve` on the bound port with the same `fetch`/`websocket` handlers; `commit` serves it and stops the old one gracefully (`stop()`: its in-flight requests, SSE streams and WebSockets keep being served), `abort` stops the new one. On a Unix socket (`HTTP_SOCKET_PATH`), which cannot be shared, prepare stops the old server first (`stop()` unlinks the path at once), binds the path with the new pair, and on a bind failure rebinds the previous bytes and rethrows (`TlsReloadDegradedError` when that rebind fails too); `abort` stops the new server and rebinds the previous bytes. After every such bind the socket file gets back the mode, and when permitted the owner and group, it had before the reload (`statSync` before the stop, then `chownSync` and `chmodSync`), so permissions set after startup survive; for the synchronous instant in between, the new file has the umask default mode. An owner/group the process may not set (`EPERM`) is kept as created and logged (`HTTP unix socket owner not restored after a TLS reload`, naming the path and the uid/gid). The restore is strict for the new pair (a failure fails the bind and rolls back) and best-effort for the rollback rebind (a failure is logged as `HTTP unix socket permissions not restored after a TLS reload rollback` and the previous listener stays up). `beginDrain()` and `stop()` refuse any later prepare. Plain HTTP binds exactly as before. See [Security: TLS, Auth, CORS](./security-tls-auth.md).

## Configuration

Resolved in `config/resolve.ts` (config file > env > default) and passed into `HttpServerConfig`:

| Env var                                                                      | Field                   | Default                                                           |
| ---------------------------------------------------------------------------- | ----------------------- | ----------------------------------------------------------------- |
| `HTTP_PORT`                                                                  | `port`                  | `6790`                                                            |
| `HOST`                                                                       | `hostname`              | `0.0.0.0`                                                         |
| `HTTP_SOCKET_PATH`                                                           | `socketPath`            | unset (overrides host/port → Unix socket bind, `httpListener.ts`) |
| `AUTH_TOKENS` (comma-sep, trimmed, non-empty)                                | `authTokens`            | `[]` (auth disabled)                                              |
| `CORS_ALLOW_ORIGIN` (comma-sep)                                              | `corsOrigins`           | `[]` (see CORS gotcha above)                                      |
| `METRICS_AUTH`                                                               | `requireAuthForMetrics` | `false`                                                           |
| `TLS_CERT_FILE` + `TLS_KEY_FILE`                                             | `tls`                   | unset (both required together)                                    |
| `RATE_LIMIT_WINDOW_MS` / `RATE_LIMIT_MAX_REQUESTS` / `RATE_LIMIT_CLEANUP_MS` | rate limiter            | `60000` / `10000` / `60000` (`rateLimiter.ts`)                    |

`createHttpServer` reads `rateLimiterEnvConfig()` before it subscribes or binds, so a
rejected `RATE_LIMIT_*` value fails server creation instead of every request;
window 0 disables limiting, while compatible fallbacks warn for negative windows
(disabled), unreadable request limits (unlimited), and 0/negative/unreadable cleanup periods
(default sweep). The standalone server
reports errors even earlier, from
`resolveServerConfig`, before the banner. See
[Rate Limiting & Concurrency](./rate-limiting-and-concurrency.md#configuration)
for the complete input rules.

WS/SSE tuning constants are compile-time, not env-configurable: SSE `MAX_SSE_CLIENTS = 1000`, `SSE_HEARTBEAT_MS = 30000`, `SSE_RETRY_MS = 3000`, `SSE_EVENT_BUFFER_SIZE = 1000`, `SSE_MAX_BACKPRESSURE_BYTES = 1048576`; WS `MAX_WS_CLIENTS = 1000`, `WS_BACKPRESSURE_BYTES = 1048576`, idle `120s`, `maxPayloadLength = 1 MiB`. Periodic broadcasts run at fixed intervals on both channels: `stats:snapshot` every 5 s, `health:status` every 10 s, and `storage:status` every 30 s.

## Related Docs

- [TCP Server Command Handlers](./tcp-server-handlers.md): the shared `handleCommand` dispatcher.
- [TCP Wire Protocol & Framing](./tcp-protocol.md): `parseCommand`/`serializeResponse` reused on the WS path.
- [Security: TLS, Auth, CORS](./security-tls-auth.md): auth, CORS, and TLS termination details.
- [Stats, Metrics & Monitoring](./stats-and-monitoring.md): Prometheus/JSON metrics sources.
- [Webhooks, Events & Job Logs](./webhooks-and-events.md): the event bus feeding SSE/WS.
- [Rate Limiting & Concurrency Control](./rate-limiting-and-concurrency.md): per-queue limits set via these routes.
- [Configuration & Entrypoint](./configuration.md): `resolveServerConfig` and `bootstrap`.
- [architecture](../architecture.md) · [data-model](../data-model.md)
