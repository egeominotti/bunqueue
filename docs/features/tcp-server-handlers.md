# TCP Server Command Handlers

> **Category:** Transport · **Source:** `src/infrastructure/server/{handler,errors,handlerRoutes,bootstrap,shutdownCoordinator}.ts`, `src/infrastructure/server/handlers/`, `src/infrastructure/server/tcp/{connections,eventSubscriptions,eventFanout,eventSubscriberIndex,storageGuard}.ts`

## Purpose & Scope

Request-handling and server-bootstrap layer: takes each decoded `Command` from the TCP transport, enforces per-connection authentication, dispatches through ten ordered category routers to thin validation/adaptation handlers on `QueueManager` (or async `PostgresQueueManager`), and returns a `reqId`-correlated `Response`. `bootstrap.ts` wires storage, TCP/HTTP servers, S3 backup (SQLite only), Cloud agent, signals, and graceful shutdown for both `bunqueue` and `bunqueue start`.

Delegated: wire framing and pipelining semaphore ([TCP Protocol](./tcp-protocol.md)), queue mutations/locks ([Core Queue Engine](./core-queue-engine.md), [Job Lifecycle](./job-lifecycle.md)), TLS/auth/CORS resolution ([Security](./security-tls-auth.md)), and HTTP routing ([HTTP API](./http-api.md)).

## Dispatch, Routing & Protocol Version

- **`handleCommand(cmd, ctx)` (`handler.ts`):**
  1. `Auth` always bypasses the auth gate (`constantTimeEqual` across `ctx.authTokens`; sets monotonic `ctx.authenticated = true`, or emits `auth:failed` + `'Invalid token'`).
  2. If `ctx.authTokens.size > 0 && !ctx.authenticated`, returns `error('Not authenticated')` (`ctx.authenticated` is pre-set `true` when no tokens are configured; `ConnectionState.authenticated` is vestigial).
  3. Runs category routers in order: **core -> query -> management -> queue-control -> dlq -> rate-limit/groups -> config -> cron -> monitoring -> dashboard** (full 107-command wire list in [Protocol](../protocol.md) and [Data Model](../data-model.md)). Unmatched commands return `Unknown command: <cmd>`.
  4. `SubscribeEvents`, `UnsubscribeEvents`, `SubscribeJobStream`, and `UnsubscribeJobStream` are intercepted in `tcp.ts` before `handleCommand` (still subject to rate limiting, semaphore, and auth) to mutate socket-owned subscriptions backed by `EventSubscriberIndex` (`O(subscribers of queue)`, optional `eventTypes` filter 1–32 names of 1–64 chars).
  5. Every thrown error passes through `sanitizeServerError` (`errors.ts`): storage SQLSTATE/driver/constraint/connection internals become `'Internal server error'`, while domain validation/lifecycle errors and exact-match PostgreSQL operation-gate backpressure/shutdown errors (`'PostgreSQL operation queue is saturated'`, `'PostgreSQL queue manager is shutting down'`, without SQLSTATE/driver error metadata) remain actionable. `clientStorageStatus` applies the same redaction to health/dashboard/MCP/Cloud payloads while preserving SQLite `diskFull` diagnostics.
- **`Hello`:** reports `PROTOCOL_VERSION = 3` and `SUPPORTED_CAPABILITIES = ['pipelining', 'separate-job-name']`.

## Handler Contracts

- **Admission & batching (`core.ts`, `flow.ts`, `pull.ts`):**
  - `PUSH` / `PUSHB`: validate queue name (`<= 256` chars, `^[a-zA-Z0-9_\-.:]+$`), JSON data length (`<= 10 MiB` string chars, not bytes), `validateJobOptions` ([Job Options Validation](./job-options-validation.md)), and `dependsOn` existence (same-batch custom IDs allowed; PG performs set-based preflight + in-tx recheck). Memory/SQLite pre-validates parent links and `group.maxSize` atomically before shard mutation. Redacted push errors log `tcpLog.error` with diagnostics.
  - `PUSHF`: validates up to `10_000` jobs, `10 MiB` chars/job, `64 MiB` chars total, strict types, symmetry, acyclicity, and mutually exclusive failure policies; atomic all-or-nothing.
  - `PULL` / `PULLB`: cap `timeout` to `[0, 60_000]` ms and `count` to `[1, 1_000]`; register delivered jobs with `ctx.clientId` unless `PULL` sets `detach: true`.
  - `ACK` / `ACKB` / `FAIL`: `ACKB` requires matching lengths for optional `tokens`/`results`/`removeOnCompletes`; `FAIL` caps `cmd.stack` to 100 strings at the boundary. Only applied transitions unregister client tracking; exact retired timeout/cron generations return `{ applied: false, reason: 'already-finalized' }` (`ignoredIndices` on `ACKB`).
- **Management & queries (`management.ts`, `advanced/`, `groups.ts`, `query.ts`):**
  - `Cancel` (also HTTP `DELETE /jobs/:id`) uses `cancelWithOutcome` (max 3 attempts): replies `Job not found or cannot be cancelled` for `unknown`, or `Job cannot be cancelled: not in queue (current state: <state>)` for active/failed/PG-protected jobs.
  - `WaitJob` caps `timeout` to `[0, 600_000]` ms (default 30 s), subscribes to `Completed` before reading so no completion races subscribe, links `connectionSignal` for disconnect cleanup, and checks `removedResults` ([Core Queue Engine](./core-queue-engine.md#removed-result-retention)) or PostgreSQL durable completion records (`capturedCompletionResult` reads PG completion table so a late event cannot outlive a `Cancel`).
  - `MoveToWait` dispatches by state (`active` -> `moveActiveToWait`, `delayed` -> `promote`, `failed` -> `retryDlq[Durable]`, `waiting`/`prioritized` -> no-op). `SetStallConfig` / `SetDlqConfig` sanitize numeric fields (`sanitizeConfigNumbers`).
  - `GetJobCounts` / `DashboardQueue` apply `pausedView`; `GetJobs` forwards `cmd.asc ?? true`; `IsPaused` prefers PG durable point reads; `DashboardOverview` reads durable PG worker/cron/stats/`bunqueue_brokers` (`cluster` metadata) asynchronously; `AddWebhook` enforces SSRF URL validation and `WEBHOOK_EVENTS` allowlist; `GetChildrenValues`/`GetFailedChildrenValues`/`GetIgnoredChildrenFailures` propagate read errors instead of fabricating empty maps.
  - `Stats` and broker-wide `Metrics` dispatch without `cmd` (`sqliteSizeMb` and `activeConnections` in `handleMetrics` remain `0` placeholders). All 14 group commands live in `handlers/groups.ts`.

## Degraded-Storage Shedding, Signals & Graceful Shutdown

- **PostgreSQL degraded-storage TCP shedding (`tcp/storageGuard.ts`):** when `storageBackend === 'postgres'`, an `.unref()`'d watchdog (`storageHealthPollMs`, default `1_000` ms, `0` disables) sheds open TCP sockets on healthy -> degraded transitions with `abandonJobsOnClose = true` (leaving PG leases intact) and fast-fails storage-dependent commands with `'Storage unavailable'` + `socket.end()` (allowing only `Auth`, `Hello`, `StorageStatus`). SQLite `diskFull` connections are unaffected.
- **Signals (`bootstrap.ts`):** `SIGINT`, `SIGTERM`, `uncaughtException`, and `unhandledRejection` trigger graceful shutdown. `SIGHUP` is installed **only when TLS is configured** (claimed right before bind, reloading TCP then HTTP certs; ignored during startup or after `beginDrain()`); non-TLS processes keep their inherited `SIGHUP` disposition (so `nohup` survives logout).
- **Shutdown order (`shutdownCoordinator.ts`):** stats timer -> **intake stop** (`TcpServer.beginDrain()`, `HttpServer.beginDrain()`, stopping new accepts and aborting `drainSignal`) -> S3 backup stop -> **active-job drain** (polls every 1 s up to `shutdownTimeoutMs`, ending immediately when 0 active jobs remain) -> TCP stop (`closeAll(true)` leaving remaining active jobs for startup recovery) -> HTTP stop -> rate limiter stop -> `server:shutdown` -> Cloud stop -> storage shutdown (bounded, retried once).
- **Drain-time pulls (`handlers/pull.ts`):** open TCP/WS connections still serve `ACK`/`FAIL`/`JobHeartbeat`/`ExtendLock`/`Progress`/`PUSH` during drain. `PULL`/`PULLB` stop claiming jobs; empty pulls with `timeout > 0` hold until their timeout or `connectionSignal` close (`holdEmptyPullWhileDraining`) so workers do not spin at 10 ms cadence during drain.
- **Concurrency:** handlers take no locks (delegated to `QueueManager`) and are stateless/reentrant under the per-connection `Semaphore(50)`.

## Related Docs

- [TCP Protocol](./tcp-protocol.md) · [HTTP API](./http-api.md) · [Configuration](./configuration.md) · [Security](./security-tls-auth.md)
- [Job Lifecycle](./job-lifecycle.md) · [Job Options Validation](./job-options-validation.md) · [Webhooks & Events](./webhooks-and-events.md)
- [Protocol](../protocol.md) · [Data Model](../data-model.md)
