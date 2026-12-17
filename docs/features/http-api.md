# HTTP / REST / SSE / WebSocket API

> **Category:** Transport · **Source:** `src/infrastructure/server/{http,httpListener,httpAuth,httpSecurity,httpResponse,httpRouter,httpHealth,httpEndpoints,httpDashboardEndpoints,httpRouteJobs,httpRouteQueues,httpRouteQueueConfig,httpRouteResources,sseHandler,jobStreamSse,wsHandler}.ts`, `src/infrastructure/server/ws/`

## Purpose & Scope

HTTP/REST, Server-Sent Events (`/events`, `/jobs/:id/stream`), and WebSocket (`/ws`) transport built on `Bun.serve` (default `:6790` or `HTTP_SOCKET_PATH`). Translates REST/WS requests into the same `Command` objects handled by [TCP Server Handlers](./tcp-server-handlers.md) via `handleCommand`, plus health/liveness/readiness probes, Prometheus/JSON metrics, and dashboard aggregation.

Delegated: queue mutations ([Core Queue Engine](./core-queue-engine.md)), TLS/auth/CORS primitives ([Security](./security-tls-auth.md)), rate limiter ([Rate Limiting](./rate-limiting-and-concurrency.md)), and Prometheus exposition ([Stats & Monitoring](./stats-and-monitoring.md)).

## Route Surface

- **Probes & observability (no auth on `/health*`/`/live`/`/ready`; conditional auth on `/prometheus`; bearer auth on others):**
  - `OPTIONS *` (CORS preflight), `GET /healthz`, `/live` (`200 "OK"`), `GET /ready` (`503` on storage error or draining `{ draining: true }`), `GET /health` (`503` degraded, 500 ms single-flight durable fallback on PG), `GET /prometheus`, `GET /stats`, `GET /metrics`, `POST /gc`, `GET /heapstats`, `GET /dashboard`, `GET /dashboard/queues?limit&offset` (1..500), `GET /dashboard/queues/:queue?includeJobs=true` (`pausedView`-adjusted; workers/crons capped at 100 with `truncated`).
- **Jobs (`httpRouteJobs.ts`):** `POST /jobs/{ack-batch,extend-locks,heartbeat-batch}`, `GET /jobs/custom/:customId`, `GET|DELETE /jobs/:id` (`DELETE` returns `200` with `ok: true/false`), `POST /jobs/:id/{ack,fail,promote,progress,discard,move-to-delayed,heartbeat,wait,extend-lock,move-to-wait,stream}`, `PUT /jobs/:id/{data,priority,delay}`, `GET /jobs/:id/{state,result,progress,children}`, `GET|POST|DELETE /jobs/:id/logs`, `GET /jobs/:id/stream` (SSE live stream with `X-Accel-Buffering: no`, `Last-Event-ID`/`?afterSeq=`, immediate `:connected\n\n` header flush, terminal `event: done`, or `?mode=json`).
- **Queues (`httpRouteQueues.ts`, `httpRouteQueueConfig.ts`):** `GET /queues`, `GET /queues/summary` (bare JSON array), `POST /queues/:queue/jobs` (fixed 19-field allowlist), `POST /queues/:queue/jobs/bulk` (full `PUSHB`), `GET /queues/:queue/jobs` (`PULL`: `timeout`, `minWaitMs`, `minWaiting`, `tags`, `workerName`), `POST /queues/:queue/jobs/pull-batch` (`PULLB`), `GET /queues/:queue/jobs/list` (`state`/`status`/`states`, `limit`, `offset`, `asc=true|false`), `GET /queues/:queue/{workers,counts,count,priority-counts,paused}`, `POST /queues/:queue/{pause,resume,drain,obliterate,clean,promote-jobs,retry-completed}`, `GET /queues/:queue/dlq{/stats,}`, `POST /queues/:queue/dlq/{retry,purge}`, `PUT|DELETE /queues/:queue/{rate-limit,concurrency}`, `GET|PUT /queues/:queue/{stall-config,dlq-config}`.
- **Resources & streaming (`httpRouteResources.ts`, `http.ts`):** `GET|POST /crons`, `GET|DELETE /crons/:name`, `GET|POST /webhooks`, `DELETE /webhooks/:id`, `PUT /webhooks/:id/enabled`, `GET|POST /workers`, `DELETE /workers/:id`, `POST /workers/:id/heartbeat`, `GET /ping`, `GET /storage`, `GET /events{/queues/:queue,}`, `GET /ws{/queues/:queue,}`.

## Request Pipeline, Streaming & Drain

1. **Pipeline order:** `OPTIONS` -> `checkBrowserOrigin` (`403` on untrusted cross-origin `/ws` upgrades and `POST`/`PUT`/`PATCH`/`DELETE` requests) -> unauthenticated `/health*`/`/live`/`/ready` -> `ProtocolRateLimiter` keyed by `server.requestIP(req)` (or rightmost `TRUST_PROXY_HOPS` `X-Forwarded-For` entry / `X-Real-IP` only when `trustProxy`/`TRUST_PROXY=true`) -> `/gc`/`/heapstats` (auth) -> `/ws*` (auth + `MAX_WS_CLIENTS`) -> `/events*` (auth + `server.timeout(req, 0)`) -> `/prometheus` (conditional auth, `503` if required without tokens) -> general `checkAuth` -> REST router (`parseJsonBody` enforces `checkJsonContentType` returning `415` on form/multipart or browser non-JSON bodies; sets `server.timeout(req, 0)` on `text/event-stream` responses; `URIError` -> `400`; non-object JSON -> `400`; `MAX_HTTP_BODY_BYTES = 16 MiB`; `idleTimeout = 120 s`; `applyCorsHeaders` reflects only exact matched origins with `Vary: Origin`).
2. **Settlement rate-limit exemption:** authenticated HTTP settlement routes (`/jobs/:id/{ack,fail,heartbeat,extend-lock}`, batch variants, `/workers/:id/heartbeat`) and authenticated WS settlement commands bypass `ProtocolRateLimiter` so shared kube-proxy SNAT IPs never drop heartbeats or ACKs.
3. **WS & SSE lifecycle (`wsHandler.ts`, `sseHandler.ts`, `ws/broadcastTimers.ts`):**
   - `LazyBroadcastTimers` arms periodic snapshots (`stats:snapshot` 5 s, `health:status` 10 s, `storage:status` 30 s, plus 10 ms coalesced `QueueCountsScheduler` and 30 s SSE `:heartbeat`) only while at least one client is connected (zero-client early return). On PG, `stats:snapshot` awaits durable worker/cron registries.
   - Caps: `MAX_SSE_CLIENTS = 1000`, `MAX_WS_CLIENTS = 1000` (`503` above), `WS_BACKPRESSURE_BYTES = SSE_MAX_BACKPRESSURE_BYTES = 1 MiB` (drops broadcast chunks on slow clients rather than OOMing; SSE probes dead backpressured clients with zero-byte chunks; SSE replay ring holds `1000` events).
   - WS accepts `{ cmd: "Subscribe" | "Unsubscribe", events: [...] }` (`VALID_WS_PATTERNS`) or any `Command` JSON; unauthenticated sockets cannot subscribe or receive broadcasts when `authTokens` are set.
   - Stateless HTTP carries no `clientId` (pulls rely on stall detection); WS close and SSE cancel call `unregisterWorkersByClientId` and `releaseClientJobs`.
4. **Graceful drain & TLS reload:** `beginDrain()` stops accepting new HTTP connections, switches `/ready` to `503 { draining: true }`, and aborts `drainSignal` (holding drained long-polls until timeout/disconnect while letting open WS workers finish `ACK`/`FAIL`). `prepareTlsReload` uses `reusePort: true` on IP ports (exclusive probe on non-zero ports) or stops/rebinds Unix sockets while restoring `statSync` mode/owner (`chmodSync`/`chownSync`; see [Security](./security-tls-auth.md)).

## Configuration

Resolved via [Configuration](./configuration.md) (`HTTP_PORT` `6790`, `HOST` `0.0.0.0`, `HTTP_SOCKET_PATH`, `AUTH_TOKENS`, `CORS_ALLOW_ORIGIN` — note standalone bootstrap defaults to `[]`, whereas direct `createHttpServer` defaults to `['*']`, `METRICS_AUTH` `false`, `TRUST_PROXY` `false`, `TRUST_PROXY_HOPS` `1`, `TLS_CERT_FILE`/`TLS_KEY_FILE`, and [Rate Limiting Configuration](./rate-limiting-and-concurrency.md#configuration)).

## Related Docs

- [TCP Server Handlers](./tcp-server-handlers.md) · [Security](./security-tls-auth.md) · [Stats & Monitoring](./stats-and-monitoring.md)
- [Webhooks & Events](./webhooks-and-events.md) · [Rate Limiting & Concurrency](./rate-limiting-and-concurrency.md) · [Configuration](./configuration.md)
