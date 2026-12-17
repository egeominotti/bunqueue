# bunqueue Cloud Dashboard Integration

> **Category:** Integration · **Source:** `src/infrastructure/cloud/{cloudAgent,snapshotCollector,commandHandler,commands,httpSender,wsSender,circuitBreaker,buffer,config,redact,timestamps}.ts`, `src/infrastructure/cloud/{queueAdapter,commands,snapshot,types}/`

## Purpose & Scope

Opt-in outbound telemetry and remote-control agent shipping full instance snapshots (`POST {url}/api/v1/ingest`, zstd-compressed MessagePack) on an adaptive interval and maintaining an authenticated WebSocket (`WS {url}/api/v1/commands`) strictly for whitelisted remote commands and keepalive. When `BUNQUEUE_CLOUD_URL` or `BUNQUEUE_CLOUD_API_KEY` is unset, `loadCloudConfig` returns `null` with zero runtime overhead.

Delegated: queue mutations (`CloudQueueAdapter` -> `LocalCloudQueueAdapter` for memory/SQLite or `PostgresCloudQueueAdapter` for durable PostgreSQL), local metrics ([Stats & Monitoring](./stats-and-monitoring.md)), and injected `ServerHandles` probes (connections, S3 backup trigger, SQLite stats, MCP telemetry).

## Public Interface & Wire Channels

- **`CloudAgent` (`src/infrastructure/cloud/index.ts`):** `create(qm, dataPath?)`, `createFromConfig(qm, config)`, `setServerHandles(handles)`, `start()` (idempotent; factories auto-start), `stop()` (terminal, best-effort 2 s shutdown snapshot with `shutdown: true`), `getInstanceId()`, `getSnapshot()`.
- **HTTP ingest (`POST /api/v1/ingest`):** `Content-Type: application/x-msgpack`, `Content-Encoding: zstd` (level 6), `Authorization: Bearer <apiKey>`, `X-Timestamp`, optional `X-Signature` (hex HMAC-SHA256 over **compressed** bytes via `crypto.subtle`, cached key) and `X-Signature-V2` (hex HMAC-SHA256 over `${timestamp}.` + **compressed** bytes for replay protection), 10 s timeout.
- **WebSocket (`/api/v1/commands`):** handles `ping` -> `pong` (~25 s server keepalive), `handshake_ack`, and `command` (auto-detects zstd magic `28 b5 2f fd` with streaming bounded `16 MiB` decompression via `node:zlib` `createZstdDecompress`, plain msgpack, or JSON; replies zstd-msgpack `{ type: 'command_result', id, success, data?|error? }`). Exponential reconnect `1 s..30 s` + jitter.
- **Whitelisted remote actions (`commands/`):** `queue:{pause,resume,drain,clean,obliterate,promoteAll,retryCompleted,rateLimit,clearRateLimit,concurrency,clearConcurrency,stallConfig,dlqConfig,detail,list}`, `job:{cancel,promote,push,priority,discard,delay,updateData,clearLogs,retry,logs,result,list,get,listAll}`, `dlq:{retry,purge}`, `cron:{upsert,delete}`, `webhook:{add,remove,set-enabled}`, `stats:refresh`, `s3:backup`, and `snapshot:get`.

## Snapshot, Command & Failure Behavior

- **Collection & adapter boundary:** `resolveCloudQueueAdapter` pins one complete strategy for the manager lifetime (no per-method PG-to-local fallback). PostgreSQL reads jobs (`<= 1,000` per queue/state), queues, counts, totals, results, logs, workers (active via `workerTimeoutMs()`), crons, and leases in one bounded `REPEATABLE READ READ ONLY` transaction (rejecting the full snapshot on read failure). Storage health passes through `clientStorageStatus` (SQLite `diskFull` kept; non-disk PG diagnostics redacted to `Internal server error`). Lifetime counters serialize as strings (BigInt safe); timestamps clamp through `cloudTimestamp` (`±8.64e15` ms) so `Date#toISOString()` never throws.
- **Adaptive cadence (`computeInterval`):** `< 50 KB -> 5 s`, `< 200 KB -> 10 s`, `< 500 KB -> 20 s`, else `30 s` (`BUNQUEUE_CLOUD_INTERVAL_MS` is parsed for compatibility but **not** applied). Every snapshot is full (`includeHeavy` is unused). Delta analytics (`previousQueueTotals`/`previousQueueWaiting`) prune absent queues each tick and reset on `stop()`.
- **Offline buffering & circuit breaker:** failed sends push into `SnapshotBuffer` (cap `720`, drops oldest; flushed FIFO on recovery, re-unshifting on mid-flush failure). `CircuitBreaker` opens after `5` consecutive failures (buffering without network calls) and probes `HALF_OPEN` after `60 s`. `401`/`403` log at error level. `eventBuffer` caps at `1,000` events (flushed only inside HTTP snapshots).
- **Redaction & least privilege:** `redactData` recursively redacts matching keys in `redactFields` (with depth/cycle guards) across snapshots (`jobs`, `cron.data`, `jobResults`) and remote commands (`job:get`, `job:list`, `job:listAll`, `job:result`, `queue:detail`); `includeJobData: false` omits payloads across both snapshots and commands. `activeLocks` snapshots omit live lease `token` secrets.
- **Command validation:** `commandHandler` dispatches via `Object.hasOwn(COMMANDS, ...)` and normalizes payloads with depth/cycle-guarded `camelKeys` (ignoring `__proto__`/`constructor`/`prototype`); `job:push`, `job:delay`, `job:priority`, and `job:clearLogs` enforce shared validators; `queue:promoteAll` clamps `limit <= 10,000`; `queue:stallConfig`/`queue:dlqConfig` allowlist and clamp config numbers; `webhook:add` validates `WEBHOOK_EVENTS` and scrubs URL credentials; `s3:backup` resolves `ServerHandles.triggerBackup` at command time (returning `success: false` if disabled); internal errors redact before replying. `stop()` clears timers/WS handlers/analytics maps and is terminal (does not await an already-in-flight regular snapshot).

## Configuration

Parsed by `resolveCloudConfig` (`src/config/cloud.ts`; invalid numeric settings throw `ConfigError` when Cloud is active and downgrade to warnings when inactive; `BUNQUEUE_CLOUD_INTERVAL_MS` warns only):

| Env var | Default | Notes |
| --- | --- | --- |
| `BUNQUEUE_CLOUD_URL` / `_API_KEY` / `_INSTANCE_ID` | required | Missing URL/key = disabled silently; missing instance ID = error log + disabled |
| `BUNQUEUE_CLOUD_SIGNING_SECRET` / `_INSTANCE_NAME` | `null` / `hostname()` | HMAC-SHA256 signing key / display label |
| `BUNQUEUE_CLOUD_INTERVAL_MS` | `15000` | Reserved, not applied (adaptive 5–30 s) |
| `BUNQUEUE_CLOUD_INCLUDE_JOB_DATA` / `_USE_WEBSOCKET` / `_USE_HTTP` / `_REMOTE_COMMANDS` | `true` | Booleans (`1/0/true/false/yes/no/on/off`) |
| `BUNQUEUE_CLOUD_REDACT_FIELDS` / `_EVENTS` | `[]` | Comma-separated top-level keys / event allowlist |
| `BUNQUEUE_CLOUD_BUFFER_SIZE` / `_CIRCUIT_BREAKER_THRESHOLD` / `_RESET_MS` | `720` / `5` / `60000` | Whole `>= 1` |

## Related Docs

- [Configuration](./configuration.md) · [Stats & Monitoring](./stats-and-monitoring.md) · [S3 Backup](./backup-s3.md)
- [Native MCP Server](./mcp-server.md) · [Security](./security-tls-auth.md) · [PostgreSQL 17-19 Multi-Broker](./postgres-multibroker.md)
