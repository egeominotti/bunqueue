# bunqueue Cloud Contract

Authoritative wire contract for telemetry and remote control between a bunqueue server (or MCP server) and bunqueue Cloud. Source of truth: `src/infrastructure/cloud/` and `src/config/cloud.ts`.

bunqueue uses two independent channels when Cloud mode is enabled:

1. **HTTP POST (`/api/v1/ingest`)**: Full telemetry snapshots plus buffered job events, sent as zstd-compressed MessagePack on an adaptive 5-30s cadence.
2. **WebSocket (`/api/v1/commands`)**: Remote command dispatch only (`dashboard -> bunqueue` commands, `bunqueue -> dashboard` results), using HTTP upgrade headers and zstd-compressed MessagePack binary frames.

---

## 1. Snapshot (`POST /api/v1/ingest`)

Every snapshot collects the full telemetry payload (`src/infrastructure/cloud/snapshotCollector.ts`). There is no light/heavy split or heavy-data cache (`includeHeavy` is accepted on `CollectSnapshotParams` for compatibility and ignored).

### Wire encoding and headers

Bodies are encoded with `encodeMessagePack(snapshot)` and compressed with `Bun.zstdCompress(msgpackBuf, { level: 6 })` (`src/infrastructure/cloud/httpSender.ts`).

```http
POST /api/v1/ingest
Authorization: Bearer bq_xxx
Content-Type: application/x-msgpack
Content-Encoding: zstd
X-Timestamp: 1773957266666
X-Signature: <hex-hmac-sha256>      # optional; present when BUNQUEUE_CLOUD_SIGNING_SECRET is set
X-Signature-V2: <hex-hmac-sha256>   # optional; timestamp-bound HMAC over "${X-Timestamp}." || body
```

- **`X-Signature`**: Hex-encoded HMAC-SHA256 computed with Web Crypto over the zstd-compressed request body bytes using `BUNQUEUE_CLOUD_SIGNING_SECRET` (preserved for wire compatibility).
- **`X-Signature-V2`**: Hex-encoded HMAC-SHA256 computed with Web Crypto over UTF-8 `${X-Timestamp}.` concatenated with the zstd-compressed request body bytes using `BUNQUEUE_CLOUD_SIGNING_SECRET`, binding the timestamp against replay.
- **Timeout**: `AbortSignal.timeout(10_000)` (10 seconds per request).
- **HTTP errors**: Any non-2xx status throws and triggers circuit-breaker accounting plus snapshot buffering. HTTP `401` and `403` responses also log `Cloud rejected connection` at `error` level with the status code and up to 200 characters of response text.

### Top-level `CloudSnapshot` schema

All fields below are defined in `src/infrastructure/cloud/types/snapshot.ts`, `snapshotCore.ts`, `snapshotJobs.ts`, `snapshotTelemetry.ts`, and `event.ts`.

| Field | Type | Always present | Notes |
| --- | --- | --- | --- |
| `instanceId` | `string` | Yes | Required identity (`cloud.instanceId` or `BUNQUEUE_CLOUD_INSTANCE_ID`). |
| `instanceName` | `string` | Yes | Display name (`BUNQUEUE_CLOUD_INSTANCE_NAME`, default `os.hostname()`). |
| `version` | `string` | Yes | Package version from `src/shared/version.ts`. |
| `hostname` | `string` | Yes | Process `os.hostname()`. |
| `pid` | `number` | Yes | Process PID. |
| `startedAt` | `number` | Yes | Cloud agent start epoch ms. |
| `timestamp` | `number` | Yes | Snapshot collection epoch ms. |
| `sequenceId` | `number` | Yes | Monotonic 1-based counter per `CloudAgent` lifetime. |
| `shutdown` | `boolean` | No | Omitted on normal snapshots; set to `true` only on the final shutdown snapshot. |
| `stats` | `SnapshotStats` | Yes | Global counts (`waiting`, `prioritized`, `delayed`, `active`, `dlq`, `completed`, `'waiting-children'`, `stalled`, `paused`, stringified totals `totalPushed`/`totalPulled`/`totalCompleted`/`totalFailed`, `uptime`, `cronJobs`, `cronPending`). |
| `throughput` | `SnapshotThroughput` | Yes | `{ pushPerSec, pullPerSec, completePerSec, failPerSec }`. |
| `latency` | `SnapshotLatency` | Yes | `{ averages: { pushMs, pullMs, ackMs }, percentiles: { push, pull, ack } }` where each percentile block has `{ p50, p95, p99 }`. |
| `memory` | `SnapshotMemory` | Yes | `{ heapUsed, heapTotal, rss, external }` in MiB rounded to 2 decimal places. |
| `collections` | `SnapshotCollections` | Yes | In-memory sizes (`jobIndex`, `completedJobs`, `jobResults`, `jobLogs`, `customIdMap`, `jobLocks`, `processingTotal`, `queuedTotal`, `temporalIndexTotal`, `delayedHeapTotal`). |
| `queues` | `SnapshotQueue[]` | Yes | Per-queue counts: `{ name, waiting, prioritized, delayed, active, completed, failed, 'waiting-children', paused, totalCompleted, totalFailed }`. |
| `workers` | `SnapshotWorkers` | Yes | `{ total, active, totalProcessed, totalFailed, activeJobs }` (runtime stats objects also carry `concurrencySlots`). |
| `crons` | `SnapshotCron[]` | Yes | `{ name, queue, schedule, repeatEvery, nextRun, executions, maxLimit, lastRun, priority, timezone, data, uniqueKey, dedup }`. |
| `storage` | `SnapshotStorage` | Yes | `{ diskFull, error }` sanitized via `clientStorageStatus()`. |
| `taskErrors` | `SnapshotTaskErrors` | Yes | Map of background task name to `{ consecutiveFailures, lastError?, lastFailureAt? }`. |
| `connections` | `SnapshotConnections` | Yes | `{ tcp, ws, sse }`. |
| `queueThroughput` | `Record<string, SnapshotQueueThroughput>` | Yes | Per-queue `{ pushPerSec, completePerSec, failPerSec, errorRate }` (populated once >0.5s elapsed since prior sample). |
| `durationHistogram` | `SnapshotDurationHistogram` | Yes | `{ lt100ms, lt1s, lt10s, lt60s, gt60s }` bucketed from `recentJobs[].duration`. |
| `workerUtilization` | `SnapshotWorkerUtilization[]` | Yes | Per-worker `{ id, name, utilization }` (`activeJobs / concurrency`, rounded to 2 decimals). |
| `sqliteStats` | `SnapshotSqliteStats \| null` | Yes | `{ dbSizeBytes, writeBufferPending }` when provided by `serverHandles.getSqliteStats`, otherwise `null`. |
| `runtime` | `SnapshotRuntime` | Yes | `{ bunVersion, os, arch, cpus }`. |
| `queueWaitTime` | `Record<string, SnapshotQueueWaitTime>` | Yes | Per-queue `{ avgMs, maxMs, minMs }` computed from `startedAt - createdAt` on `recentJobs`. |
| `queueRetryRate` | `Record<string, SnapshotQueueRetryRate>` | Yes | Per-queue `{ retryRate, retrying, total }` computed from `recentJobs`. |
| `queueBacklogVelocity` | `Record<string, SnapshotQueueBacklogVelocity>` | Yes | Per-queue `{ deltaWaiting, deltaPerMin, trend }` (`'growing' \| 'shrinking' \| 'stable'`, populated once >0.1 min elapsed). |
| `stallDetails` | `SnapshotStallDetail[]` | Yes | Up to 20 stalled candidate records: `{ jobId, queue, workerId, stalledAt, stalledForMs }`. |
| `queuePriorityDistribution` | `Record<string, Record<number, number>>` | Yes | Per-queue map of priority value to job count from `recentJobs`. |
| `events` | `CloudEvent[]` | No | Buffered lifecycle events drained into this snapshot; omitted when the event buffer is empty. |
| `mcpOperations` | `SnapshotMcpOperation[]` | No | Drained MCP tool invocation records (`{ tool, queue, timestamp, durationMs, success, error }`); present only when MCP operations occurred. |
| `mcpSummary` | `SnapshotMcpSummary` | No | `{ totalInvocations, successCount, failureCount, avgDurationMs, topTools }`; present alongside `mcpOperations`. |
| `recentJobs` | `SnapshotJob[]` | Yes | Up to 1,000 jobs per queue per state across all 8 states (`waiting`, `active`, `delayed`, `failed`, `completed`, `prioritized`, `paused`, `waiting-children`). |
| `dlqEntries` | `SnapshotDlqEntry[]` | Yes | Sorted newest-first by `enteredAt`. Uses `jobAttempts`/`jobMaxAttempts` and `attemptHistory` (there is no `attempts` scalar field). |
| `topErrors` | `SnapshotTopError[]` | Yes | Aggregated DLQ error groups `{ message, count, queue, lastSeen }` sorted descending by `count`. |
| `workerDetails` | `SnapshotWorkerDetail[]` | Yes | Detailed worker records including `registeredAt`, `uptime`, `status` (`'active' \| 'idle' \| 'stalled'`), `errorRate`, and `utilization`. |
| `queueConfigs` | `Record<string, SnapshotQueueConfig>` | Yes | Per-queue `{ paused, rateLimit, concurrencyLimit, concurrencyActive, stallConfig, dlqConfig }`. |
| `webhooks` | `SnapshotWebhook[]` | Yes | `{ id, url, events, queue, enabled, successCount, failureCount, lastTriggered }`. |
| `s3Backup` | `SnapshotS3Backup \| null` | Yes | `{ enabled, bucket, endpoint, intervalMs, retention, isRunning }` or `null`. |
| `jobResults` | `Record<string, unknown>` | Yes | Map of job ID to stored completion result. |
| `jobLogEntries` | `Record<string, SnapshotJobLogEntry[]>` | Yes | Map of job ID to `{ timestamp, level, message }[]`. |
| `activeLocks` | `SnapshotActiveLock[]` | Yes | `{ jobId, owner, createdAt, expiresAt, lastRenewalAt, renewalCount, ttl }[]` (`token` omitted from snapshots for security). |
| `queueExtended` | `Record<string, SnapshotQueueExtended>` | Yes | Per-queue `{ uniqueKeys, activeGroups, waitingDeps, waitingChildren }`. |
| `eventSubscribers` | `number` | Yes | Active `EventsManager` subscriber count. |
| `pendingDepChecks` | `number` | Yes | Pending dependency check set size. |

### Nested field notes

- **`recentJobs[]` (`SnapshotJob`)**: Always includes `id`, `name`, `queue`, `state`, `priority`, `createdAt`, `runAt`, `attempts`, `maxAttempts`, `backoff`, and `stackTraceLimit`. Optional fields (`data`, `startedAt`, `completedAt`, `failedReason`, `timeout`, `ttl`, `duration`, `waitTime`, `totalDuration`, `progress`, `progressMessage`, `customId`, `uniqueKey`, `tags`, `groupId`, `parentId`, `childrenIds`, `dependsOn`, `childrenCompleted`, `lastHeartbeat`, `stallCount`, `stallTimeout`, `removeOnComplete`, `removeOnFail`, `lifo`, `backoffConfig`, `repeat`, `keepLogs`, `sizeLimit`, `failParentOnFailure`, `removeDependencyOnFailure`, `continueParentOnFailure`, `ignoreDependencyOnFailure`, `deduplicationTtl`, `deduplicationExtend`, `deduplicationReplace`, `debounceId`, `debounceTtl`, `timeline`) are omitted (`undefined`) when zero, false, empty, or unset (for example `progress: 0` is omitted). Failed jobs without `duration` have `duration`, `completedAt`, and `totalDuration` back-filled from the last entry in `dlqEntries[].attemptHistory`.
- **`dlqEntries[]` (`SnapshotDlqEntry`)**: `reason` uses `FailureReason` values (`explicit_fail`, `max_attempts_exceeded`, `timeout`, `stalled`, `ttl_expired`, `worker_lost`, `unknown`). Required fields are `jobId`, `queue`, `reason`, `error`, `enteredAt`, `retryCount`, `jobAttempts`, `jobMaxAttempts`, `jobCreatedAt`, `jobPriority`, and `attemptHistory` (`{ attempt, startedAt, failedAt, reason, error, duration }[]`). Optional fields: `lastRetryAt`, `nextRetryAt`, `expiresAt`, `jobData`.
- **`queueConfigs[queue]` (`SnapshotQueueConfig`)**: `stallConfig` carries `{ enabled, stallInterval, maxStalls, gracePeriod }`; `dlqConfig` carries `{ autoRetry, autoRetryInterval, maxRetries, maxAge, maxEntries }` (`maxRetries` maps from `dlq.maxAutoRetries`, `maxAge` defaults `null` to `0`).

### Embedded job events (`snapshot.events`)

Job lifecycle events do **not** travel over WebSocket. `CloudAgent` subscribes to `QueueManager` events, applies `BUNQUEUE_CLOUD_EVENTS` (when non-empty), redacts or omits `data` according to `BUNQUEUE_CLOUD_INCLUDE_JOB_DATA` and `BUNQUEUE_CLOUD_REDACT_FIELDS`, buffers up to `EVENT_BUFFER_MAX = 1000` events in a ring buffer (dropping oldest when full), and drains them into `snapshot.events` on the next HTTP snapshot.

```json
{
  "instanceId": "ac2b687c-0666-4cbe-840f-53a3706739eb",
  "timestamp": 1773957266666,
  "jobEvent": {
    "eventType": "failed",
    "queue": "emails",
    "jobId": "019d0589-ab12-7001-b234-1234567890ab",
    "error": "SMTP timeout",
    "progress": 50,
    "data": { "to": "[REDACTED]" },
    "prev": "active",
    "delay": 5000
  }
}
```

Optional fields on `jobEvent`: `error`, `progress`, `data`, `prev`, `delay`.

Event types: `pushed`, `pulled`, `completed`, `failed`, `progress`, `stalled`, `removed`, `delayed`, `duplicated`, `retried`, `waiting-children`, `drained`, `paused`, `resumed`.

### Example decoded snapshot payload

See [CLOUD_PAYLOAD_EXAMPLE.json](./CLOUD_PAYLOAD_EXAMPLE.json) for a complete, schema-aligned decoded JSON representation of a `CloudSnapshot` (on the wire, this structure is MessagePack-encoded and zstd-compressed).

---

## 2. WebSocket Command Channel (`WS /api/v1/commands`)

Persistent command-only channel (`src/infrastructure/cloud/wsSender.ts`). Job events and telemetry snapshots are never pushed over this socket.

### Connection and upgrade headers

URL: `config.url.replace(/^http/, 'ws') + '/api/v1/commands'`.

Authentication and capability negotiation use HTTP upgrade headers. bunqueue sends **no** JSON handshake frame after connecting.

```http
Authorization: Bearer bq_xxx
X-Instance-Id: ac2b687c-0666-4cbe-840f-53a3706739eb
X-Remote-Commands: 1
X-Protocol: msgpack
X-Encoding: zstd
```

`X-Remote-Commands` is `'1'` when `remoteCommands` is enabled and `'0'` when disabled.

### Binary framing and control messages

- **Outbound (`bunqueue -> dashboard`)**: Every frame is sent as a zstd-compressed MessagePack binary frame (`Bun.zstdCompress(encodeMessagePack(data))`).
- **Inbound (`dashboard -> bunqueue`)**: `WsSender.decodeMessage()` accepts:
  1. zstd-compressed MessagePack binary frames (detected by zstd magic bytes `0x28 0xb5 0x2f 0xfd`),
  2. uncompressed MessagePack binary frames (`ArrayBuffer` or `Buffer`), or
  3. JSON text frames.
- **Keepalive and control frames**:
  - Inbound `{ "type": "ping" }`: bunqueue replies with binary `{ "type": "pong" }`.
  - Inbound `{ "type": "pong" }` or `{ "type": "handshake_ack" }`: accepted without reply.
  - Inbound `{ "type": "command", "id": "...", "action": "...", ... }`: dispatched to `handleCommand()` only when `remoteCommands` is enabled and both `id` and `action` are truthy.

### Reconnection and shutdown guards

- On close or connect error (while not stopped), `WsSender` schedules a reconnect with exponential backoff starting at `1000` ms, doubling up to `30_000` ms, plus random jitter in `[0, 1000)` ms. A successful `onopen` resets the backoff to `1000` ms.
- All socket event handlers (`onopen`, `onmessage`, `onclose`, `onerror`) ignore events from superseded sockets (`this.ws !== ws`) or after `stop()` has been called.
- `stop()` marks the sender stopped, cancels any pending reconnect timer, detaches all handlers, and closes the socket with code `1000`.

---

## 3. Remote Commands (`dashboard -> bunqueue` via WS)

Enabled by default. Set `BUNQUEUE_CLOUD_REMOTE_COMMANDS=false` to disable command execution. All 39 actions are strictly whitelisted (`src/infrastructure/cloud/commandHandler.ts`, `src/infrastructure/cloud/commands/`). Unknown actions return `success: false` with `Unknown command: <action>`.

### Request and response envelopes

Request:

```json
{ "type": "command", "id": "cmd_42_1773884000000", "action": "queue:pause", "queue": "emails" }
```

Success response:

```json
{
  "type": "command_result",
  "id": "cmd_42_1773884000000",
  "success": true,
  "data": { "queue": "emails", "paused": true }
}
```

Error response:

```json
{
  "type": "command_result",
  "id": "cmd_42_1773884000000",
  "success": false,
  "error": "Internal server error"
}
```

### Normalization, validation, and error redaction

- **`camelKeys()`**: All command results except `snapshot:get` pass through `camelKeys()` (`commandHandler.ts:25-43`), which lowercases leading uppercase keys recursively while leaving user-data subtrees (`data`, `result`, `backoffConfig`, `repeat`) untouched.
- **`sanitizeServerError()`**: Command exceptions are passed through `sanitizeServerError()` (`src/infrastructure/server/errors.ts`), which preserves actionable domain validation errors and exact-match PostgreSQL operation-gate backpressure/shutdown errors (`"PostgreSQL operation queue is saturated"`, `"PostgreSQL queue manager is shutting down"`, without SQLSTATE/driver error metadata) while redacting SQL/SQLite/PostgreSQL/network errors and `host:port` diagnostics to `"Internal server error"`.
- **Input validation**:
  - `job:push` runs `validateQueueName`, `validateJobData`, and `validateJobOptions({ priority, delay })` in the same order and with the same messages as TCP `PUSH`.
  - `job:delay` runs `assertDelayArgument(command.delay)` (required finite number).
  - `job:clearLogs` runs `validateKeepLogs(command.keepLogs)`.
  - `job:list` and `job:listAll` normalize `limit` (default `50`) and `offset` (default `0`) to integers clamped to `[0, Number.MAX_SAFE_INTEGER]`.
- **`mapCloudCommandJob()`**: Job objects returned by `queue:detail`, `job:list`, `job:get`, and `job:listAll` use the dashboard command-job projection (`src/infrastructure/cloud/commands/jobMapper.ts`): `id`, `name`, `queueName`, `_queue`, `state`, `_status`, `data` (JSON-stringified when defined), `priority`, `timestamp`, `processedOn`, `finishedOn`, `runAt`, `failedReason`, `attemptsMade`, `maxAttempts`, `backoff`, `timeout`, `ttl`, `duration`, `waitTime`, `totalDuration`, `progress`, `progressMessage`, `customId`, `uniqueKey`, `tags`, `groupId`, `parentId`, `childrenIds`, `dependsOn`, `childrenCompleted`, `lastHeartbeat`, `stallCount`, `stallTimeout`, `removeOnComplete`, `removeOnFail`, `lifo`, `backoffConfig`, `repeat`, `stackTraceLimit`, `keepLogs`, `sizeLimit`, `failParentOnFailure`, `removeDependencyOnFailure`, `continueParentOnFailure`, `ignoreDependencyOnFailure`, `deduplicationTtl`, `deduplicationExtend`, `deduplicationReplace`, `debounceId`, `debounceTtl`, `timeline`.

### Whitelisted commands (39 total)

#### Snapshot and statistics (2)

| Action | Params | Response `data` |
| --- | --- | --- |
| `snapshot:get` | none | Full `CloudSnapshot` collected on demand (bypasses `camelKeys`). |
| `stats:refresh` | none | Raw `stats` object from `adapter.readSnapshotSource()`. |

#### Queue commands (15)

| Action | Params | Response `data` |
| --- | --- | --- |
| `queue:list` | none | `{ queues: SnapshotQueue[] }` |
| `queue:detail` | `queue` | `{ queue, paused, counts, stallConfig: { enabled, stallInterval, maxStalls }, dlqConfig: { maxRetries, maxAge }, dlqEntries: [{ jobId, reason, error, enteredAt, retryCount }] (max 50), jobs: MappedJob[] (max 50) }` |
| `queue:pause` | `queue` | `{ queue, paused: true }` |
| `queue:resume` | `queue` | `{ queue, paused: false }` |
| `queue:drain` | `queue` | `{ queue, drained: number }` |
| `queue:clean` | `queue`, `graceMs?` (default `0`), `state?`, `limit?` | `{ queue, cleaned: number, ids: string[] }` |
| `queue:obliterate` | `queue` | `{ queue, obliterated: true }` |
| `queue:promoteAll` | `queue`, `limit?` (default `1000`) | `{ queue, promoted: number }` |
| `queue:retryCompleted` | `queue` | `{ queue, retried: number }` |
| `queue:rateLimit` | `queue`, `max?` (default `100`) | `{ queue, rateLimit: number }` |
| `queue:clearRateLimit` | `queue` | `{ queue, rateLimit: null }` |
| `queue:concurrency` | `queue`, `concurrency?` (default `10`) | `{ queue, concurrency: number }` |
| `queue:clearConcurrency` | `queue` | `{ queue, concurrency: null }` |
| `queue:stallConfig` | `queue`, `config?` | `{ queue, stallConfig }` |
| `queue:dlqConfig` | `queue`, `config?` | `{ queue, dlqConfig }` |

#### Job and DLQ commands (16)

| Action | Params | Response `data` |
| --- | --- | --- |
| `job:push` | `queue`, `name?` (default `'default'`), `data?` (default `{}`), `priority?`, `delay?` | `{ jobId: string, queue }` |
| `job:cancel` | `jobId` | `{ cancelled: boolean }` |
| `job:promote` | `jobId` | `{ promoted: boolean }` |
| `job:priority` | `jobId`, `priority?` (default `0`) | `{ changed: boolean }` |
| `job:discard` | `jobId` | `{ discarded: boolean }` |
| `job:delay` | `jobId`, `delay` (required finite ms) | `{ delayed: true }` |
| `job:updateData` | `jobId`, `data` | `{ updated: boolean }` |
| `job:clearLogs` | `jobId`, `keepLogs?` | `{ cleared: true }` |
| `job:retry` | `queue?`, `jobId?` | `{ retried: number }` (`0` if `queue` is omitted) |
| `job:logs` | `jobId` | `{ logs: JobLogEntry[] }` |
| `job:result` | `jobId` | `{ result: unknown \| null }` |
| `job:list` | `queue`, `state?` (comma-separated, default `waiting,active,delayed,completed,failed`), `limit?` (default `50`), `offset?` (default `0`) | `{ jobs: MappedJob[], total: number, offset: number, limit: number }` (`total` = `waiting + prioritized + delayed`) |
| `job:get` | `jobId` | `{ job: null }` if missing, or `{ job: { ...MappedJob, logs, result } }` |
| `job:listAll` | `state?` (comma-separated), `limit?` (default `50`), `offset?` (default `0`) | `{ jobs: MappedJob[], total: number, offset: number, limit: number }` sorted by `timestamp` descending |
| `dlq:retry` | `queue`, `jobId?` | `{ retried: number }` |
| `dlq:purge` | `queue` | `{ purged: number }` |

#### Cron, webhook, and backup commands (6)

| Action | Params | Response `data` |
| --- | --- | --- |
| `cron:upsert` | `name`, `queue`, `schedule?`, `data?` (default `{}`) | `{ name, nextRun }` (removes existing cron with same name first; sets `jobName: 'default'`) |
| `cron:delete` | `name` | `{ deleted: boolean }` |
| `webhook:add` | `url`, `events?`, `queue?`, `secret?` | `{ id, url, events }` |
| `webhook:remove` | `webhookId` | `{ removed: boolean }` |
| `webhook:set-enabled` | `webhookId`, `enabled?` (default `true`) | `{ updated: boolean }` |
| `s3:backup` | none | Result of `serverHandles.triggerBackup()` (throws `S3 backup not configured` if unavailable) |

---

## 4. Offline Buffering and Sequential Drain

There is **no** `/api/v1/ingest/batch` endpoint. Buffered snapshots are flushed sequentially to `POST /api/v1/ingest` (`src/infrastructure/cloud/httpSender.ts:56-74`, `src/infrastructure/cloud/buffer.ts`).

- When the circuit breaker is open or an HTTP POST fails, `HttpSender.send()` pushes the snapshot into `SnapshotBuffer` (capacity `BUNQUEUE_CLOUD_BUFFER_SIZE`, default `720`; drops the oldest snapshot when full).
- Before posting a new snapshot, `HttpSender.send()` calls `flushBuffer()` if the buffer is non-empty and `circuitBreaker.canExecute()` is true.
- `flushBuffer()` pops snapshots one by one via `buffer.drain(1)` and sends each to `POST /api/v1/ingest`.
- If a flush POST fails, `flushBuffer()` re-inserts the failed snapshot at the front via `buffer.unshift(snapshot)` (preserving chronological order while capacity permits), calls `circuitBreaker.onFailure()`, and stops draining until a later send attempt.

---

## 5. Configuration and Environment Variables

Precedence for identity fields is **`bunqueue.config.ts` (`cloud.*`) > environment variables** (`src/config/cloud.ts`, `src/config/settings.ts`). All other Cloud settings are environment-only.

```ts
// bunqueue.config.ts (optional identity override)
export default {
  cloud: {
    url: 'https://bunqueue.io',
    apiKey: 'bq_xxx',
    instanceId: 'ac2b687c-0666-4cbe-840f-53a3706739eb',
  },
};
```

```bash
# Required to enable Cloud mode (url/apiKey/instanceId may instead live in bunqueue.config.ts)
BUNQUEUE_CLOUD_URL=https://bunqueue.io
BUNQUEUE_CLOUD_API_KEY=bq_xxx
BUNQUEUE_CLOUD_INSTANCE_ID=ac2b687c-0666-4cbe-840f-53a3706739eb

# Optional
BUNQUEUE_CLOUD_INSTANCE_NAME=prod-eu-1            # default: os.hostname()
BUNQUEUE_CLOUD_SIGNING_SECRET=whsec_xxx           # optional HMAC-SHA256 signing secret
BUNQUEUE_CLOUD_REMOTE_COMMANDS=true               # default: true (set false/0 to disable)
BUNQUEUE_CLOUD_INCLUDE_JOB_DATA=true              # default: true (set false/0 to omit job data)
BUNQUEUE_CLOUD_REDACT_FIELDS=email,password       # comma-separated top-level keys to redact
BUNQUEUE_CLOUD_EVENTS=failed,stalled              # filter HTTP snapshot.events (default: all)
BUNQUEUE_CLOUD_BUFFER_SIZE=720                    # integer >= 1 (default: 720)
BUNQUEUE_CLOUD_CIRCUIT_BREAKER_THRESHOLD=5        # integer >= 1 (default: 5)
BUNQUEUE_CLOUD_CIRCUIT_BREAKER_RESET_MS=60000     # ms >= 1 (default: 60000)
BUNQUEUE_CLOUD_USE_WEBSOCKET=true                 # default: true (set false/0 to disable WS channel)
BUNQUEUE_CLOUD_USE_HTTP=true                      # default: true (set false/0 to disable HTTP channel)

# Legacy / unused
BUNQUEUE_CLOUD_INTERVAL_MS=15000                  # fallback 15000; validated for warnings only, never applied
```

Validation behavior:

- If `url` or `apiKey` is missing, Cloud mode stays disabled. If both are set without `instanceId`, bunqueue logs `[Cloud] BUNQUEUE_CLOUD_INSTANCE_ID is required for cloud mode.` and leaves Cloud mode disabled.
- Boolean switches accept standard boolean words (`true`/`false`/`1`/`0`/`yes`/`no`/`on`/`off`). Unknown words log a warning and keep the switch enabled (`true`).
- Invalid numeric values for `BUNQUEUE_CLOUD_BUFFER_SIZE`, `BUNQUEUE_CLOUD_CIRCUIT_BREAKER_THRESHOLD`, and `BUNQUEUE_CLOUD_CIRCUIT_BREAKER_RESET_MS` fail startup with `ConfigError` when Cloud mode is enabled (they warn only in `resolveServerConfig` when Cloud mode is off).
- `BUNQUEUE_CLOUD_INTERVAL_MS` never stops startup; an invalid value logs a warning in `resolveServerConfig` and is ignored by `resolveCloudConfig`.

---

## 6. Adaptive Snapshot Cadence

`CloudAgent.computeInterval()` (`src/infrastructure/cloud/cloudAgent.ts:171-177`) adjusts the delay before the next HTTP snapshot from `httpSender.lastCompressedKB` (the zstd-compressed size of the most recent POST):

| Last compressed payload (`lastCompressedKB`) | Next snapshot interval |
| --- | --- |
| `< 50 KB` | `5s` (`5_000` ms) |
| `50 KB` to `< 200 KB` | `10s` (`10_000` ms) |
| `200 KB` to `< 500 KB` | `20s` (`20_000` ms) |
| `>= 500 KB` | `30s` (`30_000` ms) |

- Every scheduled snapshot collects the full `CloudSnapshot` payload (no light/heavy tiers and no cached heavy fields).
- On graceful shutdown (`CloudAgent.stop()`), a final full snapshot with `shutdown: true` is sent only when `useHttp` is enabled, bounded by a 2-second best-effort race (`Promise.race([httpSender.send(snapshot), Bun.sleep(2000)])`).

---

## 7. Operational and Safety Contracts

### Circuit breaker

`CircuitBreaker` (`src/infrastructure/cloud/circuitBreaker.ts`) protects `HttpSender` from hammering an unreachable ingest endpoint:

- **`closed`**: All requests execute. Consecutive failures increment the counter; reaching `circuitBreakerThreshold` (default `5`) transitions to `open` and records `openedAt`.
- **`open`**: Requests are rejected immediately (snapshots go directly into `SnapshotBuffer`) until `Date.now() - openedAt >= circuitBreakerResetMs` (default `60_000` ms), which transitions to `half_open` and allows a probe request.
- **`half_open`**: A successful POST resets failures to `0` and transitions to `closed`; a failure immediately returns to `open` with a fresh `openedAt`.

### Redaction and storage-error sanitization

- **Shallow top-level redaction (`src/infrastructure/cloud/redact.ts`)**: `redactData(data, redactFields)` copies non-null object payloads and replaces matching **top-level** keys (`field in redacted`) with `'[REDACTED]'`. It does not recurse into nested objects, and non-object values pass through unchanged. Both HTTP snapshots (`recentJobs`, `dlqEntries`) and embedded events (`snapshot.events[].jobEvent.data`) call this helper. Setting `BUNQUEUE_CLOUD_INCLUDE_JOB_DATA=false` omits `data`/`jobData` altogether.
- **Storage error sanitization (`src/shared/storageHealth.ts:13-18`)**: `collectSnapshot()` passes `queueManager.getStorageStatus()` through `clientStorageStatus()`. When `diskFull` is `true` or `error` is `null`, `storage.error` is preserved; otherwise any internal non-disk storage error string is replaced with `'Internal server error'`.

### Timestamp clamping

`cloudTimestamp()` and `optionalCloudTimestamp()` (`src/infrastructure/cloud/timestamps.ts`) clamp numeric timestamps to `±MAX_DATE_MS` (`±8_640_000_000_000_000` ms, the JavaScript `Date` range) and replace `NaN` with a finite fallback (`0`, or clamped `createdAt` for `runAt`). Because MessagePack preserves `±Infinity`, clamping prevents legacy rows with non-finite timestamps from crashing dashboard `new Date(ms).toISOString()` calls.

### SQLite vs PostgreSQL `CloudQueueAdapter`

`resolveCloudQueueAdapter()` (`src/infrastructure/cloud/queueAdapter/`) selects the backend strategy:

- **`LocalCloudQueueAdapter` (memory / SQLite)**: Reads directly from the in-process `QueueManager`, sampling up to 1,000 jobs per queue per state across all 8 states, plus all in-memory DLQ entries, workers, crons, results, logs, and active locks. Remote commands invoke the local `QueueManager` methods directly.
- **`PostgresCloudQueueAdapter` (PostgreSQL multi-broker)**: Reads shared cluster state from a single repeatable-read database read model (`readCloudSnapshotDurable()`) and merges it with process-local metrics (uptime, memory, latency, connections). Remote commands dispatch through durable PostgreSQL APIs (`*Durable`), and `activeLocks` is reconstructed from active database lease rows (`token`, `leaseOwner`, `leaseUntil`, `leaseRenewals`).
