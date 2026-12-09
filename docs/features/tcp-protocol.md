# TCP Wire Protocol & Framing

> **Category:** Transport · **Source:** `src/infrastructure/server/tcp.ts`, `src/infrastructure/server/tcp/`, `src/infrastructure/server/protocol.ts`, `src/infrastructure/server/protocol/`, `src/infrastructure/server/socketWriteQueue.ts`, `src/domain/types/commands/`, `src/domain/types/responses/`, `src/domain/response/builders.ts`, `src/shared/msgpack.ts`, `src/shared/msgpackValidate.ts`, `src/shared/msgpackByteViews.ts`, `src/shared/msgpackByteViewRewrite.ts`, `src/shared/msgpackProbe.ts`, `src/shared/serialization.ts`

## Purpose

This module is the binary transport layer that carries every client/server interaction over a raw TCP socket (default `:6789`). Each message is a length-prefixed frame whose body is a MessagePack-encoded command or response; the server accepts these frames, decodes them into typed `Command` objects, and writes back framed `Response` objects. It owns frame assembly/disassembly, pipelined (parallel) command processing per connection, write-side backpressure handling, and the transport-level DoS mitigations (frame-size cap, slowloris stall timeout, write-queue bound). It does not interpret command semantics; that is delegated to the command handlers.

## Responsibilities & Scope

Owns:

- **Length-prefixed framing**: `FrameParser` (`protocol/frameParser.ts`) reassembles complete frames from arbitrary TCP segment boundaries, and `FrameParser.frame()` prepends the 4-byte big-endian length prefix on the way out.
- **MessagePack (de)serialization of the wire body**: the hardened `encodeMessagePack`/`decodeMessagePack` helpers wrap `msgpackr` (`shared/msgpack.ts`) with an iterative O(N) pre-validator (`shared/msgpackValidate.ts`) that verifies remaining frame bytes on every array/map/string/bin/ext header (blocking 5-byte `array32`/`map32` OOM bombs), enforces a max nesting depth of `128`, rejects disallowed `msgpackr` extensions (`0x62` `bundledStrings`, `0x69`/`0x70` `structuredClone`, `0x72` `recordDefinition`, with `structuredClone: false`), validates trailing-value extensions (`0x65` Error, `0x73` Set, `0x78` RegExp) in-stream, verifies UTF-8 lead-byte step alignment on all `str` payloads (preventing `msgpackr` `readStringJS` cursor over-read desynchronization in non-native environments like Alpine Docker and compiled binaries), rejects unvalidated trailing bytes (`pos !== end`), enforces 1–32 byte bounds on BigInt extensions (`0x42`), and rejects non-primitive `Map` keys during `__proto__` materialization. A non-byte TypedArray (`Float32Array`, `Uint16Array`, `BigInt64Array`, ...) or a `DataView` is encoded as a msgpack `bin` holding exactly its own bytes (respecting `byteOffset`/`byteLength`), so a reader gets a `Uint8Array` with those bytes; the element type is not preserved. `Uint8Array`/`Buffer`/`ArrayBuffer` encode as before. See "Binary views" under Edge cases.
- **TCP listener lifecycle**: `createTcpServer()` (`tcp.ts`) wires `Bun.listen` with `open`/`data`/`close`/`error`/`drain` socket handlers, plus `broadcast()` (authenticated connections only), `beginDrain()`, `stop()` and, with TLS, the listener swap of a certificate reload (`prepareTlsReload`).
- **Per-connection pipelining**: frames in one read are decoded and processed in parallel, bounded by an O(1)-queue `Semaphore(50, 2048)` (`MAX_CONCURRENT_PER_CONNECTION = 50`, `MAX_QUEUED_PER_CONNECTION = 2048` in `tcp/constants.ts`).
- **Transport DoS bounds**: `PRE_AUTH_MAX_FRAME_SIZE = 16 KiB` before `Auth` (when `authTokens` are configured, raised to `MAX_FRAME_SIZE = 64 MiB` upon `Auth`), `FrameParser` buffer growth capped at `maxFrameSize + 4`, `MAX_REQ_ID_LENGTH = 256`, `MAX_BATCH_COMMAND_ITEMS = 10_000`, `LineBuffer` 1 MiB cap, slowloris stall timer (`tcp/connections.ts`), and a write-queue byte cap (`tcp/constants.ts`, `tcp/connections.ts`).
- **Per-connection identity & cleanup**: assigns a `clientId` (uuid) when the connection state is initialized (`TcpConnectionRegistry.init`, `tcp/connections.ts:42-72`), releases that client's leased jobs on close (`tcp/connections.ts:115-146`).
- **Queue event streaming**: each connection may select one queue (and an optional
  `eventTypes` filter) with `SubscribeEvents`; matching lifecycle events are
  coalesced per batch (`tcp/eventFanout.ts`, `TcpConnectionRegistry.broadcastEvents`)
  and emitted as unsolicited MessagePack frames through the same bounded write
  queue. The shared manager bridge exists only while at least one connection is
  subscribed.
- **The command/response type contract**: the `Command` and `Response` discriminated unions (`commands/union.ts:13-120`, `responses/model.ts:155-176`) plus the response builder functions (`domain/response/builders.ts:22-70`).

Does NOT own (delegated elsewhere):

- **Command dispatch / business logic**: `handleCommand()` routes to the handler groups; see [TCP Server Command Handlers](./tcp-server-handlers.md).
- **Authentication / authorization**: gated inside `handleCommand` (`Auth`, token check); see [Security: TLS, Auth, CORS](./security-tls-auth.md). This module only carries the `Auth`/`Hello` frames and supplies the `authTokens` set + `authenticated` flag in the handler context.
- **Rate limiting policy**: `getRateLimiter()` is consulted once per complete decoded frame, but the limiter itself lives in [Rate Limiting & Concurrency Control](./rate-limiting-and-concurrency.md).
- **TLS certificate loading and reload**: `readTlsMaterial()` from `src/infrastructure/server/tls.ts` and `reloadServerTls()` from `src/infrastructure/server/tlsReload.ts`; see [Security: TLS, Auth, CORS](./security-tls-auth.md). This module only provides the replaceable TLS listener (`prepareTlsReload`).
- **Client-side framing/reconnect/batching**: the client reuses the same `FrameParser` but owns its own connection logic; see [Client Transport](./client-transport.md).
- **HTTP/SSE/WebSocket transport**: see [HTTP / REST / SSE / WebSocket API](./http-api.md).

## Dependencies

Internal:

- `./handler`: `handleCommand`, `HandlerContext` (dispatch + auth/clientId context).
- `./protocol`: `FrameParser`, `FrameSizeError`, `createConnectionState`, `ConnectionState`, `MAX_FRAME_SIZE`.
- `./socketWriteQueue`: `SocketWriteQueue`.
- `./rateLimiter`: `getRateLimiter()`.
- `./tls`: `readTlsMaterial`, `TlsMaterial`, `TlsServerOptions`.
- `./tlsReload`: `settleOnce`, `TlsListenerSwap`.
- `../../shared/semaphore`: `Semaphore`, `withSemaphore`.
- `../../shared/hash`: `uuid` (per-connection clientId).
- `../../shared/logger`: `tcpLog`.
- `../../shared/timers`: `safeTimeout` (overflow-safe slowloris stall timer).
- `../../application/queueManager`: `QueueManager` (target of every command; job release on disconnect).
- `../../domain/types/command`, `../../domain/types/response`: compatibility barrels for the split command and response wire types.

External / runtime:

- **`msgpackr`** (`pack`/`unpack`): the only third-party runtime dependency in the hot path; everything else is Bun built-ins.
- **Bun / Node built-ins**: `Bun.listen` (`TCPSocketListener`, `Socket`), `Bun.env`, `Bun.sleep`, `node:fs` (`existsSync`/`readFileSync` via `tls.ts`).

## Public Interface

Exported from `tcp.ts` and `types/tcpServer.ts`:

```ts
export interface TcpServerConfig {
  port?: number; // default 6789
  hostname?: string; // default '0.0.0.0'
  authTokens?: string[]; // empty => auto-authenticated
  idleTimeoutMs?: number; // slowloris stall timeout, finite ms >= 0; default TCP_IDLE_TIMEOUT_MS (60000), 0 disables
  maxWriteQueueBytes?: number; // write-side memory bound, whole bytes >= 0; default TCP_MAX_WRITE_QUEUE_BYTES (64MB), 0 disables
  tls?: TlsServerOptions; // native TLS termination (cert/key PEM paths)
}

export function createTcpServer(
  queueManager: QueueManager,
  config: TcpServerConfig
): {
  readonly server: TCPSocketListener<ConnectionData>; // getter: the listener accepting now
  connections: Map<string, Socket<ConnectionData>>;
  getConnectionCount(): number;
  broadcast(message: unknown): void;
  beginDrain(): void;
  stop(): void;
  prepareTlsReload(material: TlsMaterial): TlsListenerSwap; // throws without TLS or once draining
};

export type TcpServer = ReturnType<typeof createTcpServer>;
```

Exported through `protocol.ts` from `protocol/frameParser.ts` (framing surface):

```ts
export const MAX_FRAME_SIZE = 64 * 1024 * 1024; // 64MB

export class FrameSizeError extends Error {
  readonly requestedSize: number;
  readonly maxSize: number;
}

export class FrameParser {
  constructor(maxFrameSize?: number);
  addData(data: Uint8Array): Uint8Array[]; // returns complete frame bodies, retains partial tail
  get bufferedBytes(): number;
  get hasPartialFrame(): boolean;
  clear(): void;
  static frame(data: Uint8Array): Uint8Array; // prepend 4-byte BE length prefix
}
```

`protocol.ts` also exports a **legacy JSON-text path** (`parseCommand`/`parseCommands`/`serializeResponse(string)`/`errorResponse`/`LineBuffer` newline-delimited helpers from `protocol/commands.ts` and `protocol/lineBuffer.ts`), `ConnectionState`/`createConnectionState`, and the wire validators `validateQueueName`, `validateGroupId`, `validateJobData` (10MB cap, `src/domain/job/mutations.ts:15-26`), `validateNumericField`, `validateBackoffField` (number or `{ type, delay, maxDelay? }` object form, `src/domain/job/options.ts:103-113`), `validateJobOptions`, `validateDelayArgument`, `validateLockDuration`, `validatePullTimeout` (all re-exported via `protocol/validation.ts`), and `validateWebhookUrl`. The binary `FrameParser` path is the one the TCP server uses; the JSON-text helpers are not invoked by `createTcpServer`.

Exported from `socketWriteQueue.ts`:

```ts
export class SocketWriteQueue {
  constructor(maxBytes?: number); // 0 => unbounded
  get isOverBudget(): boolean;
  write(socket: WritableSocket, data: Uint8Array): boolean; // false if socket closed
  flush(socket: WritableSocket): boolean; // false when the socket is closed
  get bytesQueued(): number;
  get hasPending(): boolean;
  clear(): void;
}
```

`serialization.ts` exports `serializeJob`/`serializeJobs` (BigInt id → string, `Record<string,unknown>`), `bigIntReplacer`, and `jsonStringify`. These produce **JSON-safe** shapes used by the JSON/HTTP layer; the binary TCP path relies on `msgpackr` (which encodes `bigint` natively) and does not call these.

**TCP commands carried (exact `cmd` names):** the full set is the `Command` union (`commands/union.ts:13-120`):
`PUSH`, `PUSHB`, `PUSHF`, `PULL`, `PULLB`, `ACK`, `ACKB`, `FAIL`, `GetJob`, `GetState`, `GetResult`, `GetJobs`, `GetJobCounts`, `GetCountsPerPriority`, `GetJobByCustomId`, `Count`, `GetProgress`, `GetQueueLimits`, `GetDeduplicationJobId`, `Cancel`, `Progress`, `Update`, `ChangePriority`, `Promote`, `WaitJob`, `MoveToDelayed`, `MoveToWaitingChildren`, `Discard`, `RemoveDeduplicationKey`, `RemoveJobDeduplicationKey`, `Pause`, `Resume`, `IsPaused`, `Drain`, `Obliterate`, `ListQueues`, `Clean`, `Dlq`, `GetDlqStats`, `RetryDlq`, `PurgeDlq`, `RemoveDlqJob`, `RetryCompleted`, `RateLimit`, `SetConcurrency`, `RateLimitClear`, `ClearConcurrency`, `GetGroupJobsCount`, `GetGroupsJobsCount`, `GetGroupActiveCount`, `SetGroupRateLimit`, `GetGroupRateLimit`, `RemoveGroupRateLimit`, `GetGroupRateLimitTtl`, `SetGroupConcurrency`, `GetGroupConcurrency`, `RemoveGroupConcurrency`, `PauseGroup`, `ResumeGroup`, `IsGroupPaused`, `RateLimitGroup`, `SetStallConfig`, `GetStallConfig`, `SetDlqConfig`, `GetDlqConfig`, `Cron`, `CronDelete`, `CronList`, `AddLog`, `GetLogs`, `Heartbeat`, `JobHeartbeat`, `JobHeartbeatB`, `Ping`, `RegisterWorker`, `UnregisterWorker`, `ListWorkers`, `AddWebhook`, `RemoveWebhook`, `ListWebhooks`, `Stats`, `Metrics`, `TrimEvents`, `Prometheus`, `CronGet`, `GetChildrenValues`, `StorageStatus`, `ClearLogs`, `ExtendLock`, `ExtendLocks`, `ChangeDelay`, `SetWebhookEnabled`, `CompactMemory`, `UpdateParent`, `MoveToWait`, `PromoteJobs`, `DashboardOverview`, `DashboardQueues`, `DashboardQueue`, `Auth`, `GetFailedChildrenValues`, `GetIgnoredChildrenFailures`, `RemoveChildDependency`, `RemoveUnprocessedChildren`, `Hello`, `SubscribeEvents`, `UnsubscribeEvents`, `StreamChunk`, `GetJobStream`, `SubscribeJobStream`, `UnsubscribeJobStream`.

`Metrics` without queue fields retains the legacy broker-wide `{metrics}`
response. The Queue client sends `{cmd:'Metrics',queue,type,start,end}` and
receives `{data: QueueMetrics}`; `start`/`end` are inclusive newest-first bucket
indexes. `TrimEvents` sends `{queue,maxLength}` and returns
`{data:{removed:number}}`. Both validate the queue and safe-integer window or
length at the manager boundary.

`SubscribeEvents` carries `{ queue, eventTypes? }` and replaces any prior
subscription on that connection. When `eventTypes` is supplied (absent or `null`
subscribes to every event type), `validateEventTypes` (`tcp/eventFanout.ts:22-44`)
requires an array of 1 to 32 non-empty strings of at most 64 characters each;
unrecognized names are allowed so clients can subscribe to future event types.
`UnsubscribeEvents` clears the subscription without closing the connection;
subsequent request/response commands continue to work. Both commands are
authenticated, rate-limited, semaphore-bounded, and acknowledge with the
request `reqId`. Matching events arrive independently as
`{ type: 'event', event: JobEvent }`. The unsolicited envelope has no `reqId`
and must be dispatched before command correlation. Queue and `eventTypes`
filtering and batch frame coalescing happen server-side (`tcp/eventFanout.ts`,
`TcpConnectionRegistry.broadcastEvents` at `tcp/connections.ts:216-256`), and
slow subscribers are terminated through the existing write-queue byte budget.

`Dlq` accepts `count?`/`filter?` and returns both `jobs` and full `entries`;
`GetDlqStats` returns `data.stats`. `RetryDlq` accepts `jobId?`, `count?`, or a
filter. `RemoveDlqJob { queue, jobId }` permanently deletes one failed job and
returns `data.removed`; a missing entry is `ok: true` with `removed: false`,
while persistence/handler failures use the normal error response.
`RetryCompleted` accepts `id?`, `count?`, and `timestamp?`.
`GetQueueLimits` returns the live limiter/concurrency status. The three
deduplication commands expose lookup, queue-key release, and generation-safe
job-owned release. `MoveToWaitingChildren` performs the real active-to-parked
state transition. `GetJobs.asc` is optional and defaults to `true`; `false`
selects descending createdAt/job-id order before offset/limit pagination.
`PULL`/`PULLB` carry optional positive-safe-integer group defaults. The fourteen
group getter/control commands expose server-authoritative depth, active count,
fixed-window TTL/configuration, concurrency, pause state, and immediate manual
deadlines. Grouped `PUSH`/`PUSHB`/`PUSHF` inputs carry normalized `groupId`,
ascending BullMQ Pro priority, and optional per-job atomic `groupMaxSize`.
Memory/SQLite `PUSHB` retains an accepted prefix if a later member fails its
capacity check, despite an error response; preflight validation rejects before
mutation. PostgreSQL batch insertion is transactional. `PUSHF` rejects the
complete graph on a capacity error.

`PUSHF` carries `{ cmd: 'PUSHF', jobs: AtomicFlowJobInput[] }`, where every
entry already has its final string `id`, queue, job input, and graph links. The
broker validates strict runtime types, symmetric parent/child metadata,
acyclicity, 10,000 jobs, 10 × 1024 × 1024 JSON string characters per job and
64 × 1024 × 1024 characters across the graph before
mutation. Success is `{ ok: true, data: { jobs: Job[] } }`; the snapshots cover
exactly the requested IDs. With SQLite configured, all rows commit in one
immediate transaction before the graph is visible to workers. See
[FlowProducer & Job Dependencies](./flow-producer.md).

**Events emitted** (via `queueManager.emitDashboardEvent`, for the dashboard/cloud layer): `client:connected`, `client:disconnected` (both with `transport: 'tcp'`), `ratelimit:hit`.

## Data Models

Every request body is a `Command`, every solicited reply is a `Response`, and a
subscribed server may additionally send an `EventEnvelope`. The full field
definitions of `Job`, `JobInput`, and the per-job options carried on `JobInput`
live in `src/domain/types/jobs/model.ts` and are re-exported through
`src/domain/types/job.ts`.

**Frame layout (both directions, identical):**

```
┌──────────────────────────┬───────────────────────────────┐
│ length: u32 big-endian    │ body: msgpack(Command|Response|EventEnvelope) │
│ (4 bytes)                 │ (`length` bytes)                │  declared length ≤ 64MB
└──────────────────────────┴───────────────────────────────┘
```

**Command base** (`commands/base.ts:2-5`): `{ readonly cmd: string; readonly reqId?: string }`. `reqId` is the correlation id the client uses to match an out-of-order pipelined response to its request.

**Response base** (`responses/model.ts:6-9`): `{ readonly ok: boolean; readonly reqId?: string }`. Successful responses set `ok: true` and carry a payload-specific field (`id`, `ids`, `job`, `jobs`, `token`/`tokens`, `state`, `result`, `counts`, `stats`, `metrics`, `data`, …). Errors are `ErrorResponse` (`responses/model.ts:139-142`): `{ ok: false, error: string, reqId? }`. Builders live at `domain/response/builders.ts:22-70` (`ok`, `batch`, `job`, `nullableJob`, `pulledJob`, `pulledJobs`, `jobs`, `error`, `hello`, `data`, `counts`, `stats`, `metrics`).

**Event envelope:** `{ readonly type: 'event'; readonly event: JobEvent }` is a
server-initiated frame used only after `SubscribeEvents`. It is deliberately
outside the `Response` union because it does not answer a command. Likewise,
`SubscribeJobStream` emits `{ type: 'stream', jobId, chunk }` frames (replayed
plus live, deduplicated by strictly monotonic `seq`) and a terminal
`{ type: 'streamEnd', jobId, state, result?, error?, truncated? }` frame.

**Protocol discovery:** `HelloCommand` carries `protocolVersion` and optional `ProtocolCapability[]`; the server replies via `handleHello` with `PROTOCOL_VERSION = 3` and `SUPPORTED_CAPABILITIES = ['pipelining', 'separate-job-name']`, plus server name `'bunqueue'` and package version. Revision 3 makes `name` a top-level job-envelope field while preserving `data` unchanged. The inbound handler alone decodes old requests that omit top-level `name` and embed it in object-shaped `data`.

## Business Logic / Control Flow

The `validateJobData` cap described above as 10 MB counts JSON string length:
10 × 1024 × 1024 characters, not bytes. `Update` intentionally has no job-data
size cap; applications must enforce their own payload limits. The 64 MiB frame
limit is a separate transport bound.

**Server creation (`createTcpServer`, `tcp.ts:31-35`)**: before anything binds, resolve `idleTimeoutMs` and `maxWriteQueueBytes` (an explicit config value is validated; otherwise `tcpIdleTimeoutMs()` / `tcpMaxWriteQueueBytes()` parse `TCP_IDLE_TIMEOUT_MS` / `TCP_MAX_WRITE_QUEUE_BYTES`) and read `rateLimiterEnvConfig()` (`RATE_LIMIT_*`). A rejected value throws (`Invalid TCP_IDLE_TIMEOUT_MS: "1e12" (expected a whole number of milliseconds >= 0)`, or a `RangeError` naming `TcpServerConfig.idleTimeoutMs`), so the server fails at startup instead of on the first connection or request. The env rules are exported (`TCP_IDLE_TIMEOUT_SETTING`, `TCP_MAX_WRITE_QUEUE_SETTING` in `tcp/constants.ts`) and the standalone server validates them earlier, in `resolveServerConfig`, before storage opens or the banner prints. Empty env values keep defaults; compatible parseInt forms such as `5000ms` work for milliseconds. Negative or unreadable idle/write-queue values disable that setting with a warning; misread forms such as `1e12` or `64MB` for a byte count fail. See [Configuration](./configuration.md#upgrade-compatibility-with-2910) and [Rate Limiting & Concurrency](./rate-limiting-and-concurrency.md#configuration) for each fallback.

**Connection open (`TcpConnectionRegistry.init`, `tcp/connections.ts:42-72`)**: allocate `clientId = uuid()`, build `HandlerContext` with `authenticated = authTokens.size === 0` (auto-auth when no tokens configured) and `signal = AbortSignal.any([connection signal, server drain signal])`, and attach per-connection `TcpConnectionData`: a fresh `FrameParser`, `Semaphore(50)`, `SocketWriteQueue(maxWriteQueueBytes)`, abort controller, null `stallTimer`, and null event queue. Register in `connections` map and emit `client:connected`. `init` is idempotent (returns early if `socket.data` exists) and is called from **both** the `open` handler and lazily at the top of the `data` handler (`tcp.ts:47-52`): under native TLS, Bun can deliver `data` before `open` has run, and the handler previously destructured a null `socket.data`, escalating a TypeError to the process-level unhandledRejection handler (a pre-auth remote DoS on an exposed TLS port, #108). Lazy init preserves that first frame instead of dropping it.

**Inbound data** (`tcp.ts:51-142`):

1. `registry.init(socket)`: ensure per-socket state exists (TLS data-before-open, #108).
2. `frameParser.addData(data)`: the Bun read `Buffer` is passed directly; the previous defensive `new Uint8Array(data)` copy was removed because `addData` copies its input into owned storage.
3. A thrown `FrameSizeError` clears the stall timer, writes `Frame too large: …`, and ends the socket.
4. `updateStallTimer(socket)` (re)arms the slowloris timer iff a partial frame is buffered.
5. For each complete frame, `processFrame` bails early if the socket's
   `abortController.signal` is already aborted, decodes MessagePack through
   `src/shared/msgpack.ts`, normalizes `reqId` to a string (discarding
   non-string/unencodable wire values before routing to `handleCommand`,
   `handleEventSubscription`, or `tcpErrorResponse`), and then checks protocol
   rate limiting. Authenticated connections (or servers with no `authTokens`)
   bypass the per-connection rate cap for lease-settlement and heartbeat
   commands (`SETTLEMENT_COMMANDS`: `ACK`, `ACKB`, `FAIL`, `JobHeartbeat`,
   `JobHeartbeatB`, `Heartbeat`, `ExtendLock`, `ExtendLocks`, `MoveToWait`,
   `UnregisterWorker`) so already-owned work can always complete instead of
   stalling and duplicating; intake/query commands (`PUSH`, `PULL`, `Ping`, etc.)
   and all unauthenticated connections still consume one protocol-rate token per
   frame. Ordinary frames use msgpackr's fast decoder. Frames
   containing the byte sequence `__proto__` take a safe Map materialization path
   that defines own properties without invoking the JavaScript prototype setter.
   An overload emits `ratelimit:hit` and writes `Rate limit exceeded` with that
   `reqId`; partial TCP chunks consume no quota and coalesced frames consume one
   token each. Allowed frames continue through command validation and
   `withSemaphore` → `handleCommand` (re-checking `abortController.signal` so
   post-disconnect or write-overflow frames do not mutate state or leak an idle
   global event bridge in `subscribeEvents`). Error fallback writes are guarded
   so an unexpected encoding failure terminates only the offending socket instead
   of rejecting unhandled.
6. `await Promise.all(frames.map(processFrame))` (`tcp.ts:141`): all frames in one read are processed concurrently (pipelining); the client correlates responses by `reqId`, so server-side ordering is not guaranteed.

**Frame parsing (`FrameParser.addData`, `protocol/frameParser.ts`)**: a `Buffer` read is first wrapped in a plain `Uint8Array` view, so every frame body is a `Uint8Array` copy (`Buffer#slice` would return a view of the socket chunk, and msgpack would then decode binary fields as `Buffer` views). With nothing pending, the read is parsed in place; otherwise it is appended to an owned buffer holding the unparsed bytes in `[start, end)`. The buffer doubles with the bytes actually received (never with a length announced in a header, so a peer cannot make it reserve memory it has not sent), compacts in place when there is room, and is trimmed back to the pending bytes after a large frame. A large frame arriving in many reads therefore costs `O(size)` instead of re-copying every buffered byte on each read (a 64MB frame in 64KB reads took about 5 s). The parser walks the bytes with an `offset` cursor: each iteration reads the big-endian u32 length (`>>> 0` to force unsigned), rejects lengths > `maxFrameSize` (clears the buffer and throws `FrameSizeError`), breaks if the full body has not yet arrived (keeping the partial bytes buffered), else copies out the body and advances the cursor by `4 + length`. Tail retention: fully drained → empty state (the read's ArrayBuffer is not pinned); a read parsed in place copies only its unparsed tail into owned storage; a buffered read just advances `start`. The cursor makes the pass **O(total bytes) / O(F)** in the number of frames; the prior implementation resliced the tail after every frame, which was **O(F²)** when many frames arrived coalesced in one read.

**Outbound write & backpressure (`SocketWriteQueue`, `socketWriteQueue.ts`)**: if a tail is already pending, append the new chunk (never write ahead of older bytes, preserving frame order). Otherwise `socket.write(data)`; a return `< 0` means the socket is closed (`write` returns `false`), and a short write buffers the unwritten `data.subarray(written)` tail. Before buffering any chunk or short-write tail under backpressure, `detachIfOversized()` (`socketWriteQueue.ts:18-26`) copies views backed by an oversized `ArrayBuffer` (`chunk.buffer.byteLength > 65_536 && chunk.buffer.byteLength > chunk.byteLength * 2`, such as a small `msgpackr` view into a shared slab) into a tightly sized `Uint8Array` so backpressure cannot pin multi-megabyte slabs. `flush()`, invoked from both server and client `drain` handlers, drains the pending queue in order, advancing `offset` within the current chunk on a partial write, clearing each fully flushed `pending` slot to shared `EMPTY_BYTES` (`socketWriteQueue.ts:16,132`) so consumed chunks are not retained until head compaction, and stopping at zero or another short write. It returns `false` for a closed or throwing socket so the owner can terminate it. Server responses and reference-client commands use a queue owned by the individual physical socket; neither queue survives reconnect. This matters because Bun's `socket.write()` may write fewer bytes than supplied; silently dropping the tail would corrupt the length-prefixed stream.

**Connection close** (`tcp/connections.ts:115-146`): if the socket closed before its state was ever
initialized (e.g. an aborted TLS handshake), return immediately, nothing to
release (#108). Otherwise abort the connection-scoped signal first, cancelling
pending `PULL`/`PULLB` waiters before they can claim future jobs; then clear the
stall timer and buffered writes, remove connection/rate-limiter/worker state,
emit `client:disconnected`, and call `releaseClientJobsWithRetry` for jobs
already delivered to that client. The release is skipped only when the server
itself closes every connection after its shutdown drain (`closeAll(true)`):
jobs still held then stay `active` for the next process's startup recovery.

**Shutdown drain (`TcpServer.beginDrain`, `tcp.ts`)**: aborts the server drain
signal, so every pull (new or parked) claims no job, and stops the listener
(`stop(false)`, plain or TLS) from accepting connections. A drained `PULL`/`PULLB`
with `timeout > 0` holds its empty answer until its own timeout or until the
connection closes (the connection's abort signal, which `stop()` also fires through
`close()`); with `timeout` 0 it answers empty at once. A long-polling worker thus
re-polls once per poll timeout instead of every 10 ms
(`test/server-drain-long-poll.test.ts`). Open connections keep
serving every other command, so a worker can ACK, FAIL, heartbeat or report
progress for the job it holds. `TcpServer.stop()` then terminates the remaining
connections (`closeAll`) and stops the listener; see the shutdown order in
[TCP Server & Handlers](./tcp-server-handlers.md).

## Concurrency & Locking

- **Per-connection pipelining is bounded by a `Semaphore(50)`** (`MAX_CONCURRENT_PER_CONNECTION`, `tcp/constants.ts:11`; construction at `tcp/connections.ts:63`). All frames from a single `data` event are launched together (`tcp.ts:124-141`), but at most 50 commands per connection are in-flight at once; the rest await a permit. The semaphore (`shared/semaphore.ts`) is a simple FIFO permit queue.
- **No lock is taken in this module.** Frame parsing is synchronous per `data` callback (single-threaded JS event loop), and the per-connection `FrameParser`/`SocketWriteQueue`/`stallTimer` are touched only from that connection's own callbacks. Job-state locking (the `jobIndex → completedJobs → shards → processingShards` hierarchy) happens downstream inside `QueueManager`; see [Concurrency & Locking](./concurrency-and-locking.md).
- **Lease ownership** is keyed by the connection `clientId`: jobs pulled over a connection are released on disconnect. `PULL`/`PULLB` accept `owner`/`lockTtl`, and `detach: true` (CLI use) opts out of auto-release on disconnect. Lock-token mechanics belong to [Job Lifecycle](./job-lifecycle.md).
- **Token-bearing transitions** include `ACK`, `FAIL`, both `ACKB` forms,
  `MoveToWait`, `MoveToDelayed`, `MoveToWaitingChildren`, and `Discard`. If the target has
  a lease, its exact positional/current token is mandatory. `ACKB` validates
  array lengths and every current lease before extraction. A timeout can still
  win concurrently after validation; the response then carries ordered
  `ignoredIds` plus `ignoredIndices`, while all other live positions apply.
  Single `ACK`/`FAIL` use `{ applied:false, reason:'already-finalized' }` for
  that exact retired generation. Clients validate this evidence and do not
  retry it as a transport failure.
- **Pending pull ownership** is also connection-scoped. Disconnect (and the
  server's shutdown drain) aborts single/batch and owner/detached long-polls; a cancelled request cannot consume
  a later push, increment pulled counters, activate a group, consume a
  concurrency slot, or create a lock.
- **`SocketWriteQueue` ordering invariant:** once any tail is pending, every subsequent `write` must enqueue rather than write directly, or response bytes would interleave and corrupt the frame stream.

## Edge Cases & Failure Modes

- **Frame size cap (16 KiB pre-auth / 64 MiB authenticated):** a declared length over the active limit throws `FrameSizeError`, aborts the connection signal (ignoring half-open trailing bytes), clears the parser buffer, sends an error, and ends the socket. `FrameParser.append()` caps buffer growth at `maxFrameSize + 4` so a 64 MiB frame cannot double to 128 MiB.
- **Wire type & batch bounds:** `handleCommand` rejects non-string `queue` on all queue-scoped commands, caps echoed `reqId` at `256` chars, and enforces `Array.isArray` + `<= 10,000` item ceilings on `PUSHB`, `PUSHF`, `ACKB`, `ExtendLocks`, and `JobHeartbeatB` plus strict runtime scalar checks on `FAIL`, `GetJobs`, `GetLogs`, `RegisterWorker`, `Heartbeat`, and `Cron` (preventing `{ length: Infinity }` event-loop deadlocks and `BigInt`/`NaN` state corruption).
- **Slowloris mitigation:** a peer that starts a frame (buffers partial bytes) but stalls is closed after `idleTimeoutMs` (default 60s, `tcpIdleTimeoutMs()` at `tcp/constants.ts:45-48`). The timer is armed **only while `hasPartialFrame` is true** and reset on each data event (`tcp/connections.ts:74-95`), so healthy idle-but-complete connections are never disturbed. Implemented as a manual `safeTimeout` because Bun (1.3.x) has no socket `idleTimeout` and `socket.timeout()` resets on every byte (a 1-byte-per-window trickle would defeat it). `0` disables. The per-data-event cost is one native timer plus a small wrapper (about 1.5 ns more than `setTimeout`); a timeout above 2^31 - 1 ms is honoured, where a native timer overflowed and terminated every connection holding a partial frame after about 1 ms.
- **Write-side memory DoS:** if a client stops reading while the server keeps producing responses, `SocketWriteQueue.bytesQueued` grows; once it exceeds `maxWriteQueueBytes` (default 64MB, `tcpMaxWriteQueueBytes()` at `tcp/constants.ts:51-54`), `isOverBudget` trips and the connection is `terminate()`d after clearing the queue (`tcp/connections.ts:97-113`, also enforced in `broadcast` at `tcp/connections.ts:148-158`). `0` disables.
- **Reference-client write bound:** commands use the same ordered queue with a
  fixed 64 MiB cap. Crossing it, a negative write result, or a thrown write
  terminates that physical connection; queued bytes are discarded rather than
  replayed on the next connection because command application may already have
  occurred remotely.
- **Malformed input:** every complete frame consumes one protocol-rate token. Non-msgpack bodies return `Invalid command format`; decoded bodies lacking `cmd` return `Invalid command` and preserve a valid string `reqId`. Neither closes the connection.
- **MessagePack map-key preservation:** JSON-like maps use string keys.
  `__proto__`, `__proto_`, `constructor`, and `prototype` are ordinary,
  distinct own data properties. They round-trip through TCP and SQLite without
  prototype mutation or key collision; encoding bytes remain compatible with
  non-JavaScript SDKs.
- **Binary views:** `encodeMessagePack` (`shared/msgpackByteViews.ts`) writes
  a non-byte TypedArray (`Float32Array`, `Uint16Array`, `BigInt64Array`, ...)
  or a `DataView` as a msgpack `bin` of exactly its own bytes, respecting
  `byteOffset`/`byteLength`; the receiver (a worker, `getJob`, a non-JS SDK)
  gets a `Uint8Array` of those bytes, not the original element type. Plain
  msgpackr copies such a view element by element, which wrote one byte per
  element plus stale bytes of its shared output buffer, threw for
  `BigInt64Array` and wrote an empty `bin` for a `DataView`. The hot path is
  msgpackr's default packer whose `moreTypes` option is a getter that returns
  `false` and counts the read: msgpackr reads that option only for a
  non-`Buffer` TypedArray, `DataView`, `ArrayBuffer`, `Set`, `Error`, `RegExp`
  or a BigInt beyond 64 bits, so a frame without them is encoded in one pass at
  unchanged cost. After a frame that did read it, a scan (allocation-free over
  plain objects and arrays, allocating for Maps and Sets)
  looks for a non-byte view; with none (e.g. the plain `Uint8Array`s the broker
  decodes from `bin`) the bytes already written are kept, otherwise the value
  is rewritten copy-on-write (each non-byte view replaced by a `Uint8Array`
  over its bytes, no data copy) and packed again. For every value without a
  non-byte view the bytes are identical to plain msgpackr; a circular value
  still fails with msgpackr's own `RangeError`. The rewrite
  (`shared/msgpackByteViewRewrite.ts`) only descends into what msgpackr writes
  itself (objects whose `constructor` is `Object`, whatever their prototype, such
  as `Object.create(defaults)`; null-prototype objects; `Array`, `Map`, `Set`,
  `Error`), only rewrites built-in views, and rewrites each child exactly once,
  so its cost is linear even for deeply nested Sets and Maps a client sends as
  msgpack extensions. Class instances (with or without a `toJSON`), subclasses
  of those built-ins and subclassed views stay opaque, so msgpackr, and an app's
  own `addExtension` for its classes, encodes them exactly as before; a view
  inside one keeps msgpackr's previous encoding. An app's own extension on a
  built-in type (`Set`, `Error`, `Float32Array`, `DataView`, ...) also wins, as
  far as an empty sample can tell: once per encode, an empty sample of each such type met in the rewrite is
  packed with the probe, and the type counts as built-in only if the sample read
  `moreTypes` and produced exactly the built-in bytes (`90` for a `Set`, `c4 00`
  for a view, the `[name, message, cause]` array for `Error('')`; a BigInt view
  must throw, as msgpackr's built-in path does even when empty). An app
  extension is checked first and normally writes an ext prefix, so its type stays
  opaque; one that writes exactly the built-in bytes for an empty value (an empty
  `bin` for an empty view) is not detected and its non-empty values are rewritten.
  The sample is a value the app never sent, so the app's extension also runs on
  it. In the fallback mode below, with no probe, the rewrite applies to those
  types regardless. A frame that takes the rewrite is encoded twice (probe, then
  `pack`), so a `toJSON` or getter on any value in it runs twice, and getters on
  rewritten containers can be read more than once (probe, scan, rewrite). A
  frame that reads `moreTypes` without a non-byte view (a `Set`, `Error`,
  `RegExp`, `ArrayBuffer` or plain `Uint8Array`) pays the scan, and for a `Set`
  or `Error` also the empty-sample check. A module-load self-check (a TypedArray and a `DataView` must
  read the option, a plain frame must not) falls back to the rewrite for every
  frame if msgpackr stops behaving this way (`test/msgpack-byte-views.test.ts`).
- **Error sanitization:** handler and transport boundaries redact SQLSTATE,
  constraint, relation, driver, host, SQLite, and network diagnostics to
  `Internal server error` before framing. Non-throwing storage-status payloads
  apply the same projection; SQLite disk-full retains its actionable detail.
- **Job release on disconnect with retry:** `releaseClientJobsWithRetry`
  (`tcp/clientRelease.ts:4-23`) retries cleanup up to 3 times with exponential
  backoff (100/200/400ms), independently of processing attempts. Exhaustion
  invokes the backend's `forceReleaseClientJobs`: memory/SQLite clear owned
  tracking and expire heartbeat/start state for stall recovery; PostgreSQL
  queue another transactional, token-fenced release of the retained lease
  session. If release cannot complete, eventual lease expiry remains available.
  Immediate release excludes renewed leases and stale delivery owners. Local
  eligible `cron:` deliveries are discarded; PostgreSQL uses ordinary release
  for dependency-protected cron IDs that cannot safely be discarded. See
  [Webhooks, Events & Job Logs](./webhooks-and-events.md).
- **Idempotency** is a command-level concern (`jobId`/`uniqueKey`/`dedup`), not a transport one; the transport delivers exactly the frames it parsed. `reqId` is purely for client-side response correlation and is echoed back verbatim, including on errors.
- **TLS startup invariant:** `readTlsMaterial` runs _before_ `Bun.listen` binds the port, so a bad cert/key path fails fast at startup instead of leaving a half-started listener.
- **Replaceable TLS listener:** with TLS the listener binds with `reusePort: true` (after a plain exclusive probe bind on a configured port other than `0`, so a busy port still fails with `Failed to listen at <host>` and a second broker cannot share it). `prepareTlsReload(material)` binds a second listener on the bound port with the new pair and the **same** `socketHandlers` object, so every connection, accepted by either listener, lives in the one `TcpConnectionRegistry`; `commit` points `server` at it and stops the old one with `stop(false)` (its connections stay open), `abort` stops the new one. `beginDrain()` and `stop()` refuse any later prepare. A plain listener binds exactly as before (no probe, no SO_REUSEPORT) and has no reload.
- **`stop()`** terminates every connection through `TcpConnectionRegistry.closeAll()` (including those a reload-retired listener accepted) and then stops the current listener; `broadcast()` frames the message once and fans it out through each connection's `SocketWriteQueue` (`tcp/connections.ts:148-158`).

## Configuration

| Env var / option                                                   | Default           | Effect                                                                                                                                                                                                                                                                                                                                                                                                                                       |
| ------------------------------------------------------------------ | ----------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `TcpServerConfig.port` / `TCP_PORT`                                | `6789`            | Listen port.                                                                                                                                                                                                                                                                                                                                                                                                                                 |
| `TcpServerConfig.hostname` / `HOST`                                | `0.0.0.0`         | Bind address.                                                                                                                                                                                                                                                                                                                                                                                                                                |
| `TCP_SOCKET_PATH`                                                  | -                 | **Reserved, currently inert for TCP**: it is resolved into config and shown in the startup banner (`bootstrap.ts:56-70`), but `bootstrap` never passes it to `createTcpServer` (`bootstrap.ts:177-182`) and `TcpServerConfig` has no socket-path field (`types/tcpServer.ts:9-18`), so the TCP listener always binds host/port. Only `HTTP_SOCKET_PATH` produces a Unix-socket bind (see [Configuration & Entrypoint](./configuration.md)). |
| `TcpServerConfig.authTokens` / `AUTH_TOKENS`                       | `[]`              | If empty, connections are auto-authenticated; otherwise `Auth` is required.                                                                                                                                                                                                                                                                                                                                                                  |
| `TcpServerConfig.idleTimeoutMs` / `TCP_IDLE_TIMEOUT_MS`            | `60000`           | Slowloris stall timeout (ms) for in-progress partial frames; `0` disables. Env: whole ms >= 0 (any length, `safeTimeout`); negative or unreadable env values (`-1`, `abc`) disable (`0`) with a warning, while misread forms (`1e12`, `30s`), unsafe integers, and invalid programmatic `TcpServerConfig` values (requires finite ms >= 0) fail server creation.                                                                            |
| `TcpServerConfig.maxWriteQueueBytes` / `TCP_MAX_WRITE_QUEUE_BYTES` | `67108864` (64MB) | Max buffered outbound bytes before dropping the connection; `0` disables. Env: whole bytes >= 0; negative or unreadable env values (`-1`, `abc`) disable (`0`) with a warning, while misread forms (`64MB`, `1e9`), unsafe integers, and invalid programmatic `TcpServerConfig` values fail server creation.                                                                                                                                   |
| `TcpServerConfig.tls` / `TLS_CERT_FILE` + `TLS_KEY_FILE`           | -                 | Native TLS termination (both files required). The bound listener is replaceable: `SIGHUP` reloads the pair (`prepareTlsReload`, [Security](./security-tls-auth.md)).                                                                                                                                                                                                                                                                         |
| `MAX_FRAME_SIZE` (constant)                                        | 64MB              | Hard cap on a single frame body; not env-tunable on the server (`FrameParser` constructor takes an override used in tests).                                                                                                                                                                                                                                                                                                                  |
| `MAX_CONCURRENT_PER_CONNECTION` (constant)                         | `50`              | Per-connection pipelining concurrency.                                                                                                                                                                                                                                                                                                                                                                                                       |

`PROTOCOL_VERSION = 3` and `SUPPORTED_CAPABILITIES = ['pipelining', 'separate-job-name']` are reported via the `Hello` handshake.

## Related Docs

- [TCP Server Command Handlers](./tcp-server-handlers.md): what `handleCommand` does with each frame.
- [Client Transport](./client-transport.md): the client side of this protocol (pool, reconnect, auto-batching).
- [Security: TLS, Auth, CORS](./security-tls-auth.md): `Auth`, token comparison, TLS files.
- [Rate Limiting & Concurrency Control](./rate-limiting-and-concurrency.md): the limiter consulted once per complete protocol frame.
- [Job Lifecycle (push / pull / ack / fail)](./job-lifecycle.md): semantics of the core commands and lock tokens.
- [HTTP / REST / SSE / WebSocket API](./http-api.md): the alternative transport.
- [Stats, Metrics & Monitoring](./stats-and-monitoring.md): `Hello`, `Ping`, `Stats`, `Metrics`, `Prometheus`.
