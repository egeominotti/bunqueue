# TCP Wire Protocol & Framing

> **Category:** Transport · **Source:** `src/infrastructure/server/{tcp.ts,tcp/,protocol.ts,protocol/,socketWriteQueue.ts}`, `src/domain/types/{commands/,responses/}`, `src/domain/response/builders.ts`, `src/shared/{msgpack.ts,msgpack/,msgpackValidate.ts,serialization.ts}`

## Purpose & Scope

Binary TCP transport layer (default `:6789`) carrying 4-byte length-prefixed MessagePack frames in both directions. Owns incremental frame assembly, single-pass native MessagePack encoding/decoding, per-connection pipelining, outbound short-write buffering, TLS listener swap (`prepareTlsReload`), event/stream fan-out, and transport DoS bounds.

Delegated: command semantics ([TCP Server Handlers](./tcp-server-handlers.md)), auth/TLS policy ([Security](./security-tls-auth.md)), protocol rate limiter ([Rate Limiting & Concurrency](./rate-limiting-and-concurrency.md)), client pool/reconnect ([Client Transport](./client-transport.md)), and HTTP/SSE/WS ([HTTP API](./http-api.md)). Complete 127-command wire schemas live in [Protocol](../protocol.md) and [Data Model](../data-model.md).

## Wire Format & Native MessagePack Codec

Every frame (request `Command`, reply `Response`, or unsolicited `EventEnvelope` / stream frame) uses:

```text
[4-byte big-endian u32 length][msgpack payload (length <= active maxFrameSize)]
```

- **Protocol discovery:** `Hello` negotiates `PROTOCOL_VERSION = 3` and `SUPPORTED_CAPABILITIES = ['pipelining', 'separate-job-name']` (top-level `job.name` separate from `job.data`), and returns `{ server, version }` (used by `Queue.getVersion()`).
- **Unsolicited envelopes (no `reqId`):** `SubscribeEvents` (`{ queue, eventTypes? }`, 1-32 names of 1-64 chars, including `groups:paused` and `groups:resumed`) emits `{ type: 'event', event: JobEvent }` coalesced per batch; `SubscribeJobStream` emits `{ type: 'stream', jobId, chunk }` (strictly monotonic `seq`) and terminal `{ type: 'streamEnd', jobId, state, result?, error?, truncated? }`.
- **v7 additive wire fields & commands:** `PUSH`/`PUSHB`/`PUSHF` accept optional `telemetry?: { metadata?, omitContext? }`; `PULLB` accepts `group.batch?: { minSize, timeoutMs }`; `SetConcurrency` and `SetGroupConcurrency` accept optional `ttlSeconds`; `Obliterate` accepts optional `{ force?, count? }`; `UpdateResult` persists lease-fenced active Observable checkpoints (`{ ok: true, applied }`); and 14 group admin commands (`GetGroups`, `GetGroupsByStatus`, `GetGroupsCount`, `GetGroupsCountByStatus`, `GetGroupStatus`, `GetGroupJobs`, `GetCountsPerPriorityForGroup`, `DeleteGroup`, `DeleteGroups`, `GetGroupMeta`, `RemoveGroupMeta`, `RemoveOrphanedJobs`, `RepairMaxedGroup`, `RepairStalledKey`) live under `src/domain/types/commands/groups.ts` and `src/infrastructure/server/handlers/groupAdmin.ts`.
- **Zero-dependency codec (`src/shared/msgpack/`):** single-pass `encodeMessagePack` / `encodeFramedMessagePack` / `decodeMessagePack` / `decodeTcpCommand`. On encode: zero-`DataView` `64 KiB` initial reusable slab (reset when `> 512 KiB`, shared big-endian writers in `ext.ts` using bit-shifts and `Buffer.writeDoubleBE`/`writeBigInt64BE`/`writeBigUInt64BE` with a static 8-byte scratch fallback), inline ASCII fast paths for `< 32`-char `fixstr` and `32..64`-char `str8` (covering 36-char UUIDv7 `id`/`token` without `copyWithin`), module-cached `Buffer.prototype.utf8Write`, direct `bin` encoding for any `ArrayBufferView` or `ArrayBuffer`, `RangeError` cycle/depth `> 256` protection, and direct 4-byte framed writes via `encodeFramedMessagePack` across `serializeTcpResponse`, `tcpErrorResponse`, `TcpConnectionRegistry` event fan-out, and `jobStreamSubscriptions`. On decode: zero per-frame `DataView` allocation (native `Buffer.readDoubleBE`/`readFloatBE`/`readBigInt64BE`/`readBigUInt64BE` with 8-byte scratch fallback), 2048x2-way collision-free fixstr key cache with zero RegExp surrogate filtering and inline `fixstr` key path in `readMap`, `String.fromCharCode` for `<= 4` ASCII bytes and `Buffer.toString('latin1')` for `5..64` ASCII bytes, upfront remaining-byte bounds against array/map/string/bin/ext headers (blocking 5-byte `array32`/`map32` OOM bombs), max nesting depth `128`, disallowed-extension rejection (`0x62`, `0x69`, `0x70`, `0x72`), trailing-value extension checks (`0x65`, `0x73`, `0x78`) and `0x42` BigInt (`1..32` bytes), UTF-8 validation (unrolled 4-byte ASCII fast path), zero trailing bytes (`pos !== end`), non-primitive map-key rejection, owned `bin` copies (`copyBuffers: true`), and safe `'__proto__'` `Object.defineProperty`.
- **Zero-decode `job.data` pass-through (`rawData.ts`, `rawScan.ts`, `tcpDecode.ts`):** `decodeTcpCommand` streams `PUSH` and `PUSHB` `"data"` spans through the flat iterative `tryScanJsonSafeMsgpack` scanner (local `pos` register, static `Int32Array(132)`/`Uint8Array(132)` container stacks, strict pure-JSON opcode subset, string-only map keys, UTF-8/depth validated, `<= MAX_FAST_RAW_DATA_BYTES = 1_400_000` guaranteeing `<= 8.4 MB < 10 MB` worst-case 6x `\uXXXX` JSON expansion) and wraps an independent owned `Uint8Array` copy in `RawMsgpackData` (zero batch-frame pinning). `validateJobData` accepts `RawMsgpackData` in O(1) without `JSON.stringify`, `CompactJob` stores `_rawData` lazily for zero-decode SQLite BLOB writes (`rawJobDataBytes`) and `PULL`/`PULLB` `memcpy` (`encodeCompactJob`), and any non-fast-path payload (`BigInt`, `bin`, `Date`/ext, non-string map keys, `> 1.4 MB`, malformed bytes, legacy `name === undefined`, flow `parentId`) rewinds transparently to full decode + `JSON.stringify`. `src/shared/msgpackValidate.ts` stays exported for standalone iterative validation.

## Public Interface (`tcp.ts`, `protocol.ts`, `socketWriteQueue.ts`)

- **`createTcpServer(queueManager, config)`:** returns `{ server, connections, getConnectionCount, broadcast, beginDrain, stop, prepareTlsReload }`. Validates `idleTimeoutMs`, `maxWriteQueueBytes`, and `RATE_LIMIT_*` before binding (`readTlsMaterial` also runs before bind). Inbound `data` events iterate frames zero-copy via `frameParser.forEachFrame`, decoding and validating synchronously with a zero-array single-frame fast path before fanning out pipelined chunks under `Semaphore(50, 2048)`.
- **`FrameParser`:** `addData(data)` (returning owned `Uint8Array` slices) and zero-copy `forEachFrame` (passing socket `Buffer` views directly without `Buffer -> Uint8Array` materialization) parse in `O(total bytes)` with an offset cursor; buffer grows only with received bytes via `Buffer.allocUnsafeSlow` when available (capped at `maxFrameSize + 4`), compacts in place, trims into a fresh compact buffer after large frames, and releases via `clear()` on drain so idle connections hold 0 parser buffer RAM. Exceeding the active limit throws `FrameSizeError`, aborts the connection signal, writes an error, and closes the socket.
- **`SocketWriteQueue`:** serializes partial `socket.write()` tails ahead of later frames and flushes on `drain`. Detaches oversized backing `ArrayBuffer` slabs (`byteLength > 65_536 && > 2x chunk`) before buffering and clears flushed slots to shared `EMPTY_BYTES`. Exceeding `maxWriteQueueBytes` (`isOverBudget`) clears the queue and calls `terminate()`.

## Connection Lifecycle & Transport Invariants

- **Lazy init (TLS safety):** `TcpConnectionRegistry.init(socket)` is idempotent and runs in both `open` and the top of `data` so Bun TLS delivering `data` before `open` never drops frames or crashes.
- **Per-connection pipelining & rate bypass:** frames from one `data` event run concurrently under `Semaphore(50, 2048)` (`MAX_CONCURRENT_PER_CONNECTION = 50`, `MAX_QUEUED_PER_CONNECTION = 2048`). Authenticated connections bypass protocol rate limiting for `SETTLEMENT_COMMANDS` (`ACK`, `ACKB`, `FAIL`, `JobHeartbeat`, `JobHeartbeatB`, `Heartbeat`, `ExtendLock`, `ExtendLocks`, `MoveToWait`, `UpdateResult`, `UnregisterWorker`) so owned work can always finish; intake/query commands and unauthenticated connections consume one token per complete frame.
- **Transport DoS bounds:** `PRE_AUTH_MAX_FRAME_SIZE = 16 KiB` while unauthenticated (raised to `MAX_FRAME_SIZE = 64 MiB` after `Auth`); `MAX_REQ_ID_LENGTH = 256`; `MAX_BATCH_COMMAND_ITEMS = 10_000`; `LineBuffer` 1 MiB (legacy JSON helpers unused by TCP); `validateJobData` 10 MiB JSON string characters (`Update` uncapped); slowloris `safeTimeout` armed **only** while `hasPartialFrame` is true (never disturbs healthy idle connections).
- **Malformed input & error sanitization:** non-msgpack bodies return `Invalid command format` and missing `cmd` returns `Invalid command` (preserving string `reqId`) without closing the socket. Storage internals are redacted to `Internal server error` before framing.
- **Disconnect & drain:** closing an initialized socket aborts its `AbortController` first (cancelling pending `PULL`/`PULLB` waiters), clears timers/queues/worker/rate-limiter state, emits `client:disconnected`, and calls `releaseClientJobsWithRetry` (3 attempts passing `{ preserveOnError: true }` with 100/200 ms backoffs between attempts so unreleased tracking survives `LockTimeoutError` retries and reaches `forceReleaseClientJobs` on persistent contention; skipped on post-drain `closeAll(true)` so uncompleted active jobs survive for startup recovery). `beginDrain()` stops accepting new sockets and aborts the server drain signal while holding `PULL`/`PULLB` (`timeout > 0`) quietly until timeout or close.
- **Replaceable TLS listener:** TLS binds with `reusePort: true` after an exclusive probe bind (non-zero ports) so `prepareTlsReload(material)` can bind a replacement listener sharing the same `socketHandlers` and `TcpConnectionRegistry`, then stop the old listener (`stop(false)`) without dropping active connections.

## Configuration

| Option / Env var | Default | Effect |
| --- | --- | --- |
| `TCP_PORT` / `HOST` | `6789` / `0.0.0.0` | Listen port and host (`TCP_SOCKET_PATH` is reserved/inert; only `HTTP_SOCKET_PATH` binds Unix sockets) |
| `AUTH_TOKENS` | `[]` | Empty = auto-authenticated; non-empty requires `Auth` |
| `TCP_IDLE_TIMEOUT_MS` | `60000` | Slowloris partial-frame timeout (`0` disables; negative/unreadable env warns -> `0`; misread errors) |
| `TCP_MAX_WRITE_QUEUE_BYTES` | `67108864` (64 MiB) | Outbound write-queue cap (`0` disables; same env validation; client transport uses fixed 64 MiB) |
| `TLS_CERT_FILE` + `TLS_KEY_FILE` | unset | Native TLS termination + `SIGHUP` hot reload |

See [Upgrade compatibility](./configuration.md#upgrade-compatibility-with-2910) and [Rate Limiting Configuration](./rate-limiting-and-concurrency.md#configuration).

## Related Docs

- [TCP Server Handlers](./tcp-server-handlers.md) · [Client Transport](./client-transport.md) · [Security](./security-tls-auth.md)
- [Rate Limiting & Concurrency](./rate-limiting-and-concurrency.md) · [Protocol](../protocol.md) · [Data Model](../data-model.md)
