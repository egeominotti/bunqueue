# TCP Wire Protocol & Framing

> **Category:** Transport · **Source:** `src/infrastructure/server/{tcp.ts,tcp/,protocol.ts,protocol/,socketWriteQueue.ts}`, `src/domain/types/{commands/,responses/}`, `src/domain/response/builders.ts`, `src/shared/{msgpack.ts,msgpack/,msgpackValidate.ts,serialization.ts}`

## Purpose & Scope

Binary TCP transport layer (default `:6789`) carrying 4-byte length-prefixed MessagePack frames in both directions. Owns incremental frame assembly, single-pass native MessagePack encoding/decoding, per-connection pipelining, outbound short-write buffering, TLS listener swap (`prepareTlsReload`), event/stream fan-out, and transport DoS bounds.

Delegated: command semantics ([TCP Server Handlers](./tcp-server-handlers.md)), auth/TLS policy ([Security](./security-tls-auth.md)), protocol rate limiter ([Rate Limiting & Concurrency](./rate-limiting-and-concurrency.md)), client pool/reconnect ([Client Transport](./client-transport.md)), and HTTP/SSE/WS ([HTTP API](./http-api.md)). Complete 107-command wire schemas live in [Protocol](../protocol.md) and [Data Model](../data-model.md).

## Wire Format & Native MessagePack Codec

Every frame (request `Command`, reply `Response`, or unsolicited `EventEnvelope` / stream frame) uses:

```text
[4-byte big-endian u32 length][msgpack payload (length <= active maxFrameSize)]
```

- **Protocol discovery:** `Hello` negotiates `PROTOCOL_VERSION = 3` and `SUPPORTED_CAPABILITIES = ['pipelining', 'separate-job-name']` (top-level `job.name` separate from `job.data`).
- **Unsolicited envelopes (no `reqId`):** `SubscribeEvents` (`{ queue, eventTypes? }`, 1–32 names of 1–64 chars) emits `{ type: 'event', event: JobEvent }` coalesced per batch; `SubscribeJobStream` emits `{ type: 'stream', jobId, chunk }` (strictly monotonic `seq`) and terminal `{ type: 'streamEnd', jobId, state, result?, error?, truncated? }`.
- **Zero-dependency codec (`src/shared/msgpack/`):** single-pass `encodeMessagePack` / `encodeFramedMessagePack` / `decodeMessagePack`. On decode: verifies remaining bytes against every array/map/string/bin/ext header (blocking 5-byte `array32`/`map32` OOM bombs), enforces max nesting depth `128`, rejects disallowed extensions (`0x62`, `0x69`, `0x70`, `0x72`), validates trailing-value extensions (`0x65` Error, `0x73` Set, `0x78` RegExp) and `0x42` BigInt (1–32 bytes), validates UTF-8 (unrolled 4-byte ASCII fast path), rejects trailing bytes (`pos !== end`) and non-primitive map keys, copies `bin` slices into owned `Uint8Array`s (`copyBuffers: true`), and defines `'__proto__'` via `Object.defineProperty` without prototype mutation. Any `ArrayBufferView` or `ArrayBuffer` encodes directly as msgpack `bin` of its exact slice; structures nested `> 256` levels or circular throw `RangeError`. `src/shared/msgpackValidate.ts` stays exported for standalone iterative validation.

## Public Interface (`tcp.ts`, `protocol.ts`, `socketWriteQueue.ts`)

- **`createTcpServer(queueManager, config)`:** returns `{ server, connections, getConnectionCount, broadcast, beginDrain, stop, prepareTlsReload }`. Validates `idleTimeoutMs`, `maxWriteQueueBytes`, and `RATE_LIMIT_*` before binding (`readTlsMaterial` also runs before bind).
- **`FrameParser`:** `addData(data)` / `forEachFrame` parse in `O(total bytes)` with an offset cursor; buffer grows only with received bytes (capped at `maxFrameSize + 4`), compacts in place, and trims after large frames. Exceeding the active limit throws `FrameSizeError`, aborts the connection signal, writes an error, and closes the socket.
- **`SocketWriteQueue`:** serializes partial `socket.write()` tails ahead of later frames and flushes on `drain`. Detaches oversized backing `ArrayBuffer` slabs (`byteLength > 65_536 && > 2x chunk`) before buffering and clears flushed slots to shared `EMPTY_BYTES`. Exceeding `maxWriteQueueBytes` (`isOverBudget`) clears the queue and calls `terminate()`.

## Connection Lifecycle & Transport Invariants

- **Lazy init (TLS safety):** `TcpConnectionRegistry.init(socket)` is idempotent and runs in both `open` and the top of `data` so Bun TLS delivering `data` before `open` never drops frames or crashes.
- **Per-connection pipelining & rate bypass:** frames from one `data` event run concurrently under `Semaphore(50, 2048)` (`MAX_CONCURRENT_PER_CONNECTION = 50`, `MAX_QUEUED_PER_CONNECTION = 2048`). Authenticated connections bypass protocol rate limiting for `SETTLEMENT_COMMANDS` (`ACK`, `ACKB`, `FAIL`, `JobHeartbeat`, `JobHeartbeatB`, `Heartbeat`, `ExtendLock`, `ExtendLocks`, `MoveToWait`, `UnregisterWorker`) so owned work can always finish; intake/query commands and unauthenticated connections consume one token per complete frame.
- **Transport DoS bounds:** `PRE_AUTH_MAX_FRAME_SIZE = 16 KiB` while unauthenticated (raised to `MAX_FRAME_SIZE = 64 MiB` after `Auth`); `MAX_REQ_ID_LENGTH = 256`; `MAX_BATCH_COMMAND_ITEMS = 10_000`; `LineBuffer` 1 MiB (legacy JSON helpers unused by TCP); `validateJobData` 10 MiB JSON string characters (`Update` uncapped); slowloris `safeTimeout` armed **only** while `hasPartialFrame` is true (never disturbs healthy idle connections).
- **Malformed input & error sanitization:** non-msgpack bodies return `Invalid command format` and missing `cmd` returns `Invalid command` (preserving string `reqId`) without closing the socket. Storage internals are redacted to `Internal server error` before framing.
- **Disconnect & drain:** closing an initialized socket aborts its `AbortController` first (cancelling pending `PULL`/`PULLB` waiters), clears timers/queues/worker/rate-limiter state, emits `client:disconnected`, and calls `releaseClientJobsWithRetry` (3 attempts: 100/200/400 ms, then `forceReleaseClientJobs`; skipped on post-drain `closeAll(true)` so uncompleted active jobs survive for startup recovery). `beginDrain()` stops accepting new sockets and aborts the server drain signal while holding `PULL`/`PULLB` (`timeout > 0`) quietly until timeout or close.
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
