# Client Transport (TCP Pool, Reconnect, Batching)

> **Category:** Client SDK · **Source:** `src/client/tcpPool.ts`, `src/client/tcp/`, `src/client/tcpClient.ts`, `src/client/queue/addBatcher.ts`, `src/client/queue-events/tcpSubscription.ts`

## Purpose & Scope

Wire-level TCP client layer beneath the [Queue](./client-queue-sdk.md), [Worker](./client-worker-sdk.md), `FlowProducer`, and `QueueEvents` SDKs. Provides load-aware connection pooling (`TcpConnectionPool`), pipelined MessagePack request/response multiplexing (`TcpClient`), per-socket short-write buffering (`SocketWriteQueue`), overflow-safe exponential reconnect backoff (`ReconnectManager`), ping + command-timeout half-open recovery (`HealthTracker`), TLS/mTLS/SNI & Unix socket support, dedicated queue-event subscriptions (`TcpEventSubscription`), and transparent `add()` coalescing (`AddBatcher`).

Delegated: wire framing & native MessagePack codec ([TCP Protocol](./tcp-protocol.md)), server command semantics ([TCP Server Handlers](./tcp-server-handlers.md)), embedded mode (`embedded: true` bypasses this layer completely), and worker re-registration (`Worker` and `SandboxedRegistration` pin control RPCs and lifecycle listeners to the primary socket `clients[0]` via `src/client/tcp/poolControl.ts`).

## Public Interface

- **`TcpConnectionPool` (`tcpPool.ts`):** `connect()`, `send(cmd, opts?)`, `sendParallel(cmds)`, `reserveLongPoll(perConnection)` (returns `{ send, release }` lease bounded to `<= min(perConnection, floor(maxInFlight / 2))` so long-poll `WaitJob` holds cannot starve ordinary commands), `onReconnect(cb)`, `hello()`, `isConnected()`, `getConnectedCount()`, `getPoolSize()`, `addRef()`/`release()`/`setPoolKey()`, `close()`, `isClosed()`, `getHealth()`. Shared pool helpers: `getSharedPool`, `releaseSharedPool`, `closeAllSharedPools`.
- **`TcpClient` (`tcp/client.ts`):** `connect()`, `send(cmd, { timeout?, minTimeout? })`, `hello()`, `ping()`, `close()`, `isConnected()`, `getState()`, `getHealth()`, `getInFlightCount()`. Events: `connected`, `disconnected`, `reconnecting`, `maxReconnectAttemptsReached`, `error`, `warning` (`unknown_response` | `malformed_frame`), `health` (`ping_success` | `ping_failed` | `unhealthy`), and internal `queueEvent`. (`src/client/tcpClient.ts` is a deprecated re-export shim.)
- **`AddBatcher<T>` (`queue/addBatcher.ts`):** `enqueue(name, data, opts?)`, `flush()`, `waitForInFlight()`, `stop()`, `hasPending()`.
- **`ClientClosedError` & `isClientClosedError` (`tcp/errors.ts`):** globally branded (`Symbol.for('bunqueue.ClientClosedError')`) synthetic close rejection.

## Core Runtime Flows

### Pipelined Send & Framing

1. `TcpConnectionPool.send` picks the connected client with the lowest `getInFlightCount()` (round-robin tie-break, early exit on `0`), warming idle slots in the background for `poolSize > 1`; if all are down, round-robins to trigger reconnect.
2. `TcpClient.send` assigns a 31-bit `reqId` and uses a zero-queue fast path when connected with no backlog and in-flight budget available; otherwise queues in O(1) `CommandQueue` up to `maxInFlight` (`1` when `pipelining: false`). Encodes directly into a 4-byte length-prefixed frame via `encodeFramedMessagePack` (`src/shared/msgpack.ts`) and writes through a physical-socket-owned `SocketWriteQueue` (64 MiB cap; short writes retain exact tails; detaches oversized slabs; discarded on close/reconnect — never replayed).
3. Inbound `FrameParser.forEachFrame` dispatches validated `{ type: 'event', event }` envelopes to `queueEvent` before `reqId` correlation (invalid envelopes trigger malformed-stream reconnect; listener throws are isolated from decode). Responses resolve by `reqId`, clear their `safeTimeout`, update the 10-slot `Float64Array` latency ring buffer in `HealthTracker`, and drain more queued commands.

### Connection Ownership, TLS & Reconnect

- **Generation fencing (`generation`):** bumped on connect start, `close()`, and `forceReconnect()`. Every socket callback (`onData`, `onClose`, `onError`) ignores retired generations so a late timed-out socket close can never drop a healthy replacement socket.
- **`close()` wins:** bumps generation, rejects queued/in-flight commands and `connect()` waiters with distinct unaliased `Error` instances (`CommandQueue.rejectAll`/`rejectInFlight` and `cloneRejectionError` in `tcp/commandQueue.ts` + `tcp/runtime/{connectivity,health}.ts`, preserving `ClientClosedError` brand, `AuthError`, `AggregateError`, and `SystemError` fields so sibling callers decorating `error.context` never clobber one another), cancels reconnect, ends sockets, and closes any in-flight `createConnection`/`Auth` attempt on arrival.
- **Connect & TLS verification (`tcp/transport.ts`, `tcp/tls.ts`, `tcp/runtime/connectivity.ts`):** dials TCP or Unix `socketPath` with a `safeTimeout` connect deadline, enables `setNoDelay(true)` + `setKeepAlive(true, 15000)` (portable Node/Deno transport also corks `< 64 KiB` burst writes via microtask), and sends `Auth` when `token` is set (preserving `'Authentication failed'` without masking as `'Connection lost'`). Because `Bun.connect` does not auto-reject unauthorized TLS peers, `createConnection` pins `caFile` as bytes (`readFileSync`), resolves on `handshake` (not `open`), rejects with `TLS verification failed: <reason>` when verification is enabled, and still fails closed with `TLS handshake failed: <reason>` under `rejectUnauthorized: false` when `isTlsTransportFailure` detects a transport/protocol failure or unnegotiated cipher (early TCP reset, plaintext non-TLS peer, or TLS alert). Automatic SNI populates from DNS hostnames. `established` flips `true` only after `authenticate()` succeeds: a socket close during `Auth` calls `CommandQueue.rejectInFlight('Connection lost')` so `Auth` fails fast while queued user commands survive for `autoReconnect` (and `connecting` clears before rejecting queued commands when `autoReconnect: false`).
- **Reconnect & half-open recovery:** `ReconnectManager` backs off `min(reconnectDelay * 2^min(attempt-1, 1023), maxReconnectDelay)` + up to 30% jitter via `safeTimeout` (armed before emitting `reconnecting` so a closing listener cancels it). `HealthTracker` forces reconnect on `maxPingFailures` or `maxCommandTimeouts` (queued-only timeouts do not count toward dead-link detection; any success resets the counter; `forceReconnect` emits `'disconnected'` so `TcpEventSubscription` resubscribes and fires `onResubscribed`).
- **Auto-batching (`AddBatcher`):** `Queue.add` coalesces into `PUSHB` unless `durable` or disabled; flushes immediately when `activeFlushes === 0` (zero latency on sequential awaits) or `pending.length >= maxSize`, else arms `maxDelayMs` (`safeTimeout`); drops oldest 10% at `maxPending = 10_000`.
- **Close rejection filter (`installClientClosedFilter`):** suppresses leaked `ClientClosedError` rejections on `close()` using a globally branded listener (`Symbol.for('bunqueue.clientClosedRejectionFilter')`) that defers to any host `unhandledRejection` listener and otherwise steps aside and re-raises foreign errors so application crashes are never swallowed.

## Option Validation & Shared Pool Keys

Every `TcpClient`, `TcpConnectionPool`, `getSharedPool`, and `getSharedTcpClient` validates options upfront (`tcp/options.ts`) after normalizing compatible numeric strings (`port: '6789'`), fractional counts, and disabled-sentinel values (`pingInterval <= 0` -> `0`). `undefined`/`null` resolve from `DEFAULT_CONNECTION`.

| Option | Default | Accepted |
| --- | --- | --- |
| `host` / `port` / `socketPath` | `localhost` / `6789` / unset | Non-blank host / integer `1..65535` (or decimal string) / Unix path |
| `token` / `tls` | `''` / `false` | String (`false`/`0` = none) / `boolean \| ClientTlsOptions` |
| `poolSize` | `4` (Queue); `min(concurrency, 8)` (Worker) | `<= 65535` (`< 1` -> `1`, fractions ceil; `NaN`/`Infinity` throw) |
| `connectTimeout` / `commandTimeout` | `5000` / `30000` ms | Finite `>= 1` / `>= 1` or `Infinity` (`SendOptions.timeout` overrides per command; `minTimeout` sets floor) |
| `pingInterval` | `30000` ms | `0`, negative (`-> 0`), `Infinity` (off), or `>= 1` ms |
| `reconnectDelay` / `maxReconnectDelay` | `100` / `30000` ms | Base `> 0` or `Infinity` / ceiling `>= 1` or `Infinity` |
| `maxReconnectAttempts` / `maxCommandTimeouts` | `Infinity` / `3` | Whole `>= 0` or `Infinity` (`0` disables) |
| `maxPingFailures` / `maxInFlight` | `3` / `100` | Whole `>= 1` or `Infinity` (`WaitJob` long-poll holds need `maxInFlight >= 2`) |
| `autoReconnect` / `pipelining` | `true` / `true` | Booleans (`pipelining: false` caps in-flight to `1`) |
| `autoBatch` | `{ enabled: true, maxSize: 50, maxDelayMs: 5 }` | Internal `maxPending = 10_000`, `maxConcurrentFlushes = 4` |

Shared pools (`getSharedPool`, used by `Queue` when `poolSize === 4 && !token` and by `SandboxedWorker`) key on `poolSize` plus every normalized `ConnectionOptions` field (including full 64-bit token hash and hashed inline TLS PEMs) so distinct timeouts/tokens never share a pool. Each `Queue` releases its constructor ref at most once.

## Related Docs

- [TCP Protocol](./tcp-protocol.md) · [TCP Server Handlers](./tcp-server-handlers.md) · [Client SDK: Queue](./client-queue-sdk.md)
- [Client SDK: Worker](./client-worker-sdk.md) · [Shared Timers & Durations](./shared-timers.md) · [Security](./security-tls-auth.md)
