# Go SDK invariants

These are the contracts that Go implementation changes must preserve. Protocol
shapes come from [docs/protocol.md](../../docs/protocol.md); file ownership and
commands are summarized in [CLAUDE.md](CLAUDE.md).

## Connection and frame state

- Each TCP frame is a four-byte big-endian length plus one MessagePack map. The
  payload alone is capped at 64 MiB and sent with pooled outbound buffers and
  zero-copy `net.Buffers` framing. Incoming frames read through a persistent
  per-connection `bufio.Reader` and reusable `<= 64 KiB` `readBuf` (both reset
  on socket close/reconnect, with incremental chunked growth above 64 KiB and
  defensive copies for all retained decoded `[]byte` values so they never alias
  `readBuf`), and are validated iteratively before decoding (checking all
  32-bit container/string/binary/ext lengths against remaining bytes, nesting
  depth `<= 128`, reserved `0xc1`, root map tag, and trailing bytes).
- Hot RPC replies (`PUSH`, `PUSHB`, `PULLB`, `ACK`, `ACKB`, `GetJobs`) decode
  directly from validated frame bytes through `callTypedWithGen`, `mpReader`,
  and typed `wireJob` (with concurrency-safe lazy `Job.RawMap()` materialization
  and internal `sync.Once` caching without mutating `Job.Raw`), preserving identical `reqId` correlation, event skipping,
  and error classification as untyped `Call()`.
- `Connection` serializes calls with its mutex, exposes lock-free atomic
  `IsConnected()` and `Generation()`, clones `*TLSOptions` on construction,
  rejects `nil` commands, and copies caller command maps before attaching
  `reqId`. Every call receives a fresh `reqId` and one absolute read/write
  deadline covering the complete round trip: server-pushed `{ type: "event" }`
  frames are skipped, pre-parse `ok: false` errors with absent or `nil` `reqId`
  return immediately, and missing/mismatched `reqId` on `ok: true` or non-nil
  mismatches tear down the desynced connection with `*ConnectionError`.
- `Auth` is the first frame after every connect and is bounded by the remaining
  `ConnectTimeout`. Failed auth (including pre-write errors) always closes the
  socket and cannot advance the connection generation, flip `IsConnected()` or
  `hasConnected`, or emit `"connected"`/`"reconnect"`.
- Read/write timeout, truncation, invalid or `nil` (`0xc0`) MessagePack frames,
  and oversized frames close the socket (write timeouts classify as
  `*CommandTimeoutError` with `"timeout"` telemetry, while graceful `interrupt()`
  calls classify as `*ConnectionError` without `"timeout"` telemetry). A later
  call reconnects and authenticates instead of continuing on a framing-ambiguous
  stream.
- MessagePack ext-0 payloads validate non-negative lengths and drain without
  heap allocations for small payloads (`<= 64` bytes via `io.ByteReader` /
  stack buffer; larger via `io.CopyN(io.Discard, ...)`), and `normalizeIncoming`
  mutates maps/slices in place only when a slot holds `jsUndefined`.
- TLS verification is on by default. Telemetry is payload-free, skips
  allocations when `OnEvent == nil`, runs outside the connection mutex, and
  recovers callback panics.

## Go values and wire options

- `encodeFrame` applies `jsSafe` (non-reflective fast path for primitives,
  `[]byte`, `[]string`, `time.Time`, `[]any`, and `map[string]any` with
  stack-backed cycle tracking, falling back to reflection for custom types;
  enforcing depth `<= 128`) and MessagePack compact integers. Typed maps, slices (keyed by
  `{kind, typ, ptr, len}` so non-cyclic prefix sub-slices and empty slices never
  false-positive), pointers, structs, and interfaces all receive the same
  int64/uint64 conversion, non-string-key rejection, and cycle guard.
- `time.Time` becomes JavaScript-safe Unix milliseconds. Incoming msgpackr
  extension type 0 is normalized recursively to `nil`.
- `PUSH`, `PUSHB`, `Cron`, and `Update` preserve explicit `nil` `data`; `ACK`
  preserves explicit `nil` `result`. `PUSH` and `PUSHB` encode job names in
  top-level `name` and preserve `data` unchanged, including a user-owned
  `data.name`, scalar, slice, or nil. `Job.Data()` therefore returns `any`;
  legacy envelopes alone lose their string `name` marker during decoding.
- Scheduler identity uses `name`, spawned jobs use `jobName`, and scheduler
  `data` remains user-owned. `UpsertJobScheduler` rejects negative `EveryMs` and
  unrecognized or mis-typed `template.Opts` entries loudly.
- `optionsToWire` accepts both `map[string]any` and `JobOptions` for nested
  `deduplication`, `debounce`, and `group`, forwards `groupMaxSize` and
  normalized `groupId`, validates optional `weight` as a positive safe integer
  (`1..2^53-1`) before transport (omitting `weight` on `PUSH`/`PUSHB`/`PUSHF`
  wire frames when unset, `nil`, or `1`, and encoding values `> 1` via
  `jsSafe`), and rejects unknown keys or invalid option types. `Job.Weight()`
  returns the effective `int64` weight (defaulting to `1`). Meaningful zero and
  false values cannot be compacted away.

## Queue identity and idempotency

- `AddBulk` (`PUSHB`) renames `JobOptions["jobId"]` to wire `customId`, while
  single `Add` (`PUSH`) forwards `jobId` directly (renamed server-side). The
  broker, not a client-side check-then-write sequence, owns custom-ID
  idempotency.
- Bulk request/response ordering and ID correlation cannot lose or duplicate a
  member. Retrying a custom ID must identify the existing logical job.
- Invalid payload graphs, unsafe numbers, and option keys detected locally fail
  before a frame is written. Outside `FlowProducer`, queue-name validation is
  authoritative at the broker.
- Unique-key, deduplication, delay, priority, and LIFO values are forwarded
  without client-side scheduling reinterpretation.

## Worker concurrency and leases

- Pull, command/ACK, and heartbeat traffic use independent connections. A long
  poll cannot block completion or renewal. `RegisterWorker`, `Heartbeat`, and
  `UnregisterWorker` share `heartbeatConnection` so PostgreSQL `clientId`
  fencing always matches; `JobHeartbeatB` runs independently even if `Heartbeat`
  fails.
- The bounded goroutine pool never exceeds configured concurrency. Shared held
  leases and lifecycle state remain synchronized, including during concurrent
  `Stop`/`Close`. `Worker.Run()` guards against duplicate concurrent runs
  (`ErrWorkerAlreadyRunning`), `Stop()` before `Run()` exits immediately,
  `Stop()`/`Close()` interrupt idle `PULLB` and hung startup/poll or post-drain
  `heartbeatConnection` calls promptly while keeping `PULLB` open until active
  leases (`hasActiveLeasesLocked()`) finish or transition so unrenewed
  deliveries are not prematurely requeued on broker disconnect, late post-stop
  `PULLB` batches are released via best-effort `MoveToWait` without executing,
  `Close()` drains in-flight jobs while keeping job heartbeats alive, and
  `"closed"` is emitted once outside `closeOnce` so re-entrant `Close()` never
  deadlocks.
- A worker registers on `heartbeatConnection` (serialized by `registerMu`,
  recording the exact connection generation returned under `Connection.mu`)
  before pulling, after pull-connection reconnects (disconnecting stale
  `heartbeatConnection` without dropping the pulled batch), and immediately when
  `Heartbeat` returns `"Worker not found"`. `sendHeartbeat` short-circuits on
  connection/timeout registration errors and chunks `JobHeartbeatB` at `10_000`
  items per command.
- `PULLB` batches are pre-validated (`jobs` maps with non-empty string `id` and
  matching non-empty string `tokens`) before dispatching any processor goroutine.
  Optional pull predicates (`MinWaitMs`, `MinWaiting`) clamp to `[0, 2^53-1]`
  and are omitted from `PULLB` when `0` for backward compatibility. Optional
  `WorkerOptions.Tags` capability filters validate up to 64 entries (each
  1..256 UTF-16 code units, no NUL bytes), deduplicate in first-seen order with
  defensive copies on input and `Worker.Tags()`, omit `"tags"` on `PULLB` when
  empty, and fail fast in `Worker.Run()` before any wire frame on invalid input.
  Optional `WorkerOptions.Name` trims and validates custom worker names
  (1..256 UTF-16 code units, no NUL rune; empty falls back to `WorkerID`),
  exposes the effective name via `Worker.Name()`, forwards `"workerName"` on
  `PULLB` only when a custom name is configured, and fails fast in
  `Worker.Run()` / `pollOnce()` before any wire I/O on invalid input; jobs
  expose broker-recorded attribution via `Job.ProcessedBy()`.
  Default `WorkerID` truncates hostnames so the ID is always `<= 256` UTF-8
  bytes, and reconnect/terminal-retry backoffs apply bounded jitter.
- Every active delivery is tracked by a unique delivery ID paired with
  `(jobID, token)` and releases its semaphore slot before removing the active
  entry, so re-delivered job IDs cannot delete newer lease tokens or corrupt
  `freeSlots()`. Lease-bound `Job` transitions inside a processor
  (`MoveToDelayed`, `MoveToWaitingChildren` when moved, `MoveToWait`,
  `ChangeDelay`, `Discard`) suppress further lease heartbeats and skip auto-`ACK`/`FAIL`.
  Worker `ACK`/`ACKB`/`FAIL` retry transient connection/timeout/broker
  rejections up to 5 times with jittered exponential backoff while failing fast
  on permanent errors. Concurrent completions decouple processor slots from
  broker ACK RTT: on processor success, `runJob` releases `<-w.slots` before
  acquiring `w.mu` to mark `slotReleased` and enqueue a channel-free
  `pendingAck` into the double-buffered dynamic-frontier batcher (`ACK` for
  solo completions, `ACKB` for `>= 2` items, flushing immediately when
  `len(pending) >= maxBatch` or no unsettled active ACK candidates remain,
  isolating item-scoped permanent rejections via individual `ACK` fallback).
  Active deliveries remain tracked in `w.active` until broker ACK settles so
  leases keep renewing, `"drained"` waits for ACKs, and `Close()` keeps `PULLB`
  open and drains `ackFlushWG` completely before stopping heartbeats or closing
  `commandConnection`. `freeSlotsLocked()` bounds processor concurrency to
  `w.concurrency` and enforces pending-ACK backpressure at `maxPendingAcks()`
  (`max(concurrency*4, effectiveAckBatchMax()*2)` capped at
  `maxBatchCommandItems`).
- Saturated `pollOnce` waits wake immediately on `slotChanged` whenever
  `freeSlots()` transitions `0 -> >0` (with `stopCh` cancellation and a 20 ms
  safety fallback timer).
- Positive finite heartbeat intervals create one ticker, with a period clamped
  to [1 ms, max `time.Duration`] so it can never panic. Zero, negative, NaN,
  infinity, or `DisableHeartbeat` create none.
- A pull that returns no jobs is followed by a pause, as in the main client's
  `polling.ts`: 50 ms after a non-blocking pull (poll timeout 0), 10 ms after
  a long poll. The pull loop never re-polls an empty queue with zero delay.
  Lock TTL and connection timeouts at or below zero fall back to their
  defaults, never to a past deadline.
- Every wait in the pull loop is interruptible: the empty-pull pause, the
  error backoff, the busy-slot wait, and the in-flight `PULLB` socket stop
  promptly when `Stop` or `Close` runs.
- Processor panics (including wrapped `*UnrecoverableError` via `errors.As`)
  become failures with the real stack, preserve the panicking `error` cause via
  `Unwrap()` for `errors.Is`/`errors.As`, and do not kill the worker.
  “completed” is emitted only after successful ACK; unrecoverable errors skip
  retries.
- Successful transport does not imply that a terminal transition applied.
  `{applied:false, reason:"already-finalized"}` is an authoritative no-op:
  release the held lease without incrementing counters or emitting
  `completed`/`failed`. Malformed terminal evidence emits `error`.

## FlowProducer and atomic PUSHF

- `flowPlanner` performs no network I/O. It validates 256-byte name/queue
  bounds, queue syntax `^[a-zA-Z0-9_\-.:]+$`, depth/job limits, reserved data,
  option ownership, and unique colon-free IDs before commit.
- Custom `jobId` is carried as `customId`; otherwise `randomFlowID` uses
  cryptographic randomness and produces a canonical UUIDv4.
- The planner alone owns `parentId`, `dependsOn`, and `childrenIds`. Repeat,
  deduplication, and debounce options are not composable with an atomic flow and
  are rejected before transport.
- Child and parent links are reciprocal in the single request. Every child
  names its parent; every parent lists the same children as dependencies and
  children. The plan is emitted child-before-parent.
- `AddChain` links each step only to its immediate predecessor. Go enforces flat
  chains statically: `ChainStep` has no `Children` field, so nested chain input
  does not compile.
- A non-empty plan performs exactly one `PUSHF`; there are no observable partial
  pushes, parent backpatch calls, cancellation loops, or rollback races.
- A timeout after `PUSHF` is an ambiguous outcome because commit may already be
  durable. Retried production graphs use the same explicit
  `JobOptions["jobId"]` on every node. A retry either commits after a
  non-commit or receives `already exists`; the SDK surfaces that collision for
  reconciliation and never fabricates successful snapshots.
- `validateFlowSnapshots` accepts only the exact planned count with unique,
  known IDs and the expected queue for each ID. Snapshot order may differ;
  identity and queue may not.

## Query, control, and admin surfaces

- Unwrap each response according to its handler: logs/workers/webhooks and
  child values live under `data`, while pause and progress values are top-level.
  `Queue.GetJobLogs` formats `{timestamp, level, message}` entries as
  `"[level] message"` (preserving plain strings).
- Only APIs declared nullable convert a broker not-found error to `nil`.
  Authentication, transport, and response-shape errors (missing `job` in
  `GetJob`/`GetJobByCustomID`/`FlowProducer.GetFlow`, missing `id`, mismatched
  `AddBulk` `ids`, non-not-found `WaitForJob` `GetState` errors, malformed
  `MoveJobToFailed` outcome) remain visible.
- `Queue.Remove` probes `GetState` on legacy `"not found"` refusals and treats
  only `"unknown"` as absent; `Queue.AddWebhook` scopes registrations to
  `q.Name`; `Job` control methods forward the bound lease token automatically.
- Buffered SQLite queries require observable-state polling in tests. Fixed
  sleeps are not a substitute for the expected state.
- Scheduler limit removal, explicit pointer booleans, webhook field names,
  rate-limit duration/TTL, DLQ operations, and worker stats match the server
  command definitions.
- Incremental job streaming (`Job.Stream`, `Queue.GetJobStream`, `Queue.StreamJob`)
  validates job IDs (1..256 UTF-16 code units), event names (default `"chunk"`,
  trimmed 1..64 UTF-16 code units, no `\r`/`\n`/`\0`, `"done"` reserved), JSON
  payloads (`<= 65536` UTF-8 bytes without HTML-escape inflation, explicit `nil`
  preserved), and non-negative cursors (`AfterSeq`, `Limit`) before any wire I/O.
  `Job.Stream` forwards the bound lease token when non-empty. `Queue.StreamJob`
  uses a dedicated connection reusing the SDK's TCP/TLS/Auth handshake, buffers
  any pre-ACK stream frames, enforces strict monotonic `seq` order, unblocks on
  `ctx.Done()` without deadlocking under channel backpressure, sends best-effort
  `UnsubscribeJobStream`, and always closes its socket and channels.

## Generated, mutation, and broker tests

- `go test -run 'FlowPlanner|FlowProducerRejectsOwnedTopology|FlowCommit|RandomFlowID' -count=1 -v ./...`
  runs Rapid 1.3.0 shrinking properties and focused flow regressions.
- Rapid prints a replay seed and may write a failfile under
  `testdata/rapid/<test>/`. Reproduce with
  `go test -run '<test>' -rapid.seed=<seed> -count=1`; preserve the minimized
  counterexample as a deterministic regression once the bug is confirmed.
- Gremlins 0.6.0 is pinned by the install command in [README.md](README.md).
  `gremlins unleash --config .gremlins.yaml` mutates only the planner, secure ID
  generator, and pure snapshot validator. Its machine-readable report is
  `build/gremlins.json`.
- `go test -v ./... -count=1`, focused `-race` checks, the native fuzz target,
  cross-language conformance, and `bun run test:sandbox:sdk` cover the real
  broker path. On failure retain the Rapid seed/failfile, exact command, server
  log, and sandbox report rather than rerunning without evidence.
