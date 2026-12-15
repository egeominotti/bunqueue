# Changelog

All notable changes to the bunqueue Go SDK are documented here.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Performance

- **Typed wire decoding & zero-alloc read/codec hot paths (`connection_typed.go`, `wire_decode*.go`, `wire_job*.go`, `connection_wire.go`, `connection_codec.go`, `wire_safety.go`, `options.go`, `job.go`, `queue.go`, `queue_query.go`):** Reuse a per-connection `<= 64 KiB` `readBuf` (keeping incremental growth above 64 KiB and defensive copies on all decoded `[]byte` values), add a zero-dependency MessagePack cursor (`mpReader`) and typed `wireJob` with lazy `Job.RawMap()` caching for `PUSH`, `PUSHB`, `PULLB`, `ACK`, `ACKB`, and `GetJobs` while preserving full `validateMsgpackFrame` DoS checks and strict `reqId` correlation, eliminate `ext-0` `io.LimitedReader` and `normalizeIncoming` `convTslice` allocations, add a zero-alloc `[]string` fast path in `jsSafeFast`, and eliminate the `optionsToWire` `compact(out)` double-map allocation.
- **Non-blocking async ACK decoupling (`worker.go`, `worker_poll.go`, `worker_process.go`, `worker_ack_batch.go`, `worker_ack_flush.go`):** Release processor concurrency slots before awaiting broker `ACK`/`ACKB` RTT while keeping deliveries tracked in `w.active` until broker settlement (preserving lease heartbeats, unrenewed `Close()` drain semantics, and `"drained"` ordering), add pending-ACK backpressure in `freeSlotsLocked()`, eliminate per-job ACK channels on the hot path, and double-buffer `ackPending`/`ackFlushBuf`.

### Fixed

- **Graceful `Worker.Close()` / `Worker.Stop()` lease preservation during drain (`worker.go`, `worker_poll.go`, `worker_process.go`):** Keep the `PULLB` connection open while active leases (`hasActiveLeasesLocked()`) are draining instead of interrupting it before `inFlight.Wait()`, preventing the broker from immediately requeuing unrenewed (`renewalCount === 0`) deliveries on socket disconnect. Interrupt `PULLB` immediately when idle or once the final active lease finishes or transitions so blocked 30 s long-polls exit promptly after drain, and release any late post-stop `PULLB` batch back to waiting via best-effort `MoveToWait` without executing it (`worker_close_drain_regression_test.go`).

### Added

- BullMQ backoff jitter and custom worker backoff strategies (`C26`): add `BackoffOptions` (`Type`, `Delay`, `MaxDelay`, `Jitter`) and `BackoffStrategy` callback type, validate `backoff.jitter` in `[0, 1]` before wire I/O in `optionsToWire`, `applySchedulerJobOpts`, and `jsSafe`, add optional `WorkerOptions.BackoffStrategy` invoked on retryable custom `backoffConfig.type` failures (forwarding `FAIL.retryDelay` for `>= 0`, marking `unrecoverable` for `-1`, and emitting `"error"` with broker fallback on panic or `< -1`), and wire `backoffStrategy` (`linear150`, `zero`, `abort`) in `sdk/conformance/drivers/go/process.go`.
- BullMQ `KeepJobs` retention policies (`removeOnComplete` and `removeOnFail`): add `KeepJobs`, `KeepJobsPolicy`, and constructors `KeepJobsBool`, `KeepJobsCount`, and `KeepJobsSpec` with pre-transport validation (`bool`, safe integer `>= -1`, or `{Age, Count, Limit}`), JSON and MessagePack wire marshaling, `Queue.Add` / `Queue.AddBulk` / `FlowProducer` / `UpsertJobScheduler` serialization, and `WorkerOptions.RemoveOnComplete` / `WorkerOptions.RemoveOnFail` forwarding on `ACK`, `ACKB` (`removeOnCompletes`), and `FAIL` (`removeOnFail`) whenever active; wire retention parsing and `until.processed` in `sdk/conformance/drivers/go/`.
- Worker `lockRenewalFailed` (`#223`), `locksRenewed`, and `closing` events (`C24`): parse `JobHeartbeatB` `data.stale` (with per-ID `JobHeartbeat` fallback for older brokers omitting `stale` when `count < len`), fence rejections per `activeDelivery` so each lost delivery emits `lockRenewalFailed` (`[]string`) at most once without firing on local completion races or transient errors, emit `locksRenewed`, and wire `observeLockRenewalFailed` in `sdk/conformance/drivers/go/process.go`.

### Testing

- **Zero-mock Go SDK test suite (`sdk/go/real_tcp_proxy_test.go`):** Eliminated `scriptedConn`, `scriptedConnection`, `fakeBroker`, `startFakeBroker`, `writeFakeFrame`, `FlowProducer.call` test overrides, and scripted `net.Pipe()` MsgPack responders across `18` Go SDK test files, running all unit, property, and race-detector suites against real spawned `bunqueue` brokers with transparent `startRealTCPProxy` wire fault injection.
- The e2e test server binds `127.0.0.1` and is ready only when the process is
  alive and both of its listeners answer (TCP, then HTTP `/healthz`). If it
  exits on a port another process took between `freePort()` and its bind, the
  harness relaunches it on fresh ports within a second instead of failing
  after 15 s ("bunqueue server did not start within 15s", seen on
  `TestSpecAuth` in CI). A restart keeps its port. Startup errors now include
  the server's output.

### Security

- CI, the SDK workflows and the SDK test image build with Go 1.26.10 instead
  of 1.26.5. The TLS connection path (`dialTLS`, `roundTripLocked`,
  `readExactlyLocked`) reaches four standard library vulnerabilities fixed
  between 1.26.6 and 1.26.10: GO-2026-6809, GO-2026-6607, GO-2026-6090 and
  GO-2026-5972. The module still declares `go 1.26.5`, so build applications
  with Go 1.26.10 or later on 1.26, or 1.27.3 or later, to get the fixes.

### Added

- Support custom worker display names and job attribution via
  `WorkerOptions.Name`, `Worker.Name() string`, and `Job.ProcessedBy() string`:
  non-empty `Name` values are trimmed and validated (1..256 UTF-16 code units,
  no NUL rune) with fail-fast errors in `Worker.Run()` before any wire I/O,
  sent on `RegisterWorker` and as `workerName` on `PULLB` (omitted when
  unnamed so older brokers stay compatible and fall back to `WorkerID`), and
  exposed on jobs via `Job.ProcessedBy()`.
- Support incremental job streaming via `Job.Stream(data, event...)`,
  `Queue.GetJobStream(jobID, opts...)`, and `Queue.StreamJob(ctx, jobID, opts...)`
  along with `JobStreamReceipt`, `JobStreamChunk`, `JobStreamResult`,
  `JobStreamEvent`, `GetJobStreamOptions`, and `StreamJobOptions`: local
  validation of event names (default `"chunk"`, trimmed 1..64 UTF-16 units, no
  CR/LF/NUL, `"done"` reserved), JSON payloads (`<= 65536` UTF-8 bytes, explicit
  `nil` preserved), and non-negative cursors before wire I/O; lease-token
  forwarding on `StreamChunk`; and dedicated TCP/TLS/Auth streaming subscriptions
  with strict monotonic `seq` ordering, context cancellation, and best-effort
  `UnsubscribeJobStream`.
- Support stateless worker capability/tag routing via `WorkerOptions.Tags`
  (ALL / `@>` containment on `PULLB`, validated for at most 64 entries, 1..256
  UTF-16 code units each, no NUL bytes, deduplicated preserving order with
  defensive copies, readable via `Worker.Tags()`, omitted from `PULLB` when
  empty for backward compatibility, and rejected before transport by
  `Worker.Run()` on invalid input) plus `Job.Tags() []string`.
- Support optional per-job `weight` (`JobOptions["weight"]`) for weighted / TPM
  rate limiting on `Queue.Add`, `Queue.AddBulk`, and `FlowProducer`: validated
  as a positive safe integer (`1..2^53-1`) before transport, omitted from
  `PUSH`/`PUSHB`/`PUSHF` wire frames when unset or `1` for wire compatibility,
  encoded via `jsSafe` when `> 1`, and exposed via `Job.Weight() int64`
  (default `1`).
- Support optional worker pull predicates `MinWaitMs` and `MinWaiting` on
  `WorkerOptions` (clamped to `[0, 2^53-1]`, exposed via `Worker.MinWaitMs()`
  and `Worker.MinWaiting()`, and omitted from `PULLB` when zero for backward
  compatibility).
- Support `groupMaxSize` and `group` (`id`, `maxSize`, `priority`) in `JobOptions`
  and `WorkerOptions.Group` (`GroupPullOptions` / `GroupRateLimit`) forwarded on
  `PULLB`.
- Add lease-bound control methods `MoveToDelayed`, `MoveToWaitingChildren`,
  `MoveToWait`, `ChangeDelay`, and `Discard` on `Job`, plus optional lease token
  parameters on the corresponding `Queue` methods.
- Support optional HMAC `secret` on `Queue.AddWebhook` while scoping webhooks to
  the queue's name.

### Fixed

- Harden MessagePack framing against OOM and stack-overflow DoS: read incoming
  frames incrementally starting at 64 KiB instead of upfront `make([]byte, length)`,
  pre-validate every incoming MessagePack frame iteratively before
  `msgpack.Unmarshal` (checking 32-bit container/string/binary/ext lengths,
  nesting depth `<= 128`, reserved `0xc1`, and trailing bytes), and enforce the
  same 128-level nesting limit on outgoing `jsSafe` encoding.
- Fix synchronous `reqId` correlation in `roundTripLocked`: return pre-parse
  `ok: false` server errors with absent or ext-0 `nil` `reqId` immediately
  instead of hanging until timeout, tear down the connection on mismatched
  `reqId`, and reject `ok: true` responses missing `reqId` as desynced.
- Format `Queue.GetJobLogs` map entries (`{timestamp, level, message}`) as
  `"[level] message"` (preserving plain strings) to match the TypeScript and
  Rust SDKs.
- Re-register workers after broker restarts even when `HeartbeatIntervalS == 0`
  by capturing pull generation before/after `PULLB`, disconnecting stale
  `heartbeatConnection`, and re-registering without dropping the pulled batch;
  immediately re-register when `Heartbeat` returns `"Worker not found"`.
- Make `Connection.IsConnected()` and `Connection.Generation()` lock-free atomic
  loads updated strictly post-`Auth`, serialize `safeRegister()` with `registerMu`
  and exact in-lock connection generation tracking to eliminate fencing TOCTOU
  races, short-circuit `sendHeartbeat()` on registration connection errors, and
  interrupt hung startup/poll or post-drain `heartbeatConnection` calls promptly
  on `Worker.Stop()`/`Close()`.
- Track external lease-bound job transitions (`MoveToDelayed`,
  `MoveToWaitingChildren` when moved, `MoveToWait`, `ChangeDelay`, `Discard`) on
  `Job` so `Worker.runJob` stops heartbeating transitioned leases and skips
  auto-`ACK`/`FAIL`.
- Add duplicate-run protection (`ErrWorkerAlreadyRunning`) to `Worker.Run() error`,
  emit `"closed"` outside `closeOnce.Do` to prevent re-entrant `Close()`
  deadlocks, and chunk `JobHeartbeatB` at `<= 10_000` items per command.
- Pre-validate `PULLB` `jobs` and `tokens` before dispatching any processor
  goroutine; enforce JS safe-integer bounds on `int` and handle `float32` in
  `normalizeGroupIDOption`; clone `*TLSOptions` on `NewConnection`; bound
  `authenticateLocked` by remaining `ConnectTimeout`; suppress false `"timeout"`
  telemetry on graceful `Connection.interrupt()`; key `jsSafe` slice visits by
  `{kind, typ, ptr, len}` so non-empty prefix sub-slices are not falsely flagged
  cyclic; route `FlowProducer.GetFlow` through `callFlow` and reject malformed
  `"job"` payloads; use zero-copy `net.Buffers` framing; implement
  `panicError.Unwrap()`; add bounded jitter to reconnect and terminal-retry
  backoffs; cap default `WorkerID` at `<= 256` UTF-8 bytes; and clean up the Go
  conformance driver (`defer resetQueues()` + `scanner.Err()`).
- Run `RegisterWorker`, `Heartbeat`, and `UnregisterWorker` on the same
  `heartbeatConnection` so PostgreSQL `clientId` fencing succeeds and never
  blocks behind `PULLB`; always run `JobHeartbeatB` independently even if
  worker-level `Heartbeat` fails.
- Advance `Connection.Generation()`, set `hasConnected`, and emit
  `"connected"`/`"reconnect"` telemetry only after `Auth` succeeds, and always
  close the socket on any error inside `authenticateLocked` (including pre-write
  frame errors).
- Make `Worker.Stop()` before `Run()` return immediately, interrupt in-flight
  long-poll `PULLB` calls promptly on `Stop()`/`Close()`, drain in-flight jobs
  during `Close()` while keeping job heartbeats alive, guard `startHeartbeat`
  against `Close()` `WaitGroup` races, and emit `"closed"` exactly once.
- Track active worker deliveries by unique delivery ID + `(jobID, token)` and
  release `<-w.slots` before `finishJob` so re-delivered job IDs cannot delete a
  newer delivery's lease token or corrupt `freeSlots()`.
- Add bounded transient retries (up to 5 retries with capped exponential
  backoff) on Worker `ACK` and `FAIL` for connection/timeout errors and
  transient broker rejections while failing fast on permanent `CommandError` and
  `AuthError`.
- Preserve explicit `nil` `result` on Worker `ACK` and explicit `nil` `data` on
  `PUSH`, `Cron`, and `Update`; broaden `Queue.UpdateJobData` to accept `any`.
- Reject negative ext-0 lengths and drain MessagePack ext-0 payloads via
  `io.CopyN(io.Discard, ...)` instead of allocating untrusted wire lengths;
  close the socket with `*ConnectionError` on top-level MessagePack `nil`
  (`0xc0`) responses; skip server-pushed `{ type: "event" }` frames during
  request correlation; classify socket write timeouts as `*CommandTimeoutError`
  with `"timeout"` telemetry.
- Reject `nil` commands in `Connection.CallTimeout`, copy caller command maps
  before attaching `reqId` (preventing caller mutation and concurrent map
  read/write crashes), and skip telemetry allocations when `OnEvent == nil`.
- Accept defined `JobOptions` nested maps under `deduplication`, `debounce`, and
  `group`, reject invalid types/unknown keys loudly in `optionsToWire` and
  `UpsertJobScheduler`, and reject negative `SchedulerRepeat.EveryMs`.
- Propagate non-not-found `GetState` errors in `WaitForJob`, probe `GetState` on
  legacy `"not found"` refusals in `Queue.Remove`, validate response shapes in
  `GetJob`/`GetJobByCustomID`/`Add`/`AddBulk`, guard `toIDString` against
  `nil`/`NaN`/`Inf`/out-of-range floats, guard `failure == nil` and validate
  `terminalOutcomeApplied` in `MoveJobToFailed`, detect wrapped
  `*UnrecoverableError` panics via `errors.As`, and avoid empty-slice cycle
  false positives in `jsSafe`.
- Tidy `go.mod` (`msgpack/v5` direct) and fix the Go conformance driver to reply
  before exiting on `close`, clear cached queues on re-`connect`, handle
  malformed JSON/marshal errors, and eliminate `processUntil` map races.
- A negative `PollTimeoutMs` (non-blocking pulls) no longer spins: the worker
  sent about 10,000 `PULLB` per second to an empty queue. It now waits 50 ms
  after an empty non-blocking pull, the main client's default `drainDelay`.
- A short long poll no longer re-polls an empty queue hundreds of times per
  second: with `PollTimeoutMs: 1` the worker sent about 705 `PULLB` per second.
  Like the main client (`pollTimeout > 0 ? 10 : drainDelay`), it now waits
  10 ms after an empty long poll (about 77 per second at 1 ms).
- `Stop` now ends `Run` promptly even while the pull loop is waiting. The
  waits were plain sleeps, and `Run` returned only after they ended:
  - the empty-pull wait (10/50 ms; measured 47 ms);
  - the error backoff (0.5–5 s; measured 480 ms);
  - the 20 ms wait while every slot is busy.

  Each wait now selects on the worker's stop channel and a timer, stopping the
  timer when stop wins. `Run` returns in under 1 ms.

- A positive `HeartbeatIntervalS` below 1 ns, or above the `time.Duration`
  range on amd64, no longer panics `time.NewTicker` inside `Run()`. The period
  is clamped to [1 ms, max `time.Duration`], and `HeartbeatIntervalS()` reports
  the effective value.
- A negative `LockTtlMs` uses the 30000 ms default instead of reaching the
  broker, which granted a lease that had already expired, so a job could be
  delivered again while it was still running.
- A negative `Options.ConnectTimeout` or `Options.CommandTimeout` uses its
  default instead of a deadline in the past, which failed every dial, or timed
  out every command and reconnected once per call.

## [0.2.0] - 2026-10-02

Breaking: `Job.Data()` now returns `any` (it was `map[string]any`) and invalid
options are rejected. Requires a bunqueue server 2.8.57 or later (wire protocol
v3).

### Changed

- Negotiate wire protocol v3 and advertise the `separate-job-name`
  capability in `Hello`.
- Send ordinary job names through top-level `name`, preserve arbitrary user
  `data`, decode legacy data envelopes, and use `jobName` for scheduler jobs.
  `Job.Data()` now returns `any` so slices, scalars, and nil remain intact.
- Replace multi-command flow creation and rollback with a preallocated,
  reciprocal graph committed by one atomic `PUSHF`.
- Require exact ID and queue agreement in authoritative commit snapshots.
- Reject invalid queue names, reserved markers, user-owned topology options,
  and repeat/deduplication/debounce before transport.

### Fixed

- Suppress local `completed`/`failed` events and worker counters when the
  broker reports a late `ACK`/`FAIL` as
  `{applied:false, reason:"already-finalized"}`. Malformed outcome evidence is
  surfaced as a Worker `error` instead of fabricating a terminal transition.

### Added

- Rapid 1.3.0 shrinking properties for tree and chain topology, wire
  preservation, one-command atomicity, secure IDs, and invalid-input no-I/O.
- Gremlins 0.6.0 mutation gate for the pure planner, ID generator and snapshot
  validator, with 99.9% thresholds and a JSON report.
- Language-specific invariant and contributor documentation, including the
  compile-time `ChainStep` no-children guarantee.

## [0.1.0] - 2026-07-20

First tagged release: `go get github.com/egeominotti/bunqueue/sdk/go@v0.1.0`
(monorepo tag `sdk/go/v0.1.0`). Before this tag the module was only
installable as a pseudo-version.

### Added

- Optional payload-free connection telemetry through `Options.OnEvent` and
  `WorkerOptions.OnEvent`, covering connection, reconnection, authentication,
  commands, timeouts, errors and close with callback panic isolation.
- Rate-limit duration and broker-side TTL through `RateLimitOptions`.
- Scheduler `preventOverlap`, explicit `skipMissedOnRestart` booleans and
  direct `uniqueKey` forwarding.
- Add independent-connection races, 500 generated wire-property cases, a
  512-job spike, a native fuzz target, race-detector coverage, and an opt-in
  sustained profile.

### Fixed

- Recursively validate JavaScript-safe integers in typed maps, slices,
  pointers and structs instead of checking only `map[string]any` payloads;
  cyclic graphs and non-string map keys now fail with a typed connection error.
- Normalize `time.Time` payload values to JavaScript-safe Unix milliseconds.
- Normalize nested MessagePack ext type 0 values to `nil`.
- Apply the 64 MiB outgoing limit to the MessagePack body, excluding the
  four-byte frame header.
- Isolate pull, ACK/FAIL and heartbeat traffic on separate worker connections
  so long polling cannot delay completion or lock renewal.
- Treat zero, negative and non-finite heartbeat intervals as disabled, clamp
  negative poll timeouts and require successful worker registration before
  pulling.
