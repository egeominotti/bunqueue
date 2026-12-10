# Rust client SDK

`sdk/rust/` is the official synchronous Rust client for bunqueue server mode.
It speaks protocol v3 directly, including the separate job-name capability,
and does not depend on Bun at runtime.

## Module map

- `connection.rs` owns request dispatch, deadlines, lock-free atomic
  connection/generation state, poison-safe locking, and idempotent public
  lifecycle; `connection_connect.rs` isolates dial, `Auth`, and generation
  activation; `connection_io.rs` and `connection_frame.rs` own single-buffer
  bounded framed writes (`BoundedVecWriter`), incremental bounded frame reads,
  total round-trip deadlines, `Auth` `reqId` verification, `{ type: "event" }`
  skipping, reconnect mechanics, and a zero-alloc `telemetry = None` fast path;
  `transport.rs` opens multi-address TCP or eagerly handshaked verified rustls
  streams using an explicit `CryptoProvider`, pre-TLS `close_handle`
  registration, plaintext `BufReader` buffering, and `DeadlineTcpStream`
  per-syscall deadlines with cached `setsockopt` timeouts and a no-op plain
  `flush()`.
- `wire.rs` and `wire_depth.rs` own MessagePack values, the recursive int64
  guard, `MAX_MSGPACK_DEPTH = 128` pre-decode/outgoing/normalize bounds,
  `map_with_nil` explicit-null preservation, ext-0 normalization, and response
  helpers.
- `telemetry.rs` defines opt-in structured connection, command, deadline,
  reconnect, error, and worker retry events. Callbacks run outside connection
  locks and callback panics are isolated.
- `error.rs`, `options.rs`, `options_cron.rs`, and `job.rs` define typed errors
  (`Error`, `ProcessError`), job/bulk/dedup/cron option builders (including a
  zero-alloc default `JobOptions::to_wire` fast path, `group_max_size`,
  scheduler option validation, and conflict rejection), and `Job` handles.
- `queue.rs`, `queue_query.rs`, `queue_control.rs`, `queue_admin.rs`,
  `queue_stream.rs`, `job_stream.rs`, `stream_io.rs`, `worker.rs`,
  `worker_pool.rs`, `worker_pull.rs`, `worker_ack_batch.rs`,
  `worker_ack_outcome.rs`, `worker_name.rs`, `worker_state.rs`,
  `worker_runtime.rs`, `worker_lifecycle.rs`, `worker_outcome.rs`,
  `worker_limits.rs`, `flow.rs`, `flow_plan.rs`, and `flow_commit.rs` provide the
  public queue, bounded threaded worker (persistent `concurrency`-thread
  `WorkerPool`, decoupled non-wave-blocked pull loop in `worker_pull.rs`,
  Leader-Follower dynamic-frontier `AckBatcher` coalescing `ACK`/`ACKB` in
  `worker_ack_batch.rs` and `worker_ack_outcome.rs`, isolated pull, command,
  worker-heartbeat, and shared batched `JobHeartbeatB` connections, custom
  `WorkerOptions::name` validation/propagation and `Job::processed_by()`
  attribution, single-runner `RunGuard`, `register_lock`-serialized
  re-registration, `stop()` idle interruption & drain-aware/re-entrant-deferred
  `close()`, lease-bound `Job` transitions, `catch_unwind` `FAIL`, jittered
  interruptible transient `ACK`/`FAIL` retries), administration, local flow
  planning (with UTF-16 bounds, parent failure-policy checks, `Clone`, and
  `with_connection()`), and atomic `PUSHF` commitment APIs.
- `examples/conformance_driver.rs` (plus `examples/conformance_driver/{flow,options,process}.rs`)
  adapts the SDK to the shared certification runner.

Every runtime source file stays at or below 300 lines. The public payload type is
`rmpv::Value`, preserving MessagePack shapes without JSON coercion.

## Protocol invariants

- incoming and outgoing payloads are rejected above 64 MiB;
- outgoing integers outside int32 are recursively encoded as float64;
- outgoing extension values and non-string map keys are rejected before write;
- msgpackr ext type 0 is accepted as `Value::Nil`;
- `Auth` is the first frame and TLS certificate verification is on by default;
- bulk custom IDs and scheduler limits use `customId` and `maxLimit`;
- wait and pull timeouts are clamped to server bounds; pull count is also
  bounded by worker concurrency so every leased job starts processing and lock
  heartbeats immediately;
- flow trees and chains are planned locally (`flow_plan.rs`), submitted with one
  broker-atomic `PUSHF` command (`flow_commit.rs`), and reconstructed from
  authoritative broker snapshots so invalid or failed submissions create no
  partial graph;
- missing lookups return `None`; all other command errors propagate;
- success is exposed only after ACK/FAIL reaches the broker.

The persistent `WorkerPool` (`worker_pool.rs`) bounds active deliveries to
`concurrency` while the decoupled pull loop (`worker_pull.rs`) refills free slots
without stalling behind the slowest job in a wave; `run_once` (`BatchTracker`)
and graceful `close()` drain every in-flight processor even after a settlement
error, keeping configured concurrency authoritative without leaving detached work
running.

## Validation

`cargo fmt`, Clippy, tests, and the shared conformance runner are CI gates.
Native tests cover wire/frame invariants, option and error mapping, telemetry,
auth failure and re-authentication after a timed-out half-open stream, custom-CA
TLS verification, worker registration, bounded leases, `proptest` flow-planner
properties (`flow_plan_tests.rs`, `flow_plan_boundary_tests.rs`), atomic flow
commitment and rejection (`tests/flow_atomic.rs`, `tests/flow_rollback.rs`),
duration clamping (`tests/duration_validation.rs`), and lease timeout authority
(`tests/timeout_authority.rs`). Scheduled/manual mutation testing runs
`cargo-mutants` against the flow planner and commit surface.
Hardening adds 24-way custom-id retries, 12-way single-lease contention,
fixed-seed generated MessagePack payloads, malformed extension mutations, a
512-job spike, and SIGKILL/restart visibility for a durable job. The ignored
`tests/soak.rs` profile sustains one connection for a configurable duration and
batch size.

The test harness reserves distinct TCP and HTTP ports together and serializes
server startup through readiness, preventing parallel tests from stealing one
another's ports. The runner starts clean normal and auth-enabled servers and
independently verifies the Rust driver's answers; all 23 checks pass (`C01-C23`,
including `C19` `minWaitMs` and `minWaiting` worker pull predicates, `C20`
weighted rate limiting `weight` propagation, `C21` worker capability `tags`
routing, `C22` incremental job streaming via `Job::stream()`, and `C23`
`Job::processed_by()` and `WorkerOptions::name` attribution).
