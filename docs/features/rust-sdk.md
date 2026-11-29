# Rust client SDK

`sdk/rust/` is the official synchronous Rust client for bunqueue server mode.
It speaks protocol v3 directly, including the separate job-name capability,
and does not depend on Bun at runtime.

## Module map

- `connection.rs` owns request dispatch, auth, deadlines, reconnect generation,
  and public lifecycle; `connection_io.rs` owns framed round-trips and reconnect
  mechanics; `transport.rs` opens TCP or verified rustls streams.
- `wire.rs` owns MessagePack values, the recursive int64 guard, ext-0
  normalization, and response helpers.
- `telemetry.rs` defines opt-in structured connection, command, deadline,
  reconnect, error, and worker retry events. Callbacks run outside connection
  locks and callback panics are isolated.
- `error.rs`, `options.rs`, and `job.rs` define typed errors (`Error`,
  `ProcessError`), job/bulk/dedup option builders, and `Job` handles.
- `queue.rs`, `queue_query.rs`, `queue_control.rs`, `queue_admin.rs`,
  `worker.rs`, `worker_limits.rs`, `worker_runtime.rs`, `flow.rs`,
  `flow_plan.rs`, and `flow_commit.rs` provide the public queue, bounded
  threaded worker, administration, local flow planning, and atomic `PUSHF`
  commitment APIs.
- `examples/conformance_driver.rs` adapts the SDK to the shared certification
  runner.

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

Worker joins drain every spawned processor even after one settlement error.
This keeps configured concurrency authoritative during network failures instead
of leaving detached work running while the pull loop retries.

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
independently verifies the Rust driver's answers; all 18 checks pass.
