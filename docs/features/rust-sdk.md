# Rust Client SDK

> **Category:** SDK · **Source:** `sdk/rust/`

Official synchronous Rust client for bunqueue server mode speaking protocol v3 (including first-class job names) with zero Bun runtime dependency. Public payloads use `rmpv::Value` to preserve MessagePack shapes without JSON coercion. Every runtime source file stays at or below 300 lines.

## Module Map

| Area | Modules & Responsibilities |
| --- | --- |
| Transport & Connection | `connection.rs` (lock-free atomic generation state, deadlines, poison-safe locking, idempotent lifecycle), `connection_connect.rs` (dial, `Auth`, activation), `connection_io.rs` & `connection_frame.rs` (`BoundedVecWriter`, bounded incremental frame reads, total round-trip deadlines, `Auth` `reqId` verification, `{ type: "event" }` skipping, zero-alloc `telemetry = None` fast path), `transport.rs` (multi-address TCP + eagerly handshaked verified rustls with explicit `CryptoProvider`, pre-TLS `close_handle`, `BufReader`, `DeadlineTcpStream` cached `setsockopt` timeouts). |
| Wire & Telemetry | `wire.rs` & `wire_depth.rs` (`MAX_MSGPACK_DEPTH = 128`, recursive int64 guard, `map_with_nil` explicit-null preservation, ext-0 -> `Value::Nil`); `telemetry.rs` (opt-in callbacks invoked outside connection locks with panic isolation). |
| Types & Options | `error.rs` (`Error`, `ProcessError`), `options.rs` & `options_cron.rs` (zero-alloc default `JobOptions::to_wire`, `group_max_size`, scheduler validation & conflict checks), `job.rs`. |
| Queue, Worker & Flow | `queue*.rs`, `job_stream.rs`, `stream_io.rs`; `worker*.rs` (persistent `concurrency`-thread `WorkerPool` with `idle_workers`-gated chain-wakeup `PoolCore` using `notify_one()` and hoisted `ProcessorThreadGuard` once per pool thread, decoupled non-wave-blocked `worker_pull.rs`, split `slot_cv` vs heartbeat/drain `wake` `Condvar`s in `worker_state.rs` eliminating spurious heartbeat wakeups, non-blocking dynamic-frontier `AckBatcher` in `worker_ack_batch.rs`/`worker_ack_outcome.rs` drained by a dedicated lazily-spawned `bunqueue-ack-{worker_id}` flusher thread with panic-safe `FlushGuard` unwind recovery and single-lock batched `WorkerSync::finish_deliveries_batch` + `BatchTracker::record_batch` settlement, `worker_leases.rs`, isolated pull/command/worker-heartbeat/batched `JobHeartbeatB` connections, `WorkerOptions::name` + `Job::processed_by()`, single-runner `RunGuard`, `register_lock`-serialized re-registration, `stop()` idle interruption, drain-aware `close()`, `catch_unwind` `FAIL`, jittered transient `ACK`/`FAIL` retries); `flow*.rs` (local planning with UTF-16/failure-policy checks + atomic `PUSHF` commitment). |
| Conformance | `examples/conformance_driver.rs` (`flow`, `options`, `process`) adapting the SDK to the shared certification runner. |

## Protocol & Runtime Invariants

- Incoming and outgoing frames reject payloads above `64 MiB`; outgoing integers outside int32 encode recursively as float64; outgoing extensions and non-string map keys are rejected before write; server `undefined` ext type 0 decodes to `Value::Nil`.
- `Auth` is always the first frame; TLS certificate verification is enabled by default.
- Bulk custom IDs and scheduler limits map to `customId` and `maxLimit`. Wait/pull timeouts clamp to server bounds; pull batch count is capped by worker concurrency so every leased job starts executing and heartbeating immediately.
- Flow trees/chains are planned locally (`flow_plan.rs`) and committed via one broker-atomic `PUSHF` (`flow_commit.rs`) so invalid/failed submissions leave no partial graph.
- Missing lookups return `None`; all other errors propagate. Worker success is reported only after broker `ACK`/`FAIL` completes. `run_once` (`BatchTracker`) and `close()` drain all in-flight processors even after settlement errors.
- Formal concurrency verification: the persistent pool, `slot_cv` / `wake` split, and dedicated `bunqueue-ack-*` non-blocking `AckBatcher` flusher are TLA+/TLC model-checked in `RustWorkerAckPool.tla` (`21,207,102` generated / `3,165,448` distinct states, depth `37`, `0` errors, `3/3` mutants caught).

## Validation

CI gates: `cargo fmt`, Clippy, native tests (wire/frame bounds, TLS custom-CA, auth/reconnect, worker leases, `proptest` flow planner, atomic flow commit/rollback, duration clamping, lease timeout authority, hardening contention/spike/SIGKILL), optional `cargo-mutants` flow mutation tests, ignored `tests/soak.rs`, and all **23 shared conformance checks (`C01–C23`)** including `C19` (`minWaitMs`/`minWaiting`), `C20` (`weight`), `C21` (`tags`), `C22` (`Job::stream()`), and `C23` (`Job::processed_by()`/`WorkerOptions::name`). The test harness reserves distinct TCP/HTTP ports together and serializes broker startup through readiness.

## Related Docs

- [Polyglot SDKs](./polyglot-sdks.md) · [Wire Protocol](../protocol.md) · [FlowProducer](./flow-producer.md)
