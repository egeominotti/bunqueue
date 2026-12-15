# Changelog

## Unreleased

- Eliminate Rust `Worker` pool and `AckBatcher` futex/condvar thrashing:
  replace blocking per-job `AckWaiter` settlement with a non-blocking
  dynamic-frontier `AckBatcher` drained by a dedicated lazily-spawned
  `bunqueue-ack-{worker_id}` flusher thread (with zero-allocation panic-safe
  `FlushGuard` unwind recovery and atomic batched lease/`in_flight_jobs`/`stats`
  settlement via `finish_deliveries_batch` and `BatchTracker::record_batch`);
  split `WorkerSync`'s `slot_cv` from the heartbeat/drain `wake` condvar to
  eliminate spurious heartbeat wakeups and micro-batch `PULLB` fragmentation;
  replace `PoolCore` `notify_all()` broadcasts with `idle_workers`-gated
  chain-wakeup (`notify_one()`); hoist `ProcessorThreadGuard` once per pool
  thread; and borrow `&WorkerStats` in `ActiveJobGuard` without per-job `Arc`
  clones.
- **Zero-mock Rust SDK test suite (`sdk/rust/src/real_test_broker.rs`, `sdk/rust/tests/support/proxy.rs`):** Removed all `spawn_mock_server` / `spawn_ack_server` / inline MsgPack fake brokers and the test-only `AckBatcher::settle_ack_with_flusher` seam across `20` Rust SDK test files, migrating every unit and integration test to real spawned `bunqueue` brokers (`RealBroker` / `support::Server`) with transparent `RealTcpProxy` wire fault injection.
- Add BullMQ-compatible custom backoff strategy and `jitter` support:
  add non-breaking `Backoff::Custom { kind, delay, max_delay, jitter }` alongside
  ergonomic helpers (`Backoff::fixed`, `Backoff::exponential`, `Backoff::custom`,
  `with_delay`, `with_max_delay`, `with_jitter`) and `Backoff::validate()` across
  `PUSH`/`PUSHB`, `PUSHF`, and `Cron`; add `BackoffStrategy` and
  `WorkerOptions::backoff_strategy` (`with_backoff_strategy`) evaluated inside
  `catch_unwind` on retryable custom-backoff failures with `FAIL.retryDelay`,
  `-1` unrecoverable escalation, and safe broker-backoff fallback on `< -1` or
  panics; and wire `jitter`, optional `delay`, and `backoffStrategy` in
  `sdk/rust/examples/conformance_driver/`.
- Add BullMQ-compatible `KeepJobs` retention support (`Bool(bool)`, `Count(i64)`,
  and `Policy { age, count, limit }` with `Serialize`/`Deserialize`, `From`
  conversions, `validate`, `normalize`, and `is_active`, conformance C25): add
  non-breaking `JobOptions::remove_on_complete_policy` and
  `JobOptions::remove_on_fail_policy` (with `with_remove_on_complete_policy` /
  `with_remove_on_fail_policy` builders) forwarded across `PUSH`, `PUSHB`,
  `PUSHF`, and `Cron`; add `Job::remove_on_complete()` and `Job::remove_on_fail()`
  wire accessors; add `WorkerOptions::remove_on_complete` and
  `WorkerOptions::remove_on_fail` validated before I/O in `Worker::run()` and
  `Worker::run_once()` and forwarded on `ACK` (`removeOnComplete`), `ACKB`
  (`removeOnCompletes`), and `FAIL` (`removeOnFail`) when active; expose
  `Worker::processed_count()` and `Worker::failed_count()`; and wire `KeepJobs`
  parsing plus `until.processed` in `sdk/rust/examples/conformance_driver/`.
- Add `WorkerOptions::on_lock_renewal_failed` (`LockRenewalFailedCallback`),
  `WorkerOptions::on_locks_renewed` (`LocksRenewedCallback`), and `Worker::id()`
  (issue #223, conformance C24): parse `JobHeartbeatB` `data.stale` (with per-ID
  `JobHeartbeat` fallback when an older broker omits `stale` with `count < len`),
  fence rejections per `delivery_id` so each lost lease invokes
  `on_lock_renewal_failed` at most once (isolating user panics and ignoring
  local completion races and transient transport errors), and wire
  `observeLockRenewalFailed` in `sdk/rust/examples/conformance_driver/process.rs`.
- Add `Job::processed_by() -> Option<&str>` and wire `WorkerOptions::name`
  validation and propagation (issues #220 and #221): validate non-empty trimmed
  names (`<= 256` UTF-16 code units, no NUL) with `Error::Command` before I/O in
  `Worker::run()` and `Worker::run_once()`, send the trimmed name on
  `RegisterWorker` (`name`) and `PULLB` (`workerName`, omitted when unset), and
  forward `workerName`, `returnProcessedBy`, and `processedBy` in the Rust
  conformance driver.
- Add incremental per-job streaming (`Job::stream`, `Job::stream_event`,
  `Queue::get_job_stream`, `Queue::stream_job` returning
  `JobStreamSubscription` with `next_event`, `Iterator`, and `close`):
  pre-I/O validation for event names (default `"chunk"`, trimmed 1..=64 UTF-16
  code units, no CR/LF/NUL, rejecting reserved `"done"`), chunk payload JSON
  size (`<= 65_536` bytes while preserving explicit `Value::Nil`), job IDs,
  safe-integer `after_seq`, and clamped `limit` (`1..=1_024`); dedicated
  authenticated/TLS subscription connections with `seq > last_seen_seq`
  deduplication, pre-ACK frame buffering, and best-effort
  `UnsubscribeJobStream` on early close/drop; plus conformance driver support
  for C22 (`streamChunks`, `getJobStream`, `streamJob`).
- Add stateless worker capability/tag routing via `WorkerOptions::tags`
  (`job.tags @> tags` ALL containment) and `Job::tags() -> Vec<String>`:
  default to empty (omitted from `PULLB` for backward compatibility),
  deduplicate valid tags preserving insertion order, reject invalid tags
  (more than 64 entries, empty strings, more than 256 UTF-16 code units, or
  NUL characters) with `Error::Command` before I/O in `Worker::run()` and
  `Worker::run_once()`, and forward `tags` in the Rust conformance driver.
- Add optional per-job rate-limit `weight` support (`JobOptions::weight`,
  `JobOptions::weight(u64)` builder, and `Job::weight() -> Option<u64>`) for
  weighted TPM/cost rate limiting: reject `0` or values above JS
  `Number.MAX_SAFE_INTEGER` (`9_007_199_254_740_991`) before I/O, omit
  `weight` on `PUSH`/`PUSHB`/`PUSHF` when `None` or `Some(1)` for backward
  compatibility, reject `weight` in unsupported scheduler templates, and
  forward `weight` in the Rust conformance driver.
- Add `WorkerOptions::min_wait_ms` and `WorkerOptions::min_waiting` pull
  predicates (issue #219) forwarded on `PULLB` as `minWaitMs` and `minWaiting`,
  omitted when `0` for backward compatibility with older brokers and clamped to
  JS `Number.MAX_SAFE_INTEGER` (`9_007_199_254_740_991`) in `Worker::new`.
- Select the rustls `CryptoProvider` explicitly via
  `ClientConfig::builder_with_provider` (honoring any installed process default
  and falling back to `aws_lc_rs::default_provider()`), preventing runtime
  panics when downstream crates unify `rustls/ring`; bump minimum `rustls` to
  `0.23.46` and exclude internal harness files in `Cargo.toml`.
- Separate graceful `Worker::stop()` from drain-aware `Worker::close()`:
  `stop()` interrupts an idle long-poll `PULLB` immediately while preserving
  `pull_connection` whenever active jobs are running (protecting
  `renewalCount == 0` leases), `close()` drains active jobs within a bounded
  window and runs bounded non-blocking `UnregisterWorker` so it never stalls
  behind a hung `Heartbeat`, and `Worker::run()` never swallows settlement
  errors as `Ok(())` during shutdown.
- Replace per-job heartbeat threads and TCP+TLS+Auth connections with batched
  `JobHeartbeatB` (chunked `<= 10_000`) over one shared
  `job_heartbeat_connection`, eliminating per-job connection storms and
  spurious `TelemetryEvent::Closed` events; replace all panicking
  `std::thread::spawn` calls in worker paths with `thread::Builder::new().spawn`
  (sending `FAIL` for unspawned leased jobs if thread creation fails).
- Wrap `TcpStream` in `DeadlineTcpStream` for both plain TCP and rustls
  handshakes/frames so every underlying read/write refreshes its timeout
  against one shared deadline (closing slow-drip TLS bypasses and stale
  cross-direction timeouts), and install `close_handle` right after TCP connect
  before the TLS handshake so `Connection::close()` aborts hung handshakes
  immediately.
- Make `Connection::close()` re-entrancy-safe via atomic `closing.swap(true)`
  so `TelemetryEvent::Closed` is emitted at most once without stack overflow.
- Keep already-leased `PULLB` batches when post-reconnect `force_reregister()`
  fails (emitting telemetry and marking registration for retry instead of
  dropping jobs), guard `Worker::run()` against concurrent execution on cloned
  workers, and serialize `ensure_registered()` / `force_reregister()` with a
  dedicated `register_lock`.
- Add `Job::token()` and lease-bound active-job control methods
  (`move_to_delayed`, `move_to_wait`, `move_to_waiting_children`,
  `change_delay`, `discard`) plus matching `Queue` control helpers, removing
  externally transitioned jobs from active heartbeats and suppressing
  auto-`ACK`/`FAIL`.
- Clamp `Duration` overflow in `WorkerSync` waits (preventing `Duration::MAX`
  busy spins), add bounded jitter and interruptible condvar waits to worker and
  settlement retries, write each framed request in a single combined buffer
  bounded to `MAX_FRAME_SIZE` during serialization, strip caller-supplied
  `reqId` keys, reject trailing MessagePack bytes, validate `PUSH`/`PUSHB` job
  IDs, accept float64-encoded integers in numeric responses, derive `Debug` on
  `WorkerOptions`, and add `Clone` + `FlowProducer::with_connection()`.
- Parse broker log entry maps (`{ timestamp, level, message }`) and string
  entries in `Queue::get_job_logs`, formatting `[level] message`, and add
  `Queue::get_job_logs_range(id, start, end)`.
- Catch processor panics in `Worker` via `catch_unwind`, stop and join the
  per-job heartbeat thread via a RAII drop guard, send `FAIL` immediately, and
  return the panic error.
- Pre-validate every `PULLB` job map and non-empty lease token before spawning
  any processor thread, and join all spawned handles even on thread spawn
  errors.
- Isolate `Worker` traffic across dedicated pull (`PULLB`), command
  (`ACK`/`FAIL`/job ops), and lifecycle (`RegisterWorker`/`Heartbeat`/
  `UnregisterWorker`) connections; send periodic worker-level `Heartbeat` on
  the registration socket so PostgreSQL `clientId` fencing succeeds and
  `skipIfNoWorker` schedulers stay active.
- Retry `ACK`/`FAIL` up to 5 times with short capped exponential backoff on
  connection, timeout, and transient broker overload errors while failing fast
  on permanent command, auth, serialization, or closed errors.
- Preserve explicit `Value::Nil` for `ACK` (`result`) and `Queue::update_job_data`
  (`data`).
- Attempt every resolved address in `Socket::open` within `connect_timeout` so
  dual-stack hosts such as `localhost` fall back cleanly; complete TLS
  handshakes eagerly in `Socket::open`, reject empty `ca_file` bundles, and
  classify connect/handshake timeouts as `Error::Timeout` (emitting
  `TelemetryEvent::Timeout`).
- Harden framing and protocol correlation: validate outgoing payloads before
  connecting, cap MessagePack nesting depth at 128 across outgoing, pre-decode,
  and normalize paths, read frame bodies in bounded chunks instead of upfront
  64 MiB allocations, enforce a total round-trip deadline against slow-drip
  peers, verify `reqId` on `Auth` and normal responses, skip server-pushed
  `{ type: "event" }` frames, and tear down the stream on non-map or missing-
  `reqId` responses.
- Forward `priority`, `unique_key`, `deduplication`, `skip_missed_on_restart`,
  and `prevent_overlap` in `Queue::upsert_job_scheduler` and reject unsupported
  scheduler template options loudly.
- Add `JobOptions::group_max_size` (`groupMaxSize`) and reject conflicting
  `unique_key` + `deduplication.id` before I/O.
- Validate atomic flow parent failure policies (mutually exclusive and
  requiring a parent) and UTF-16 code-unit length bounds for flow `name` (256)
  and `job_id` (1024) before I/O.
- Harden worker lifecycle and shutdown: generate random worker IDs with
  `getrandom`, saturate `concurrency` to `i64::MAX`, capture registration
  generation after `RegisterWorker`, never dial in `Worker::close()` when
  disconnected or unregistered, interrupt backoff/idle waits on `stop()`,
  shut down in-flight sockets on `close()`, and recover from poisoned mutexes
  without panicking.
- Fix `examples/conformance_driver.rs` to return full scheduler fields, issue
  one `Hello` per request, clamp negative numeric inputs, map all `JobOptions`
  fields, and propagate `Worker::run()` errors.
- `Cargo.lock` moves `rustls` from 0.23.42 to 0.23.46 and `rustls-webpki` from
  0.103.13 to 0.103.16, fixing RUSTSEC-2026-0285, -0346, -0348, -0349 and
  -0382, so the weekly `cargo audit` passes. rustls 0.23.46 also brings
  `aws-lc-rs` 1.18 and `aws-lc-sys` 0.46. The existing dependency ranges allow
  all of them; applications run `cargo update -p rustls -p rustls-webpki`.
- Wait after an empty pull, as the main client does
  (`pollTimeout > 0 ? 10 : drainDelay`): 50 ms when the poll timeout is 0
  (non-blocking), 10 ms when it is positive. An idle `Worker::run` re-issued
  `PULLB` with zero delay at poll timeout 0 (about 10,000 per second on
  loopback) and about 715 per second at 1 ms; it now sends about 20 and 71.
  `run_once` still returns immediately.
- Fall back to the 30000 ms default for a `lock_ttl_ms` of zero or less. The
  value was sent as-is, and the broker granted a lease that had already
  expired, so a job could be delivered again while it was still running.
- Reject a zero `connect_timeout`, `command_timeout`, or `call_timeout`
  duration with `Error::Connection` before any socket opens. A zero command
  timeout used to open a connection, fail on `set_read_timeout`, and drop the
  connection on every call.

## 0.2.0 - 2026-10-02

Breaking: flow options the broker cannot honor are rejected. Requires a bunqueue
server 2.8.57 or later (wire protocol v3).

- Negotiate wire protocol v3 and advertise the `separate-job-name`
  capability in `Hello`.
- Send ordinary job names through top-level `name`, preserve every user `Value`
  in `data`, decode legacy data envelopes, and use `jobName` for scheduler jobs.
- Preserve UTF-8 strings exactly in `value_to_json` instead of rendering them
  with an extra pair of display quotes.
- Add real-broker worker regressions proving that late processor success and
  failure settle `run_once()` without overriding an authoritative broker
  timeout, result, or queue counters.
- Replace multi-command flow creation and best-effort rollback with a pure
  tree/chain planner and one broker-atomic `PUSHF` commit.
- Preallocate secure colon-free IDs, forward explicit job IDs as `customId`,
  make parent/child links and internal markers reciprocal, and reject reserved
  data, topology overrides, repeat, deduplication, and debounce before I/O.
- Validate the exact ID/queue bijection in returned snapshots and construct
  `FlowNode` values from those authoritative snapshots.
- Add `proptest` 1.7.0 tree/chain properties with shrinking, atomic tree and
  chain E2E tests, and cargo-mutants 26.0.0 campaigns scoped to the pure
  planner and snapshot validator.
- Correct the README API table to list only existing methods under their real
  names (no scheduler listing, webhooks, worker listing, stats, queue listing,
  progress query, or children values), complete the dependency list, and state
  that `Hello` is sent only by an explicit `Connection::hello()` call.

## 0.1.1 - 2026-07-20

- Documentation-only release: rewritten README with the standard header,
  absolute links (the 0.1.0 README used repository-relative links that broke
  on crates.io), crates.io install instructions, worker quick start, API
  surface table, and security/telemetry sections. No code changes.

## 0.1.0

- Initial Queue, Worker, FlowProducer, administration, TLS, auth, and protocol
  v2 implementation.
- Bound batch pulls by worker concurrency so no leased job waits without a
  heartbeat, and roll back earlier chain jobs when a later push fails.
- Reject non-string MessagePack map keys and outgoing extension values, and
  always join every processor thread before returning the first error.
- Add opt-in structured telemetry for connect/auth/commands/timeouts/reconnect,
  errors, close, and worker retry events. Callback panics are isolated and
  debug output redacts auth tokens.
- Add native coverage for frame limits, option/error/wire conversion, telemetry,
  auth, reconnect after timeout, verified TLS, worker registration, and flow
  rollback.
- Add concurrent idempotency and single-lease races, generated payloads,
  malformed extension fuzzing, a 512-job spike, durable SIGKILL recovery, and
  an ignored sustained profile.
- Certified by the shared 17-check bunqueue conformance suite.
