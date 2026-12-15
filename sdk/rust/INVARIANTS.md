# Rust SDK invariants

This file records properties that must remain true across refactors. The
normative wire contract is [`../../docs/protocol.md`](../../docs/protocol.md);
the public entry points are listed in [`README.md`](README.md).

## Transport, framing, and authentication

- `Connection` owns one lazily opened socket behind a shared `Arc<Mutex<_>>`.
  A complete request/write/read exchange is serialized while that mutex is
  held; bytes from concurrent callers must never interleave.
- Every frame is `u32` big-endian length followed by MessagePack, written as
  one combined buffer and bounded during serialization to 64 MiB before
  unbounded buffer growth. Incoming bodies are read in bounded chunks under one
  shared per-syscall deadline (`DeadlineTcpStream` for both plain TCP and TLS
  handshakes/frames), structurally validated up to nesting depth 128 with no
  trailing bytes before decoding.
- Outgoing payloads and frame sizes are validated before opening a socket.
  Any caller-supplied `reqId` key is stripped before attaching the generated
  `reqId`.
- Every normal command and `Auth` gets a `reqId`. Server-pushed
  `{ type: "event" }` frames without `reqId` are skipped within the command
  deadline; any missing or mismatched `reqId` or non-map response tears down
  the stream.
- `Socket::open` tries every resolved address within `connect_timeout`,
  installs the `close_handle` right after TCP connect (before the TLS
  handshake) so `Connection::close()` aborts a hung handshake promptly,
  completes TLS handshakes eagerly (rejecting empty `ca_file` bundles and
  explicitly selecting the process default or `aws-lc-rs` crypto provider so
  Cargo feature unification with `rustls/ring` never panics), and maps
  connect/handshake timeouts to `Error::Timeout`.
- Mutex locks in `Connection` and `Worker` recover cleanly from poisoning
  without panicking; `Connection::close` is idempotent and re-entrancy-safe
  (emitting `TelemetryEvent::Closed` at most once), and shuts down the live TCP
  stream so blocked long-poll calls or TLS handshakes abort promptly.
- A timeout, truncated frame, decode error, or I/O failure makes the current
  stream unusable. The next command may reconnect; it must not continue reading
  the old stream.
- A zero `connect_timeout`, `command_timeout`, or per-call timeout is rejected
  with `Error::Connection` before any socket opens; the socket layer refuses a
  zero timeout only after connecting, which would open and drop a connection
  on every call.
- When a token is configured, `Auth` is the first exchange on every connection
  generation. Authentication failures are typed separately.
- rustls verifies the certificate and requested host against system roots plus
  the optional custom CA. There is no implicit insecure TLS mode.

## Serialization and options

- Outgoing map keys are UTF-8 strings. Outgoing MessagePack extensions are
  rejected. Incoming extension type 0 is normalized recursively to `Nil`.
- `value_to_json` preserves valid MessagePack UTF-8 strings without display
  quoting; invalid UTF-8 values become JSON null rather than panicking.
- Integers outside signed int32 are recursively converted to `f64` for
  JavaScript interoperability. Numeric identifiers beyond `2^53` must be
  strings.
- `JobOptions` is the complete accepted public option set (including
  `group_max_size` -> `groupMaxSize`, `weight` -> `weight`, and
  `remove_on_complete_policy` / `remove_on_fail_policy` -> `removeOnComplete` /
  `removeOnFail`, taking precedence over the legacy `Option<bool>` fields when
  set). Conflicting `unique_key` and `deduplication.id` and invalid `KeepJobs`
  policies (`Count < -1` or `> 2^53 - 1`, negative/non-finite `age`, `count < -1`,
  `limit < 1`) are rejected before I/O across `PUSH`, `PUSHB`, `PUSHF`, and
  `Cron`. A field must be mapped to its exact protocol spelling or rejected; it
  must never disappear silently.
- `JobOptions::weight` (and `.weight(u64)`) accepts only positive JS safe
  integers (`1..=9_007_199_254_740_991`); `0` or values above
  `9_007_199_254_740_991` fail with `Error::Command` before any socket opens
  across `Queue::add`, `Queue::add_bulk`, and `FlowProducer`. Wire frames
  (`PUSH`, `PUSHB`, `PUSHF`) omit `weight` when `None` or `Some(1)` and emit
  `"weight": w` when `w > 1`. `upsert_job_scheduler` rejects `weight` before
  I/O. `Job::weight()` decodes both integer and whole finite float64 wire
  representations across `PULL`, `PULLB`, `GetJob`, and `PUSHF`.
- `job_id` maps to `jobId` for `PUSH` and to `customId` inside bulk/flow input.
  `upsert_job_scheduler` forwards `priority`, `unique_key`, `deduplication`,
  `skip_missed_on_restart`, `prevent_overlap`, and the 7 `CronJobOptions`
  fields, rejecting any unsupported `JobOptions` field before I/O.
- `ACK` (`result`) and `Queue::update_job_data` (`data`) preserve explicit
  `Value::Nil` on the wire.
- `PUSH` and `PUSHB` send the job name in top-level `name` and preserve the
  complete `Value` in `data`, including a user-owned map `name`, scalar, array,
  or `Nil`. `Job` unwraps only legacy maps with a string name inside `data`.
- Scheduler identity uses `name`, spawned jobs use `jobName`, and scheduler
  `data` remains user-owned.

## Queue and idempotency

- The broker is authoritative for scheduling and state transitions. Queue
  methods issue one command and must not emulate state locally.
- A custom ID denotes one logical job. `add_bulk` and atomic flows preserve it
  as `customId`; concurrent retries must resolve through broker idempotency,
  never a client-side check-then-push race.
- `get_job` and `get_job_by_custom_id` translate only an actual not-found
  command error to `Ok(None)`. Transport, auth, protocol, and other command
  failures remain errors.
- Pagination clamps negative offset/limit to zero and preserves the server's
  ordering. Control/admin commands return only after their server response.
- Queue and connection owners close their resources explicitly; borrowed
  connections are not closed by `Queue::with_connection` or
  `FlowProducer::with_connection`.
- `Queue::add` and `Queue::add_bulk` validate returned job IDs instead of
  silently fabricating empty IDs; numeric response parsers accept both integer
  and whole finite float64 wire encodings.

## Worker, leases, and Rust ownership

- `batch_size` is clamped to `1..=1000`, poll timeout to `0..=30_000`, and a
  pull is bounded by concurrency. A lease must not wait outside the processor
  pool without heartbeat ownership.
- `min_wait_ms` and `min_waiting` default to `0`, are clamped to JS
  `Number.MAX_SAFE_INTEGER` (`9_007_199_254_740_991`), and are omitted from
  `PULLB` when `0` so older brokers never receive unknown fields.
- `WorkerOptions::name` defaults to `None` (omitted from `PULLB` and falling
  back to the generated worker ID in `RegisterWorker`). When set, `Worker::run()`
  and `Worker::run_once()` trim whitespace and reject empty strings, NUL
  characters, or names exceeding 256 UTF-16 code units with `Error::Command`
  before opening any socket; valid trimmed names are sent as `name` on
  `RegisterWorker` and `workerName` on `PULLB`. `Job::processed_by()` reads the
  non-empty `"processedBy"` string from the job snapshot (`None` when absent or
  empty).
- `WorkerOptions::remove_on_complete` and `WorkerOptions::remove_on_fail`
  default to `None`, are validated with `Error::Command` before opening any
  socket in `Worker::run()` and `Worker::run_once()`, and are omitted from
  `ACK`, `ACKB`, and `FAIL` when `None` or inactive (`Bool(false)` / `Count(-1)`).
  When active, `ACK` sends `removeOnComplete`, `ACKB` sends an aligned
  `removeOnCompletes` array of `KeepJobs | null`, and `FAIL` sends `removeOnFail`.
- `WorkerOptions::tags` defaults to empty (`Vec::new()`), is omitted from
  `PULLB` when empty, deduplicates valid entries preserving insertion order, and
  rejects more than 64 entries, empty strings, strings exceeding 256 UTF-16 code
  units, or NUL characters with `Error::Command` before opening any socket in
  `Worker::run()` and `Worker::run_once()`. `Job::tags()` exposes job tags
  consistently across `Queue::add`, `Queue::get_job`, `PULLB`, and `PUSHF`.
- A `lock_ttl_ms` of zero or less falls back to the 30000 ms default; the broker
  would grant a lease that had already expired, so a job could be delivered
  again while still running.
- After a pull that found no jobs, `run` waits like the main client
  (`pollTimeout > 0 ? 10 : drainDelay`): 50 ms with a poll timeout of 0
  (non-blocking pull), 10 ms with a positive one. An idle worker never
  re-polls with zero delay or every few milliseconds. `run_once` itself never
  waits.
- Each pulled job and lease token travel together into a persistent fixed
  `concurrency`-thread pool plus a dedicated `bunqueue-ack-{worker_id}` flusher
  thread (both lazily spawned via non-panicking `thread::Builder::new().spawn`
  and joined cleanly on `close()` or `Drop`) after pre-validating every job map
  and non-empty token in the `PULLB` batch (unspawned jobs send `FAIL` to
  release broker leases if pool startup fails). Pool workers hoist
  `ProcessorThreadGuard` once per thread and use chain-wakeup (`notify_one()`
  gated by `idle_workers` on enqueue and handoff) to preserve full
  `min(tasks, concurrency)` parallelism without broadcast wakeups.
  `Worker::run()` tracks `free_slots = concurrency - in_flight` and parks on a
  dedicated `slot_cv` condvar (separated from the heartbeat/drain `wake`
  condvar so active draining emits zero spurious heartbeat wakeups) to pull
  `min(batch_size, free_slots)` jobs whenever slots free up without blocking
  behind slow jobs. Completed jobs hand off non-blockingly to the
  dynamic-frontier `AckBatcher` (defusing `ActiveJobGuard` until settlement,
  with panic-safe `FlushGuard` unwind recovery, single `ACK` for 1 ready item
  and `ACKB` for `>= 2` items, `ignoredIndices`/`ignoredIds` lease fencing,
  per-item `ACK` fallback on item-scoped command errors, and single-lock
  batched lease/`in_flight_jobs`/`stats` settlement without nested mutex locks).
  `ACK`/`ACKB`/`FAIL` and `Job` operations run on a dedicated command
  connection separate from `PULLB`, retrying up to 5 times with bounded jitter
  and interruptible condvar waits on transient transport, timeout, and broker
  overload errors while failing fast on permanent errors.
- Active jobs register `(delivery_id, job_id, token)` in `WorkerSync` upon pull
  and are renewed in chunked (`<= 10_000`) `JobHeartbeatB` batches over a single
  shared `job_heartbeat_connection` (zero per-job connections, threads, or
  `Closed` telemetry events) until settled or externally transitioned. Calling
  lease-bound `Job::move_to_delayed`, `move_to_wait`, `move_to_waiting_children`,
  `change_delay`, or `discard` removes the lease immediately and suppresses
  auto-`ACK`/`FAIL`.
- Processor panics are caught with `catch_unwind` without killing the persistent
  pool thread, immediately send `FAIL` (unless externally transitioned), release
  the active lease, and surface as an error to `run()` / `run_once()`.
- `Worker::run()` enforces a single active runner per `Worker` (clones reject
  concurrent `run()` calls). `RegisterWorker`, periodic worker-level
  `Heartbeat`, and `UnregisterWorker` share one dedicated lifecycle connection
  serialized by `register_lock` (independent of `pull_connection.inner`) so
  PostgreSQL `clientId` fencing succeeds and concurrent registration calls
  never tear down each other's connection. If `force_reregister()` fails after
  `PULLB` reconnects, already-leased jobs are still processed and settled while
  registration is marked for retry on the next tick.
- `Worker::stop()` interrupts an idle `pull_connection` immediately when no
  jobs are in flight, while keeping `pull_connection` intact whenever active
  jobs exist so `renewalCount == 0` leases are never released prematurely.
  `Worker::close()` drains in-flight jobs up to a bounded grace window (never
  self-deadlocking inside a processor), sends bounded non-blocking
  `UnregisterWorker` (never dialing or stalling behind a hung `Heartbeat`),
  closes all worker connections, and `Worker::run()` never silently swallows
  real settlement errors as `Ok(())` on shutdown.
- `WorkerSync` wait deadlines clamp overflow (such as `Duration::MAX`) instead
  of returning immediately in a busy spin, and reconnect backoff uses bounded
  jitter via interruptible condvar waits.
- Generated worker IDs use `getrandom`, `concurrency` saturates to `i64::MAX`,
  and registration generation is captured after `RegisterWorker` succeeds.

## FlowProducer

- `flow_plan.rs` is pure except for secure ID generation. It allocates every
  parent ID before visiting children and resolves the whole tree/chain before
  network I/O.
- Generated IDs contain 128 random bits encoded as 32 lowercase hex characters.
  Explicit IDs are also sent as `input.customId`. IDs are non-empty, unique
  within the plan, at most 1,024 UTF-16 code units (`name` at most 256 UTF-16
  code units), and contain no colon. Parent failure policies are mutually
  exclusive and require a parent node.
- Tree edges are reciprocal: a child has `parentId`, `data.__parentId`, and
  `data.__parentQueue`; its parent has identical `childrenIds`, `dependsOn`,
  and `data.__childrenIds`.
- In a chain, step `N` depends only on step `N-1`, and
  `data.__flowParentId` is `Nil` for the first step or that prior ID.
- User data cannot provide `name` or any `__*` marker. Callers cannot provide
  `parent_id`, `depends_on`, or `children_ids`. Repeat,
  deduplication/unique-key, and debounce are rejected before I/O.
- Tree descendants are bounded to depth 100 from a depth-zero root, and
  commits to 10,000 jobs.
- A non-empty plan emits exactly one `PUSHF`; there is no compensating
  rollback. The response must contain exactly one map snapshot for every
  requested ID, with the matching queue and no duplicate/unexpected ID.
- A transport timeout after `PUSHF` cannot distinguish rejection from an
  already-durable commit. Retryable production graphs reuse a stable explicit
  `job_id` for every node. A retry either commits after a non-commit or receives
  `already exists`; the SDK surfaces that collision for reconciliation and
  never fabricates successful snapshots.
- `FlowNode` is constructed only from validated broker snapshots. Request
  payloads are not synthesized into a successful response.

## Query and administration

- Response keys are read from the documented envelope (`job`, `jobs`, `data`,
  `counts`, `cron`, and so on); a missing optional value is distinct from an
  invalid transport response.
- `wait_for_job` clamps to `0..=600_000` ms, adds transport headroom, returns a
  completed result, reports failed state, or returns a typed timeout.
- DLQ retry/purge counts, clean IDs, pause state, and rate-limit fields reflect
  the broker response. Scheduler `limit` and timezone map to `maxLimit` and
  `timezone`.
- Job objects retain their connection and authoritative raw map so follow-up
  progress, log, lock-extension, query, and admin calls preserve identity.
- Incremental job streaming validates `job_id` (1..=256 UTF-16 code units),
  `event` (default `"chunk"`, trimmed 1..=64 UTF-16 code units, no CR/LF/NUL,
  not `"done"`), `data` (`prepare_outgoing` + UTF-8 JSON size `<= 65_536`
  bytes, preserving explicit `Value::Nil` on `StreamChunk`), `after_seq`
  (`<= 9_007_199_254_740_991`), and `limit` (`1..=9_007_199_254_740_991`,
  clamped to `1_024`) before opening any socket. `Queue::stream_job` opens a
  dedicated `Connection` inheriting transport/TLS/Auth/telemetry options,
  buffers any pre-ACK `stream`/`streamEnd` frames (bounded), deduplicates
  chunks with `seq > last_seen_seq`, closes immediately on `streamEnd` or
  transport error, and sends bounded best-effort `UnsubscribeJobStream` on
  early `close()` or `Drop`.

## Verification, seeds, and replay

- Pure tree/chain properties live in `src/flow_plan_tests.rs`; malformed
  snapshot cases exercise `flow_commit.rs`. `tests/flow_atomic.rs` proves tree
  and chain behavior against a fresh real broker.
- Run the fixed 256-case shrinkable campaign with:

  ```bash
  cargo test --locked flow_plan_tests -- --nocapture
  ```

- On failure, preserve the smallest counterexample printed by proptest and any
  generated `proptest-regressions/` entry. Replay the reported RNG seed with
  `PROPTEST_RNG_SEED=<seed>` and the exact test filter; increase verbosity with
  `PROPTEST_VERBOSE=1`.
- Mutation uses cargo-mutants 26.0.0 and
  [`.cargo/mutants.toml`](.cargo/mutants.toml), scoped to `flow_plan.rs` and
  the pure snapshot/node validation in `flow_commit.rs`. Return-value
  replacements for the impure `commit_flow` transport wrapper are excluded;
  its one-command behavior is exercised against a real broker:

  ```bash
  cargo install cargo-mutants --version 26.0.0 --locked
  cargo mutants
  ```

  Preserve `mutants.out/outcomes.json` and every survivor diff. A survivor is a
  missing assertion or a documented equivalent mutant, never a reason to
  weaken a property.
- Real-broker flow replay:

  ```bash
  cargo test --locked --test flow_atomic -- --nocapture
  cargo test --locked --test flow_rollback -- --nocapture
  ```

  Each test reserves dynamic ports and removes its temporary SQLite directory
  through the `Server` drop guard.
