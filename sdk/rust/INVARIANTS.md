# Rust SDK invariants

This file records properties that must remain true across refactors. The
normative wire contract is [`../../docs/protocol.md`](../../docs/protocol.md);
the public entry points are listed in [`README.md`](README.md).

## Transport, framing, and authentication

- `Connection` owns one lazily opened socket behind a shared `Arc<Mutex<_>>`.
  A complete request/write/read exchange is serialized while that mutex is
  held; bytes from concurrent callers must never interleave.
- Every frame is `u32` big-endian length followed by MessagePack. Both
  directions are capped at 64 MiB before allocating or writing the body;
  incoming bodies are read in bounded chunks under one total round-trip
  deadline and structurally validated up to nesting depth 128 before decoding.
- Outgoing payloads and frame sizes are validated before opening a socket.
- Every normal command and `Auth` gets a `reqId`. Server-pushed
  `{ type: "event" }` frames without `reqId` are skipped within the command
  deadline; any missing or mismatched `reqId` or non-map response tears down
  the stream.
- `Socket::open` tries every resolved address within `connect_timeout`,
  completes TLS handshakes eagerly (rejecting empty `ca_file` bundles), and
  maps connect/handshake timeouts to `Error::Timeout`.
- Mutex locks in `Connection` and `Worker` recover cleanly from poisoning
  without panicking; `Connection::close` shuts down the live TCP stream so
  blocked long-poll calls abort promptly.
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
  `group_max_size` → `groupMaxSize`). Conflicting `unique_key` and
  `deduplication.id` are rejected before I/O. A field must be mapped to its
  exact protocol spelling or rejected; it must never disappear silently.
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
  connections are not closed by `Queue::with_connection`.

## Worker, leases, and Rust ownership

- `batch_size` is clamped to `1..=1000`, poll timeout to `0..=30_000`, and a
  pull is bounded by concurrency. A lease must not wait outside the processor
  pool without heartbeat ownership.
- A `lock_ttl_ms` of zero or less falls back to the 30000 ms default; the broker
  would grant a lease that had already expired, so a job could be delivered
  again while still running.
- After a pull that found no jobs, `run` waits like the main client
  (`pollTimeout > 0 ? 10 : drainDelay`): 50 ms with a poll timeout of 0
  (non-blocking pull), 10 ms with a positive one. An idle worker never
  re-polls with zero delay or every few milliseconds. `run_once` itself never
  waits.
- Each pulled job and lease token travel together into an owned worker thread
  after pre-validating every job map and non-empty token in the `PULLB` batch.
  `ACK`/`FAIL` and `Job` operations run on a dedicated command connection
  separate from `PULLB`, retrying up to 5 times on transient transport,
  timeout, and broker overload errors while failing fast on permanent errors.
- Processor panics are caught with `catch_unwind`, immediately send `FAIL`,
  stop and join the per-job heartbeat via a RAII guard, and surface as an
  error after all batch threads join.
- `RegisterWorker`, periodic worker-level `Heartbeat` (`activeJobs`,
  `processed`, `failed`), and `UnregisterWorker` run on one dedicated lifecycle
  connection so PostgreSQL `clientId` fencing succeeds and `UnregisterWorker`
  never blocks behind `PULLB`. `Worker::close()` unregisters only when
  registered and connected (never dialing), and `stop()` interrupts backoff
  and idle waits immediately.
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
