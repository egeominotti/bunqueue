# Changelog

All notable changes to `bunqueue-client` (Python SDK) are documented here.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Testing

- **CI `SIGINT=SIG_IGN` hardening in `test_worker_pull_errors.py`:** Temporarily install `signal.default_int_handler` (restoring the previous disposition in `finally`) and add a bounded failsafe close in `test_base_exception_still_ends_a_blocking_run` so non-interactive CI background jobs inheriting `SIGINT=SIG_IGN` deliver `_thread.interrupt_main()` reliably without hanging.
- **Zero-mock Python SDK test suite (`sdk/python/tests/real_tcp_proxy.py`):** Deleted `tests/worker_fakes.py` and eliminated all `ScriptedConnection`, `FakeSock`, fake `Queue`/`Worker` stubs, inline scripted MsgPack/TLS servers, and `monkeypatch` usages across `42` Python SDK test files, running all `pytest` and `run_e2e.py` tests against real spawned `bunqueue` brokers (including real TLS and auth brokers), real OS `socketpair()`/`F_DUPFD` sockets, and transparent `RealTcpProxy` wire fault injection.

### Added

- BullMQ-compatible custom `backoff_strategy` / `settings={"backoff_strategy": ...}` (and camelCase `backoffStrategy`) on `Worker` and `Bunqueue` Simple Mode, custom `backoff.type` and `backoff.jitter` (`[0, 1]`) validation and forwarding across `PUSH`, `PUSHB`, `PUSHF`, and `Cron` (`validate_backoff`), `FAIL.retryDelay` / `unrecoverable` handling in `build_fail_command` and `bunqueue.backoff_strategy`, and `backoffStrategy` (`linear150`, `zero`, `abort`) support in `sdk/conformance/drivers/python.py`.
- BullMQ-compatible `KeepJobs` retention policies (`remove_on_complete` / `remove_on_fail` accepting `bool | int | dict` with optional `age`, `count`, `limit` keys): added `bunqueue.retention` (`KeepJobs`, `KeepJobsPolicy`, `validate_keep_jobs`, `normalize_keep_jobs`, `has_active_keep_jobs`), validated and serialized retention policies without bool coercion across `Queue.add()`, `Queue.add_bulk()`, `FlowProducer`, `Queue.upsert_job_scheduler()`, `Queue.move_job_to_completed()`, `Queue.move_job_to_failed()`, and `Bunqueue` Simple Mode; added `Job.remove_on_complete` / `Job.remove_on_fail` properties; added `Worker(..., remove_on_complete=..., remove_on_fail=...)` forwarding `removeOnComplete` on `ACK`, aligned `removeOnCompletes` on `ACKB` (and per-item `ACK` fallback), and `removeOnFail` on `FAIL`; and updated `sdk/conformance/drivers/python.py` `process_until` to forward `removeOnComplete`/`removeOnFail` and support `until.processed`.
- Worker `lockRenewalFailed` (`#223`), `locksRenewed`, `worker.id`, and lifecycle events (`paused`, `resumed`, `closing`) (`C24`): parse `JobHeartbeatB` `data.stale` (with unique-`jobId` batch partitioning and per-ID `JobHeartbeat` fallback classifying definitive lease rejections vs transient broker errors when an older broker omits `stale` with `count < len`), fence rejections by delivery ID so each lost delivery emits `lockRenewalFailed(job_ids)` at most once without firing on local completion races or transient errors, emit `locksRenewed({"count", "jobIds"})`, and wire `observeLockRenewalFailed` in `sdk/conformance/drivers/python.py`.
- Worker display name propagation and job attribution (`#220`, `#221`):
  `Job.processed_by` (`Optional[str]`) exposes the broker's `processedBy`
  attribution on active and queried jobs; `Worker(..., name=...)` and
  `Bunqueue(..., worker_name=...)` (plus camelCase `workerName`) validate and
  trim custom worker names via `resolve_worker_name` (non-empty string,
  1..256 UTF-16 code units, no NUL bytes), emit `PULLB.workerName` only when
  explicitly named (preserving backward wire compatibility when unnamed),
  and wire `workerName`, `returnProcessedBy`, and `getJob.processedBy` in
  `sdk/conformance/drivers/python.py`.
- Stateless worker capability/tag routing via `Worker(..., tags=...)` and
  `Bunqueue(..., tags=...)` (`PULLB.tags` ALL `@>` containment): validates
  non-string sequences of at most 64 non-empty strings (1..256 characters, no
  NUL bytes), deduplicates preserving insertion order, normalizes empty
  sequences to `None` (omitted from `PULLB` for backward wire compatibility),
  and forwards `tags` in `sdk/conformance/drivers/python.py`.
- Per-job `weight` option for weighted / TPM rate limiting across `Queue.add()`,
  `Queue.add_bulk()`, `Bunqueue.add()`, `Bunqueue.add_bulk()`, `FlowProducer`
  (including `queues_options`), and `Job.weight` (int, default `1`). Invalid
  values (`bool`, non-int, `<= 0`, or `> 2**53 - 1`) raise `ValueError` naming
  `weight` before sending; `None` and `1` are omitted from `PUSH`/`PUSHB`/`PUSHF`
  frames for wire compatibility. Simple Mode `RateGate` now supports weighted
  `cost` via `acquire(group="", cost=1)` and `try_acquire(group="", cost=1)` in
  O(1) memory per job (admitting oversize jobs once the window is empty), and
  `sdk/conformance/drivers/python.py` forwards `weight` in `add` and `addBulk`.
- `Worker(..., min_wait_ms=..., min_waiting=...)` and
  `Bunqueue(..., min_wait_ms=..., min_waiting=...)` (plus `minWaitMs` /
  `minWaiting` aliases in Simple Mode) for stateless broker pull predicates
  (`PULLB.minWaitMs` and `PULLB.minWaiting`), validated as non-bool integers in
  `[0, 2**53 - 1]` and omitted from `PULLB` when `0` for backward compatibility
  with older brokers.
- `DelayedError` (`bunqueue.DelayedError`): raise inside a Worker processor to
  re-delay a job via `MoveToDelayed` without counting a failed attempt or
  tripping the Simple Mode circuit breaker.
- `Queue.move_job_to_waiting_children()` and `Job.move_to_waiting_children()`
  forwarding `MoveToWaitingChildren` with optional/bound lock tokens.
- `group_max_size` (`groupMaxSize`) and safe-integer `group_id` normalization in
  `job_options()`.
- `Worker(..., connection=..., connect_timeout=..., command_timeout=..., group=...)`,
  `Queue(..., connect_timeout=...)`, `Queue.set_global_rate_limit(..., ttl=...)`,
  `timezone` support in `Queue.add_cron()`/`every()`/`upsert_job_scheduler()`,
  and forwarding of `lock_ttl_ms`, `ack_batch`, `on_telemetry`,
  `command_timeout`, `connect_timeout`, `prefix_key`, and `group` in
  `Bunqueue` (rejecting unknown kwargs with `TypeError`).

### Fixed

- Re-entrant `Worker.close()` and `Bunqueue.close()` from processors, batch
  threads, event listeners, `AckBatcher` callbacks, or heartbeat threads now
  signal shutdown without AB-BA deadlocking, while external callers still wait
  for full drain.
- `Worker.close(force=True)` and `Bunqueue.close(force=True)` now immediately
  interrupt owned connections (aborting blocked `PULLB` long-polls), abort
  retry sleeps, cancel `AckBatcher`, skip `UnregisterWorker` and executor drain
  waits, terminate promptly (`< 1s` even on a blackholed broker), and mark
  `is_closed() == True`.
- TLS safety: `shutdown_socket()` now invokes base
  `socket.socket.shutdown(sock, SHUT_RDWR)` on `ssl.SSLSocket` (preventing
  CPython's `SSLSocket.shutdown()` from clearing `_sslobj` and leaking
  plaintext), serializes non-blocking `SSL_read`/`SSL_write`/`close` through a
  per-socket leaf lock, catches `ValueError` in `_read_loop`, enforces
  `TLSv1.2+`, and rejects unknown `tls` dict keys and invalid `tls` types.
- Framing & MessagePack DoS hardening: reject `length == 0`, `0xc0` nil,
  non-map frames, malformed/truncated/trailing MessagePack, and non-event maps
  missing `reqId` by tearing down the stream; add iterative O(N) pre-validator
  (`bunqueue/msgpack_validate.py`) capping nesting depth (`128`), container
  count (`65,536`), and element count (`500,000`) before `msgpack.unpackb`.
- `ConnectionLifecycle`: emit `on_telemetry` events outside `_conn_lock`, close
  raw FDs on any `wrap_socket()` exception (including `ValueError`), reset
  reconnect backoff only after `Auth` succeeds and enter jittered backoff on
  `Auth` failure/timeout, make TCP connect interruptible on `close()`, and join
  `_reader_thread` outside `_conn_lock`.
- `Connection._send()` and `transport.py`: bound `_write_lock` wait by command
  deadline without tearing down healthy sockets on 0-byte timeout, clean up
  `_pending` on `BaseException`, and make `SO_SNDTIMEO` portable across
  32/64-bit `timeval` (`"ll"` with `"qq"` fallback).
- Worker protocol & runtime: capture post-connect generation after
  `RegisterWorker` succeeds, register before `PULLB` after disconnects and
  re-register on `Heartbeat` `"Worker not found"`, chunk `JobHeartbeatB` to
  `<= 10,000`, skip `UnregisterWorker` when disconnected/unregistered/forced,
  strictly validate `PULLB` payloads before submitting jobs, guard
  `start()`/`run()`/`close()` with `_lifecycle_lock`, synchronize `_processed`
  and `_failed` counters, align jittered transition retries with reconnect
  cooldown, suppress auto-`ACK` after manual `Job` transitions, slice
  `AckBatcher` batches at `max_size <= 10,000`, and fall back to per-item `ACK`
  on multi-item `SerializationError` or non-auth `CommandError`.
- Simple Mode: prevent permanent hangs in `BatchAccumulator._run_batch()` on
  non-sequence returns or `thread.start()` failure, isolate and validate
  `WorkerCircuitBreaker` callbacks with serialized pause/resume epoch guards,
  guard `RateGate` against `NaN`/non-positive windows and cap group cardinality,
  protect `CancellationManager` registrations against redelivery clobbering,
  isolate `TriggerManager` `condition()`/`data()` exceptions under lock, and
  stop/drain active `PriorityAger` ticks on `destroy()`.
- Validate `Queue.add_bulk()` input dicts and returned IDs, reject unknown
  `repeat` keys in `upsert_job_scheduler()`, and fix PEP 484 type annotations.

- Decode MessagePack `ext 0` (`msgpackr` JS `undefined`) as `None` via
  `ext_hook` instead of surfacing raw `msgpack.ExtType` objects.
- Preserve explicit `"data": None` on `PUSH`, `Update`, and `Cron` frames and
  explicit `"result": None` on `ACK` and `move_job_to_completed()` (omitting
  `"result"` only when the argument is omitted).
- `Queue.get_deduplication_job_id()` now sends `GetDeduplicationJobId` and
  unwraps `data.jobId` instead of calling `GetJobByCustomId`.
- Transport auth barrier & teardown races: `connect()` no longer publishes
  `_sock` or advances `generation` before `Auth` succeeds, tears down and joins
  the reader thread on any exception during `Auth` (including
  `SerializationError`, preventing leaked FDs/threads), `_send()` captures
  `(sock, gen)` and registers its pending future atomically under
  `_conn_lock`/`_pending_lock`, writes are bounded via `SO_SNDTIMEO` without
  disturbing the reader thread's `recv()`, `_teardown()` is scoped by
  `(expected_sock, expected_gen)`, `_note_timeout()` is lock-protected, and raw
  sockets are closed on `setsockopt`/SSL-context setup errors.
- Reject integers with `abs(value) > 2**53` in `_js_safe()` with
  `SerializationError` instead of silently losing float64 precision.
- Worker graceful shutdown keeps heartbeats active until in-flight jobs and
  `AckBatcher` finish draining, joins `_heartbeat_thread` before closing the
  connection, and waits for in-flight `AckBatcher` flushes before closing.
- Key active Worker deliveries by unique delivery sequence ID so re-delivered
  jobs do not overwrite concurrency slots or delete a newer delivery's lease
  heartbeat on finish; guarantee slot release in `finally` even if
  `_ack_batcher.add()` raises.
- Retry transient `ACK`, `ACKB`, `FAIL`, and `MoveToDelayed` failures with
  bounded exponential backoff (up to 5 retries, case-insensitive substring
  matching for transient broker refusals) while failing fast on permanent
  broker rejections; clamp `AckBatcher.max_size` to `[1, 10000]`.
- Blocking `Worker.run()` (`autorun=False`) now reports `is_running() == True`
  while active and makes `close(timeout=...)` wait on `_done` until drain
  finishes.
- `Queue.add()` validates the returned `id` and populates `custom_id` when
  `job_id` is passed; `Queue.add_bulk()` validates response `ids` cardinality;
  `job_options()` preserves explicit empty `tags=[]`, `depends_on=[]`, and
  `children_ids=[]`; `Queue.retry_jobs(state="completed", count=..., timestamp=...)`
  forwards `count` and `timestamp`; `Queue.remove()` / `Job.remove()` perform
  idempotent `Cancel` not-found handling per protocol §6.4; `wait_for_job()`
  propagates non-not-found `CommandError`s from `get_state()`.
- `flow_data()` checks `isinstance(key, str)` before `.startswith("__")` so
  non-string dict keys raise `ValueError` instead of `AttributeError`;
  `build_cron_job_options()` rejects unknown `template["opts"]` keys
  (`ValueError`) and non-`bool` values for `remove_on_complete` /
  `remove_on_fail` (`TypeError`).
- Simple Mode: initialize all subsystems (`_rate_gate`, `_cb`, `_trigger_mgr`,
  `_ager`, DLQ config) before starting the Worker and clean up on init failure;
  graceful `Bunqueue.close(force=False)` drains active/retrying jobs before
  aborting `CancelSignal` / `RateGate` (while `force=True` aborts immediately),
  always closes `queue` in `finally`, and closes/flushes `BatchAccumulator`
  without arming late timers; never retry `UnrecoverableError`, `DelayedError`,
  `KeyboardInterrupt`, or `SystemExit` in `execute_with_retry()` and interrupt
  retry sleep on `CancelSignal`; fix lock/timer races in `WorkerCircuitBreaker`,
  `PriorityAger`, and `CancellationManager`; forward all cron repeat kwargs in
  `Bunqueue.cron()`/`every()`; log and emit `"error"` on `TriggerManager` add
  failures.
- Conformance driver (`sdk/conformance/drivers/python.py`): close/clear cached
  queues on re-`connect`, start workers with `autorun=False` until listeners are
  attached, convert camelCase options cleanly, and reply `ok: true` before
  exiting on `close`.

### Changed

- **Breaking:** the minimum supported Python is now 3.10 (`requires-python =
  ">=3.10"`; the Python 3.9 classifier is gone). Python 3.9 has been
  end-of-life since October 2025 and GitHub's current runner image has no
  Python 3.9 build. The next SDK release must carry this entry and a version
  that signals the break. The releases already on PyPI (today 0.1.5)
  are unchanged: they declare `>=3.9`, so `pip` on Python 3.9 will not pick a
  later release.
- The `test` and `mutation` extras install pytest 9.0.3 and mutmut 3.6.0
  unconditionally; the `python_version >= '3.10'` markers are gone. CI runs
  the Hypothesis flow-planner properties on every Python leg (3.10 and 3.13).

## [0.2.1] - 2026-10-09

Compatibility: every option value that worked in 0.2.0 keeps its 0.2.0
result. That includes `None`, a bool, a numeric string where 0.2.0 read the
option with `float()`/`int()`, and a Simple Mode 0 that meant the default.
Only values that 0.2.0 could not handle now raise `TypeError` or
`ValueError` at construction, naming the option: values that crashed a
thread, never connected, failed every command or job, or spun a hot loop.

### Fixed

- Closing a client now ends its TCP connection on Linux. The reader thread
  stays blocked in `recv()` for the life of a connection, and on Linux closing
  a socket that another thread is reading neither wakes that thread nor sends
  FIN. Every close path (`Queue.close()`, `Worker.close()`,
  `FlowProducer.close()`, `Connection.close()`, the context managers, and the
  teardown after repeated command timeouts, a failed send or a failed
  authentication) therefore left the connection open on the broker until the
  process exited. A job the connection had leased and not acknowledged stayed
  `active` until its lock expired (`lockTtl`, 30 s by default) instead of
  returning to `waiting` at once. Because a graceful bunqueue shutdown keeps
  open connections served while it waits for active jobs, such a job also
  held a server restart for the whole `SHUTDOWN_TIMEOUT_MS` (30 s). Teardown
  now shuts the socket down (`SHUT_RDWR`), which sends FIN and wakes the
  reader, and the reader thread closes the socket once its loop ends. Only the
  reader closes it, so a freed descriptor can no longer receive a TLS alert
  that OpenSSL writes while handling the EOF; if the reader thread cannot be
  started, `connect()` closes the socket itself. macOS was not affected.
  `tests/e2e_connection_close.py` pins the behavior; it failed 3/3 on Linux
  before the fix.
- A transient pull failure no longer ends the Worker loop. The loop retried
  only `ConnectionClosedError` and `CommandTimeoutError`. Broker refusals that
  pass with time escaped and shut the worker down for good: `Rate limit
  exceeded`, `Lock acquisition timed out` and its read/write variants, and
  `Internal server error`. The loop now classifies a failure as the main
  client does (`isTransientPullError`, `handlePullError` in
  `src/client/worker/runtime/polling.ts`):
  - a transient failure is emitted as `error`, logged at debug level and
    retried after 0.5, 1, 2, then 5 s, the 0.2.0 reconnect schedule. A pull
    the broker answers resets it.
  - a permanent refusal (an `AuthError` for a wrong token, a validation
    refusal, `Not authenticated`) or an unexpected exception still ends the
    loop and is raised from `run()`, as in 0.2.0, when no `error` listener is
    attached. In the main client the same unhandled `error` emit ends the
    process. With a listener (`on` or `once`) the failure is emitted and
    retried on the same schedule, so fixing a token or a broker setting
    recovers the same Worker without a restart. The `bunqueue` logger
    reports a retried refusal as a warning and an unexpected exception as an
    error with its traceback.

  `KeyboardInterrupt` and `SystemExit` still end a blocking `run()`.
- An exception that is not a `BunqueueError` no longer kills a Worker thread
  while `is_running()` keeps reporting the worker as running. An `OSError`
  raised during a lazy reconnect is one example:
  - in the first `RegisterWorker`, it ended the loop before it started, and
    `is_running()` kept reporting the dead worker as running;
  - in a heartbeat, it stopped the heartbeat thread, so active jobs lost
    their lock renewals;
  - in an `ACK` or `FAIL`, it skipped the release of the job's concurrency
    slot, so a worker with concurrency 1 stopped pulling.

  These paths now log the exception with its traceback, emit `error` and
  carry on. A failed registration is retried by the next poll, and that
  pull then follows the policy above.
- Reconnect backoff no longer overflows. After about 1,025 consecutive failed
  connects (an outage of roughly 85 minutes), `0.5 * 2 ** (n - 1)` raised
  `OverflowError` instead of `ConnectionClosedError`. That killed the Worker
  loop for good, and every later call re-dialed with no backoff. The delay now
  stays within 0.5–5 s.
- An empty pull is no longer re-issued at once. `poll_timeout_ms=0` sent
  about 10,000 `PULLB` per second, until the broker's rate limit stopped the
  worker; a 1 ms long-poll sent about 700. The loop now follows the main
  client's rule (`pollTimeout > 0 ? 10 : drainDelay`): it waits 10 ms after an
  empty long-poll and 50 ms after an empty non-blocking pull. Measured idle
  rates are now 72 per second at 1 ms and 18 at 0.
- A `lock_ttl_ms` that is NaN, infinite, below 1, a bool or a string is
  rejected by the Worker constructor. Such a value is not a usable lease: one
  below 1 ms has already expired when the broker grants it, so a job could be
  delivered again while still running, and the others never expire or are not
  numbers. `None` still sends `lockTtl: null`, and the broker leases for its
  30000 ms default.
- An infinite `heartbeat_interval_s` disables heartbeats, and one above
  `threading.TIMEOUT_MAX` is capped. Neither crashes the heartbeat thread
  with `OverflowError` any more. `None` means the 10 s default, where it used
  to kill the loop with `TypeError`. `False` still disables heartbeats and
  `True` still beats every second.
- An infinite `ack_batch.max_delay_ms` raises `ValueError`; it crashed the
  timer thread and left the ACKs buffered until the batch filled. A delay
  above `threading.TIMEOUT_MAX` is capped. Every other value is still read
  with `float()`: `"5"` is 5 ms, and a negative or NaN delay flushes at once.
- `connect_timeout` and `command_timeout` (and an explicit
  `call(timeout=...)`) must be numbers of seconds > 0. Before:
  - zero, negative and NaN command deadlines failed every command at once
    with `CommandTimeoutError`, tearing the socket down every third command;
  - an infinite command deadline raised `OverflowError` and leaked the
    pending future. `command_timeout=None` or `math.inf` now means no client
    deadline;
  - a zero, negative, NaN or infinite `connect_timeout` never connected, or
    raised `ValueError`/`OverflowError` out of the Worker loop.

  `connect_timeout=None` keeps the blocking connect of 0.2.0, with no client
  deadline. `True` still means 1 second, and a long timeout is capped at
  `threading.TIMEOUT_MAX`.
- Simple Mode rejects, before the Queue and Worker exist, the `retry`,
  `circuit_breaker`, `batch`, `priority_aging` and `rate_limit` values that
  failed later. Before:
  - a NaN or negative `priority_aging.interval` re-armed its timer at once:
    about 27,000 aging ticks per second, each running two queries. An
    infinite one crashed the Timer thread;
  - a NaN, negative or infinite `retry.delay` raised from `time.sleep`
    inside the job and masked the processor's own error;
  - an option read with `int()`/`float()` that it cannot read (NaN
    `max_attempts`, `threshold`, `boost`, `max_priority` or `max_scan`, an
    infinite one of the last three, or a non-numeric string) raised inside
    every job, failure or aging tick;
  - an infinite `batch.timeout` or `rate_limit.duration` crashed the Timer
    thread or raised from `time.sleep`, and a `rate_limit.max` below 1
    blocked every job forever;
  - a `retry_if`, a `custom_backoff` (with the `custom` strategy) or a
    `batch.processor` that is not callable failed every job.

  Every other value keeps its 0.2.0 reading, `x or default` and then
  `int()`/`float()`. A 0 still means the default. A negative
  `circuit_breaker.reset_timeout` still half-opens at once, and an unknown
  `retry.strategy` still uses the fixed delay. A missing `batch.size` or
  `rate_limit.max` still raises `KeyError`, and for `rate_limit` it now does
  so before the Worker starts. `math.inf` is accepted where it has a
  meaning:
  - `retry.max_attempts`: retry until success;
  - `circuit_breaker.threshold`: the breaker never opens;
  - `circuit_breaker.reset_timeout`: the breaker stays open until `reset()`;
  - `batch.size`: flush on timeout or close only.
- Retry backoff (`exponential`, `jitter`, `fibonacci`) saturates at 2**53 - 1
  ms instead of raising `OverflowError`; a zero base stays 0.
- A `custom_backoff` result is still read with `float()`. A result that is
  NaN, negative, infinite or unreadable used to raise from `time.sleep`; it
  now fails with an error whose `__cause__` is the processor error.
- Heartbeat interval, batch size, poll timeout and `wait_for_job` ttl follow
  `sdk/CLAUDE.md` rule 4 (protocol sections 6.3 and 9; `bunqueue/sdk_clamps.py`).
  A number never raises, and `None` means the default:
  - `heartbeat_interval_s`: see the heartbeat entry above.
  - `batch_size`: still `max(1, min(value, 1000))`. NaN still gives 1,
    infinity 1000, and a bool 1. `None` means 10, where it used to raise.
  - `poll_timeout_ms`: clamped to [0, 30000], and NaN means 5000. A NaN or
    negative value used to reach the broker, which rejected the `PULLB` and
    shut the worker down. A bool, which the broker also refused, raises
    `TypeError` at construction.
  - `wait_for_job(timeout_ms)`: still `max(0, min(value, 600000))`. NaN
    still waits 0 and `False` 0. `None` means 30000, where it used to raise,
    and `True` waits 1 ms, where the broker used to refuse it.

  Any other non-number raises `TypeError` naming the option.
- `Bunqueue.cancel()` and `CancellationManager.cancel()` raise `ValueError`
  for an infinite `grace_period_ms`: it crashed the Timer thread and never
  aborted. A grace above `threading.TIMEOUT_MAX` is capped. Any other value
  keeps its 0.2.0 meaning: above 0 waits (`True` waits 1 ms), anything else
  (0, negative, NaN, `False`) aborts at once.

## [0.2.0] - 2026-10-02

The first release after 0.1.5. It also ships every change listed under 0.1.6,
which was prepared but never published to PyPI. 0.2.0 speaks wire protocol v3
(job names travel outside `data`) and rejects flow options it used to ignore,
so upgrade together with a bunqueue server 2.8.57 or later.

### Security

- Raise the `test` extra from pytest 8.4.2 to 9.0.3, which fixes
  CVE-2025-71176 (GHSA-6w46-j5rx-g56g, insecure tmpdir handling). pytest 9
  requires Python 3.10+, so the pin carries a `python_version >= '3.10'`
  marker and the pytest-based suites now need Python 3.10+; the runtime
  package and the standalone integration/E2E runners still support 3.9.

### Fixed

- Make the `ack_batching_suppresses_only_timed_out_position` E2E test wait for
  the `completed` event, not only the broker state. The broker marks the job
  completed when it applies the ACKB, but the worker emits the event only after
  the reply returns, so a state poll landing in between failed the assertion on
  a loaded CI runner (Python 3.9). The test still asserts that only the live
  job completes.
- Wake the saturated Worker pull loop when an ACK or FAIL releases a
  concurrency slot, retaining the existing 50 ms fallback while avoiding a
  full polling delay between completion waves.
- Treat broker ACK/FAIL outcomes as authoritative after a timeout race. A
  successful `applied: false` response now suppresses false Worker terminal
  events and counters without reporting an error. Batched ACKs honor
  positional `ignoredIndices`, including duplicate job IDs, and reject
  malformed or `ignoredIds`-only evidence instead of guessing which generation
  completed. Historical ACKB responses without `data` still mean every
  position applied.
- Forward a Worker-owned Job's lease token through `retry()`, `change_delay()`,
  `move_to_delayed()`, and `discard()`, and accept the token on the matching
  Queue mutation methods. Active transitions now satisfy broker ownership
  instead of failing, silently leaving the job active, or allowing an old
  delivery to discard a newer generation.
- Negotiate wire protocol v3 and advertise the `separate-job-name`
  capability in `Hello`.
- Send `PUSH`/`PUSHB` names through top-level `name`, preserve user `data`
  without wrapping or reserving `data["name"]`, decode legacy envelopes on
  read, and send scheduler job names through `jobName`.
- Forward `duration_ms` from `set_global_rate_limit(max_jobs, duration_ms)` as
  the broker's `duration` field instead of silently using one second.

## [0.1.6] - unpublished (shipped in 0.2.0)

### Added

- Add deterministic Hypothesis campaigns for generated flow trees, shrinking,
  ID uniqueness, graph closure, reciprocal links, shape isomorphism, option
  forwarding, chain/fan-in topology, and broker snapshot validation.
- Add a mutmut gate scoped to the pure tree/legacy planners and snapshot
  validator.

### Fixed

- Compile trees, bulk trees, chains, and fan-in graphs with all IDs preallocated
  and commit them through one broker-side atomic `PUSHF` command. Partial
  `PUSH`/`UpdateParent` graphs and best-effort rollback are no longer possible.
- Map public `job_id` to the planned ID and wire `customId`, preserve explicit
  empty tags, reject repeat/deduplication/debounce and caller-owned topology,
  reject `job_id` queue defaults, and protect internal flow metadata from
  user-data overwrites.
- Reject falsy non-dictionary `opts` and `queues_options` values instead of
  silently treating malformed option containers as omitted.
- Validate the exact returned snapshot ID/queue set and construct every public
  `FlowNode` from committed broker snapshots.

## [0.1.5] - 2026-07-20

First version published on PyPI: `pip install bunqueue-client`.

### Fixed

- Reject MessagePack payloads larger than the protocol's 64 MiB frame cap
  locally with `SerializationError`, before registering a pending request or
  writing to the socket.
- Recursively validate commands before writing: cyclic containers, non-string
  map keys, and integers beyond float64 range now raise `SerializationError`
  without leaking pending requests. Shared containers remain valid; binary
  values and list/tuple arrays keep their wire representation.

### Added

- Dependency-free structured transport telemetry through the optional
  `on_telemetry` callback, with lifecycle, auth, command latency, timeout,
  reconnect, and error events. Consumer exceptions are isolated.
- Focused real-server telemetry tests. Connection lifecycle and frame helpers
  were split into single-responsibility modules below the 300-line source cap.
- Add independent-thread idempotency and single-lease races, fixed-seed
  generated payload invariants, malformed mutation fuzzing, and an opt-in
  sustained producer profile.

## [0.1.4] - 2026-07-14

Conformance-suite driven: the SDK is now certified by the cross-language
conformance kit (`sdk/conformance`, 17/17) against the formal wire spec
(`docs/protocol.md`).

### Fixed

- **`drain()` now returns the number of removed jobs** (was `None`,
  silently discarding the wire `count`).

## [0.1.3] - 2026-07-14

Spec-alignment audit against the core protocol. Every fix ships with a repro
test in `tests/e2e_spec_align.py`.

### Fixed

- **`heartbeat_interval_s=0` now disables heartbeats.** Previously
  `Event.wait(0)` made the heartbeat loop busy-spin, flooding the server with
  `Heartbeat` commands. `0` (or negative) now matches the official client's
  "0 = disabled" semantics.
- **`batch_size` is clamped to the server maximum (1000).** The server
  rejects `PULLB` with `count > 1000`; an unclamped `batch_size` combined
  with `concurrency > 1000` wedged the poll loop in a permanent error cycle.
- **FAIL stack truncation no longer loses the raise site.** The worker sent
  the last 20 traceback lines but the server persists only the FIRST
  `stackTraceLimit` lines (default 10), so long tracebacks kept a middle
  window without the raise site. The worker now sends at most as many
  trailing lines as the server keeps, honoring a per-job `stackTraceLimit`.
- **Simple Mode `cron()`/`every()` forward the execution `limit=`.** The
  option was silently dropped (the "client drops a wire-supported field"
  class, #111); it now reaches the scheduler as wire `maxLimit`.
- **`wait_for_job()` clamps `timeout_ms` to the server cap (600000).**
  Larger values were rejected by the server with "timeout must be at most
  600000" instead of waiting.
- **`PROTOCOL_VERSION` bumped to 2**, matching the version the server
  advertises in `Hello`.

## [0.1.2] - 2026-07-10

Second audit pass: packaging, connection failure paths, worker lifecycle
edges. New fixes ship with repro tests in `tests/e2e_audit_fixes.py` and
`tests/e2e_worker.py`.

### Added

- **Opt-in ACKB batching for the Worker** (TS SDK parity):
  `Worker(..., ack_batch={"max_size": 50, "max_delay_ms": 5})` buffers
  successful ACKs and flushes them as a single `ACKB` round-trip on size,
  delay, or close. A job stays active (lock renewed) until its batch settles;
  on a failed batch each job gets an `error` event and `completed` is NOT
  emitted. (H2)
- **PEP 561**: the package now ships `bunqueue/py.typed`, so type checkers
  consume the inline hints; `Typing :: Typed` classifier added. (H1)
- **Logging**: a `logging.getLogger("bunqueue")` logger (NullHandler attached
  in `__init__`) now surfaces the previously silent failure points at warning
  level: `_safe_call` swallowed errors, raising event listeners, failed worker
  registrations, priority-aging ticks, ACKB settle-callback errors. (H2)
- `Worker` is now a context manager (`with Worker(...) as w:`), matching
  `Queue` and `FlowProducer`. (M3)
- `SerializationError` (subclass of `BunqueueError`), raised when a command
  payload cannot be msgpack-serialized; the original error is chained. (M1)

### Fixed

- **Pending-future leak on serialization failure.** `Connection._send`
  registered the reqId future before `msgpack.packb`; an unserializable
  payload (e.g. a `datetime` in job data) leaked the entry forever and
  surfaced as a raw `TypeError`. Payloads now serialize first and failures
  raise `SerializationError`. (M1)
- **TLS handshake failures** now close the raw socket (no fd leak), count into
  the same reconnect backoff as plain connect failures, and raise
  `ConnectionClosedError` with the `ssl` error chained, instead of leaking a
  raw `ssl.SSLError`. (M2)
- **Worker close edges**: `close()` with `autorun=False` and `run()` never
  called now marks the worker closed and closes its connection; an expired
  `close(timeout)` returns `False` and keeps the live thread reference (state
  stays honest, a later `close()` joins again) instead of nulling it. (M3)
- **Register false-success.** A failed `RegisterWorker` no longer marks the
  generation as registered, so the next poll iteration retries; previously the
  server could stay unaware of the worker until the next reconnect
  (Discussion #103 class). (M5)
- **Scheduler template priority/deduplication** (#111 class, TS SDK parity):
  `upsert_job_scheduler` now sends the template's `priority` and
  `deduplication` (`uniqueKey`/`dedup`) as top-level `Cron` fields, where the
  server actually reads them; inside `jobOptions` they were silently ignored
  and spawned jobs fell back to defaults.
- **move_job_to_failed with an exception** (#111 class, TS SDK parity): when
  passed an `Exception`, the FAIL command now carries `stack` (bounded
  traceback lines, last-lines like the worker path) and the `unrecoverable`
  flag for `UnrecoverableError`, so the failure intent and stacktrace persist
  server-side. String errors travel unchanged.

### Verified

- Not-found narrowing: `get_job`, `get_job_by_custom_id`, `get_job_scheduler`
  and `get_flow` already catch only `CommandError` with a "not found" message
  (mapping it to `None`) and rethrow everything else; connection/timeout
  failures never masquerade as a missing job. Regression test added.

### Packaging

- `LICENSE` (MIT) now ships with the sdist/wheel; pyproject uses the SPDX
  `license = "MIT"` expression with `license-files` (hatchling >= 1.27).
- Classifiers for Python 3.9 through 3.13; `Repository` and `Changelog`
  project URLs. (M4)

## [0.1.1] - 2026-07-08

Protocol-coherence audit against the bunqueue server. Every fix ships with a
RED→GREEN repro in `tests/e2e_audit_fixes.py`.

### Fixed

- **add_bulk dropped the custom job id.** PUSHB entries are `JobInput`
  (`customId`), not the single-PUSH `jobId` the server renames — the batch
  path now renames `jobId`→`customId`, so `get_job_by_custom_id` and idempotent
  bulk ingest work. (H1)
- **Half-open link wedge.** Enable `SO_KEEPALIVE` (~15s idle) and tear down the
  socket after 3 consecutive command timeouts so the next call reconnects,
  instead of wedging until the OS abandons the writes. The teardown is
  generation-guarded so a stale-connection timeout can't abort a fresh
  reconnect. (H2)
- **Auth race on reconnect.** `_conn_lock` is now reentrant and Auth is sent
  while holding it, flipping `_connected` only after Auth completes — a
  concurrent thread can no longer send a command ahead of the Auth frame
  (server would reject it `Not authenticated`). (H3)
- **get_flow crashed on a missing job.** A missing root/child now yields `None`
  and is skipped (partial tree) instead of raising; the catch is narrowed to
  `'not found'` so real server errors still surface, and a `visited` set guards
  against cycles now that `depth` defaults to unlimited. (H4)
- **wait_for_job returned `None` on timeout.** It now raises on non-completion:
  a `failed` job raises `CommandError`, otherwise `CommandTimeoutError` — the
  `completed` flag is no longer ignored. (M1)

### Changed

- Simple Mode cron (`Bunqueue.cron`/`every`, `upsert_job_scheduler`) now maps
  Pythonic job options snake_case→camelCase via `build_cron_job_options`
  (`attempts`→`maxAttempts`, `remove_on_complete`→`removeOnComplete`, …) so
  cron-spawned jobs honor the requested retry/cleanup policy instead of falling
  back to server defaults; also forwards `skip_missed_on_restart`. (M3)
- `retry_dlq` / `retry_jobs`: the dead `count` field is no longer sent on the
  wire (the server has no partial RetryDlq; `count` is accepted only for
  signature parity).

## [0.1.0] - initial published release

- TCP client (msgpack wire protocol): `Queue`, `Worker`, `FlowProducer`,
  `Bunqueue` Simple Mode, TLS, auth, reqId pipelining.
