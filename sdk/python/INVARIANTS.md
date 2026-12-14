# Python SDK invariants

This file defines the contracts that must remain true for the synchronous
Python 3.10+ TCP SDK. The Bun server owns scheduling and persistence; Python
must preserve the wire contract and lifecycle semantics.

## Transport, framing, and authentication

- A frame is one non-zero unsigned 32-bit big-endian length followed by one
  standard MessagePack map. Oversized or unserializable commands fail before a
  pending future is retained or bytes are written. Zero-length frames, `0xc0`
  nil, non-map frames, malformed/truncated/trailing MessagePack, non-event maps
  missing `reqId`, and frames violating iterative depth (`128`), container
  (`65,536`), or element (`500,000`) pre-validation bounds tear down the stream
  immediately. Only valid `{"type": "event", ...}` push envelopes are skipped.
  Incoming MessagePack `ext 0` (`msgpackr` `undefined`) decodes as `None`.
- The reader thread accepts fragmented and coalesced frames and settles the
  future for the matching string `reqId` exactly once.
- Pending futures and timers are removed on success, command error, timeout,
  `BaseException`, disconnect, and close. Teardown is scoped by
  `(expected_sock, expected_gen)` under `_conn_lock` so a stale reader, failed
  write, or timeout from an older socket generation cannot tear down or fail
  pending requests on a newer connection. Writes are bounded by portable
  `SO_SNDTIMEO` (`"ll"` with `"qq"` fallback) without altering `recv()`; a
  0-byte `_write_lock` timeout raises `CommandTimeoutError` without tearing
  down a healthy socket.
- Closing or tearing down a connection ends the TCP connection at once, so the
  broker sees the disconnect and releases the jobs it leased. For `SSLSocket`,
  teardown calls base `socket.socket.shutdown(sock, SHUT_RDWR)` (never
  `SSLSocket.shutdown()`, which clears `_sslobj` and risks plaintext leaks) and
  serializes non-blocking `SSL_read`/`SSL_write`/`close` through a per-socket
  leaf lock. Only the reader thread closes its socket, after its loop ends;
  `close()` interrupts in-progress TCP connect, TLS wrap, and `Auth` and joins
  the reader thread outside `_conn_lock`.
- Calls from multiple producer/worker threads remain safe: connection-state,
  writes, and the pending map use their dedicated locks without reversing lock
  order (`_conn_lock -> _write_lock -> tls_state.lock`, never `_write_lock ->
  _conn_lock`), and `on_telemetry` callbacks always run outside both
  `_conn_lock` and `_write_lock`.
- `Auth` is the first application command when a token is configured; the socket
  is not published to `_sock`/`_connected` and reconnect backoff is not reset
  until `Auth` succeeds, so failed/timed-out `Auth` enters jittered backoff and
  concurrent callers cannot write ahead of authentication. Authentication
  failures remain typed; tokens and payloads never enter telemetry. `Hello`
  negotiates `PROTOCOL_VERSION`.
- TLS enforces `TLSv1.2+` and verifies peers by default, rejecting unknown TLS
  dict keys and invalid types. Custom CA, `ssl.SSLContext`, and explicit
  verification opt-out preserve identical framing and response handling.
- `connect_timeout` and `command_timeout` are validated at construction
  (seconds > 0; a bool counts as 0 or 1 s, as in 0.2.0). `connect_timeout=None`
  is the 0.2.0 blocking connect, and `command_timeout=None` or `math.inf`
  means no command deadline. The reconnect backoff stays within 0.5–5 s for
  any number of failures. A duration never reaches a timer, a sleep or a
  socket as an infinity or a value above `threading.TIMEOUT_MAX`
  (`bunqueue/durations.py`); a NaN or negative timer delay is passed on only
  where 0.2.0 fired that timer at once.
- Backward compatibility: an option value that 0.2.0 handled keeps its 0.2.0
  result (`None`, bools, `float()`/`int()` coercion, Simple Mode `x or
  default`). Only values that 0.2.0 could not handle are rejected, where
  they enter: a crashed thread, a connect that never completed, every
  command or job failing, or a hot loop. `tests/test_compat_options.py` and
  `tests/test_compat_simple.py` pin each case.

## Serialization and option mapping

- `msgpack` is the only runtime dependency. Nested command maps use string keys
  and contain no cycles or unsupported values.
- Python integers outside int32 are normalized to float64 only when exactly
  representable (`abs(value) <= 2**53`); larger integers raise
  `SerializationError` rather than silently losing precision. This prevents the
  Bun decoder from producing arithmetic-breaking `BigInt` values.
- `_compact` removes `None`, never meaningful `False` or `0`; explicit
  `"data": None` (on `PUSH`, `Update`, `Cron`) and explicit `"result": None`
  (on `ACK` / `move_job_to_completed`) are preserved on the wire. Explicit empty
  collections (`tags=[]`, `depends_on=[]`, `children_ids=[]`) are preserved.
- `PUSH` and `PUSHB` send the job name in top-level `name` and preserve `data`
  unchanged, including a user-owned `data["name"]`, scalar, list, or `None`.
  Job readers prefer top-level `name` and unwrap only legacy envelopes with a
  string name inside `data`.
- Cron scheduler identity uses `name`, spawned jobs use `jobName`, and their
  user `data` remains separate.
- `job_options` is the canonical snake_case-to-wire mapping:
  `attempts -> maxAttempts`, `job_id -> jobId`, and corresponding camelCase
  names for retention, lease, dependency, and failure-policy fields.
- Optional per-job `weight` (for TPM/cost rate limiting) is validated before
  any frame is sent across `Queue.add`, `Queue.add_bulk`, `Bunqueue.add`,
  `Bunqueue.add_bulk`, and `FlowProducer`: `bool`, non-int, values `<= 0`, and
  values `> 2**53 - 1` raise `ValueError` naming `weight`. Default `None` and
  `1` are omitted from `PUSH`/`PUSHB`/`PUSHF` frames for backward wire
  compatibility; values `> 1` travel as `"weight"`. `Job.weight` resolves
  omitted or invalid wire values to `1` and decodes exact integral float64
  weights (`<= 2**53 - 1`) to `int`. Simple Mode `RateGate` (`acquire(cost=1)`
  and `try_acquire(cost=1)`) tracks weighted job costs in O(1) memory per job
  and admits oversize jobs (`cost > max`) once the group window is empty.
- Public administrative options supported by the broker must reach the wire;
  in particular `set_global_rate_limit(max_jobs, duration_ms)` maps the window
  to `duration`, while `None` is omitted and retains the one-second default.

## Queue and idempotency

- `Queue.add(..., job_id=...)` uses a broker custom ID. Concurrent retries from
  independent connections resolve to one logical job.
- `add_bulk` preserves request/result cardinality and ordering; malformed or
  incomplete broker responses are errors, never partial success.
- Queue identity is immutable for an instance, and commands cannot inherit
  options or data from another queue.
- An uncertain transport retry must remain safe when a custom ID is used.
- Context-manager and explicit close paths close owned resources once without
  invalidating a caller-owned connection.

## Worker leases, heartbeat, ACK, and FAIL

- Each delivery has a unique delivery sequence ID and lock token. Re-delivered
  instances of the same job ID cannot overwrite another active delivery's
  concurrency slot or heartbeat entry. ACK, FAIL, heartbeat, lock extension,
  `MoveToWaitingChildren`, `DelayedError`, and Worker-owned discard use that
  token and cannot be applied to a different delivery.
- Heartbeats remain active until in-flight jobs and `AckBatcher` finish
  draining (including any in-flight `ACKB` calls), and the heartbeat thread is
  joined before closing the connection on graceful close. A zero, negative or
  non-finite `heartbeat_interval_s` disables them (so does `False`; `True` beats
  every second, as in 0.2.0); a positive one is capped at
  `threading.TIMEOUT_MAX`.
- The four rule-4 options never raise for a number (`sdk_clamps.py`):
  - `batch_size` is `max(1, min(value, 1000))`, the 0.2.0 clamp: NaN and
    -inf give 1, +inf gives 1000, a bool gives 1;
  - `poll_timeout_ms` is clamped to [0, 30000], and NaN means 5000;
  - the `wait_for_job` ttl is `max(0, min(value, 600000))`, the 0.2.0 clamp:
    NaN gives 0, and a bool counts as 0 or 1;
  - a zero, negative or non-finite heartbeat interval disables heartbeats.

  `None` means the default, and any other non-number raises `TypeError`
  (`poll_timeout_ms` also rejects a bool, which the broker refused).
  `lock_ttl_ms` is a finite number >= 1, checked by the constructor, or
  `None`, sent as `lockTtl: null` for the broker's 30000 ms default.
  `min_wait_ms` and `min_waiting` are validated at construction as non-bool
  integers in `[0, 2**53 - 1]` (default `0`); zero values are omitted from
  `PULLB` for backward compatibility with older brokers, while positive values
  travel as top-level `minWaitMs` and `minWaiting` (and `Bunqueue` Simple Mode
  validates and forwards both options and their `minWaitMs`/`minWaiting`
  aliases to `Worker`). `tags`, when not `None`, must be a sequence (not
  `str`, `bytes`, `bytearray`, `memoryview`, or `range`) of at most 64 `str`
  items, each 1..256 UTF-16 code units with no NUL (`\x00`) bytes; duplicates are
  removed preserving insertion order, empty sequences normalize to `None`, and
  `"tags"` is sent on `PULLB` only when non-empty (and `Bunqueue` Simple Mode
  validates and forwards `tags` to `Worker` before constructing `Queue` or
  `Worker`). Optional `name` on `Worker` (and `worker_name` / `workerName` on
  `Bunqueue`) is validated and trimmed via `resolve_worker_name` (1..256 UTF-16
  code units, no NUL bytes; `TypeError` for non-strings, `ValueError` for empty,
  whitespace-only, NUL, or overlong values). When named, `PULLB` carries
  top-level `workerName` alongside `owner` (`worker_id`); when unnamed (`None`),
  `workerName` is omitted from `PULLB` so the broker falls back to `owner`.
  `Job.processed_by` returns the non-empty string `processedBy` from the job
  record, or `None`. After an
  empty pull the loop waits 10 ms, or 50 ms at poll timeout 0, as the main
  client does; it never re-polls with zero delay.
- The pull loop classifies each failure (`bunqueue/worker_errors.py`, mirror
  of `isTransientPullError` and `handlePullError` in the main client):
  - transient: `ConnectionClosedError`, `CommandTimeoutError`, and the
    refusals `Rate limit exceeded`, `Internal server error`,
    `Lock acquisition timed out`, `Read lock acquisition timed out` and
    `Write lock acquisition timed out`. Always retried, emitted as `error`
    and logged at debug level;
  - permanent: every other `BunqueueError` (`AuthError`, a validation
    refusal), and any other `Exception` (an SDK or protocol defect). With no
    `error` listener (`on` or `once`) the loop ends through `_shutdown` and
    `run()` re-raises it unchanged, as 0.2.0 did. With a listener it is
    emitted and retried, logged as a warning (refusal) or as an error with
    its traceback (unexpected), so a fixed token or broker setting recovers
    the Worker without a restart.

  Every retry waits 0.5, 1, 2, then 5 s (the 0.2.0 schedule, bounded for any
  number of failures). A pull the broker answers, even an empty one, resets
  it. A `BaseException` that is not an `Exception` (`KeyboardInterrupt`,
  `SystemExit`) always ends the loop through `_shutdown`, so Ctrl-C still
  stops a blocking `run()`.
- `RegisterWorker`, heartbeats, `ACK` and `FAIL` turn every `Exception` into a
  warning and an `error` event. A failure there never ends the loop or the
  heartbeat thread, and never skips a slot release; a failed registration is
  retried by the next poll, whose pull then follows the policy above. A
  failed setup step in `run()` still goes through `_shutdown`, so
  `is_running()` never reports a dead loop as running.
- A worker concurrency slot is released exactly once after success, processor
  failure, transport failure, cancellation, or callback failure.
- `completed` events and processed counters occur only after an ACK the broker
  applied. If an exact timeout generation already finalized, successful
  `ACK`/`FAIL` with `applied: false` releases the local slot but emits no
  terminal event, increments no counter, and is not a Worker error.
- ACKB treats positional `ignoredIndices` as authoritative and never replaces
  them with inference from job IDs. Historical responses without `data` mean
  every position applied, but structured `ignoredIds` evidence without exact
  `ignoredIndices` is rejected as ambiguous. This remains correct with
  duplicate IDs. Transport failures and malformed ACK evidence emit `error`
  and cannot report false completion.
- Processor exceptions send FAIL with a capped traceback.
  `UnrecoverableError` bypasses retries; `DelayedError` moves the job back to
  delayed via `MoveToDelayed` without counting a failure; ordinary exceptions
  retain retry semantics. Transient `ACK`/`ACKB`/`FAIL`/`MoveToDelayed` errors
  retry with bounded exponential backoff while permanent rejections fail fast.
- Graceful close stops polling, maintains necessary heartbeats (chunked to
  `<= 10,000` items per `JobHeartbeatB`, with automatic re-registration on
  `"Worker not found"`), flushes and waits for all in-flight ACK batches
  (sliced to `<= 10,000` per `ACKB`, with per-item `ACK` fallback when a
  multi-item batch hits `SerializationError` or a non-auth `CommandError`),
  joins the heartbeat thread, unregisters only when connected and registered,
  and joins worker threads (including blocking `run()` via `_done`) without
  abandoning active jobs. Re-entrant `Worker.close()` / `Bunqueue.close()` from
  a processor, batch thread, event listener, `AckBatcher` callback, or heartbeat
  thread signals close without deadlocking. `close(force=True)` immediately
  interrupts owned sockets, cancels `AckBatcher`, skips `UnregisterWorker` and
  executor drain waits, and marks `is_closed() == True` promptly. Manual
  processor transitions (`move_to_waiting_children` when moved,
  `move_to_delayed`, `change_delay`, `retry`, `discard`) suppress auto-`ACK`,
  duplicate `MoveToDelayed`, and `FAIL`. `PULLB` payloads
  are strictly validated before creating active entries or submitting jobs.

## FlowProducer atomic graph

- `flow_plan.py` and `flow_plan_legacy.py` are pure. They perform no socket I/O
  and allocate every ID before `flow.py` calls the transport.
- `opts["job_id"]` is both the planned ID and `input["customId"]`;
  `input["jobId"]` is removed. Generated IDs use `uuid4().hex`, are non-empty,
  unique in the batch, at most 1024 characters, and contain no `:`.
- Each creation method sends at most one `PUSHF`. Broker rejection leaves zero
  jobs; sequential `PUSH`/`UpdateParent` and compensating cancellation are
  forbidden.
- A transport timeout after sending `PUSHF` is an ambiguous outcome, not proof
  that no graph exists. A retryable production flow assigns a stable
  `opts["job_id"]` to every node. Retrying the same graph either commits it
  (when the first request did not) or returns the broker's `already exists`
  collision; the SDK must surface that collision for reconciliation and must
  not synthesize successful snapshots. Regenerated IDs cannot provide this
  guarantee.
- Graph references are batch-local and reciprocal. Parents list children in
  ordered `childrenIds` and `dependsOn`; children point back with `parentId`
  and matching `__parentId`/`__parentQueue`; parent data carries the same
  ordered `__childrenIds`. Dependencies are acyclic.
- User data cannot own `name` or any `__*` marker. User `parent_id`,
  `depends_on`, and `children_ids` are rejected.
- `repeat`, `deduplication`, `unique_key`, and `debounce` are unsupported
  inside atomic flows. Flat chain/fan-in steps reject non-empty nested children
  and every non-list `children` value, including `None`; `children=[]` is
  accepted as semantically empty.
- Queue defaults merge below per-job options. Explicit `tags=[]`, boolean
  false, numeric zero, scheduling/retention, and failure-policy fields must not
  disappear during mapping. When present, `opts`, `queues_options`, and every
  per-queue defaults value must be dictionaries even when falsy; only omission
  or `None` means “no options”. `queues_options.*.job_id` is rejected before
  ID allocation because a queue default cannot define per-job identity.
- `PUSHF` success must contain exactly one dictionary snapshot per requested
  ID, with the expected queue and no duplicate or foreign IDs. `FlowNode`
  instances are built from those snapshots, not placeholder dictionaries.

## Query and administration

- Response placement mirrors the server handler. Logs, workers, child values,
  and webhook data are unwrapped from `data`; state, counts, pull tokens, and
  push IDs use their protocol-defined top-level fields.
- Only a real “not found” `CommandError` maps to `None`. Auth, timeout,
  connection, serialization, and unrelated command errors propagate.
- Query filters, ranges, and pagination are forwarded without changing broker
  order. Integer normalization must not alter exact safe identifiers.
- Destructive admin commands return the broker count/result and remain scoped
  to the selected queue unless explicitly global.

## Executable evidence

Pure flow tests require no broker. Hypothesis shrinking is deterministic in
the checked-in campaign; an explicit seed makes CI runs and failures portable:

```bash
python -m pytest \
  tests/test_flow_plan_property.py \
  tests/test_flow_plan_validation.py \
  tests/test_flow_plan_limits.py \
  tests/test_flow_plan_contract.py \
  tests/test_flow_plan_wire_contract.py \
  tests/test_flow_commit.py \
  --hypothesis-seed=20260730
```

Replay a failing seed with the same `--hypothesis-seed`. For a printed
Hypothesis reproduction blob, temporarily apply its
`@reproduce_failure(<version>, <blob>)` decorator to the failing property,
preserve the minimized example as a deterministic regression, then remove the
temporary decorator.

Mutation is a final gate. `pyproject.toml` limits mutation to the two
pure planner modules plus the pure snapshot validator in `flow_commit.py` and
selects only no-broker planner/commit tests:

```bash
python -m pip install -e '.[test,mutation]'
mutmut run
mutmut results
```

Public behavior requires a fresh real broker:

```bash
python tests/test_integration.py
python tests/run_e2e.py
```

The harness uses dynamic ports and a temporary SQLite directory. Flow E2E must
cover trees, chains, fan-in, custom IDs, reciprocal snapshots, reads, and
“invalid batch creates zero jobs”.

The Worker error-path tests drive the real loop against a real broker through
`RealTcpProxy` fault injection, and the compatibility tests pin every 0.2.0
option result against the real broker. `tests/run_e2e.py` also runs them:

```bash
python -m pytest tests/test_worker_pull_errors.py tests/test_worker_wire_errors.py \
  tests/test_compat_options.py tests/test_compat_simple.py
```

`tests/e2e_worker_refusals.py` repeats the broker refusals on dedicated
servers. A rate-limited Worker keeps retrying with or without a listener. A
Worker refused for a wrong token raises `AuthError` from `run()` without a
listener, and with one it recovers once the token is fixed.
`tests/e2e_compat.py` runs the 0.2.0 option values against a real broker.
