# bunqueue Python SDK — development guide

Python client SDK for the bunqueue server. Speaks ONLY the native TCP
protocol (msgpack). Parity reference: the official TypeScript client in
`../../src/client/` (TCP mode — embedded/sandboxed/QueueEvents are excluded
by design: they require the in-process Bun runtime).

The normative behavioral contract is
[`INVARIANTS.md`](./INVARIANTS.md). Read it before changing transport,
serialization, Queue, Worker, FlowProducer, query, or admin code.

## Non-negotiable rules

1. **Never touch the bunqueue core** (`../../src/`): this SDK lives here only.
2. **Max 250 lines per file** — split into modules/mixins, don't compress.
3. **Single runtime dependency: `msgpack`** — pytest, Hypothesis, and mutmut
   are optional development extras, never runtime dependencies.
4. **Protocol source of truth**: `../../src/domain/types/command.ts`
   (commands), `../../src/domain/types/response.ts` (responses),
   `../../src/infrastructure/server/handlers/` (actual shapes). When in
   doubt, read the handler — never guess.
5. Every new method → matching e2e test in `tests/e2e_*.py`.
6. All docs, comments, and identifiers in English.

## Module map

| File | Role |
|---|---|
| `wire.py` | Wire helpers: `_compact` (drop None), `_js_safe` (int→float64), TLSv1.2+ context validation |
| `msgpack_validate.py` | Iterative O(N) MessagePack frame pre-validator (depth, container/element caps, exact bounds) |
| `socket_io.py` / `transport.py` | Interruptible TCP dial, per-SSLSocket TLS I/O lock, portable `SO_SNDTIMEO`, framing |
| `connection.py` / `connection_lifecycle.py` | Pipelined TCP socket + reader thread, reqId→Future, auth barrier/backoff, out-of-lock telemetry |
| `errors.py` | Hierarchy: `BunqueueError` → Connection/Timeout/Command/Auth + `UnrecoverableError`/`DelayedError` |
| `events.py` | Thread-safe EventEmitter (on/once/off/emit) |
| `options.py` | Pythonic kwargs → PUSH wire fields (`attempts`→`maxAttempts`, etc.) |
| `job.py` | Job wrapper: properties + per-id operations (progress, log, lock, retry, external transitions…) |
| `queue.py` | Queue core: produce + control; composes the mixins |
| `queue_query.py` | Query mixin: getJob(s), states, counts, logs, children values |
| `queue_admin.py` | Admin mixin: DLQ, configs, rate limit (+ttl), schedulers/cron (+timezone), webhooks, monitoring |
| `worker.py` | Worker constructor, lifecycle lock (`start`/`run`/`close`), force-close & re-entrant close |
| `worker_runtime.py` / `worker_lifecycle.py` / `worker_protocol.py` | Poll loop, strict PULLB validation, job execution, chunked heartbeats, re-registration, shutdown |
| `worker_errors.py` | Worker failure policy (mirror of `handlePullError`): transient pull failures retried 0.5→5 s; a permanent refusal or unexpected exception ends `run()` (0.2.0) unless an `error` listener is attached; swallowed RegisterWorker/heartbeat/ACK/FAIL reports |
| `worker_options.py` / `durations.py` | Boundary handling of every duration (poll, lock TTL, heartbeat, ACK delay, connect/command timeouts) and runtime-safe waits; 0.2.0 values keep their 0.2.0 result |
| `sdk_clamps.py` | The four `sdk/CLAUDE.md` rule-4 clamps (heartbeat, batch size, poll timeout, `wait_for_job` ttl), mirror of `sdk/typescript/src/sdk-clamps.ts` |
| `ack_outcome.py` / `ack_batcher.py` | Authoritative ACK/FAIL parsing and positional ACKB settlement |
| `flow.py` | FlowProducer public creation/read API |
| `flow_plan.py` / `flow_plan_legacy.py` | Pure ID allocation and closed tree/chain/fan-in planning |
| `flow_commit.py` | One `PUSHF` call plus exact snapshot ID/queue validation |
| `simple/app.py` + `simple/app_api.py` | `Bunqueue` Simple Mode: constructor + processing pipeline, API mixin |
| `simple/{retry,circuit_breaker,batch,triggers,aging,cancellation,ttl,dedup_debounce}.py` | Simple Mode subsystems, 1:1 with `src/client/bunqueue/` |
| `simple/validation.py` | Simple Mode 0.2.0 option reading (`x or default`) and the rejection, before the Queue/Worker exist, of values 0.2.0 could not handle |

## Wire protocol (VITAL gotchas)

- Frame = 4-byte big-endian u32 length + standard msgpack map. Request
  `{cmd, reqId, ...}`; response `{ok, reqId, ...}`; `ok:false` → `error` field.
- Auth = first command `{cmd:'Auth', token}`. `Hello` for version negotiation.
- **BigInt killer**: Python ints outside the int32 range travel as
  int64/uint64 msgpack → the server (msgpackr) decodes them as `BigInt` →
  arithmetic crash (e.g. `ListWorkers`). `_js_safe()` converts them to
  float64 (exact ≤ 2^53). NEVER remove this conversion.
- `PUSH`/`PUSHB` carry protocol-owned `name` beside untouched user `data`.
  Job readers prefer top-level `name` and retain legacy `data["name"]` fallback.
- Responses **wrapped in `data`**: `GetLogs→data.logs`,
  `ListWorkers→data.workers`, `GetChildrenValues→data.values`,
  `AddWebhook→data.webhookId`, `ListWebhooks→data.webhooks`, `Ping→data.pong`.
- Responses **top-level**: `IsPaused→paused`, `CronGet→cron`,
  `GetProgress→progress/message`, `PULL→job+token`, `PULLB→jobs+tokens`,
  `PUSH→id`, `PUSHB→ids`, `Count/Clean→count`.
- `Progress` only works on **active** jobs (errors on waiting).
- `lifo` orders only among jobs that are **both** lifo; mixed → FIFO by runAt.
- `GetJobs`/`PromoteJobs` read from SQLite: the write buffer flushes every
  ~10ms → in tests wait with `wait_until`, never assert right after a push.
- Not-found (`GetJob`, `GetJobByCustomId`, `CronGet`) → the server answers a
  "not found" error: the SDK maps it to `None`; don't leak the exception.
- Webhooks: localhost/private URLs rejected (SSRF guard); valid events look
  like `job.completed`.
- `retry_job` over TCP = `MoveToWait`; `retry_jobs("failed")` = `RetryDlq`;
  `retry_jobs("completed")` = `RetryCompleted`.
- `FAIL` supports `unrecoverable: true` (skip retries → DLQ) and
  `stack: string[]` (persisted, capped at `stackTraceLimit`).
- Late ACK/FAIL responses can be successful no-ops with `applied:false`; do
  not emit a terminal Worker event. ACKB suppression uses `ignoredIndices`,
  not `ignoredIds`, because duplicate IDs may represent different positions.

## Tests

```bash
python3 -m venv .venv && .venv/bin/pip install -e '.[test,mutation]'
.venv/bin/python -m pytest tests/test_flow_plan_property.py \
  tests/test_flow_plan_validation.py tests/test_flow_plan_limits.py \
  tests/test_flow_plan_contract.py tests/test_flow_plan_wire_contract.py \
  tests/test_flow_commit.py \
  --hypothesis-seed=20260730
.venv/bin/mutmut run                       # final gate
.venv/bin/python tests/test_integration.py   # smoke (9) — also pytest-compatible
.venv/bin/python -m pytest tests/test_worker_pull_errors.py \
  tests/test_worker_wire_errors.py \
  tests/test_compat_options.py tests/test_compat_simple.py  # no broker
.venv/bin/python tests/run_e2e.py            # full e2e (174)
BUNQUEUE_SDK_SOAK_SECONDS=3600 .venv/bin/python tests/soak.py
```

The integration and E2E runners spawn a real server (`bun src/main.ts` from
the repo root, random port, temp DB). Pure property and mutation tests do not.
Replay failures with the printed Hypothesis seed or `@reproduce_failure` blob.
`tests/harness.py` = server fixture + `@test` registry + `wait_until`. The auth
suite uses a dedicated server with `AUTH_TOKENS`.

## New-method checklist

1. Find the command in `command.ts` and the response shape in its handler.
2. Add the method in the right mixin (query/admin/core) — snake_case mirror
   of the TS name (`getJobCounts` → `get_job_counts`).
3. `_compact()` the payload; unwrap the response correctly (see gotchas).
4. Add an e2e test in the matching `tests/e2e_<area>.py`.
5. `run_e2e.py` + `test_integration.py` green. Update the README if the
   public surface changed.
