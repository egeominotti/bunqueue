# bunqueue-client (TypeScript SDK) — development guide

Cross-runtime (Node.js 20+, Bun, Deno 2+, Cloudflare Workers) client SDK for the
bunqueue server.

- **Default entry (`bunqueue-client`, `src/index.ts`)**: re-exports the
  canonical client (`../../src/client/index.ts`) compiled via
  `../../scripts/build-portable-client.ts` with portable runtime I/O adapters in
  `src/canonical-transport/`, plus additive low-level exports (`BrokerAdmin`,
  `Connection`, `ConnectionPool`, error classes, `isUnrecoverableError`,
  telemetry helpers). Embedded mode (`embedded: true`) lazy-loads `dist/embedded.js`
  under Bun and throws on non-Bun runtimes.
- **Compatibility entry (`bunqueue-client/legacy`, `src/legacy.ts`)**: preserves
  the historical 0.1.x flat-option TCP-only API while mapping current broker
  commands (`QueueGroupsApi`, `BrokerAdmin`, `v2.9.24` lease fencing, full
  TLS/mTLS/SNI & `socketPath`).

The normative behavioral contract is
[`INVARIANTS.md`](./INVARIANTS.md). Read it before changing transport,
serialization, Queue, Worker, FlowProducer, query, or admin code.

## Non-negotiable rules

1. **Canonical client changes live in `../../src/client/`**; portable I/O
   adapters live in `src/canonical-transport/` and legacy/low-level TCP modules
   live in `src/`. Keep `package.json` `version`, `src/index.ts` `__version__`,
   and `src/legacy.ts` `__version__` identical (enforced by `check-client-parity`).
2. **Only `node:*` builtins** (`node:net`, `node:tls`, `node:events`,
   `node:crypto`, `node:os`, `node:fs`, `node:worker_threads`) in portable and
   legacy code — that is what guarantees Node 20+, Bun, Deno 2+, and Cloudflare
   Workers (`nodejs_compat`). ZERO `Bun.*` globals, zero `bun:`/`deno:` imports.
   NEVER send `BigInt` on the wire.
3. **Zero runtime dependencies**: standard MessagePack is implemented natively
   in `src/msgpack-{utf8,slab,encode,decode}.ts` (and `../../src/shared/msgpack/`
   for the canonical client; no record extensions, preserving polyglot interop).
   `fast-check` is development-only.
4. **Max 250 lines per file** in `sdk/typescript/src/` and `sdk/typescript/tests/` (and max 300 lines in
   `../../src/`) — split into modules, don't compress.
5. **Relative imports with explicit `.js` extension** (NodeNext): without it,
   Node ESM cannot resolve.
6. **Format and types**: `bun run check` (`bun fmt --check` and `bun run
   typecheck`, which runs `bun check`) must be clean before any change is
   considered done. These are the only type-check and format tools: never add
   `tsc --noEmit`, ESLint, Prettier, Biome, oxlint, oxfmt or lint-suppression
   comments. `tsc` stays only for the build that emits files.
7. **Protocol source of truth**: `../../src/domain/types/command.ts`
   (commands), `../../src/domain/types/response.ts` (responses),
   `../../src/infrastructure/server/handlers/` (actual shapes). When in
   doubt, read the handler — never guess.
8. Every new method → matching test coverage. All docs and comments in English.
9. **TLA+ / TLC formal verification**: model-check transport, backpressure,
   batchers (`AddBatcher`, `AckBatcher`), worker settlement, and circuit-breaker
   concurrency changes with TLC (`../../docs/testing.md#tla-formal-verification-rules`),
   reproducing real counterexamples as failing regressions first.

## Structure

| File | Role |
|---|---|
| `src/index.ts` | Default entry: canonical `src/client/index.js` + `BrokerAdmin`, `Connection`, `ConnectionPool`, errors, telemetry |
| `src/legacy.ts` | Historical 0.1.x flat-option TCP compatibility entry (`bunqueue-client/legacy`) |
| `src/canonical-transport/*.ts` | Portable runtime boundaries for canonical entry: `transport.ts` (TCP/TLS/mTLS/SNI/Unix), `embedded.ts` (lazy Bun-only engine), `runtime.ts` (monotonic RFC 9562 UUIDv7, hashes, timers), `thread-worker.ts` (Windows/POSIX `worker_threads` + `maxMemory`) |
| `src/admin.ts` | `BrokerAdmin`: 28 broker-wide TCP RPC operations + `waitUntilReady()` (stats, metrics, queue metrics/limits, Prometheus, storage, crons, webhooks, dashboard, queues, workers, jobs, customId, logs, progress) |
| `src/errors.ts` | Error hierarchy (`ErrorOptions` `{ cause }`) + `UnrecoverableError` (`UNRECOVERABLE_ERROR_BRAND = Symbol.for('bunqueue.unrecoverable')`, `isUnrecoverableError` with legacy symbol fallback) |
| `src/frame.ts` / `src/msgpack-{utf8,slab,encode,decode}.ts` | Wire framing & native standard MessagePack codec: amortized-doubling O(n) `FrameParser`, `frame()`, `compact()` / `compactDeep()` (null-prototype), bounded slab encoder, single-pass validated decoder (`copyBuffers: true`, strict UTF-8, depth `<= 128`) |
| `src/socket-factory.ts` / `src/connection-base.ts` / `src/connection.ts` / `src/connection-pool.ts` / `src/connection-types.ts` | Low-level TCP/TLS/mTLS/SNI/Unix socket lifecycle, ES private `#token`, Auth barrier, `64 MiB + 4` byte write-queue backpressure, `reqId` pipelining, health-aware pooling |
| `src/backpressure.ts` / `src/serialization.ts` | O(1) counting semaphore with deadlines; bounded DAG/depth/byte payload validation + TypedArray/DataView support |
| `src/timing.ts` / `src/sdk-clamps.ts` / `src/legacy-coercion.ts` / `src/validation.ts` | Shared timer bridge (`../../src/shared/timers.ts`), SDK rule-4 clamps, 0.2.2 compat coercions, option validators |
| `src/types.ts` / `src/job.ts` | `JobOptions` mapping and legacy `Job` class (with `v2.9.24` lease token enforcement, `heartbeat`, `moveToWaitingChildren`) |
| `src/queue.ts` / `src/queue-query.ts` / `src/queue-counts.ts` / `src/queue-control.ts` / `src/queue-admin.ts` / `src/queue-groups.ts` | Legacy `Queue` core + prototype-merged query, counts, control, admin (`setGlobalRateLimit` with `duration`/`ttl`), and all 14 Job Group methods (`QueueGroupsApi`, including `rateLimitGroup`) |
| `src/worker-base.ts` / `src/worker.ts` / `src/worker-types.ts` / `src/worker-heartbeat.ts` / `src/worker-retry.ts` / `src/worker-slot-signal.ts` / `src/ack-batcher.ts` / `src/terminal-outcome.ts` | Legacy `Worker` (per-delivery heartbeat tracking preserved during graceful close, `group` pull options, bounded transient retries on `ACK`/`ACKB`/`FAIL`/`MoveToWait`, force-close interrupt, reconnect re-registration, `ACKB` void/null splitting & `v2.9.24` fallback) |
| `src/flow.ts` / `src/flow-types.ts` / `src/flow-plan.ts` / `src/flow-plan-legacy.ts` / `src/flow-commit.ts` | Atomic `PUSHF` flow planning (with diamond DAG backtracking) and snapshot validation |
| `src/bunqueue/*.ts` | Legacy Simple Mode (`Bunqueue`): routes, Koa middleware, retry, circuit breaker, batch, triggers, aging, cancellation, TTL, dedup/debounce, DLQ, abortable rate gate |
| `tests/canonical-{queue,worker,sandboxed,e2e}.mjs` | Canonical entry scenarios (Queue, Worker, Node 20 batch execution, SandboxedWorker, Auth, `BrokerAdmin`, `QueueEvents`, Simple Mode, `v2.9.24` lease fencing) |
| `tests/*.test.ts` | Deterministic unit & fast-check property suites (flow planner, binary views, legacy durations/compat, transport/worker/queue/bunqueue hardening) |
| `tests/integration.ts` / `tests/e2e.ts` / `tests/workers/` | Legacy smoke, full E2E across Bun/Node/Deno, and Cloudflare Workers `workerd` suite |

## Wire protocol (VITAL gotchas)

- Frame = 4-byte big-endian u32 length + standard msgpack map. Request
  `{cmd, reqId, ...}`; response `{ok, reqId, ...}`; `ok:false` → `error`
  field. Max frame 64MB. Auth = first command `{cmd:'Auth', token}`.
- `PUSH`/`PUSHB` carry protocol-owned `name` beside untouched user `data`.
  Job readers prefer top-level `name` and retain legacy `data.name` fallback.
- Omit `undefined` keys from payloads (compact frames, parity with the
  official client).
- Responses **wrapped in `data`**: `GetLogs→data.logs`,
  `ListWorkers→data.workers`, `GetChildrenValues→data.values`,
  `AddWebhook→data.webhookId`, `ListWebhooks→data.webhooks`, `Ping→data.pong`.
- Responses **top-level**: `IsPaused→paused`, `CronGet→cron`,
  `GetProgress→progress/message`, `PULL→job+token`, `PULLB→jobs+tokens`,
  `PUSH→id`, `PUSHB→ids`, `Count/Clean→count`.
- `PULL` issues a lock `token` only when `owner` is set; `v2.9.24` requires a
  non-empty `token` for `ExtendLock`, `ExtendLocks`, and duration-bearing
  `JobHeartbeat`.
- `Progress` and `GetProgress` only work on **active** jobs.
- `lifo` orders only among jobs that are **both** lifo; mixed → FIFO.
- `GetJobs`/`PromoteJobs` read from SQLite (write buffer ~10ms): in tests
  wait for the flush, never assert right after a push.
- Not-found (`GetJob`, `GetJobByCustomId`, `CronGet`) → "not found" error:
  map it to `null`; don't leak the exception.
- Webhooks: localhost/private URLs rejected (SSRF guard); valid events look
  like `job.completed`.
- `retryJob` = `MoveToWait`; `retryJobs failed` = `RetryDlq`;
  `retryJobs completed` = `RetryCompleted`.
- `ListQueues` returns an array of **name strings**.

## Tests

```bash
bun install && bun run build      # bundles dist/ from ../../scripts/build-portable-client.ts
bun run check                     # bun fmt --check + bun check (tsconfig.json + tsconfig.legacy.json)
bun run test:parity               # exports, signatures, consumer types (@types/node 20 & 22), CJS bundle, behavior
bun run test:shared-contract      # docs contracts run against compiled bunqueue-client
bun run test:canonical            # canonical Queue, Worker (incl. Node 20 batch), SandboxedWorker, E2E
bun run test:property             # deterministic unit + fast-check suites (tests/*.test.ts)
bun tests/integration.ts          # legacy smoke
bun tests/e2e.ts                  # legacy full e2e (also Node 22+ and Deno 2+)
bun run test:workers              # packaged tarball inside workerd (Cloudflare Workers)
BUNQUEUE_SDK_SOAK_SECONDS=3600 bun run test:soak
```

Set `BUNQUEUE_FLOW_PBT_SEED=<signed-seed>` and
`BUNQUEUE_FLOW_PBT_PATH='<path>'` to replay fast-check output. Tests spawn a
real server (`bun src/main.ts` from the repo root, dynamic port, temp DB).
Before declaring green: run `bun run test:sandbox` and `bun run test:sandbox:sdk`
from the repository root.

## New-method checklist

1. Command in `command.ts`, response shape in its handler.
2. Add canonical client support in `../../src/client/` (or `src/admin.ts` for
   broker-wide admin), and align `bunqueue-client/legacy` when appropriate.
3. Compact the payload; unwrap correctly (see gotchas).
4. Add regression/e2e test; `bun run build && bun run check` clean; file line
   limits respected (`<= 250` in `sdk/typescript/src/`, `<= 300` in `../../src/`).
5. Run on Bun, Node, Deno, and Cloudflare Workers (`test:sandbox:sdk`), and
   update `README.md`, `LEGACY.md`, `CHANGELOG.md`, and `/docs`.
