# Polyglot SDK Quality Contract

> **Category:** SDKs · **Source:** `sdk/{typescript,python,go,rust}/`, `sdk/conformance/`, `sdk/CLAUDE.md`

The four official network clients under `sdk/` share one production contract agreeing with [Wire Protocol](../protocol.md). Concurrent transport, batching, worker settlement, registration/close, and circuit-breaker state machines are model-checked with TLA+ / TLC under [TLA+ formal verification rules](../testing.md#tla-formal-verification-rules) (`SdkConnectionAuthBarrier.tla`, `SdkWorkerLifecycleDrain.tla`, `SdkWorkerRegistrationAndClose.tla`, `RustWorkerAckPool.tla` [`21,207,102` generated / `3,165,448` distinct states, depth `37`, `0` errors, `3/3` mutants caught], `GoWorkerAsyncAck.tla` [`6,329,002` generated / `1,122,373` distinct states, depth `56`, `0` errors, `2/2` mutants caught], plus TypeScript transport/worker/batcher specs, `0` errors).

## Official Clients & Release State

| SDK | Package / Path | Current Source Version | Producer | Worker | Flow | Verified TLS / mTLS / Unix | Telemetry |
| --- | --- | --- | --- | --- | --- | --- | --- |
| TypeScript | `bunqueue-client` (`sdk/typescript/`) | `0.3.0` (npm OIDC `sdk-release.yml`) | yes | concurrent | yes | yes | callback + events |
| Python | `bunqueue` (`sdk/python/`) | `0.2.1` (`requires-python >= 3.10`, manual PyPI) | yes | concurrent | yes | yes | callback |
| Go | `sdk/go` (`sdk/go/v0.2.0` tag) | `v0.2.0` (git tag) | yes | concurrent | yes | yes | callback |
| Rust | `bunqueue` (`sdk/rust/`) | `0.2.0` (manual crates.io) | yes | persistent pool | yes | yes | callback |

- **TypeScript (`bunqueue-client`):** ESM-only, zero runtime dependencies, no top-level `await`, self-contained `.d.ts` (needs only `@types/node`). Default entry re-exports canonical `bunqueue/client` (full TCP parity; see [Canonical client parity](./client-runtime-parity.md)); `bunqueue-client/legacy` retains the 0.1.x API with `sdk/typescript/LEGACY.md#option-validation` compatibility and `sdk/typescript/README.md#migrating-from-01x`.
- **Protocol v3 minimum:** servers >= 2.8.57 require protocol v3 (`separate-job-name`) SDKs; older 0.1.x registry releases lose job names. Only TypeScript has automated npm trusted publication (`sdk-release.yml`: two-job OIDC `pack` -> `publish` from `origin/main`, npm CLI >= 11.5.1, tag pushed post-publish; see [Testing](../testing.md#ci)).
- **WebAssembly:** not an official SDK target (browser WASM lacks raw TCP; WASI TLS/sockets are host-dependent).

## Core Feature Surface Parity

| Core surface | TS (default 0.3.x) | TS (legacy 0.1.x) | Python | Go | Rust |
| --- | --- | --- | --- | --- | --- |
| Producer, bulk add, job options, `weight`, `tags`, `minWaitMs`/`minWaiting`, `name`/`processedBy` | Full | Full | Full | Full | Full |
| Worker delivery, leases, batched `JobHeartbeatB`, `ACK`/`ACKB`/`FAIL` | Full | Full | Full | Full | Full |
| State queries & pagination | Full (`end=-1`) | Partial (finite) | Partial (finite) | Partial (finite) | Partial (finite) |
| Non-serialization `Job` methods (32 total) | 32/32 | 15/32 | 14/32 | 9/32 | 8/32 |
| Dedup lookup & key release | Full | Full | Lookup only | - | - |
| Dependency pagination/counts & `moveToWaitingChildren` | Full | Partial | Partial | Partial | Partial |
| Rate/concurrency mutation & readback | Full | Full | Mutation only | Rate only | Rate only |
| Rich DLQ entries, stats, filtered/bulk retry | Full | Partial | Partial | - | - |
| Atomic flow tree/chain creation (`PUSHF`) | Full | Full | Full | Full | Full |
| Flow bulk, fan-in & `getFlow` readback | Full | Full | Full | Read only | - |
| Queue-scoped worker discovery | Full | Global list | Global list | Global list | - |
| Scheduler CRUD & list | Full | Full | Full | Global list | Partial |
| Stats, metrics, Prometheus, dashboard, webhooks | Full (`BrokerAdmin`) | Full (`BrokerAdmin`) | Full | Stats + webhooks | - |
| Job groups / Simple all-in-one mode | Full / Full | `QueueGroupsApi` / Full | - / Full | - | - |
| Workflow/saga engine & embedded SQLite | Bun-only | Bun-only | Bun-only | Bun-only | Bun-only |

Cross-SDK protocol feature conventions (verified by conformance checks `C19`-`C26` on SQLite and PostgreSQL):
- **Pull predicates (`minWaitMs`, `minWaiting`, `C19`):** omitted from `PULLB` when `0`.
- **Weighted rate limiting (`weight`, `C20`):** positive safe integer, default `1` (omitted on `PUSH`/`PUSHB`/`PUSHF` when unset/`1`), paired with weighted client limiters.
- **Capability routing (`tags`, `C21`):** deduplicated ALL (`@>`) containment; omitted from `PULLB` when empty/unset.
- **Worker attribution (`name` / `processedBy`, `C23`):** trimmed `1..256` UTF-16 code units, no NUL `\0`; sent in `RegisterWorker` and `PULL`/`PULLB` (`workerName` omitted when unnamed in Python/Go/Rust/legacy/SandboxedWorker; canonical TS defaults to `queueKey`).
- **Lease-loss signaling (`lockRenewalFailed` / `JobHeartbeatB.stale`, `C24`):** broker includes `data.stale: string[]` only when one or more leases fail renewal (omitted on full success); all four SDKs partition batches by unique `jobId`, fence rejections by delivery generation, emit `lockRenewalFailed` at most once per lost delivery (ignoring local completion races and transient broker/transport errors), emit `locksRenewed`, and probe per-ID when an older broker omits `stale` with `count < ids.length`.
- **`KeepJobs` retention (`removeOnComplete` / `removeOnFail`, `C25`):** accepts `boolean`, integer `>= -1` (`0` = immediate removal, `-1` = keep all, `N > 0` = keep newest `N`), or `{ age?, count?, limit? }` (`age` in seconds, default `limit = 1000`) on jobs, flows, cron templates, and worker options (`ACK.removeOnComplete`, `ACKB.removeOnCompletes`, `FAIL.removeOnFail`); validated client- and server-side with zero breaking changes to existing boolean fields.
- **Custom backoff strategy & `jitter` (`C26`):** `BackoffOptions` accepts optional `jitter` (`0..1`, `0` = exact deterministic delay, omitted = existing default jitter) and custom `type` names; workers accept custom `backoffStrategy(attemptsMade, type, err, job)` sending `FAIL.retryDelay` (ms `>= 0`) or `FAIL.unrecoverable: true` when returning `-1`, with safe broker fallback on throw/panic or invalid values.

## Required Production Invariants

Every SDK must enforce:
1. **Framing & decode safety:** 4-byte big-endian length prefix + standard MessagePack map, max 64 MiB frame (incremental chunked reads; reject oversize/serialization errors before writing without leaking timers/slots), iterative MessagePack pre-validation (`MAX_MSGPACK_DEPTH = 128`, bounded containers, strict UTF-8, with Python `decode_frame` delegating string UTF-8 validation directly to C `msgpack.unpackb(raw=False)` while standalone `validate_msgpack_frame` stays UTF-8 strict by default, no trailing bytes), ext `0` decoded as null/None/nil, and recursive JS-safe integer conversion (`<= 2^53 - 1`, copy-on-modify in Go `jsSafeFast` avoiding map clones for in-range `int`/`int32`/`uint*` with a zero-alloc `[]string` fast path, string-keyed maps, preserving explicit `null`/`None`/`nil` `data`/`result`). Go hot RPC replies (`PUSH`, `PUSHB`, `PULLB`, `ACK`, `ACKB`, `GetJobs`) decode directly through typed MessagePack cursors (`wire_decode*.go`, `wire_job*.go`, `connection_typed.go`: `callTypedWithGen`, `mpReader`, typed `wireJob` with lazy `Job.RawMap()` caching, reusable per-connection `<= 64 KiB` `readBuf` with defensive copies for all retained `[]byte` values, and zero-alloc `ext-0` / `normalizeIncoming`) while preserving full iterative `validateMsgpackFrame` anti-DoS validation and `reqId` correlation.
2. **Auth barrier & connection lifecycle:** send `Auth` before any other command on each connection generation (`reqId` verified, bounded by connect timeout, backoff on auth failures); defer connection telemetry/generation readiness until `Auth` succeeds; correlate replies by `reqId`, tear down ambiguous timed-out/malformed/`0xc0` streams, and reconnect lazily with jittered bounded backoff.
3. **TLS & socket hygiene:** verified TLS >= 1.2 (explicit `rustls` crypto provider on Rust, `select.poll()` + serialized `TlsSocketState` + `SHUT_RDWR` teardown on Python so blocked reader threads wake and close safely without FD-reuse races, `net.Buffers` / `BufReader` / `TCP_NODELAY` / corked burst writes across runtimes). Closing a client must terminate its TCP connection immediately so the broker releases leases rather than waiting for `lockTtl`.
4. **Worker delivery & settlement:** isolate worker heartbeat/registration (`RegisterWorker`/`Heartbeat`/`UnregisterWorker` fenced by `clientId` on PostgreSQL; re-register on `"Worker not found"`), chunk `JobHeartbeatB` at `<= 10_000` entries, keep heartbeats alive during graceful drain, support re-entrant `close()` from inside processors without deadlock, suppress auto-ACK after manual job transitions (`changeDelay`, `moveToDelayed`, `moveToWait`, `moveToWaitingChildren`, `discard`), retry transient `ACK`/`ACKB`/`FAIL` errors boundedly, treat broker `already-finalized` / `ignoredIndices` as authoritative, and wake saturated pull loops immediately on slot release (`< 1 ms` vs fallback waits) with dynamic-frontier `ACK`/`ACKB` batchers. Go decouples processor concurrency slots from broker ACK RTT via non-blocking `enqueueAck`, `slotReleasedCount`, `maxPendingAcks()` backpressure in `freeSlotsLocked()`, channel-free hot-path queueing, and double-buffered `ackPending`/`ackFlushBuf` flushing while keeping unsettled deliveries tracked in `active` for lease heartbeats, `"drained"`, and `Close()` drain (`GoWorkerAsyncAck.tla`). Rust pairs its persistent `concurrency`-thread `WorkerPool` (`idle_workers`-gated chain-wakeup `PoolCore`, hoisted `ProcessorThreadGuard`) with split `slot_cv`/`wake` condvars (zero spurious heartbeat wakeups), a dedicated lazily-spawned `bunqueue-ack-*` non-blocking `AckBatcher` flusher, and batched single-lock `WorkerSync::finish_deliveries_batch` settlement (`RustWorkerAckPool.tla`).
5. **Atomic flows (`PUSHF`):** pure local planner validates IDs, cycles, depth/size, reserved `__*` keys, and incompatible options before I/O; rebuilds returned nodes from verified broker snapshots (`UpdateParent` is server-only legacy compatibility).
6. **Typed errors & isolated telemetry:** expose typed connection, timeout, command, auth, protocol, and unrecoverable errors (`Symbol.for('bunqueue.unrecoverable')` in TS); isolate opt-in telemetry callbacks so exceptions never break commands or leak tokens, payloads, results, private keys, or CA contents.

## Duration validation

No option or job duration may reach a timer, sleep, socket deadline, or backoff as `NaN`, negative, a zero spin/instant timeout, or above the runtime's timer limit.

### The Four SDK Clamps (`sdk/CLAUDE.md` Rule 4)

| Option | Rule |
| --- | --- |
| Heartbeat interval | `<= 0`, `NaN`, or `±Infinity` disables heartbeats; positive values cap at runtime limit (Go `time.Duration` max >= 1 ms; Python `threading.TIMEOUT_MAX`) |
| Batch size | Clamped to `[1, 1000]` |
| Poll timeout | Clamped to `[0, 30000]`; `NaN` -> `5000` |
| `waitForJob` TTL | Clamped to `[0, 600000]`; omitted -> `30000` |

Language idioms for omitted/zero values:
- **Python (`sdk_clamps.py`):** `None` -> defaults (`10 s`, `10`, `5000 ms`, `30000 ms`); bool poll timeout or non-number raises `TypeError`.
- **Legacy TS (`sdk-clamps.ts`):** omitted/`null` -> defaults (except `null` TTL = `0 ms`); numeric strings accepted for poll/TTL; non-number raises `TypeError`.
- **Go / Rust:** statically typed; Go `0` means default for batch (`10`) and poll (`5000`), negative poll clamps to `0`, `WaitForJob(id, 0)` holds `0 ms`; Rust `None`/`Duration::ZERO` disables heartbeats, `batch_size: 0` clamps to `1`.

### Other Durations & Refusal Handling

- **Empty-pull pause:** `10 ms` after an empty long poll (`pollTimeout > 0`), `50 ms` (`drainDelay`) after an empty non-blocking poll (`0`); one-shot APIs return immediately. Go `Stop` interrupts all pull-loop waits via a per-`Run` channel (`< 1 ms`).
- **Lock TTL:** `>= 1 ms` (Python finite `1..2^53-1` or `None` -> broker `30000 ms`; Go/Rust `<= 0` -> `30000 ms`).
- **Connect / command timeouts:** positive (Python raises `ValueError`/`TypeError` on `<= 0`/`NaN`/non-number or infinite `connect_timeout`; Go `<= 0` -> default; Rust returns `Error::Connection` pre-dial).
- **Python pull error backoff:** transient errors (disconnect, timeout, rate limit, lock timeout, internal server error) emit `error` and back off `0.5 -> 1 -> 2 -> 5 s`; permanent refusals raise from `run()` unless an `error` listener is attached.

## Verification & Gates

- **Native suites:** unit, codec, TLS, duration/clamp validation, concurrent custom-ID/lease races, restart durability, invoice-reconciliation checksums, and native property-based flow-planner tests (fast-check in TS, ecosystem equivalents in Python/Go/Rust; Go adds `-race` + fuzzing).
- **Conformance (`sdk/conformance/`):** 26 public protocol checks (`C01`-`C26`) run twice per SDK (SQLite + PostgreSQL 19.0) with credential-stripped driver environments and isolated PG namespaces.
- **Authoritative gate:** `bun run test:sandbox:sdk` runs all 4 pinned toolchain containers in parallel on an isolated Docker-internal network alongside a disposable PostgreSQL container, measuring quiescent cgroup memory checkpoints ([Quiescent checkpoints](../testing.md#quiescent-checkpoints-sdk-suites)) and writing artifacts under `artifacts/test-sandbox-sdk/<timestamp>/`. Required in addition to `bun run test:sandbox` for any `sdk/` change.
- **CI & scheduled suites:** `.github/workflows/sdk.yml` gates root `quality-gate` (Python matrix tests `3.10` and `3.13` on `ubuntu-latest`). Weekly CI runs 15-minute sustained connection profiles, compatibility matrices, dependency advisories, and planner mutation tests for Python/Go/Rust (TS uses `fast-check` only, avoiding dev-only mutation transitive advisories). Delivery contract is at-least-once; broker storage fault testing remains in the core suite.
