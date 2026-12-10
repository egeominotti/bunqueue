# Polyglot SDK quality contract

The four official network clients under `sdk/` share one production contract.
Language APIs remain idiomatic, while transport, delivery, safety, and
observability behavior must agree with `docs/protocol.md`. Concurrent transport,
batching, worker settlement, and circuit-breaker state machines are additionally
model-checked with TLA+ / TLC under
[TLA+ formal verification rules](../testing.md#tla-formal-verification-rules).

## Official clients

| SDK | Producer | Worker | Flow | Verified TLS | Structured telemetry |
| --- | --- | --- | --- | --- | --- |
| TypeScript | yes | concurrent | yes | yes | callback + lifecycle events |
| Python | yes | concurrent | yes | yes | callback |
| Go | yes | concurrent | yes | yes | callback |
| Rust | yes | bounded threads | yes | yes | callback |

The TypeScript SDK (`bunqueue-client` 0.2.0) ships the canonical
`bunqueue/client` API as its default entry, a breaking change from 0.1.x; the
0.1.x API stays at `bunqueue-client/legacy` (same surface; since 0.2.3 it
arms option-driven timers through `src/shared/timers.ts`, via
`sdk/typescript/src/timing.ts`, applies the SDK clamps of `sdk/CLAUDE.md` rule 4
to the heartbeat, `batchSize`, poll timeout and `waitForJob` ttl, and rejects
only values 0.2.2 turned into a hot loop, a hang, a crash or a ~1 ms timer;
every other value keeps its 0.2.2 result (`sdk/typescript/src/legacy-coercion.ts`;
see `sdk/typescript/LEGACY.md#option-validation`), and
`sdk/typescript/README.md#migrating-from-01x` is the migration guide. The
package is ESM-only (`require()` fails with `ERR_PACKAGE_PATH_NOT_EXPORTED`), has
one runtime dependency (`msgpackr`), no top-level `await` (CommonJS bundlers such
as `esbuild --format=cjs` accept it), and self-contained declarations that need
only the consumer's `@types/node`. Its README opens with the same tested quick
start as the docs (`test/docs-homepage-snippets.test.ts`). See [Canonical client parity](client-runtime-parity.md)
for the portable transport, embedded loader, and declaration gates.

### Release state

Protocol v3 (`separate-job-name`) clients were released with server 2.9.7 on
2026-10-02: TypeScript 0.2.1 (npm, `sdk-release.yml`) and Go `sdk/go/v0.2.0`
(a git tag; the Go proxy serves it). TypeScript 0.2.2 followed on 2026-10-03
with the canonical client's job-wait fix (`src/client/jobWait.ts`) and the
rewritten README. TypeScript 0.2.3 followed on 2026-10-05 with server 2.9.11:
duration and count validation, shared timers in both entries, and pool keys that
cover every connection option and the full token hash. TypeScript `0.2.4`
followed on 2026-12-03 (`sdk-ts-v0.2.4`, npm via `sdk-release.yml`) with
`BrokerAdmin`, `QueueGroupsApi`, TLS/mTLS/SNI & Unix socket support, Node 20
compatibility, and TLA+ / TLC concurrency hardening. In-repo TypeScript is at
`0.2.5` (dated 2026-12-04, npm trusted publication via `sdk-release.yml`) with
typed `BrokerAdmin` accepting canonical `{ connection }` options + 7 new
admin/inspection methods, `QueueEvents.eventTypes`, `getHealth()` /
`waitUntilReady()` / `TcpConnectionPool.hello()` / `SandboxedWorker.close()`,
TLA+ / TLC formally verified transport/worker/batcher concurrency hardening
(`55,286` generated / `14,467` distinct states, `0` errors across four specs),
zero-copy framing, prototype-backed job proxies, slimmer minified npm packaging
(`557` files / `1.95 MB` unpacked / `0.49 MB` packed), and a rewritten
quickstart-first `README.md` + `MIGRATION.md`.
In-repo Python is at `0.2.1` (`sdk/python/pyproject.toml`, with
`requires-python = ">=3.10"` pending the next release), while PyPI still serves
`0.1.5`; Python and Rust (`0.2.0`) releases are published by hand to PyPI and
crates.io by the maintainer, who holds those credentials. The previous registry
releases (Python 0.1.5, Go v0.1.0, Rust 0.1.1, 2026-07-20) speak
protocol v2 and lose the job name against servers 2.8.57 and later; the SDK
guide states the minimum versions. Only the
TypeScript SDK has an automated publication workflow (`sdk-release.yml`); the
other registries are published by hand, so a source change is not live until its
registry release, and the sandbox SDK gate tests source, not the published
packages.

### Cross-SDK Audit Hardening (2026-12-06)

A comprehensive audit hardened all four official SDKs (`sdk/typescript`, `sdk/python`,
`sdk/go`, `sdk/rust`) and their conformance drivers against `docs/protocol.md` without
modifying core `src/`, formally verified in TLA+ / TLC (`SdkConnectionAuthBarrier.tla`:
`23,850` generated / `4,872` distinct states, `0` errors; `SdkWorkerLifecycleDrain.tla`:
`1,050` generated / `490` distinct states, `0` errors):

- **TypeScript (`sdk/typescript/`)**: preserved active job heartbeats during graceful `Worker.close(false)`, unified `UNRECOVERABLE_ERROR_BRAND` (`Symbol.for('bunqueue.unrecoverable')` with legacy fallback), stopped `executeWithRetry` from retrying `UnrecoverableError`, raised the default write-queue cap to `MAX_FRAME_SIZE + 4`, deferred `RateGate.destroy()` on graceful close, added bounded transient `ACK`/`ACKB`/`FAIL`/`MoveToWait` retries, guarded `getFlow(NaN)` and `Object.hasOwn`, added `compactDeep` for option builders, added `rateLimitGroup` / `PULLB.group` / `setGlobalRateLimit` `ttl`, fixed `waitForJob` error propagation & `removeOnComplete` probe, preserved `BrokerAdmin.waitUntilReady` `{ cause }` and `DashboardOverview.cluster?`, split oversized test files (`<= 250` lines), and mapped `repeat.tz -> timezone` in `sdk/conformance/drivers/typescript.ts`.
- **Python (`sdk/python/`)**: added `ext_hook` decoding `ext 0` (`undefined`) to `None`, preserved explicit `"data": None` and `"result": None`, routed `get_deduplication_job_id` to `GetDeduplicationJobId`, added private-socket Auth barrier + generation-scoped `_teardown` + bounded `SO_SNDTIMEO` writes + TLS FD-leak cleanup, kept heartbeats alive until executor and in-flight `AckBatcher` flushes finish, keyed `_active` by unique delivery sequence, added bounded transient settlement retries + `DelayedError` + `move_to_waiting_children`, fixed blocking `worker.run()` `is_running()`/`close()`, fixed Simple Mode init/close/retry/timer races, preserved empty `tags=[]`, added `group_max_size`, validated `add`/`add_bulk` responses and `> 2^53` integers, split `e2e_audit_fixes.py` (`<= 250` lines), and hardened `sdk/conformance/drivers/python.py`.
- **Go (`sdk/go/`)**: moved `RegisterWorker`/`Heartbeat`/`UnregisterWorker` onto `heartbeatConnection` for PostgreSQL `clientId` fencing and unblocked `JobHeartbeatB` on heartbeat errors, deferred `generation`/`hasConnected`/telemetry until after `Auth` succeeds, fixed `Stop()`-before-`Run()`, `WaitGroup` races, long-poll interruption, delivery-keyed `active` tracking, and bounded transient `ACK`/`FAIL` retries, preserved explicit `nil` `result`/`data`, fixed the 2 GiB `ext 0` allocation DoS and `CallTimeout` map mutation/race, added `groupMaxSize`/`group`/Worker `Group` pull options + strict option validation, added `{ type: "event" }` skipping, `0xc0` nil-frame teardown, lease-bound `Job` control methods, queue-scoped `AddWebhook`, tidied `go.mod`, and hardened `sdk/conformance/drivers/go/`.
- **Rust (`sdk/rust/`)**: fixed `Queue::get_job_logs` parsing broker log maps (plus `get_job_logs_range`), wrapped processor execution in `catch_unwind` + RAII `JobHeartbeatGuard` + immediate `FAIL`, pre-validated `PULLB` maps & non-empty tokens before spawning threads, isolated 3 worker sockets with periodic worker-level `Heartbeat` (`clientId`-fenced) and bounded transient `ACK`/`FAIL` retries, preserved `Value::Nil` on `ACK`/`update_job_data`, added multi-address dual-stack dialing and eager TLS handshakes with non-empty `ca_file` validation, enforced `MAX_MSGPACK_DEPTH = 128` + incremental frame reads + total round-trip deadlines + `Auth` `reqId` verification + poison-safe mutexes, added `group_max_size` + scheduler option validation + UTF-16 flow bounds, and fixed `examples/conformance_driver.rs`.

A second-pass Principal SRE hardening sweep (also formally verified in `SdkWorkerRegistrationAndClose.tla`: `4,680` generated / `1,645` distinct states, `0` errors) closed deep production failure modes across all four SDKs:

- **TypeScript (`sdk/typescript/`)**: reset `msgpackr` shared slabs after large frames to prevent permanent 120 MiB retention, added iterative MessagePack decode validation (`MAX_MSGPACK_DEPTH = 128`, allowlisted extensions, strict UTF-8, no trailing bytes), eliminated post-startup `Worker.register()` / `AuthError` 20/s storms with jittered backoff, added `DrainController.wait()` timeout telemetry + safe `writableLength`, stripped `[::1]` IPv6 brackets, hid `#tls` secrets with explicit `minVersion: 'TLSv1.2'`, prevented re-entrant `Worker.close(false)` deadlocks via `AsyncLocalStorage`, aborted idle `PULLB` on graceful close without dead-broker reconnects, hardened `Bunqueue` Simple Mode close/batch/`null` results/trigger drain/`RateGate` monotonic clocks & bounded cardinality, suppressed auto-ACK after `Job.changeDelay()`, isolated `AckBatcher` response validation + 10k chunking + `Worker not found` re-registration, validated `PUSH`/`PUSHB`/`GetJobCounts` responses, fixed scheduler default `data`, removed the last `any`, exported `ExtendLockEntry`, and fixed `sdk/conformance/drivers/typescript.ts`.
- **Python (`sdk/python/`)**: eliminated re-entrant `Worker.close()`/`Bunqueue.close()` AB-BA deadlocks and `_conn_lock`/`_write_lock` lock-order inversions, made `ConnectionLifecycle.close()` atomic against concurrent connect/auth teardown, replaced `select.select()` with `select.poll()` for FDs `>= 1024`, serialized `SSLSocket` read/write via `TlsSocketState` and replaced `SSLSocket.shutdown()` with base `socket.socket.shutdown()` to prevent OpenSSL UB and plaintext leaks, made `Worker.close(force=True)` and `Bunqueue.close(force=True)` abort sockets/threads and reject buffered `BatchAccumulator` jobs promptly, added iterative MessagePack pre-validation (`msgpack_validate.py`, depth `<= 128`, bounded containers/elements) and stream teardown on malformed/`0xc0`/zero-length frames, serialized post-connect `RegisterWorker` exact-generation tracking + `Worker not found` re-registration + 10k `JobHeartbeatB` chunking, moved `on_telemetry` outside `_conn_lock`/`_write_lock` with `Auth` failure backoff and `wrap_socket`/`dial_tcp` FD-leak cleanup, hardened `BatchAccumulator`, `WorkerCircuitBreaker`, `RateGate`, `CancellationManager`, `TriggerManager`, `PriorityAger`, `AckBatcher` per-item fallback & 10k slicing, `PULLB` validation, manual job transition suppression (incl. `change_delay()` and post-transition raises), `TLSv1_2` + strict `tls`/scheduler/`Bunqueue` option validation, and PEP 484 annotations.
- **Go (`sdk/go/`)**: replaced upfront 64 MiB frame allocations with incremental chunked reads and added iterative `msgpack_validate.go` (preventing `Map32`/`Array32`/`Bin32` OOM crashes, stack overflow at depth `> 128`, and trailing-byte acceptance), handled pre-parse `ok: false` `reqId: nil` server errors without 30s hangs, fixed `Queue.GetJobLogs` map formatting, fixed broker-restart worker re-registration without heartbeats + `"Worker not found"` re-registration + lock-free atomic `IsConnected`/`Generation` + `registerMu` TOCTOU serialization + prompt `Stop`/`Close` interruption, suppressed auto-ACK on lease-bound `Job` transitions, added `Worker.Run()` single-runner guard + re-entrant `"closed"` listener fix, chunked `JobHeartbeatB` at 10k, pre-validated `PULLB`, cloned `*TLSOptions`, bounded `Auth` by `ConnectTimeout`, fixed `int`/`float32` safe-integer checks and prefix sub-slice `jsSafe`, switched to zero-copy `net.Buffers` writes, added `panicError.Unwrap()`, jittered backoffs, `<= 256`-byte `WorkerID`, and hardened `sdk/conformance/drivers/go/main.go`.
- **Rust (`sdk/rust/`)**: replaced panicking `rustls::ClientConfig::builder()` with explicit `builder_with_provider(...)` (preventing Cargo feature-unification crashes alongside `ring`) and bumped minimum `rustls = "0.23.46"`, added `DeadlineTcpStream` closing TLS slow-drip and cross-direction timeout bypasses plus pre-TLS `close_handle`, replaced per-job heartbeat threads/sockets with batched `JobHeartbeatB` (`<= 10_000`) on a shared connection with in-flight wave/drain safety and non-panicking `thread::Builder` spawns (failing unspawned batches cleanly), made `Worker::stop()` interrupt idle `PULLB` safely and `Worker::close()` drain safely (including deferred teardown on re-entrant close from processor threads so active jobs ACK cleanly), preserved already-leased `PULLB` batches on `force_reregister()` errors, prevented re-entrant `Connection::close()` recursion via `swap(true)`, added lease-bound `Job` control methods (`token`, `move_to_delayed`, `move_to_wait`, `move_to_waiting_children`, `change_delay`, `discard`), added single-runner `RunGuard` + `register_lock`, clamped `Duration::MAX` waits, added jittered interruptible retries, single-buffer bounded framing (`BoundedVecWriter`), duplicate `reqId` stripping, trailing-byte rejection, float64 integer parsing, `WorkerOptions: Debug`, and `FlowProducer::with_connection` / `Clone`.

A full-surface 5-layer profiling campaign further optimized hot-path transport, serialization, and worker settlement across all four official SDKs:

- **TypeScript (`src/client/tcp/transport.ts`, `sdk/typescript/src/canonical-transport/transport.ts`, `src/shared/msgpackValidate.ts`, `src/client/jobConversion.ts`, `src/client/jobHelpers.ts`)**: enabled `socket.setNoDelay?.(true)` on connect, coalesced portable Node/Deno burst pipelined writes `< 64 KiB` via microtask `cork()`/`uncork()`, added an unrolled 4-byte ASCII fast-path with full RFC 3629 UTF-8 validation in `msgpackValidate.ts`, and defined `PublicJob.opts` as a lazy self-promoting getter preserving constructor-time `priority`/`delay`/`parent` snapshots.
- **Python (`sdk/python/bunqueue/`)**: added an `AckBatcher` dynamic frontier ceiling + single `Condition` flusher thread (`ack_batcher.py`, `ack_outcome.py`, `worker_lifecycle.py`), fixed the `_poll_once` `clear() -> recheck -> wait()` slot-wakeup race (`worker_runtime.py`), added a lazy-path `_js_safe` (`wire.py`), opcode-table `msgpack_validate` (`msgpack_validate.py`), per-socket `SO_SNDTIMEO` caching (`socket_io.py`), and an empty `job_options` fast-path (`options.py`).
- **Go (`sdk/go/`)**: added immediate `<-w.activeChanged` slot-release wakeups (`worker_poll.go`), a dynamic-frontier `ACK`/`ACKB` batcher (`worker_ack_batch.go`), non-reflective `jsSafeFast` (`wire_safety.go`, `wire_safety_reflect.go`), a persistent `bufio.Reader` (`connection_wire.go`) + `sync.Pool` frame encoder (`connection_codec.go`), and an `optionsToWire(nil)` fast-path (`options.go`).
- **Rust (`sdk/rust/src/`)**: replaced per-wave thread spawning with a persistent `concurrency`-thread `WorkerPool` (`worker_pool.rs`) and a decoupled non-wave-blocked pull loop (`worker_pull.rs`), added a Leader-Follower dynamic-frontier `AckBatcher` (`worker_ack_batch.rs`, `worker_ack_outcome.rs`), split `connection_connect.rs`, cached applied socket timeouts + no-op plain `flush()` + `BufReader` in `DeadlineTcpStream` (`transport.rs`), and added zero-alloc fast paths for default `JobOptions::to_wire` (`options.rs`) and `telemetry = None` (`connection_io.rs`).

### Pull Predicates (`minWaitMs` + `minWaiting`, #219)

All four official SDKs expose stateless worker-tier pull predicates (`minWaitMs`/`minWaiting` in TypeScript canonical and legacy entries, `min_wait_ms`/`min_waiting` in Python and Rust, `MinWaitMs`/`MinWaiting` in Go), omitting both fields on the `PULLB` wire payload when `0` and verified cross-language by conformance check `C19` on both SQLite and PostgreSQL.

### Weighted Rate Limiting (`weight` / TPM)

All four official SDKs expose optional positive-safe-integer job `weight` (`weight` in TypeScript canonical/legacy and Python, `JobOptions["weight"]` / `Job.Weight()` in Go, `.weight(n)` / `Job::weight()` in Rust; default `1`, omitted on `PUSH`/`PUSHB`/`PUSHF` when unset or `1`) with weighted client rate limiters (`WorkerRateLimiter` / `RateGate`) and cross-language conformance check `C20` verified on both SQLite and PostgreSQL.

### Capability / Tag Routing (`tags` on `PULL`/`PULLB`)

All four official SDKs expose stateless worker capability routing (`tags` in TypeScript canonical/legacy, Python `Worker`/`Bunqueue`, and Rust `WorkerOptions::tags`; `Tags` in Go `WorkerOptions`), deduplicating and omitting `tags` on `PULLB` when empty/unset so older brokers stay compatible, and verified cross-language via ALL (`@>`) containment check `C21` on both SQLite and PostgreSQL 19.0.

### Worker Display Name & Job Attribution (`WorkerOptions.name` & `job.processedBy`, #220 / #221)

All four official SDKs expose optional custom worker display names (`WorkerOptions.name` and `BunqueueOptions.workerName` in TypeScript canonical and legacy entries; `Worker(..., name=...)` and `Bunqueue(..., worker_name=...)` in Python; `WorkerOptions.Name` and `Worker.Name()` in Go; `WorkerOptions::name` in Rust) and job attribution (`job.processedBy` in TypeScript, `job.processed_by` in Python, `job.ProcessedBy()` in Go, `job.processed_by()` in Rust). Custom names are trimmed and validated locally (non-empty, `1..256` UTF-16 code units, no NUL `\0`), sent in `RegisterWorker` and as `workerName` on `PULL`/`PULLB`, and verified cross-language by conformance check `C23` on both SQLite and PostgreSQL 19.0. Python, Go, Rust, `bunqueue-client/legacy`, and `SandboxedWorker` omit `workerName` on `PULL`/`PULLB` when unnamed for backward compatibility with older brokers, whereas the default canonical TypeScript `Worker` defaults `worker.workerName` to `queueKey` and sends `workerName` on every `PULL`/`PULLB` to avoid `RegisterWorker`-vs-`PULL` races.

## Core feature parity audit

The source-level audit on **2026-08-01** compared the public Bun client with
the TCP SDKs as they stood before `bunqueue-client` 0.2.0 switched its
default entry to the canonical `src/client/index.js` client. Default TypeScript
(`bunqueue-client` 0.2.x, now 0.2.5) now re-exports the canonical client with
full core TCP parity (see [Canonical client parity](client-runtime-parity.md)),
whereas `bunqueue-client/legacy` (0.1.x) and the three non-TypeScript SDKs do
not yet expose the complete core feature surface. “Full” below means that the
typed SDK exposes the core behavior with the same selectors and queue scoping;
“partial” means that a subset exists or an exposed option has different
semantics. A hyphen (`-`) means there is no typed helper, even if an application
could issue a raw protocol command itself.

| Core surface | TypeScript (default 0.2.x) | TypeScript (legacy 0.1.x) | Python | Go | Rust |
| --- | --- | --- | --- | --- | --- |
| Producer, bulk add, job options | Full | Full | Full | Full | Full |
| Worker delivery, leases, heartbeat, ACK/FAIL | Full | Full | Full | Full | Full |
| State queries and exhaustive pagination | Full | Partial¹ | Partial¹ | Partial¹ | Partial¹ |
| Non-serialization `Job` operations | 32/32 | 15/32 | 14/32 | 9/32 | 8/32 |
| Dedup owner lookup and key release | Full | Full | Partial² | - | - |
| Dependency pagination/counts and waiting-children transition | Full | Partial | Partial | Partial | Partial |
| Rate/concurrency mutation | Full | Full | Full | Partial³ | Partial³ |
| Rate/concurrency readback and max/TTL status | Full | Full (`getQueueLimits`) | - | - | - |
| Rich DLQ entries, statistics, filtered retry | Full | Partial (`getDlqStats`, `removeDlqJob`) | - | - | - |
| Bulk retry with state/count/timestamp selectors | Full | Partial⁴ | Partial⁴ | - | - |
| Atomic flow tree and chain creation | Full | Full | Full | Full | Full |
| Flow bulk, fan-in, and tree readback | Full | Full | Full | Read only | - |
| Queue-scoped worker discovery | Full | Partial⁵ | Partial⁵ | Partial⁵ | - |
| Scheduler CRUD and queue-scoped list | Full | Full | Full | Partial⁶ | Partial |
| Stats, metrics, Prometheus, dashboard, webhooks | Full (`BrokerAdmin`) | Full (`BrokerAdmin`) | Full | Partial⁷ | - |
| Job groups / queue groups and store-and-forward | Full | Job groups (`QueueGroupsApi`, 14 ops) | - | - | - |
| Simple all-in-one mode | Full | Full | Full | - | - |
| Workflow/saga engine | Bun-only | - | - | - | - |
| Authentication, verified TLS/mTLS/SNI, Unix sockets, telemetry | Full | Full | Full | Full | Full |
| Embedded SQLite, queue events, sandboxed workers | TCP `QueueEvents` + `SandboxedWorker` (embedded Bun-only) | Bun-only | Bun-only | Bun-only | Bun-only |

Audit notes (for `bunqueue-client/legacy` and the three non-TypeScript SDKs):

1. Legacy TypeScript supports arbitrary `start` offsets (`end = start + 1000`
   fallback when `end < 0`), while the three non-TypeScript SDKs request finite
   offset/limit pages; none mirrors the canonical client's unbounded `end=-1`
   contract, so applications paginate explicitly.
2. Python exposes an owner lookup routed through `GetDeduplicationJobId` without key
   release. Legacy TypeScript uses `GetDeduplicationJobId`,
   `removeDeduplicationKey`, and `removeJobDeduplicationKey`.
3. Go and Rust preserve rate duration/TTL but expose no global
   concurrency mutation helper.
4. Failed-job count works. Legacy TypeScript forwards `count` on completed retry
   without the terminal `timestamp` cutoff; Python forwards both `count` and
   `timestamp` on completed retry.
5. These SDKs decode `ListWorkers` but return the server-wide registry rather
   than filtering it to `queue.name`; their count helpers are global too.
6. Go returns every server scheduler from `CronList`, not just
   the current queue. Rust has create/get/remove but no list helper and lacks
   some scheduler flags.
7. Go exposes stats and webhooks but not metrics; Rust exposes
   none of the three typed surfaces.

The full 32-method Bun `Job` denominator excludes `toJSON` and `asJSON`.
Default TypeScript (0.2.x) re-exports the full canonical `Job` surface; legacy
TypeScript and Python cover progress, logging, state, remove/retry, child values,
data/priority/delay mutation, promote, lock extension, delayed transition, and
discard (Python also covers `move_to_waiting_children`). Go covers progress,
logging, state, lock extension, delayed/wait/waiting-children transitions,
delay mutation, and discard; Rust covers progress, logging, lock extension,
delayed/wait/waiting-children transitions, delay mutation, and discard.

As a secondary transport diagnostic during the 2026-08-01 snapshot, the broker
command union contained 89 literal commands (the current `Command` union in
`src/domain/types/commands/union.ts` contains 107 literal commands). At that
snapshot the production source trees referenced 74 in legacy TypeScript, 74 in
Python, 56 in Go, and 44 in Rust. These are **not
parity percentages**: the union includes dashboard, maintenance, and alternate
primitive commands, while one higher-level feature can compose several
commands. The method/semantics matrix above is the authoritative audit.

The TypeScript and Python duration gap found by this audit is closed by a
real-broker regression that reads the applied window through `GetQueueLimits`.
The remaining gaps require separate per-SDK TDD changes and the mandatory
`bun run test:sandbox:sdk` gate.

WebAssembly is not treated as a fifth runtime yet. Browser WASM has no
portable raw-TCP primitive, while WASI socket and TLS support depends on the
host. A future WASM client must either target an authenticated HTTP/WebSocket
bridge or a capability-enabled WASI host and pass the same conformance and
telemetry contract before it is listed as official.

## Required invariants

Every SDK must:

1. frame standard MessagePack maps with a 4-byte big-endian body length and
   reject serialization failures and bodies above 64 MiB before allocating or
   writing the frame, without retaining a timer, pending entry, or capacity
   slot;
2. send `Auth` before any other command on each connection generation;
3. correlate replies with `reqId`, tear down ambiguous timed-out streams, and
   reconnect lazily with bounded backoff;
4. recursively make integers JavaScript-safe, keep wire maps string-keyed
   (reject or explicitly stringify non-string associative keys while
   preserving lists), and normalize ext type 0 to the language's null value;
5. preserve every advertised job, scheduler, rate-limit, and flow option
   instead of silently dropping fields;
6. clamp batch and long-poll values to protocol limits, and validate or
   normalize every duration before it reaches a timer, sleep, socket deadline
   or backoff (see [Duration validation](#duration-validation));
7. keep active job leases alive, bound pulls by available concurrency, and
   surface ACK/FAIL errors;
8. plan every flow completely before I/O and submit it with one atomic `PUSHF`,
   so validation or transport failure creates no partial graph;
9. expose typed connection, timeout, command, authentication, protocol, and
   unrecoverable-processing errors;
10. treat the broker's terminal transition response as authoritative: an exact
    `already-finalized` lease generation must not emit a contradictory local
    terminal event or increment a terminal counter, and ACK batches must use
    `ignoredIndices` rather than infer positions from duplicate-capable IDs.

## Atomic flow contract

Each SDK owns a pure planner for trees, chains, and fan-in graphs. The planner
allocates every ID before transport, rejects empty/duplicate IDs, cycles,
shared nodes, reserved metadata keys, unsupported option combinations, excessive
depth/size, and produces reciprocal `parentId`/`childrenIds`/`dependsOn` edges.
Only a valid plan is encoded as one `PUSHF` command. Returned flow nodes are
rebuilt from the broker's authoritative snapshots, with an exact cardinality
and ID-set check; clients never synthesize a successful graph after a partial
or malformed response.

`UpdateParent` remains a server compatibility command for already-published SDK
versions. It is not part of current official `FlowProducer` creation.

## Telemetry contract

Telemetry is opt-in and dependency-free. Each SDK emits the idiomatic
equivalent of connection/reconnection, authentication, command latency and
outcome, timeout, transport error, and close events. Worker retry events are
included where a retry loop exists.

Callbacks are isolated from queue correctness: a callback exception or panic
must not fail a command, poison a connection mutex, or leak a worker slot.
Events may contain endpoint, generation, command name, request id, duration,
outcome, and sanitized error text. They must never contain authentication
tokens, job payloads, job results, private keys, or CA contents.

## Connection close

Closing a client must end its TCP connection at once. The broker releases a
disconnected client's unacknowledged leases immediately, and a graceful server
shutdown keeps open connections served while it waits for active jobs. A
connection that only looks closed stays open until the client process exits:
the broker's `TCP_IDLE_TIMEOUT_MS` reaps only connections holding a partial
frame. Its unacknowledged jobs stay `active` until their locks expire (`lockTtl`,
30 s by default), and they hold a graceful restart for up to
`SHUTDOWN_TIMEOUT_MS`.

Python is the only SDK whose reader thread stays blocked in `recv()` for the
life of a connection. On Linux, closing a socket that another thread is reading
neither wakes that thread nor sends FIN. Python's teardown therefore shuts the
socket down (`SHUT_RDWR`), and the reader thread closes it once its loop ends
(`sdk/python/tests/e2e_connection_close.py`). Closing it from the tearing-down
thread instead freed the descriptor while OpenSSL could still write a TLS alert
through it, into whatever socket or file reused the number.

The other SDKs never close a socket while another thread is blocked reading it.
Rust and Go read and close under the connection mutex. TypeScript has no
blocked reader: its socket is event-driven and closed with `socket.destroy()`.

## Saturated worker wake-up

The TypeScript and Python workers use a one-shot completion signal while all
local concurrency slots are occupied. A settled ACK/FAIL wakes the pull loop
immediately; the previous 20 ms (TypeScript) and 50 ms (Python) waits remain as
bounded fallbacks. This changes only local poll scheduling: PULLB limits, lease
tokens, heartbeat membership, ACK/FAIL authority, events, counters, and close
ordering are unchanged.

The change was selected from a native three-round A/B campaign on an Apple M1
Max with 20,000 trivial jobs, concurrency and pull width 64, ACK batching width
64, 10,000 flow nodes, and fresh broker/database state for every process. The
median TypeScript Worker phase fell from 8,164.67 ms to 4,219.41 ms (-48.3%;
2,449.6 to 4,739.9 jobs/s), while Python fell from 19,676.10 ms to 4,683.93 ms
(-76.2%; 1,016.5 to 4,269.9 jobs/s). Median process user+system CPU fell from
0.73 s to 0.65 s for TypeScript and from 1.44 s to 1.09 s for Python.

Subsequent profiling extended saturated wake-up and non-blocking settlement to Go
and Rust (and closed Python's `_poll_once` `clear() -> recheck -> wait()` race in
`worker_runtime.py`): Go signals `<-w.activeChanged` on slot release in
`worker_poll.go` (keeping its 20 ms wait as a bounded fallback) alongside its
dynamic-frontier `ACK`/`ACKB` batcher (`worker_ack_batch.go`), while Rust
dispatches onto a persistent `concurrency`-thread `WorkerPool` (`worker_pool.rs`)
fed by a decoupled non-wave-blocked pull loop (`worker_pull.rs`) and a
Leader-Follower dynamic-frontier `AckBatcher` (`worker_ack_batch.rs`).

## Duration validation

A duration from options or job data must never reach a timer, a sleep, a
socket deadline or a backoff as NaN, a negative number, a zero that becomes a
spin or an instant timeout, or a value above the runtime's limit. A NaN or
negative one-shot delay that the previous release ran at once still runs at
once.

Each SDK keeps every value its previous release handled as intended. It
rejects or normalizes only values that release turned into a hot loop, a
~1 ms timer or lease, a hang, a crash, a request the broker always refused,
or an integer wrap. The previous releases differ, so the per-SDK results for
`null`/`None`, non-numbers and fractions differ on purpose.

### The four SDK clamps

Four options follow `sdk/CLAUDE.md` rule 4 (`docs/protocol.md` sections 6.3
and 9) in every SDK. No SDK raises for a number in these options, and each
clamps a number as below; the per-SDK notes give the exceptions:

| Option | Rule |
| --- | --- |
| Heartbeat interval | `<= 0`, NaN or ±Infinity disables heartbeats. A positive value is kept, capped only at the runtime timer limit. |
| Batch size | Clamped to [1, 1000]. |
| Poll timeout | Clamped to [0, 30000]. NaN means 5000. |
| `waitForJob` ttl | Clamped to [0, 600000]. An omitted ttl means 30000. |

Per SDK:

- Python (`bunqueue/sdk_clamps.py`) keeps every working 0.2.0 result:
  - `None` means the default: a 10 s heartbeat, a batch of 10, a 5000 ms
    poll and a 30000 ms wait.
  - `batch_size` and the wait keep 0.2.0's `max(low, min(value, high))`. A
    NaN batch size is 1, a NaN wait is 0, and a bool counts as 0 or 1.
  - `heartbeat_interval_s=False` disables heartbeats, and `True` beats every
    second.
  - A bool poll timeout raises `TypeError`; 0.2.0 sent it and the broker
    refused it. Any other non-number raises `TypeError` naming the option.
- The legacy TypeScript entry (`sdk/typescript/src/sdk-clamps.ts`) keeps
  every working 0.2.2 result:
  - An omitted or `null` value means the default, except a `null` ttl, which
    is a 0 ms hold.
  - A non-number heartbeat interval disables heartbeats. A non-finite or
    non-number `batchSize` means 10, and a fraction is kept.
  - A numeric string poll timeout or ttl is its number, and NaN means the
    default. Any other non-number raises `TypeError`.
- Go and Rust: their static types exclude non-numbers. Only Go's
  `HeartbeatIntervalS` is a float, so NaN and ±Inf disable it; the other
  clamps apply to integer fields.
  - Go's zero value means "omitted": `BatchSize: 0` means 10 and
    `PollTimeoutMs: 0` means 5000. A negative poll timeout clamps to 0, a
    non-blocking pull. `WaitForJob(id, 0)` is a 0 ms hold.
  - Rust's `heartbeat_interval: None`, or a zero `Duration`, disables
    heartbeats. `batch_size: 0` clamps to 1.

The runtime caps on a positive heartbeat interval are:

- Go: [1 ms, maximum `time.Duration`];
- Python: `threading.TIMEOUT_MAX`.

Without these caps the value would panic, crash a timer process, or become a
zero-delay loop.

### Other durations

No protocol rule pins the following options. Each SDK checks them at its
boundary in its own idiom, under the same compatibility rule, so it can
accept a value the main client (`src/shared/durations.ts`) rejects.

- After a pull that returned no jobs, the worker loop waits exactly as the
  main client does (`src/client/worker/runtime/polling.ts`:
  `pollTimeout > 0 ? 10 : drainDelay`):
  - 10 ms after an empty long poll;
  - 50 ms, the default `drainDelay`, after an empty non-blocking pull
    (timeout 0).

  One-shot APIs (`run_once`) return at once.
- The lock TTL is at least 1 ms, because a lease of 0 or less is already
  expired when it is granted:
  - Python takes a finite number >= 1, capped at 2^53 - 1, or `None`. `None`
    sends `lockTtl: null`, and the broker leases for its 30000 ms default.
    NaN, infinity, a value below 1, a bool or a string raises at construction.
  - Go and Rust, whose constructors are infallible and already default zero
    values, use 30000 for zero or less.
- Connect and command timeouts are positive:
  - Python raises on construction for a zero, negative or NaN timeout and
    for an infinite `connect_timeout` (`ValueError`; `TypeError` for a
    non-number). `True` still means 1 s. `command_timeout=None` or
    `math.inf` means no client deadline, and `connect_timeout=None` keeps
    0.2.0's blocking connect, with no client deadline.
  - Go treats a value of zero or less as the default.
  - Rust returns `Error::Connection` before any socket opens.
- Go's `Stop` interrupts every pull-loop wait: the empty-pull pause, the error
  backoff and the busy-slot wait each select on a per-`Run` stop channel.
  `Run` used to wait them out, measured at 47 ms in an empty-pull pause and
  480 ms in a backoff; it now returns in under 1 ms.
- Python's reconnect backoff stays within 0.5–5 s for any failure count. The
  Worker pull loop classifies a failure as the main client does
  (`sdk/python/bunqueue/worker_errors.py`):
  - A transient failure (a lost connection, a command timeout, the rate
    limit, a lock acquisition timeout, `Internal server error`) emits `error`
    and is retried after 0.5, 1, 2, then 5 s, the 0.2.0 schedule. A pull the
    broker answers resets it.
  - A permanent refusal (a bad token, a validation error) or an unexpected
    exception ends the loop and is raised from `run()`, as in 0.2.0. With an
    `error` listener attached, it is emitted and retried on the same schedule.

  `ack_batch.max_delay_ms` is still read with `float()`; only an infinite
  delay newly raises. Simple Mode rejects, before the Queue and Worker exist,
  only the `retry`, `circuit_breaker`, `batch`, `priority_aging` and
  `rate_limit` values 0.2.0 could not handle (`bunqueue/simple/validation.py`).
  Every other value there keeps 0.2.0's `snake or camel or default` reading,
  so 0 means the default. Computed retry backoffs saturate at 2^53 - 1 ms.
- The legacy TypeScript entry rejects only values 0.2.2 turned into a hot
  loop, a hang, a crash or a ~1 ms timer. `src/legacy-coercion.ts` keeps the
  other 0.2.2 results: a numeric string is its number, and a NaN or negative
  one-shot delay runs at once. `LEGACY.md` ("Option validation") lists each
  option.

The regressions that motivated these rules were measured before the fix:

- At poll timeout 0, Python, Go, and Rust sent about 10,000 PULLB per
  second until the broker's anti-abuse rate limit cut them off; the legacy
  TypeScript entry sent 8,244. Each fixed SDK now sends about 20.
- At a 1 ms poll timeout, the SDKs sent 324 to 734 PULLB per second. They
  now send 65 to 77, within the 10 ms rule's bound of about 90.
- The four rule-4 options:
  - Python sent a NaN or negative poll timeout to the broker, which rejected
    the PULLB and shut the worker down. A `None` batch size or wait raised,
    and a `None` heartbeat killed the loop with `TypeError`.
- Python, Go, and Rust sent a lock TTL below 1 to the broker as given.
- A Python priority-aging interval of NaN ran about 27,000 aging ticks per
  second.
- Python raised `OverflowError` after about 1,025 failed reconnects, and a
  transient broker refusal (the rate limit, a lock timeout,
  `Internal server error`) ended its Worker loop for good.
- Go panicked on sub-nanosecond heartbeat intervals.

Each SDK covers these cases in its native suite:

- Python: `sdk/python/tests/e2e_durations*.py`,
  `sdk/python/tests/e2e_sdk_clamps.py`, `sdk/python/tests/e2e_compat.py`,
  `sdk/python/tests/e2e_worker_refusals.py` and
  `sdk/python/tests/test_compat_*.py`
- Go: `sdk/go/duration_validation_test.go` and `sdk/go/stop_latency_test.go`
- Rust: `sdk/rust/tests/duration_validation.rs`
- TypeScript legacy entry: `sdk/typescript/tests/legacy-*-durations.test.ts`,
  `sdk/typescript/tests/legacy-compat-*.test.ts`,
  `sdk/typescript/tests/e2e-durations.ts` and
  `sdk/typescript/tests/e2e-legacy-compat.ts`

## Test layers

Native regression suites cover protocol encoding, option mapping, failure
classification, timeout/reconnect behavior, authentication, TLS verification,
worker concurrency/lease behavior, atomic flow rejection, and telemetry
isolation.
The shared conformance suite then validates 23 public protocol behaviors
(`C01-C23`) against a fresh broker through each SDK's real driver. Every official SDK must
pass the same checks twice: once with the unchanged SQLite backend and once with
PostgreSQL 19.0. Storage remains a broker concern. Driver processes retain their
language toolchain environment, while a case-insensitive policy removes
bunqueue, PostgreSQL/libpq, AWS/S3, storage/TLS, and delimiter-named credential
variables; endpoints and optional tokens arrive only through the driver
protocol. Collision tests keep non-secret toolchain names available. This
reduces accidental disclosure but does not turn repository-owned driver code
into an untrusted-code sandbox. The PostgreSQL harness assigns every broker an
isolated namespace, confirms exit with bounded `SIGTERM`/`SIGKILL` handling,
and only then deletes its rows. Startup failures follow the same ownership
order. The gate waits for every started SDK suite before aggregate cleanup.
Docker teardown checks exit status, retains failed resources for retry, never
claims a container name before successful creation, and aggregates startup plus
cleanup errors. Its thin CLI runner, server/driver
harness, independent wire verifier, shared check support, and two check groups
are separate TypeScript modules so process orchestration cannot silently become
part of the verification oracle.

Each native suite also exercises realistic broker-backed business flows. The
common invoice-reconciliation scenario bulk-enqueues distinct payloads, drains
them with the SDK's real worker model, reads every persisted result by job id,
and verifies a deterministic checksum. Together with the retry/DLQ, burst,
heartbeat, graceful-shutdown, and flow tests, this detects job loss, duplicate
accounting, result cross-talk, and lease regressions beyond command-level
conformance. Every language now has deterministic generated-payload corpora,
concurrent custom-id idempotency and single-lease races across independent
live connections, malformed-input recovery, and a bounded producer spike. Go
adds the native race detector plus a first-class fuzz target. Rust uses hard
broker termination to prove durable jobs remain visible through restart; the
TypeScript, Python, and Go suites retain their equivalent restart coverage.

Each SDK additionally runs native property-based tests over its pure flow
planner. TypeScript uses fast-check; Python, Go, and Rust use their
ecosystem equivalents so generated values and shrinking integrate with the
native runner. Shared invariants cover conservation, unique IDs, reciprocal
edges, acyclicity, ordering semantics, reserved metadata, option preservation,
determinism under a supplied ID stream, and no transport call for invalid
input. Seeds and minimized counterexamples are printed by the native tools.

Mutation testing is a distinct scheduled/manual campaign after the bounded
suite is green. Every SDK except TypeScript has a pinned mutation engine scoped
to the planner and its properties. Surviving mutations are either killed with a stronger invariant
or documented as equivalent; mutation is not placed inside the ordinary
test-driven edit loop or the offline release sandbox. The workflow may make a
ratchet stricter than the tool configuration, but it may not override it with a
lower value.

A mutation job must provision every toolchain its SDK suite spawns, not only
the mutation engine. The Go campaign gathers baseline coverage by running
`go test`, whose `TestMain` starts a real broker with `bun src/main.ts`, so the
job installs the pinned Bun version alongside Go; without it the campaign dies
at `server start failed: exec: "bun": executable file not found in $PATH`
before a single mutant is generated.

The weekly advisory job audits each SDK's own dependency graph, including the
mutation toolchain, which is where transitive advisories usually surface. That
is why the TypeScript SDK no longer has one. StrykerJS pulled the only advisory
findings this repository ever had to answer for (`qs@6.15.1` through
`typed-rest-client`, GHSA-q8mj-m7cp-5q26, then `fast-uri@3.1.4` through `ajv`,
GHSA-7p8r-x3mc-p8w7), and neither package was ever reachable from the
published client. Pinning overrides for a development-only mutation engine
traded recurring audit noise for no user-visible safety, so the engine was
removed instead. The TypeScript planners keep their generated-property coverage
via fast-check in `bun run test:property`, and the other three SDKs still mutate
the same planner and snapshot-validator surface.

The manual TypeScript SDK publisher accepts only the current `origin/main`
commit. Selecting a feature branch or a stale main commit in the Actions UI
fails before dependencies are installed, packaged artifacts are created, or
registry credentials are used. It packs `bunqueue-client-<version>.tgz` once,
requires the requested version to match `sdk/typescript/package.json`, treats
only Git exit status 2 as an absent `sdk-ts-v<version>` tag and only a registry
404 as an unpublished version, then runs `npm publish --dry-run` on that
tarball before publishing the same tarball with `npm publish --provenance`.
Publication uses npm trusted publishing in two jobs: `pack` installs, builds,
validates and uploads the tarball with no credential, and `publish` runs in the
GitHub environment `npm` with `id-token: write`, runs no repository code, and
publishes that tarball (trusted publisher `sdk-release.yml`), so dependency
code never sees the publish credential and no long-lived npm token exists. The
npm CLI is pinned (>= 11.5.1) because Bun's publisher has no OIDC support. The
tag is pushed only after publication succeeds, on the commit `pack` built. See [Testing](../testing.md#ci).

Each SDK also owns an opt-in sustained profile that reuses one connection while
repeatedly adding, querying, and resetting configurable batches. Weekly CI runs
these profiles for 15 minutes, runs the compatibility matrix, and checks live
dependency advisories. The normal sandbox remains bounded and reproducible.

`bun run test:sandbox:sdk` is the authoritative gate. It builds four pinned
toolchain images and runs format/static checks, package-manifest builds, native
tests, and conformance in parallel. Suite containers and one disposable
PostgreSQL 18.6 container share a dedicated Docker-internal network with no
external route; there are no host mounts, credentials, home directories, or
Docker sockets. Each suite runs conformance first with SQLite and then with its
isolated PostgreSQL namespace. The gate emits complete logs, container resource
samples, per-suite JSON, and aggregate
`summary.json`/`summary.md` under `artifacts/test-sandbox-sdk/<timestamp>/`.
Each suite command runs between two idle in-container cgroup checkpoints; the
memory-growth signal uses the memory retained between them, and any process
that outlives the suite command is reported (see
[Quiescent checkpoints](../testing.md#quiescent-checkpoints-sdk-suites)).

Any change below `sdk/` must pass this gate in addition to the core
`bun run test:sandbox` gate.

The GitHub release graph calls `.github/workflows/sdk.yml` as a reusable
workflow. Its four language jobs converge on `sdk-gate`; the root `quality-gate`
requires that result together with every core/docs suite, and all binary,
container, GitHub-release, and npm publication paths are downstream. The SDK
workflow has no separate push trigger, avoiding a race where publishing could
finish before an independent SDK failure arrived. Every job runs on
`ubuntu-latest`. The Python matrix has two legs, each naming its runner image:
Python 3.10, the minimum declared by `requires-python` in
`sdk/python/pyproject.toml`, and Python 3.13
(`test/sdk-python-matrix.test.ts`). Python 3.9 is no longer supported: it is
end-of-life and `actions/setup-python` has no Python 3.9 build for Ubuntu 26.04,
the image `ubuntu-latest` resolves to.

SQLite disk-full, WAL/power-loss, and schema migration tests remain broker
responsibilities. An SDK cannot inject a filesystem failure into a remote
database; it instead proves typed connection failure, lazy reconnect, durable
job visibility, and producer idempotency. The delivery contract is
at-least-once, not exactly-once processing.
