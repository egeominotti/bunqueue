# bunqueue Go SDK — development guide

Go client SDK for the bunqueue server. Speaks ONLY the native TCP protocol
(msgpack). Parity references: the official TypeScript client in
`../../src/client/` (TCP mode) and the sibling SDKs in `../python/`
and `../typescript/`.
The cross-module correctness checklist is [`INVARIANTS.md`](INVARIANTS.md).

## Non-negotiable rules

1. **Never touch the bunqueue core** (`../../src/`): this SDK lives here only.
2. **Single production dependency: `github.com/vmihailenco/msgpack/v5`.**
   Rapid 1.3.0 is test-only; Gremlins is installed as a pinned external tool.
3. **jsSafe is load-bearing — NEVER remove it** (`wire.go`): any int outside
   the int32 range must travel as float64. msgpack int64 → the server
   (msgpackr) decodes BigInt → arithmetic/serialization crash.
4. **Compact ints on encode** (`encodeFrame`, connection_wire.go): the encoder MUST
   run with `UseCompactInts(true)`, or even tiny int64 values are written as
   msgpack int64 and hit the same BigInt crash class.
5. **Ext id 0 = msgpackr `undefined`**: the registered ext decoder and recursive
   normalizer map it to `nil`; removing either makes responses with undefined
   fields fail or expose a private placeholder.
6. **Protocol source of truth**: `../../src/domain/types/command.ts`
   (commands), `../../src/domain/types/response.ts` (responses),
   `../../src/infrastructure/server/handlers/` (actual shapes). When in
   doubt, read the handler — never guess.
7. ~300 lines max per file; every new method → matching e2e test.
8. All docs, comments, identifiers in English.

## Module map

| File | Role |
|---|---|
| `wire.go` / `wire_safety.go` / `wire_safety_reflect.go` / `msgpack_validate.go` / `wire_decode*.go` / `wire_job*.go` | Protocol constants/helpers, iterative MessagePack OOM/depth/trailing-bytes pre-validator, zero-dep `mpReader` typed reply decoders (`PUSH`, `PUSHB`, `PULLB`, `ACK`, `ACKB`, `GetJobs`) and `wireJob` with lazy `RawMap()`, non-reflective `jsSafe` fast path (`[]string` included) with stack-backed cycle tracking (`<= 128` depth), and reflection fallback |
| `errors.go` | `ConnectionError`, `CommandTimeoutError`, `CommandError`, `ErrWorkerAlreadyRunning`, `AuthError`, `UnrecoverableError`, not-found detection |
| `connection.go` / `connection_dial.go` / `connection_wire.go` / `connection_typed.go` / `connection_codec.go` | Mutex-serialized sync connection with lock-free atomic `IsConnected`/`Generation`, cloned `*TLSOptions`, ConnectTimeout-bounded `Auth`, persistent `bufio.Reader` and reusable `<= 64 KiB` `readBuf` (reset on close/reconnect), typed `callTypedWithGen`, pooled outbound MessagePack frame encoders, zero-copy `net.Buffers` writes, strict `reqId` correlation, graceful interrupt telemetry suppression, compact encoding, and zero-alloc ext-0 / in-place normalization |
| `telemetry.go` | Optional payload-free lifecycle/command telemetry, delivered outside the connection mutex with panic isolation |
| `options.go` / `job_weight.go` | Single-map `JobOptions` to wire fields (`attempts` to `maxAttempts`, `weight` positive safe-integer validation and wire omission for `<= 1`, `groupId` safe-int normalization, `deduplication`, `debounce`, `group`/`groupMaxSize`), `GroupPullOptions` for `PULLB`, and strict `UpsertJobScheduler` option validation |
| `job.go` / `job_ops.go` / `job_stream.go` | Job wrapper backed by `Raw` or typed `wireJob` with lazy `RawMap()` materialization, accessors (`Weight() int64`, `Tags() []string`, `ProcessedBy() string`, etc.), per-id wire operations (progress, log, extend lock, lease-bound transitions), and incremental streaming (`Job.Stream`, stream types, and pre-transport validation) |
| `queue.go` | Queue core: typed `Add` (`PUSH`), `AddBulk` (`PUSHB`, `jobId`→`customId` rename, pre-sized wire maps, response-shape validation, explicit `nil` `data`) |
| `queue_query.go` / `queue_control.go` / `queue_admin.go` | Query (including typed `GetJobs`) / control / admin areas (not-found→nil, unwrap contracts, `Remove` legacy `GetState` probe, optional-token control commands, `UpdateJobData(any)`, queue-scoped `AddWebhook`, scheduler validation, rate duration/TTL) |
| `queue_stream.go` / `queue_stream_wire.go` | Incremental job stream replay (`Queue.GetJobStream`) and dedicated TCP/TLS/auth subscription (`Queue.StreamJob`) with monotonic `seq` filtering, context cancellation, and best-effort `UnsubscribeJobStream` |
| `worker.go` / `worker_name.go` / `worker_poll.go` / `worker_tags.go` / `worker_heartbeat.go` / `worker_process.go` / `worker_ack_batch.go` / `worker_ack_flush.go` / `worker_outcome.go` | Concurrent worker with independent pull, command and heartbeat sockets; non-blocking async ACK decoupling with bounded pending-ACK backpressure and double-buffered dynamic-frontier `ACK`/`ACKB` batching, immediate `slotChanged` wakeup, per-item permanent-error isolation and `ignoredIndices`/`ignoredIds` fencing, fenced registration/heartbeat/unregister on `heartbeatConnection`, independent `JobHeartbeatB`, interruptible `PULLB` (typed decode + optional `workerName`/`minWaitMs`/`minWaiting`/`tags` fields), custom worker name validation (`Worker.Name()`), per-delivery lease tracking, bounded transient retries, panic stacks, and broker-authoritative terminal outcomes |
| `flow_planner.go` / `flow_id.go` | Pure atomic graph planning, validation and secure preallocated IDs |
| `flow_snapshots.go` / `flow_commit.go` | Pure authoritative snapshot validation plus the single `PUSHF` transport boundary |
| `flow.go` | Public `FlowProducer`, result-tree construction, flat chains and `GetFlow` |
| `*_test.go` | e2e suites against a real server (`TestMain` shared instance + dedicated ones for crash/auth) |

## Wire gotchas (mirror of ../python/CLAUDE.md — all apply)

- Frame = u32 BE length + standard msgpack map; Auth is the first command.
- Job `name` is top-level beside untouched `data`; `Data()` returns `any` and
  strips a name only while decoding a legacy envelope.
- Wrapped in `data`: GetLogs→logs, ListWorkers→workers, GetChildrenValues→values,
  AddWebhook→webhookId, ListWebhooks→webhooks, Ping→pong. Top-level: IsPaused→paused,
  CronGet→cron, GetProgress→progress/message, PULLB→jobs+tokens, PUSH→id, Count→count.
- FAIL requires an ACTIVE job (pull first, pass the token); supports
  `unrecoverable` and `stack` (server keeps the FIRST `stackTraceLimit` lines,
  default 10 — lead with the message).
- ACK/FAIL may return `data.applied:false` with reason `already-finalized` when
  the broker timeout or a retired cron generation won. Release the local lease
  without emitting a terminal event or incrementing Worker counters.
- A scheduler that reached its execution limit is REMOVED server-side
  (CronGet → not found).
- `GetJobs` reads from SQLite (10ms write buffer): tests must `waitUntil`.
- Webhook URLs to localhost are SSRF-rejected: use https://example.com in tests.
- Flow validation must finish before `callFlow`. The planner owns reciprocal
  links and rejects user topology fields; snapshot ID and queue must both match.
  Never reintroduce backpatch/rollback commands.
- `ChainStep` intentionally has no `Children`; keep flat chains a compile-time
  guarantee instead of adding a runtime-only nested shape.

## Tests

```bash
go vet ./...
go test -run 'FlowPlanner|FlowProducerRejectsOwnedTopology|FlowCommit|RandomFlowID' -count=1 -v ./...
# Gremlins 0.6.0 installed with the command in README:
gremlins unleash --config .gremlins.yaml
go test -v ./... -count=1 -timeout 600s
go test -race -run 'Hardening|Regression|Worker' ./...
# -timeout must exceed the soak: `go test` panics at its own 10m default.
BUNQUEUE_SDK_SOAK_SECONDS=3600 go test -run '^TestSDKSoak$' -timeout 3900s -v
cd ../.. && bun run test:sandbox:sdk
```

Requires `bun` on PATH and the repo checkout (the harness walks up to find
`src/main.ts` and spawns a real server on a random port). Any SDK change must
finish with the isolated `test:sandbox:sdk` gate.
Preserve Rapid's seed and failfile before fixing a generated failure; the
mutation report is `build/gremlins.json`.
