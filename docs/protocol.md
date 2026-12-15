# bunqueue Wire Protocol Specification

**Protocol version: 3** · Status: stable · Last updated: 2026-08-03

This is the normative specification for writing a bunqueue client in any
language. A client that satisfies every **MUST** in this document and passes
the [conformance suite](../sdk/conformance/README.md) is protocol-conformant.

Normative source of truth for exact field names and validation bounds:
[`src/domain/types/command.ts`](../src/domain/types/command.ts) (requests),
[`src/domain/types/response.ts`](../src/domain/types/response.ts) (responses),
and the handlers in
[`src/infrastructure/server/handlers/`](../src/infrastructure/server/handlers/).
Where this document and the code disagree, the code wins and this document
has a bug: file an issue.

The words MUST / MUST NOT / SHOULD are used as in RFC 2119.

---

## 1. Transport and framing

- Transport is a plain TCP stream (optionally TLS, section 8). Default port
  `6789`.
- Every message, in both directions, is one **frame**:

  ```
  +--------------------+---------------------------+
  | u32 big-endian LEN | LEN bytes of msgpack data |
  +--------------------+---------------------------+
  ```

- The payload is **standard MessagePack** (msgpack spec, no application
  record extensions). The top-level value is always a map with string keys.
- One extension type appears in **server → client** frames: the server's
  native MessagePack encoder serializes JavaScript `undefined` as **ext type 0**
  (1 zero byte) for wire compatibility across versions. Clients MUST tolerate
  ext 0 and decode it as their null equivalent; strict decoders that reject
  unknown extensions will fail on otherwise-valid responses (observed on Auth
  and GetJob replies). Clients MUST NOT send ext types themselves.
- Maximum frame size is **64 MiB** (`LEN <= 67108864`). After MessagePack
  encoding and before allocating or writing the framed buffer, a client MUST
  reject a larger payload locally; the server closes connections that send
  oversized frames.
- Frames MAY be pipelined: a client may send multiple requests before reading
  responses. Responses carry the request's `reqId` back (section 3), and MAY
  arrive out of order when pipelined. A strictly sequential client can rely
  on ordering but SHOULD still match `reqId`.
- A client MUST preserve every byte and frame boundary under socket
  backpressure. If the socket write primitive accepts only a prefix, the
  client MUST retain the unwritten tail, queue later frames behind it, and
  resume from the exact offset when the socket becomes writable. It MUST NOT
  replay an old connection's buffered bytes after reconnect; the corresponding
  command may already have been applied by the server.

## 2. Session establishment

1. Open the TCP (or TLS) connection.
2. If the server was started with `AUTH_TOKENS`, the **first** command MUST
   be `{"cmd": "Auth", "token": "<token>"}`. Every other command on an
   unauthenticated connection fails. A failed `Auth` (`ok: false`) means the
   session is unusable; the client SHOULD close and surface an
   authentication error, distinct from generic command errors.
3. `Hello` is optional protocol discovery:
   request `{"cmd": "Hello", "protocolVersion": 3, "capabilities": ["pipelining", "separate-job-name"]}`,
   response `{ok, protocolVersion, capabilities, server, version}`. The
   server currently ignores the client's declared version and always answers
   with its own (`protocolVersion: 3`). Clients SHOULD expose it so version
   drift is observable.

## 3. Message envelope

Request:

```jsonc
{ "cmd": "PUSH", "reqId": "any-string" /* command fields */ }
```

Response:

```jsonc
{ "ok": true,  "reqId": "any-string", /* result fields */ }
{ "ok": false, "reqId": "any-string", "error": "human readable reason" }
```

- `reqId` is an opaque client-chosen string echoed back verbatim. It is
  optional on the wire but REQUIRED for pipelining clients.
- `ok: false` responses MUST be mapped to a typed error by the client, with
  one mandatory special case: **"not found" lookups** (section 6.2).

## 4. Data types: the int64 rule

The server decodes MessagePack with its native JavaScript codec (`src/shared/msgpack/`):

- msgpack **int64/uint64 values decode to `BigInt`**, and any arithmetic
  that mixes them with regular numbers **crashes the server handler**
  (e.g. `ListWorkers` computing uptime from a client-sent `startedAt`).
- Therefore a client MUST NOT emit msgpack int64/uint64 anywhere in a frame
  (fields, job data, nested structures, array elements). Any integer outside
  the int32 range `[-2147483648, 2147483647]` MUST be encoded as **float64**
  instead. IEEE 754 float64 is exact up to 2^53, which covers every
  millisecond timestamp until the year 287396.
- Integers within int32 range SHOULD be sent as msgpack ints, in their most
  compact representation. Beware libraries that pick the encoding from the
  static type rather than the value (e.g. Go's `msgpack` encoding an `int64`
  variable holding `3` as a fixed int64): configure compact/smallest-form
  integer encoding, or the int64 rule above is violated for every field.
- Map keys MUST be strings.
- Binary strings SHOULD be avoided in job data (the server round-trips them,
  but cross-language behavior of msgpack `bin` vs `str` differs); prefer
  UTF-8 text or base64.
- Binary data is carried as msgpack `bin` only; no ext type is used for it.
  The reference clients and the server encode any JavaScript binary view
  (`Uint8Array`, `Buffer`, `ArrayBuffer`, any other TypedArray such as
  `Float32Array` or `BigInt64Array`, and `DataView`) as a `bin` holding
  exactly its own bytes (its `byteOffset`/`byteLength` window, in the
  platform's byte order, little-endian in practice). The element type is not
  transmitted: a reader (worker, `GetJob`, SQLite after a restart, any SDK)
  receives a byte array (`Uint8Array` in JavaScript) and must reinterpret it
  itself. The server, the in-repo `bunqueue` client, and the default
  `bunqueue-client` entry (0.2.0+, which uses the canonical `bunqueue` encoder)
  apply this to views in plain objects, arrays, Maps, Sets, Errors, class
  instances, and `toJSON()` outputs in a single pass. `bunqueue-client/legacy`
  and the low-level `Connection`/`ConnectionPool` helpers reject Sets, Errors,
  and class instances before writing, so they only meet views in plain objects,
  arrays, and Maps.

This is the single most common way to write a broken client. The reference
implementations name the guard `jsSafe` (TS) / `_js_safe` (Python); it
is applied recursively to every outgoing frame.

## 5. The job payload contract

- Protocol v3 carries the job name in the top-level `name` field on `PUSH`
  and in each `PUSHB`/`PUSHF` job input. The `data` field is the untouched
  user payload; it may be a map, scalar, list, or `null`.
- Returned `Job` values follow the same envelope: `job.name` is scheduling
  metadata and `job.data` is exactly the user payload. A user-owned `name`
  key inside `data` is never promoted, removed, or overwritten by a v3
  producer.
- For compatibility, the server accepts a legacy input with no top-level
  `name`. At that transport boundary only, an object-shaped `data` value with
  a string `name` is decoded as the old envelope and that key is removed from
  user data. If no legacy name is present, the server uses the default job
  name. Modern clients MUST always send the top-level field so arbitrary user
  data remains unambiguous.
- Reserved data keys used by flows: `__parentId`, `__parentQueue`,
  `__childrenIds`, `__flowParentId`, `__flowParentIds`. Clients MUST NOT
  strip them and SHOULD NOT let user payloads collide with them.

## 6. Command reference

The wire protocol defines **146 commands** (`139` routed through the 12 server
category routers, `Auth`, and `6` transport-level subscription commands). Exact
request field names are normative in `src/domain/types/commands/union.ts`. This
section defines the shapes and the rules a client MUST get right. All commands
below answer `{ok: true, ...}` unless stated.

### 6.1 Producing

| Command | Key request fields                                | Response    |
| ------- | ------------------------------------------------- | ----------- |
| `PUSH`  | `queue`, `name`, `data`, plus job options (below) | `{id}`      |
| `PUSHB` | `queue`, `jobs: [{name, data, ...JobInput}]`      | `{ids: []}` |

Job options on `PUSH` (all optional, exact names): `priority`, `delay`,
`maxAttempts`, `backoff` (ms or `{type, delay?, maxDelay?, jitter?}`; `type` is `'fixed'`,
`'exponential'`, or any custom strategy name; `delay` is a finite number `>= 0`, 1000 when missing;
`maxDelay` is `0..86400000` ms and defaults to a 1 h cap; `jitter` is an optional BullMQ fraction
in `0..1`), `ttl`, `timeout`,
`jobId`, `uniqueKey`, `dedup {ttl?, extend?, replace?, keepLastIfActive?, reschedule?}`,
`deferredFailure` (optional string, max `65536` chars; fails the job unrecoverably
immediately on claim; accepted on `PUSH` and each `PUSHB` `JobInput` entry), `dependsOn: []`,
`parentId`, `childrenIds: []`, `tags: []`, `groupId`, `groupMaxSize`, `lifo`,
`removeOnComplete` (`boolean | int >= -1 | {age?, count?, limit?}`),
`removeOnFail` (`boolean | int >= -1 | {age?, count?, limit?}`), `stallTimeout`, `durable`, `repeat`,
`debounceId`, `debounceTtl`, `weight` (positive safe integer cost for weighted
queue/group/worker rate limiters; default `1`, omitted on wire when `1`),
`stackTraceLimit`, `keepLogs`, `sizeLimit`,
`telemetry` (`{ metadata?: string (<= 16384 chars), omitContext?: boolean }`; also accepted on `PUSHB` `JobInput` and `PUSHF` `AtomicFlowJobInput`),
`timestamp`, `failParentOnFailure`, `removeDependencyOnFailure`,
`ignoreDependencyOnFailure`, `continueParentOnFailure`.

Client MUSTs:

- SDK-level option names (e.g. `attempts`) MUST be renamed to the wire names
  (`maxAttempts`). A client MUST NOT silently drop an option it advertises:
  reject unknown options loudly (the "client drops a wire-supported field"
  bug class, issue #111).
- **`PUSH` vs `PUSHB` custom id asymmetry**: single `PUSH` takes `jobId`;
  `PUSHB` entries are typed `JobInput`, whose field is **`customId`**. A
  bulk client MUST rename `jobId → customId` per entry or custom ids are
  silently lost.
- `jobId` returns the unfinished generation while ownership is retained.
  Ordinary memory/SQLite admission depends on a bounded ownership LRU (50,000
  IDs by default); after eviction, preserving the original live generation is
  not guaranteed. SQLite uses upserts, so its primary key does not add that
  guard, and `durable` does not remove the limit. PostgreSQL uses locked live-row
  checks instead. After completion or DLQ, an ID can create a fresh generation.
  See [Custom-ID limits](https://bunqueue.dev/guide/queue/deduplication/#custom-id-limits).
- The broker deduplicates on `uniqueKey` alone; `dedup` is only the
  `ttl`/`extend`/`replace`/`keepLastIfActive`/`reschedule` policy and is ignored
  without a `uniqueKey` (precedence: `keepLastIfActive` while active > `replace`
  > `reschedule` > `extend` > `reject`; `reschedule: true` moves a queued owner's
  `runAt` to `now + delay` on duplicate push). A client `deduplication {id, ttl?, extend?, replace?, keepLastIfActive?, reschedule?}`
  option MUST send `id` as `uniqueKey` and only the policy fields as `dedup`, on
  `PUSH` and on every `PUSHB` entry.
- `deferredFailure` (optional string, max `65536` chars) is accepted on `PUSH`
  and every `PUSHB` `JobInput` entry; when set, the job stays queued normally
  until claimed and then fails unrecoverably immediately on claim.
- `groupId` is the normalized job-group identifier: a non-empty string of at
  most 256 characters. Public clients may accept safe integers but MUST encode
  them as decimal strings on the wire.
- When `groupId` is present, `priority` is the BullMQ Pro intra-group priority:
  an integer from 0 through 2,097,151, served in ascending order (`0` first).
  Without `groupId`, the ordinary queue priority keeps its higher-first range.
- `weight` is an optional positive safe integer (`1..Number.MAX_SAFE_INTEGER`,
  default `1`) representing token/cost units charged against queue, group, and
  worker rate limiters. Clients MUST validate non-positive, fractional, or
  unsafe values before sending, SHOULD omit `weight` on `PUSH`/`PUSHB` when
  unset or `1` for zero-overhead wire parity with older brokers, and MUST NOT
  silently drop `weight > 1`. An oversize job (`weight > limit`) waits until the
  bucket is full or the fixed window is empty, then admits once and consumes the
  full window so it cannot starve the queue head.
- `groupMaxSize` is a positive safe integer. The broker checks pending depth
  and admission atomically per job. Memory/SQLite `PUSHB` retains an already
  accepted prefix on runtime rejection (for example a later member exceeding
  its group cap), despite returning an error; preflight validation rejects
  before mutation. Reconcile accepted jobs before retrying; stable custom IDs
  alone are insufficient after memory/SQLite ownership eviction. Keep external
  effects idempotent. PostgreSQL batch insertion is transactional. `PUSHF` rejects the
  complete graph without partial writes if any member exceeds its cap.

### 6.2 Query

| Command                 | Request                                                                       | Response                                                                    |
| ----------------------- | ----------------------------------------------------------------------------- | --------------------------------------------------------------------------- |
| `GetJob`                | `id`                                                                          | `{job}`                                                                     |
| `GetJobByCustomId`      | `customId` (looked up broker-wide)                                            | `{job}`                                                                     |
| `GetJobs`               | `queue`, `state` (string or list), `offset`, `limit`, `asc?` (default `true`) | `{jobs: []}`                                                                |
| `GetState`              | `id`                                                                          | `{state}`                                                                   |
| `GetResult`             | `id`                                                                          | `{result}`                                                                  |
| `GetProgress`           | `id`                                                                          | `{progress, message}` (top-level)                                           |
| `GetJobCounts`          | `queue`                                                                       | `{counts: {waiting, prioritized, delayed, active, completed, failed, ...}}` |
| `GetCountsPerPriority`  | `queue`                                                                       | `{queue, counts}` (top-level)                                               |
| `Count`                 | `queue`                                                                       | `{count}`                                                                   |
| `WaitJob`               | `id`, `timeout` (ms, **0..600000**)                                           | `{completed: bool, result?}`                                                |
| `GetLogs`               | `id`, `start?`, `end?`                                                        | `{data: {logs: [], count}}` (**wrapped**)                                   |
| `GetChildrenValues`     | `id`                                                                          | `{data: {values: {}}}` (**wrapped**)                                        |
| `GetDeduplicationJobId` | `queue`, `deduplicationId`                                                    | `{data: {jobId: string \| null}}` (**wrapped**)                             |

`GetResult` distinguishes a completed persisted `null` from an ID with no
result: the former returns `result: null`, while the latter has an undefined /
absent result field. Multi-result clients MUST test for absence, not truthiness,
so `0`, `false`, `""`, and `null` are retained.

Client MUSTs:

- `GetJob`, `GetJobByCustomId`, `CronGet` (and flow reads built on them)
  answer `ok: false` with an error containing "not found" for missing
  entities. The client MUST map this specific case to its language's
  null/None/nil (not throw) and MUST propagate every other error.
- `WaitJob` resolves `{completed: false}` (no result) on timeout: the client
  MUST NOT return that as a legitimate `null` result. The reference behavior
  probes `GetState`: `failed` → failure error, otherwise → timeout error.
  Timeouts beyond the server bound MUST be clamped to `[0, 600000]`, not
  forwarded. A `WaitJob` held when the job completes answers
  `{completed: true, result}` with the job's return value, also for a job
  added with `removeOnComplete`. A request that arrives after such a job
  completed answers `{completed: true, result}` from the result the broker
  retains for it: memory and SQLite brokers keep it in memory only, for
  `removedResultRetentionMs` (60 s by default) and the last `maxRemovedResults`
  (1,000) such jobs; a PostgreSQL broker answers from its completion record.
  After that (or after `Cancel`, `Obliterate`, a new job under the same custom
  ID, a broker restart) it answers `Job not found`. `GetState` reports
  `unknown` and `GetResult` no result for such a job; a client SHOULD send a
  `WaitJob` with `timeout: 0` before it reports a missing job.
- `GetJobs.asc=false` reverses the total createdAt/job-id ordering before
  applying `offset` and `limit`. A paginating client MUST send the same value
  on every page; omitting it preserves ascending order.
- In SQLite mode, `GetJobs` merges the authoritative runtime projection of
  accepted write-buffer jobs with persisted rows before stable pagination. A
  just-issued non-durable `PUSH` is therefore immediately visible without
  forcing a flush; `durable: true` still bypasses the application buffer.
- In PostgreSQL mode, `GetJobs` reads the broker's local projection of the
  authoritative database. The broker accepting a `PUSH`/`PUSHB` refreshes that
  projection before acknowledging the command. Other brokers converge through
  the durable outbox and `LISTEN` wakeups, with polling as the fallback, so an
  immediate cross-broker listing can briefly reflect the preceding projection.

#### Queue event stream

| Command                | Request                                  | Response                                                         |
| ---------------------- | ---------------------------------------- | ---------------------------------------------------------------- |
| `SubscribeEvents`      | `queue`, `eventTypes?`, `lastEventId?`   | `{}`                                                             |
| `UnsubscribeEvents`    | none                                     | `{}`                                                             |
| `SubscribeJobStream`   | `id`, `afterSeq?`                        | `{data: {subscribed: true, id, closed, state?, truncated}}`      |
| `UnsubscribeJobStream` | `id?`                                    | `{}`                                                             |
| `RelaySubscribe`       | `namespace`, `nodeId`, `afterSeq?`, `lagThreshold?` | `{data: {subscribed: true, namespace, nodeId}}`       |
| `RelayUnsubscribe`     | `namespace?`, `nodeId?`                  | `{}`                                                             |

One TCP connection can subscribe to one queue at a time. A new subscription
replaces the previous queue and filter; unsubscribe leaves the connection usable
for normal commands. `eventTypes` (optional, 1 to 32 event type names of 1 to
64 characters, e.g. `["stalled"]`) limits the stream to those types; without it
(absent or `null`) the connection receives every type. An invalid value is
refused and leaves the previous subscription in place. Names are not checked against the broker's own types, so a
type the broker never emits just never arrives (including `groups:paused` and `groups:resumed`, which carry `event.groupId` and are also forwarded on HTTP SSE `/events`, `/events/queues/:queue`, and WebSocket `/ws` with `groups:*`). A broker older than the filter
ignores the field and sends every type, so a client must still check
`event.eventType`.

Optional `lastEventId` (string, max `128` characters: `"0-0"`, `"<ts>-<seq>"`, or
`"$"`) replays missed queue events before live delivery. Omitting `lastEventId`
or passing `"$"` subscribes to live events only. For any other cursor, the server
buffers concurrent live arrivals while loading historical events from the queue's
bounded `QueueEventRing` (or PostgreSQL commit-ordered `bunqueue_events`), writes
the `SubscribeEvents` `{ok: true}` ACK frame strictly before flushing replayed
`{ type: "event", event }` frames, deduplicates buffered live events by `eventId`
and `(eventType, jobId, timestamp)`, and then attaches the live socket
subscription. Matching lifecycle events are server-initiated frames:

```text
{ type: "event", event: JobEvent }
```

They carry no `reqId`. A pipelined client MUST recognize this envelope (along
with `stream`, `streamEnd`, `relayMessage`, and `relayLag`) before request
correlation and MUST NOT resolve an in-flight command with it.

For `SubscribeJobStream`, the server always writes the `SubscribeJobStream` ACK
response frame before flushing replay `{ type: "stream", jobId, chunk }` and
terminal `{ type: "streamEnd", jobId, state, result?, error?, truncated? }`
frames; clients MUST still tolerate and deduplicate by `chunk.seq > lastSeenSeq`
across reconnects. Once `streamEnd` is delivered, the server detaches the
subscription automatically so clients do not need to send `UnsubscribeJobStream`.
See section 6.8 for `RelaySubscribe`, `RelayUnsubscribe`, `relayMessage`, and
`relayLag` wire contracts.

### 6.3 Consuming (the worker loop)

| Command            | Request                                                                                                              | Response                                                        |
| ------------------ | -------------------------------------------------------------------------------------------------------------------- | --------------------------------------------------------------- |
| `PULL`             | `queue`, `owner`, `timeout?` (long-poll ms), `lockTtl?`, `group?`, `minWaitMs?` (non-neg safe int), `minWaiting?` (non-neg safe int), `tags?` (string[]), `workerName?` (1..256 chars) | `{job, token}` (top-level, both `null`-ish when empty)          |
| `PULLB`            | `queue`, `count` (**1..1000**), `timeout?` (0..60000), `owner`, `lockTtl?`, `group?`, `minWaitMs?`, `minWaiting?`, `tags?` (string[]), `workerName?` (1..256 chars) | `{jobs: [], tokens: []}`                                        |
| `ACK`              | `id`, `token`, `result?`, `removeOnComplete?` (`KeepJobsPolicy`)                     | `{}` or `{data: {applied: false, reason: "already-finalized"}}` |
| `ACKB`             | `ids: []`, `tokens: []`, `results?`, `removeOnCompletes?: (KeepJobsPolicy \| null)[]` | `{}` or `{data: {ignoredIds, ignoredIndices}}`                  |
| `FAIL`             | `id`, `token`, `error`, `stack?: string[]`, `unrecoverable?: bool`, `removeOnFail?` (`KeepJobsPolicy`), `retryDelay?: number` (`>= 0` finite ms) | `{}` or `{data: {applied: false, reason: "already-finalized"}}` |
| `Heartbeat`        | `id` (= workerId), `activeJobs?`, `processed?`, `failed?`                            | `{data: {ok: true}}`                                            |
| `JobHeartbeat`     | `id`, `token?`, `duration?`                                                          | `{data: {ok: true}}` (renews single job lock; `0` = ping only)  |
| `JobHeartbeatB`    | `ids: []`, `tokens: []`                                                              | `{data: {ok, count, stale?}}` (`stale` omitted when empty)      |
| `RegisterWorker`   | `workerId`, `name` (trimmed, 1..256 chars), `queues: []`, `concurrency`, `hostname`, `pid`, `startedAt` | `{data: {...}}`                                                 |
| `UnregisterWorker` | `workerId`                                                                           | `{data: {removed: true}}`                                       |
| `ExtendLock`       | `id`, `token?`, `duration`                                                           | `{}`                                                            |
| `ExtendLocks`      | `ids: []`, `tokens: []`, `durations: []`                                             | `{count}` (top-level)                                           |
| `Progress`         | `id`, `progress` (0..100 by client convention; not server-enforced), `message?`      | `{}` (job MUST be active)                                       |
| `UpdateResult`     | `id`, `result`, `token?`                                                             | `{applied: bool}` (top-level; lease-fenced active checkpoint)   |
| `AddLog`           | `id`, `message`, `level?` (default `info`)                                           | `{data: {added}}` (**wrapped**; read back via `GetLogs`)        |
| `ClearLogs`        | `id`, `keepLogs?`                                                                    | `{}`                                                            |
| `StreamChunk`      | `id`, `data`, `event?` (default `chunk`, not `done`), `token?`                       | `{data: {seq, event, timestamp}}` (active job; lease-fenced)    |
| `GetJobStream`     | `id`, `afterSeq?` (default `0`), `limit?` (`1..1024`)                                | `{data: {chunks, closed, state?, result?, error?, truncated}}`  |

Semantics a client MUST implement:

- **Lease model.** A pulled job carries a lock `token`. `ACK`/`FAIL` MUST
  send it back. Locks expire after `lockTtl` (default 30000 ms) unless
  renewed via `JobHeartbeatB`/`ExtendLock`; an expired lock re-queues the
  job (at-least-once delivery). When one or more IDs in `JobHeartbeatB` fail
  renewal (expired, reassigned, or invalid token), the broker includes
  `data.stale: string[]` in request order (omitting `stale` when every ID
  renews). Workers SHOULD partition batches by unique job ID, fence rejections
  by delivery generation, emit `lockRenewalFailed(jobIds)` at most once per
  lost delivery (ignoring local completion races and transient broker/transport
  errors), and fall back to per-ID `JobHeartbeat` probing if an older broker
  returns `count < ids.length` without `stale`.
- **`PULLB.count` MUST be clamped to 1..1000.** The server rejects larger
  counts; an unclamped worker with high concurrency wedges itself in a
  permanent error loop.
- `group`, when present, is
  `{concurrency?: positiveSafeInteger, limit?: {max: positiveSafeInteger,
duration: positiveSafeInteger}, batch?: {minSize: positiveSafeInteger, timeoutMs: nonNegSafeInteger}}`. Omission means unlimited group concurrency
  and no per-group rate window. These are broker defaults for every group, not
  client-local gates; stored group-specific overrides apply only when the
  corresponding default is present. On `PULLB`, `group.batch` (when `affinity` is
  omitted) enables broker-side non-blocking per-group batching: groups with fewer
  than `minSize` ready jobs are skipped without blocking other ready groups until
  they reach `minSize` or `timeoutMs` elapses since their oldest ready job.
- `minWaitMs` and `minWaiting`, when present, are optional non-negative safe
  integers (`0..Number.MAX_SAFE_INTEGER`, default `0`) that compose in `AND`.
  Clients SHOULD omit both fields when `0` or unset so older brokers keep
  working unchanged.
  - `minWaitMs`: a ready job is eligible only when `job.runAt <= now - minWaitMs`
    (`runAt` is creation time for immediate jobs, scheduled fire time for
    delayed/retried jobs, and promotion time for `Promote`/`MoveToWait`). On a
    long-poll `PULL`/`PULLB`, the broker sleeps cleanly until the earliest
    candidate matures (`job.runAt + minWaitMs`) or the timeout expires. In FIFO
    group queues, a young head job blocks later jobs in the same group so
    intra-group ordering is never broken.
  - `minWaiting`: the pull / batch claim proceeds only when the queue has at
    least `minWaiting` ready, non-expired jobs (`waiting + prioritized`,
    excluding `delayed`, `active`, and `waiting-children`). For `PULLB`,
    `minWaiting` gates the batch claim once at entry; `minWaitMs` applies to
    every candidate job claimed.
  - `tags`: optional array of up to `64` non-empty strings (`1..256` UTF-16 code
    units, no NUL `\0` characters) specifying worker capabilities. A job matches
    iff it carries every required tag (`job.tags @> pull.tags`, ALL
    containment). An empty array `[]` disables tag filtering (catch-all), and
    clients SHOULD omit `tags` on the wire when empty or unset so older brokers
    keep working unchanged. Composes in `AND` with `minWaitMs`, `minWaiting`
    (which counts only matching ready jobs), `group`, and weighted rate limits.
    In FIFO group queues, a non-matching head job blocks later jobs in the same
    group while matching groups proceed in round-robin. HTTP exposes the same
    predicate via `GET /queues/:queue/jobs?tags=a,b` (comma-split or repeated
    `tags` query params; use JSON `POST /queues/:queue/jobs/pull-batch` or TCP
    if a tag contains a comma) and `POST /queues/:queue/jobs/pull-batch`
    (`body.tags`).
  - Broker long-poll queues (`WaiterManager`) wake unfiltered (`immediate`)
    waiters before filtered (`deferred`) waiters and broadcast surplus wakeups
    to all parked `deferred` waiters so heterogeneous capability workers or
    overflow tiers never starve one another.
- `workerName` and `job.processedBy`:
  - `PULL` and `PULLB` accept an optional stateless `workerName` string
    (trimmed, non-empty, `1..256` UTF-16 code units, no NUL `\0` characters).
    Clients SHOULD omit `workerName` when unnamed so older brokers remain wire
    compatible. HTTP exposes the same field via
    `GET /queues/:queue/jobs?workerName=...` and
    `POST /queues/:queue/jobs/pull-batch` (`body.workerName`).
  - On the `active` transition, the broker resolves `job.processedBy` with
    precedence: explicit trimmed `workerName` -> else on locked pulls
    `workerManager.get(owner)?.name ?? owner` -> else omitted on anonymous
    lockless pulls. The resolved name is stamped onto `job.processedBy` (and
    recorded as `worker` on the active `JobTimelineEntry`), restored on aborted
    pre-delivery requeues, preserved across `completed` and `failed`/DLQ, and
    overwritten when a subsequent worker claims a retried or requeued job.
    Jobs that have never been claimed omit `processedBy`.
  - `RegisterWorker` trims `name` before storing the registration record.
- `FAIL` and explicit failure paths require the job to be **ACTIVE** (pulled,
  valid token). Likewise `Progress` and `StreamChunk` only work on active jobs:
  when `StreamChunk.token` is provided it MUST match the job's current live
  lease token, and when `token` is omitted the job MUST still be active with an
  unexpired lease (stale or expired leases are rejected with an invalid/expired
  lock token error).
- **Stack truncation direction.** The server persists the FIRST
  `stackTraceLimit` lines (default 10) of the `stack` array. A client MUST
  order the array so the exception message and throw site are within those
  first lines (JS/Go traces lead with the throw site; Python tracebacks
  end with it, so send the LAST lines, at most as many as the server keeps).
- `unrecoverable: true` skips remaining retries and dead-letters the job.
- A heartbeat interval of `0` (or negative/non-finite) at the SDK surface
  MUST disable heartbeats and never turn into a zero-delay loop.
- Worker registration is **per-connection server state**: after any
  reconnect the client MUST re-send `RegisterWorker`, or `skipIfNoWorker`
  schedulers silently stop firing (discussion #103 class). In PostgreSQL
  multi-broker mode, `Heartbeat` and `UnregisterWorker` are fenced by the
  server-derived broker and connection identities; another connection cannot
  mutate a registration merely by knowing its worker ID.
- Completion callbacks/events MUST be gated on the `ACK`/`FAIL` actually
  reaching the server. If the send fails, the lock expiry retries the job:
  claiming completion would be a lie.
- A broker timeout or retired cron generation can win while the processor is
  still returning. In that case `ACK`/`FAIL` succeeds with
  `{applied:false, reason:"already-finalized"}` and the client MUST suppress
  its local terminal event. `ACKB` reports the same condition positionally in
  `ignoredIndices`; clients MUST NOT infer it from `ignoredIds` because a batch
  may contain the same job ID more than once. Wrong/missing lease tokens and
  unrelated missing jobs remain errors.

### 6.4 Control

`Pause`/`Resume`/`IsPaused` (`{paused}` top-level), `Drain` (`{count}`),
`Clean` (`grace`, `limit`, `state` -> `{ids, count}`), `Obliterate` (`queue`, `force?: bool`, `count?: nonNegFinite`; `force: false` rejects while active jobs exist), `Cancel` (by
`id`), `Discard` (`id`, `token?`), `Promote`, `PromoteJobs` (`queue`, `count?` ->
`{count}`), `MoveToWait` (`id`, `token?`, `state?: 'completed' | 'failed'`, `fieldsToUpdate?`,
`resetAttemptsMade?: bool`, `resetAttemptsStarted?: bool`; = "retry job"),
`MoveToDelayed` (`id`, `delay`, `token?`, `fieldsToUpdate?`, `skipAttempt?: bool`),
`MoveToWaitingChildren` (`id`, `token?` -> `{data: {moved: true}}`),
`ChangePriority`, `ChangeDelay`, `Update` (job data), `UpdateParent` (`childId`,
`parentId`), `RemoveDeduplicationKey` (`queue`, `deduplicationId` ->
`{data: {count}}`), `RemoveJobDeduplicationKey` (`id` -> `{data: {removed}}`),
`SetStallConfig` (`queue`, `config` -> `{}`), `GetStallConfig` (`queue` ->
`{config}` top-level), `GetFailedChildrenValues` (`id` -> `{values}` top-level),
`GetIgnoredChildrenFailures` (`id` -> `{values}` top-level),
`RemoveChildDependency` (`id` -> `{removed}` top-level),
`RemoveUnprocessedChildren` (`id` -> `{}`). Note: `Queue.getVersion()` uses the
`Hello` handshake (`{server, version}`) in TCP mode rather than a separate command.

`MoveToWait`, `MoveToDelayed`, `MoveToWaitingChildren`, `ChangeDelay`, and
`Discard` accept `token?: string`. When the target is active and has a broker
lease, the exact current token is required; unlocked jobs retain the
administrative form. Worker processor Job objects bind that token automatically
for the tokenless public `retry()`, `changeDelay(delay)`, and synchronous
`discard()` methods. Both `MoveToDelayed` and `MoveToWait` accept an optional
plain-object `fieldsToUpdate` (rejecting `__proto__`, `constructor`, and
`prototype`, and applying whitelisted fields such as `data`, `progress`,
`progressMessage`, `deferredFailure`, and `opts` overrides `priority`, `delay`,
`maxAttempts`/`attempts`, `backoff`). On `MoveToDelayed`, `skipAttempt?: boolean`
controls whether attempts are preserved or incremented (`false` increments). On
`MoveToWait`, `state?: 'completed' | 'failed'` selects the required terminal
source state (setting `state: 'completed'` retries a completed job and rejects if
the job is `failed`), while `resetAttemptsMade?: boolean` and
`resetAttemptsStarted?: boolean` control attempt counter resets on retry. For a
failed job, PostgreSQL `MoveToWait` executes the durable DLQ retry transaction;
memory/SQLite retains the existing synchronous retry path.

`Cancel` removes a pending job (`waiting`, `prioritized`, `delayed`,
`waiting-children`) or a completed one: its data and result are deleted, and
only a payload-free completion proof stays so dependents keep resolving (the
state `removeOnComplete` leaves). It never removes an active or a failed job.
When nothing was removed, `error` is `Job not found or cannot be cancelled` for a
job that does not exist (match "not found" to treat the removal as idempotent)
and `Job cannot be cancelled: not in queue (current state: <state>)` for an
existing job in a refusing state; clients SHOULD raise for the latter. The refusal
never says "not found", and its "not in queue" keeps bunqueue-mcp 2.9.13 and
earlier reporting it as a negative outcome. Brokers before this rule (2.9.13 and
earlier) answered the first text for every refusal, an active, a failed or a
completed job included: a client that must not take a refused job for a removed
one reads `GetState` after that text and treats only `unknown` as missing, as the
TypeScript client does (`src/client/jobRemoval.ts`).

#### Job groups

Group getters, controls, discovery, metadata, deletion, and repair commands require `queue`
(and a normalized `groupId` where noted):

| Command                        | Additional request fields                 | Response (`data` wrapped unless noted)                       |
| ------------------------------ | ----------------------------------------- | ------------------------------------------------------------ |
| `GetGroupJobsCount`            | `groupId`                                 | `{count}`                                                    |
| `GetGroupsJobsCount`           | `maxCount?`                               | `{count}`                                                    |
| `GetGroupActiveCount`          | `groupId`                                 | `{count}`                                                    |
| `SetGroupRateLimit`            | `groupId`, `max`, `duration`              | none                                                         |
| `GetGroupRateLimit`            | `groupId`                                 | `{limit: {max, duration} \| null}`                           |
| `RemoveGroupRateLimit`         | `groupId`                                 | `{removed: 0 \| 1}`                                          |
| `GetGroupRateLimitTtl`         | `groupId`, `maxJobs?`                     | `{ttl}`                                                      |
| `SetGroupConcurrency`          | `groupId`, `concurrency`, `ttlSeconds?`   | none                                                         |
| `GetGroupConcurrency`          | `groupId`                                 | `{concurrency: number \| null}`                              |
| `RemoveGroupConcurrency`       | `groupId`                                 | `{removed: 0 \| 1}`                                          |
| `PauseGroup`                   | `groupId`                                 | `{changed: boolean}` (emits `groups:paused` when `true`)     |
| `ResumeGroup`                  | `groupId`                                 | `{changed: boolean}` (emits `groups:resumed` when `true`)    |
| `IsGroupPaused`                | `groupId`                                 | `{paused: boolean}`                                          |
| `RateLimitGroup`               | `groupId`, `duration`                     | none                                                         |
| `GetGroups`                    | `start?`, `end?`                          | `{groups: {id, status}[]}`                                   |
| `GetGroupsByStatus`            | `status`, `start?`, `end?`                | `{groups: {id, count}[]}`                                    |
| `GetGroupsCount`               | -                                         | `{count}`                                                    |
| `GetGroupsCountByStatus`       | -                                         | `{counts: {limited, maxed, paused, waiting}}`                |
| `GetGroupStatus`               | `groupId`                                 | `{status: GroupStatus \| null}`                              |
| `GetGroupJobs`                 | `groupId`, `start?`, `end?`               | `{jobs: []}` (**top-level**)                                 |
| `GetCountsPerPriorityForGroup` | `groupId`, `priorities?: number[]`        | `{counts: Record<string, number>}`                           |
| `DeleteGroup`                  | `groupId`                                 | none                                                         |
| `DeleteGroups`                 | -                                         | none                                                         |
| `GetGroupMeta`                 | `groupId`                                 | `{meta: {concurrency?, limit?}}`                             |
| `RemoveGroupMeta`              | `groupId`                                 | `{removed: 0 \| 1}`                                          |
| `RemoveOrphanedJobs`           | `count?`, `limit?`                        | `{removed: number}`                                          |
| `RepairMaxedGroup`             | `groupId`, `concurrency?`                 | none                                                         |
| `RepairStalledKey`             | -                                         | none                                                         |

`max`, `duration`, and `concurrency` are positive safe integers. Group depth
counts waiting, prioritized, and delayed grouped jobs, excluding active jobs.
The scheduler serves ungrouped work first, then ascending priority within each
group with FIFO ties, and round-robin across groups. `PauseGroup` blocks only
new claims for that group. `RateLimitGroup` installs an immediately effective
manual deadline independent of a Worker group default. PostgreSQL makes
rotation, capacity, pause, and manual deadlines database-authoritative across
brokers.

### 6.5 DLQ

`Dlq` (`queue`, `count?`, `filter?` → `{jobs, entries}` top-level),
`GetDlqStats` (`queue` → `{data: {stats}}`), `RetryDlq` (`queue`, `jobId?`,
`count?`, `filter?` → `{count}`), `PurgeDlq` (`queue` → `{count}`),
`RemoveDlqJob` (`queue`, `jobId` → `{data: {removed: boolean}}`),
`RetryCompleted` (`queue`, `id?`, `count?`, `timestamp?` → `{count}`),
`SetDlqConfig` (`queue`, `config` → `{}`), `GetDlqConfig` (`queue` → `{config}`
top-level).
"Retry a failed job" is `MoveToWait`; `RetryDlq` re-queues dead-lettered
entries.

### 6.6 Schedulers (cron)

| Command      | Request                                                                                                                                                                                                                                                                               | Response                                       |
| ------------ | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ---------------------------------------------- |
| `Cron`       | `name`, `jobName?`, `queue`, `data`, `schedule?` (cron pattern), `repeatEvery?` (ms), `timezone?`, `immediately?`, **`maxLimit?`**, `uniqueKey?`, `dedup?` (`{ttl?, extend?, replace?, keepLastIfActive?, reschedule?}`), `skipIfNoWorker?`, `skipMissedOnRestart?`, `preventOverlap?`, `priority?`, `jobOptions?`, `startDate?`, `endDate?`, `schedulerKey?` | `{cron}` (authoritative normalized definition) |
| `CronGet`    | `name`                                                                                                                                                                                                                                                                                | `{cron}` (top-level; not-found -> error)       |
| `CronList`   | -                                                                                                                                                                                                                                                                                     | `{crons: []}`                                  |
| `CronDelete` | `name`                                                                                                                                                                                                                                                                                | `{}`                                           |

- An SDK "limit" option MUST map to wire **`maxLimit`** (#111). `maxLimit`
  `<= 0` means unlimited.
- `repeatEvery`, when supplied, MUST be a positive safe integer in milliseconds and is
  rejected before mutation otherwise. At least one timing field is required;
  for compatibility, `schedule` wins when both valid fields are present.
- `name` identifies the globally registered schedule. `jobName` is the
  first-class name assigned to jobs spawned by that schedule; legacy peers may
  omit it and use the bounded legacy payload-envelope fallback.
- `jobOptions` accepts only the `CronJobOptions` subset (`maxAttempts`,
  `backoff`, `timeout`, `delay`, `stallTimeout`, `removeOnComplete`,
  `removeOnFail`); anything else there is silently ignored by the server,
  so clients MUST map their names into it.
- `startDate` and `endDate` (optional finite epoch ms timestamps) bound the
  scheduler's active firing window (`nextRun` becomes `0` once past `endDate`);
  `schedulerKey` (optional string) attaches caller-defined scheduler metadata;
  `dedup` supports the full `{ttl?, extend?, replace?, keepLastIfActive?, reschedule?}`
  policy for spawned jobs. `Cron`, `CronGet`, and `CronList` echo `startDate`,
  `endDate`, and `schedulerKey` on the returned `cron` object when set.
- A scheduler that reaches `maxLimit` is **removed** from the scheduler map:
  a subsequent `CronGet`/`CronDelete` answers "not found". Cleanup code must
  tolerate that.

### 6.7 Webhooks, rate limits, monitoring

- `AddWebhook` (`url`, `events`, `queue?`, `secret?`) →
  **`{data: {webhookId, url, events, queue, createdAt}}`**. Prohibited literal
  hostnames/IPs are rejected at registration; DNS resolution and redirect
  destinations are not checked as an egress policy. Use trusted registrations
  and network egress controls. Event names look like
  `job.completed`.
- `RemoveWebhook` takes **`webhookId`**; `SetWebhookEnabled` takes **`id`**.
  Yes, they differ; both are normative.
- `ListWebhooks` → `{data: {webhooks, stats}}`.
- `RateLimit` takes `queue`, **`limit`**, and two optional fields (both since
  server 2.8.35): **`duration`** (window in ms the limit applies to, default
  1000 = `limit` per second) and **`ttl`** (auto-expiry in ms: the broker
  clears the limit itself after this long, lazily on the next pull or limit
  read). Non-finite or non-positive values degrade to the defaults (1s
  window, permanent) instead of failing the command. Older servers ignore
  both fields. `RateLimitClear` clears the limit.
  `SetConcurrency`/`ClearConcurrency` use `limit` (`SetConcurrency` also accepts optional `ttlSeconds`, a positive finite number).
  `GetQueueLimits` (`queue`, `maxJobs?`) → `{data: {limits}}`.
- `ListWorkers` → `{data: {workers}}`; `Stats` → `{stats}`; legacy broker-wide
  `Metrics` → `{metrics}`. Queue-scoped
  `Metrics(queue,type,start,end)` → `{data:{meta,data,count}}`,
  `TrimEvents(queue,maxLength)` → `{data:{removed}}`, and
  `PublishEvent(queue,eventName,payload,maxEvents?)` → `{data:{published:true}}`.
  `ListQueues` → `{queues}`
  (names as strings); `Ping` → `{data: {pong, time}}`; `Prometheus` →
  `{data: {metrics}}` (Prometheus text exposition format); `CompactMemory` →
  `{}`.
- `StorageStatus` → `{data:{diskFull,error,since}}`. A SQLite disk-full status
  keeps its actionable error string. Other storage failures set `diskFull:false`
  and expose only `Internal server error`; SQLSTATE, constraint, host, driver,
  and connection diagnostics are never part of a protocol response. The same
  projection applies to health/readiness and dashboard payloads.
- Dashboard snapshots (read-only aggregations, all wrapped in `data`):
  `DashboardOverview` → `{data: {stats, throughput, latency, memory, collections, workers, crons, storage, cluster?, timestamp}}`
  (`cluster` is present only in PostgreSQL mode: `{mode: "postgres", namespace, brokerId, staleThresholdMs, nodes: [{brokerId, startedAt, heartbeatAt, uptimeMs, heartbeatAgeMs, status, activeLeases, workers, isSelf}]}` with `status: "online" | "stale"`);
  `DashboardQueues` → `{data: {queues, timestamp}}`;
  `DashboardQueue` (`queue`, `includeJobs?`, `jobsLimit?`) →
  `{data: {name, counts, paused, priorityCounts, dlqPreview, jobs?, timestamp}}`.

### 6.8 Relay (topic pub/sub)

19 commands (17 RPC commands defined in `src/domain/types/commands/relay.ts`
plus 2 transport subscription commands `RelaySubscribe`/`RelayUnsubscribe` in
`src/domain/types/commands/protocol.ts`) back the native topic pub/sub broker:

| Command                   | Request fields                                                            | Response (`data` wrapped unless noted)                                      |
| ------------------------- | ------------------------------------------------------------------------- | --------------------------------------------------------------------------- |
| `RelayRegisterNode`       | `namespace`, `nodeId`, `info?` (`{name?, host?, pid?, version?}`), `leaseDurationMs`, `inboxMaxLength` | `{data: RelayNodeState}` (`id`, `info`, `registeredAt`, `leaseUntil`, `lastHeartbeat?`, `backlog`, `dropped`, `subscriptions`) |
| `RelayHeartbeat`          | `namespace`, `nodeId`, `leaseDurationMs`                                  | `{data: {backlog, dropped, leaseUntil}}`                                    |
| `RelayUnregisterNode`     | `namespace`, `nodeId`                                                     | `{data: {removed: bool}}`                                                   |
| `RelaySweepNodes`         | `namespace`                                                               | `{data: {swept: string[]}}`                                                 |
| `RelayAddSubscription`    | `namespace`, `nodeId`, `endpointId`, `pattern`                            | `{data: {retained: {mid, ts, data} \| null}}`                               |
| `RelayRemoveSubscription` | `namespace`, `nodeId`, `endpointId`, `pattern?`                           | `{data: {removed: number}}`                                                 |
| `RelayPublish`            | `namespace`, `topic`, `data` (string), `retainMs?` (`0`), `maxSize?` (`524288`) | `{data: {mid, nodes, endpoints}}`                                     |
| `RelayReadInbox`          | `namespace`, `nodeId`, `afterSeq?`, `limit?`                              | `{data: {entries: [{seq, mid, topic, data, ts, endpointIds}]}}`             |
| `RelayAck`                | `namespace`, `nodeId`, `upToSeq`                                          | `{data: {acked: number}}`                                                   |
| `RelayDeleteRetained`     | `namespace`, `topic`                                                      | `{data: {deleted: bool}}`                                                   |
| `RelayGetCounts`          | `namespace`                                                               | `{data: {nodes, subscriptions, patterns, retained}}`                        |
| `RelayGetNodes`           | `namespace`, `start?`, `end?`                                             | `{data: {nodes: RelayNodeState[]}}`                                         |
| `RelayGetSubscriptions`   | `namespace`, `filter?` (`{nodeId}` or `{pattern}`), `start?`, `end?`      | `{data: {subscriptions: [{nodeId, endpointId, pattern}]}}`                  |
| `RelayGetPatterns`        | `namespace`, `start?`, `end?`                                             | `{data: {patterns: [{pattern, subscriptions}]}}`                            |
| `RelayGetRetained`        | `namespace`, `start?`, `end?`                                             | `{data: {retained: [{topic, mid, ts, expiresAt, data}]}}`                   |
| `RelayGetNamespaces`      | none                                                                      | `{data: {namespaces: string[]}}`                                            |
| `RelayGetNodeConnections` | `namespace`, `nodeId`                                                     | `{data: {connections: [{address, age, idle}]}}`                             |
| `RelaySubscribe`          | `namespace`, `nodeId`, `afterSeq?` (`0`), `lagThreshold?` (`5000`)        | `{data: {subscribed: true, namespace, nodeId}}`                             |
| `RelayUnsubscribe`        | `namespace?`, `nodeId?`                                                   | `{}` (bare ok; omitting either detaches all Relay streams on this socket)   |

Relay error wire format (`src/infrastructure/server/tcp/relaySubscriptions.ts`):
when a Relay RPC or subscription command fails with a domain `RelayError`, the
error response includes a numeric `relayErrorCode` field alongside `error`:

```jsonc
{ "ok": false, "reqId": "any-string", "error": "Relay node not registered (-3): ...", "relayErrorCode": -3 }
```

| `relayErrorCode` | Enum member (`RelayErrorCode`) | Meaning                                                     |
| ---------------- | ------------------------------ | ----------------------------------------------------------- |
| `-1`             | `InvalidTopic`                 | Concrete topic is malformed or contains wildcard characters |
| `-2`             | `InvalidPattern`               | Subscription pattern violates `*` / trailing `>` grammar    |
| `-3`             | `NodeNotRegistered`            | Target `(namespace, nodeId)` is absent or expired           |
| `-4`             | `DataTooLarge`                 | UTF-8 byte length of `data` exceeds `maxSize`               |
| `-5`             | `InvalidId`                    | Malformed `namespace`, `nodeId`, or `endpointId`            |
| `-6`             | `IncompatibleLayout`           | Incompatible relay storage schema layout                    |

Live Relay streaming (`RelaySubscribe`): a single TCP socket may hold at most
**64** active `(namespace, nodeId)` Relay subscriptions (`MAX_RELAY_SUBS_PER_CONNECTION`).
Re-subscribing to the same `(namespace, nodeId)` replaces the prior stream. The
server always writes the `RelaySubscribe` `{ok: true, data: {subscribed: true, namespace, nodeId}}`
ACK frame strictly **before** flushing initial inbox entries (`seq > afterSeq`)
and live arrivals as unsolicited server-initiated frames (carrying no `reqId`):

```jsonc
// Unsolicited inbox delivery frame
{
  "type": "relayMessage",
  "namespace": "default",
  "nodeId": "node-1",
  "seq": 42,
  "endpointIds": ["ep-1"],
  "message": { "topic": "orders.created", "data": "{\"id\":1}", "mid": "...", "ts": 1710000000000, "retained": false },
  "backlog": 1,
  "dropped": 0,
  "lagging": false
}

// Unsolicited inbox lag notification frame
{
  "type": "relayLag",
  "namespace": "default",
  "nodeId": "node-1",
  "backlog": 5000,
  "dropped": 12,
  "threshold": 5000
}
```

### 6.9 Response wrapping summary

Wrapped in `data`: `GetLogs → data.logs/count`, `AddLog → data.added`,
`ListWorkers → data.workers`, `GetChildrenValues → data.values`,
`AddWebhook → data.webhookId`, `ListWebhooks → data.webhooks`,
`Ping → data.pong`, `Heartbeat`/`JobHeartbeat` → `data.ok`,
`JobHeartbeatB → data.ok/count/stale?`, `RegisterWorker → data`,
`UnregisterWorker`/`RemoveDlqJob`/`RemoveJobDeduplicationKey` → `data.removed`,
`GetDlqStats → data.stats`, `GetQueueLimits → data.limits`,
`GetDeduplicationJobId → data.jobId`, `RemoveDeduplicationKey → data.count`,
`MoveToWaitingChildren → data.moved`, `PublishEvent → data.published`,
`Prometheus → data.metrics`, `StorageStatus → data`,
`DashboardOverview`/`DashboardQueues`/`DashboardQueue` → `data`, every job-group
getter/control result listed in section 6.4, all 17 Relay RPC commands in section
6.8, and `RelaySubscribe` (`data.subscribed/namespace/nodeId`).

Top-level: `IsPaused → paused`, `CronGet → cron`, `CronList → crons`,
`GetProgress → progress/message`, `PULL → job+token`, `PULLB → jobs+tokens`,
`PUSH → id`, `PUSHB → ids`, `Count`/`Drain`/`RetryDlq`/`PurgeDlq`/`RetryCompleted`/`ExtendLocks`/`PromoteJobs`
→ `count`, `Clean → count+ids`, `Dlq → jobs+entries`, `Stats → stats`,
`GetJobCounts → counts`, `GetCountsPerPriority → queue+counts`,
`GetStallConfig`/`GetDlqConfig` → `config`,
`GetFailedChildrenValues`/`GetIgnoredChildrenFailures → values`,
`RemoveChildDependency → removed`, `GetGroupJobs → jobs`,
`UpdateResult → applied`.

There is no general rule; the wrapping above is historical and normative.

## 7. Flows (parent/child trees)

Current official clients create flows with one `PUSHF` request. They allocate
all IDs and validate the complete tree/chain/fan-in plan before transport, then
send:

```text
{ cmd: "PUSHF", jobs: [{ id, queue, input }, ...] }
```

Every `input` carries a top-level `name`, untouched user `data`, the ordinary
`PUSH` options, and fully resolved `parentId`, `childrenIds`, and `dependsOn`. The
broker revalidates unique IDs, limits, acyclicity, existing ownership, and
reciprocal edges before mutation. It returns
`{data: {jobs: Job[]}}` with one authoritative snapshot per input. With SQLite,
one immediate transaction commits all rows before in-memory publication. With
PostgreSQL, one database transaction admits the complete graph and publishes
its outbox events atomically. Without storage, visibility is still atomic but
intentionally not crash-durable.

Previously published clients may use the legacy children-first sequence:
`PUSH` children with a `pending` marker, `PUSH` a parent that already declares
their IDs, then `UpdateParent`. For a predeclared edge, `UpdateParent` only
back-patches the child and never reschedules an active or terminal parent.
SQLite updates the job/DLQ child snapshot and re-keys any failure outbox record
atomically. Adding a new edge is restricted to a queued parent. The legacy
multi-request sequence remains compatible but cannot provide `PUSHF`
all-or-nothing visibility.

## 8. TLS

With `TLS_CERT_FILE`/`TLS_KEY_FILE` the server speaks native TLS on the same
port. Clients MUST verify the server certificate by default (issue #109
class) and MAY offer CA-file pinning and an explicit opt-out. A client MUST
NOT silently accept unverified peers.

The server certificate can change while the server runs (`SIGHUP` reloads a
renewed pair): an established connection keeps the certificate it was opened
with, and a reconnect receives the current one. A client that pins a
certificate rather than a CA must expect a new certificate after a renewal.

## 9. Timeouts, reconnection, half-open links

- Clients SHOULD apply a per-command timeout (reference default 30 s;
  long-poll commands get the poll timeout plus headroom).
- A command timeout means the stream state is unknown: the client MUST tear
  the socket down rather than keep reading (half-open guard, issue #94
  class) and reconnect lazily on the next call, re-running `Auth` (and
  `RegisterWorker` for workers).
- The server enforces: `PULLB.timeout <= 60000`, `WaitJob.timeout <=
600000`, `PULLB.count <= 1000`. Clients MUST clamp rather than surface
  avoidable validation errors for values their API accepts.

## 10. Server limits and defaults (informative)

| Item                       | Value                                                                                                              |
| -------------------------- | ------------------------------------------------------------------------------------------------------------------ |
| Default attempts / backoff | 3 / 1000 ms                                                                                                        |
| Default lock TTL           | 30000 ms                                                                                                           |
| `stackTraceLimit` default  | 10 (first N lines kept)                                                                                            |
| SQLite write buffer flush  | ~10 ms (SQLite jobs pushed non-`durable` can be lost in a crash within this window; PostgreSQL has no such buffer) |
| Frame cap                  | 64 MiB                                                                                                             |
| Max `PULLB` count          | 1000                                                                                                               |
| Max long-poll / WaitJob    | 60 s / 600 s                                                                                                       |

## 11. Conformance

The machine-checkable version of this document is the conformance suite in
[`sdk/conformance/`](../sdk/conformance/). A client is **conformant** when
its driver passes every check against a real server. The suite is the
gatekeeper for calling a client "official": reference SDKs (TypeScript,
Python, Go, Rust) are kept green in CI-style runs before every
release.

## 12. Versioning

- The protocol version is a single integer advertised by `Hello`
  (currently **3**). Additive changes (new commands, new optional fields)
  do not bump it; breaking changes to framing, envelope, or existing field
  semantics do.
- This document is versioned with the repository; changes to the wire MUST
  update it in the same change-set (see `CLAUDE.md` docs rule).
