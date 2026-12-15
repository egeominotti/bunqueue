# Native Relay (Topic Pub/Sub)

> **Category:** Messaging & Pub/Sub · **Source:** `src/domain/types/relay.ts`, `src/domain/relay/` (`topicMatcher.ts`, `relayStore.ts`, `relayStoreAdmin.ts`), `src/application/relayManager.ts`, `src/application/queue-manager/relay.ts`, `src/application/postgres-queue-manager/relay.ts`, `src/infrastructure/persistence/sqlite/` (`relay.ts`, `relayStore.ts`), `src/infrastructure/persistence/postgres/` (`relaySchema.ts`, `relaySchemaFingerprint.ts`, `relay.ts`, `relayPublishSql.ts`, `relayAdmin.ts`, `relayMaintenance.ts`, `relayHub.ts`), `src/domain/types/commands/relay.ts`, `src/infrastructure/server/handlers/relay.ts`, `src/infrastructure/server/handler-routes/relay.ts`, `src/infrastructure/server/tcp/relaySubscriptions.ts`, `src/client/relay/` (`index.ts`, `relay.ts`, `runtime.ts`, `dispatch.ts`, `transport.ts`, `embeddedTransport.ts`, `tcpTransport.ts`, `tcpStream.ts`)

## Purpose & Scope

Provides a native, namespace-partitioned topic pub/sub broker (`Relay`) built directly into bunqueue across in-memory, embedded SQLite WAL (`SCHEMA_VERSION = 41`), TCP server, and active-active PostgreSQL 17-19 HA (`POSTGRES_SCHEMA_VERSION = 31`). Supports wildcard subscriptions (`*` and trailing `>`), TTL-bounded retained messages, bounded per-node durable inboxes with exact overflow drop accounting, lease-based liveness and sweep, automatic client recovery, and zero-lock-contention isolation from core queue shards.

Delegated: TCP framing and socket write queues ([TCP Protocol](./tcp-protocol.md)), SQLite database lifecycle ([Persistence](./persistence.md)), PostgreSQL connection pooling and transaction retries ([PostgreSQL 17-19 Multi-Broker](./postgres-multibroker.md)).

## Architecture & Lock Isolation

```
Relay Client (embedded or TCP)
  ├── RelayRuntime (register, heartbeat, sweep, recovery, coalesced ACK)
  ├── RelayEndpointRegistry (retained-before-live ordering, mid dedup)
  └── EmbeddedRelayTransport / TcpRelayTransport + TcpRelayStream
        │
        ├── In-memory / SQLite WAL:
        │     QueueManager -> RelayManager -> RelayStore (independent of shards[N])
        │                                  -> SqliteRelay (4 relay_* tables, v41)
        │
        └── PostgreSQL 17-19 HA:
              PostgresQueueManager -> postgres/relay*.ts (transactional SQL, v31)
                                   -> PostgresRelayHub (LISTEN bunqueue_relay_events + 250 ms fallback poll)
```

- **Zero queue shard lock contention:** `RelayManager` owns its own in-memory `RelayStore` (`Map<namespace, RelayNamespaceBucket>`) and local listener maps completely outside `shards[N]` and `processingShards[N]`. Relay publishes, heartbeats, and sweeps never acquire queue `shardLocks` or `processingLocks`.
- **Portable client:** `src/domain/types/relay.ts`, `src/domain/relay/`, and `src/client/relay/` contain zero `bun:*` or DOM globals so the same implementation powers `bunqueue/client` and cross-runtime `bunqueue-client`.

## Topic & Pattern Grammar (`src/domain/relay/topicMatcher.ts`)

| Rule | Limit / Behavior |
| --- | --- |
| Identifiers (`namespace`, `nodeId`, `name`, `endpointId`) | Non-empty trimmed string, max `256` chars (`MAX_RELAY_ID_LENGTH`), no control chars (`RelayErrorCode.InvalidId = -5`) |
| Topic / pattern length & segments | Non-empty, max `1024` UTF-8 bytes (`MAX_RELAY_TOPIC_BYTES`), max `128` dot-separated segments (`MAX_RELAY_TOPIC_SEGMENTS`), no leading/trailing `.`, no empty segments, no whitespace or control chars |
| Concrete topics (`publish`, `deleteRetained`) | Must not contain `*` or `>` (`RelayErrorCode.InvalidTopic = -1`) |
| Wildcard patterns (`subscribe`) | `*` matches exactly 1 non-empty segment; trailing `>` matches 1 or more trailing segments (`a.>` matches `a.b` and `a.b.c`, NOT `a`). Wildcards must occupy a full segment and `>` is permitted only as the final segment (`RelayErrorCode.InvalidPattern = -2`) |
| Ordering & slicing | Deterministic ASCII code-unit ordering (`compareAscii`, matching SQLite `BINARY` and PostgreSQL `COLLATE "C"`) and Redis-style inclusive `[start, end]` slicing (`end = -1` to end) |

## Public Interface & Defaults (`src/client/relay/`, `src/domain/types/relay.ts`)

### `Relay<C>`

- **Constructor (`new Relay(opts?: RelayOptions<C>)`):** resolves defaults via `resolveRelayDefaults(opts)` (`RangeError` if `lagThreshold > inboxMaxLength`), rejects legacy top-level TCP options (`host`/`port`/`token`/`tls` outside `connection`), registers the node, attaches the live inbox stream, and starts unref'd heartbeat and sweep timers.
- **Events (`RelayEventMap`):** `error(err)`, `recovered()`, `swept(nodeIds: string[])`, `lag(info: RelayLagInfo)`.
- **Data plane:**
  - `waitUntilReady(): Promise<void>`
  - `publish<T>(topic: string, data: T, opts?: RelayPublishOpts): Promise<RelayPublishResult>` (`opts.retain` = TTL in ms, `0` disables retention; JSON-serialized payload validated against `maxMessageSize` throwing `RelayErrorCode.DataTooLarge = -4`; returns `{ mid, nodes, endpoints }`)
  - `subscribe<T>(pattern: string, listener: RelayListener<T>): Promise<RelaySubscription>` (returns `{ pattern, unsubscribe() }`; exact-topic patterns deliver unexpired retained message strictly before live arrivals with `retained: true` and deduplicate by `mid`)
  - `deleteRetained(topic: string): Promise<boolean>` (`true` iff an unexpired retained entry existed)
- **Admin & inspection:** `getCounts()`, `getNodes(start = 0, end = -1)`, `getSubscriptions(filter?, start = 0, end = -1)`, `getPatterns(start = 0, end = -1)`, `getRetained(start = 0, end = -1)`, `getNodeConnections(nodeId = this.nodeId)`, `getNamespaces()`, `disconnect()`, `close()`.

### Defaults & Error Codes

| Constant / Option | Default | Notes |
| --- | --- | --- |
| `DEFAULT_RELAY_NAMESPACE` (`namespace`) | `'default'` | Isolates nodes, subscriptions, retained topics, and inboxes |
| `DEFAULT_RELAY_LEASE_DURATION_MS` (`leaseDuration`) | `30_000` ms | Node lease duration renewed on each heartbeat |
| `heartbeatInterval` | `Math.max(1, Math.floor(leaseDuration / 3))` (`10_000` ms) | Periodic lease renewal + backlog/drop lag check |
| `sweepInterval` | `leaseDuration` (`30_000` ms) | Periodic expired node & retained-entry sweep |
| `DEFAULT_RELAY_MAX_MESSAGE_SIZE` (`maxMessageSize`) | `524_288` bytes (512 KiB) | Enforced on UTF-8 byte length of serialized payload |
| `DEFAULT_RELAY_INBOX_MAX_LENGTH` (`inboxMaxLength`) | `10_000` entries | Bounded per-node inbox; oldest entries trimmed with exact `dropped` count |
| `lagThreshold` | `Math.floor(inboxMaxLength / 2)` (`5_000`) | Triggers `lag` event when `backlog >= lagThreshold` or `dropped` advances |
| `DEFAULT_RELAY_BLOCK_TIMEOUT_MS` (`blockTimeout`) | `5_000` ms | Block timeout default for relay consumers |

`RelayErrorCode` (`RelayError.code`): `InvalidTopic = -1`, `InvalidPattern = -2`, `NodeNotRegistered = -3`, `DataTooLarge = -4`, `InvalidId = -5`, `IncompatibleLayout = -6`. Over TCP, `ErrorResponse` includes `relayErrorCode` and `reconstructRelayError()` rehydrates `RelayError` with the exact numeric code.

## Persistence & Multi-Broker HA

- **SQLite (`SCHEMA_VERSION = 41`, `src/infrastructure/persistence/sqlite/relay.ts`, `relayStore.ts`):** adds `relay_nodes`, `relay_subscriptions`, `relay_retained`, and `relay_inbox` plus 4 secondary indexes (`idx_relay_nodes_lease`, `idx_relay_nodes_registered`, `idx_relay_subscriptions_pattern`, `idx_relay_retained_expires`). `SqliteRelayStore` lazily prepares all 18 statements and caches the 4 transaction closures once per database handle. `RelayManager` hydrates full state via `loadRelaySnapshot()` at startup; publishes commit retained updates, inbox inserts, overflow trims, and node cursor updates in one cached SQLite transaction (`persistRelayPublish`).
- **PostgreSQL 17-19 (`POSTGRES_SCHEMA_VERSION = 31`, `src/infrastructure/persistence/postgres/relay*.ts`):**
  - Adds sequence `bunqueue_relay_mid_seq` (`BIGINT CACHE 1`) and 4 tenant-partitioned tables (`bunqueue_relay_nodes`, `bunqueue_relay_subscriptions`, `bunqueue_relay_retained`, `bunqueue_relay_inbox`) verified at boot by `hasCurrentPostgresRelaySchema` (`relaySchemaFingerprint.ts`).
  - `publishPostgresRelay` locks target nodes in `ORDER BY node_id COLLATE "C" ASC FOR UPDATE` order (deadlock-free), then executes a single O(1) set-based CTE (`executePostgresRelayBulkPublish` in `relayPublishSql.ts`) regardless of fanout width: bulk-inserts inbox rows via `unnest`, skips overflow trimming while `t.seq <= t.max_len`, runs a materialized backward index-only `LATERAL` `OFFSET (t.max_len - 1)` trim with `ctid` `Tid Scan` deletion when `t.seq > t.max_len`, updates `next_seq` and `dropped` atomically, and emits `pg_notify('bunqueue_relay_events', payload)` (`POSTGRES_RELAY_CHANNEL`; switches to `{ broadcast: true }` above `200` nodes or `7,500` UTF-8 bytes) in the same round-trip.
  - `PostgresRelayHub` (`relayHub.ts`) arms `LISTEN bunqueue_relay_events` strictly **before** running the initial inbox drain so zero cross-broker publishes are missed, drains in `500`-row batches (`DRAIN_BATCH_LIMIT = 500`), and runs a `250 ms` fallback poll (`FALLBACK_POLL_MS = 250`) to recover from missed notifications or transient reads.

## Wire Protocol (19 TCP Commands)

- **17 RPC commands (`src/domain/types/commands/relay.ts`):** `RelayRegisterNode`, `RelayHeartbeat`, `RelayUnregisterNode`, `RelaySweepNodes`, `RelayAddSubscription`, `RelayRemoveSubscription`, `RelayPublish`, `RelayReadInbox`, `RelayAck`, `RelayDeleteRetained`, `RelayGetCounts`, `RelayGetNodes`, `RelayGetSubscriptions`, `RelayGetPatterns`, `RelayGetRetained`, `RelayGetNamespaces`, `RelayGetNodeConnections`.
- **2 streaming commands (`src/domain/types/commands/protocol.ts`, `tcp/relaySubscriptions.ts`):**
  - `RelaySubscribe`: attaches up to `64` live inbox streams per TCP socket (`MAX_RELAY_SUBS_PER_CONNECTION`), returning `{ ok: true, data: { subscribed: true, namespace, nodeId } }` strictly **before** emitting unsolicited `{ type: 'relayMessage', namespace, nodeId, seq, endpointIds, message, backlog, dropped, lagging }` and `{ type: 'relayLag', namespace, nodeId, backlog, dropped, threshold }` frames. Tracks socket address, connection age, and idle seconds for `RelayGetNodeConnections`.
  - `RelayUnsubscribe`: detaches one `(namespace, nodeId)` stream or all Relay streams on the socket.

## Client Delivery, Coalesced ACK & Recovery

- **Retained-before-live ordering (`dispatch.ts`):** `beginSubscribe` registers an endpoint with `readyForLive = false` before the broker call so any live message arriving concurrently buffers in `bufferedLive`; `finishSubscribe` invokes the listener with the retained message first (`retained: true`), drains `bufferedLive` skipping any frame matching `retained.mid`, then flips `readyForLive = true`.
- **Serialized dispatch & coalesced ACK (`runtime.ts`):** incoming messages chain sequentially on `deliveryChain` and advance `pendingAckSeq`; `scheduleAck()` flushes a single coalesced `RelayAck(upToSeq)` loop without overlapping in-flight ACKs.
- **Automatic recovery:** if `heartbeat`, `subscribe`, or `RelaySubscribe` reconnect receives `RelayErrorCode.NodeNotRegistered`, `RelayRuntime.recover()` single-flights node re-registration, replays all active endpoint subscriptions, re-attaches the live stream from `afterSeq = 0`, and emits `'recovered'`.

## Formal Verification (`RelayBroker.tla`)

Model-checked with TLA+/TLC across two model configurations and three injected invariant-breaking mutants:

| Configuration / Check | States generated | Distinct states | Max depth | Result |
| --- | --- | --- | --- | --- |
| Base 1 (`RelayBroker.tla`) | `5,638,470` | `641,136` | `27` | `0` errors |
| Base 2 MultiEp (`RelayBroker.tla`) | `409,434` | `56,810` | `19` | `0` errors |
| Mutant checks (`3/3` caught) | - | - | - | Caught `NoOrphanedStateAfterSweep`, `InboxBoundedAndDropExact`, `RetainedBeforeLiveExactOnly` |

## Related Docs

- [Architecture](../architecture.md), [Data Model](../data-model.md)
- [TCP Protocol](./tcp-protocol.md), [Persistence (SQLite)](./persistence.md), [PostgreSQL 17-19 Multi-Broker](./postgres-multibroker.md)
- [Client SDK: Queue](./client-queue-sdk.md), [Webhooks, Events & Job Logs](./webhooks-and-events.md)
