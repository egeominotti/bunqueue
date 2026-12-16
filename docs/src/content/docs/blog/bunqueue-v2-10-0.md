---
title: "bunqueue v2.10.0"
description: "Native Relay topic pub/sub, ConcurrencyPool, Job Groups admin, Observable checkpoints, worker TTL, OpenTelemetry, and PostgreSQL v30-v31 speedups."
head:
  - tag: meta
    attrs:
      property: og:image
      content: https://bunqueue.dev/og/blog/bunqueue-v2-10-0.png
  - tag: meta
    attrs:
      property: og:type
      content: article
  - tag: meta
    attrs:
      property: article:published_time
      content: "2026-12-16"
---

<div class="bq-wrap bq-hero">
  <span class="bq-eyebrow">blog · release</span>
  <h1 class="bq-hero-h1 bq-bench-h1">bunqueue <em>v2.10.0</em></h1>
  <p class="bq-hero-sub">Native <code>Relay</code> topic pub/sub across SQLite v41 and PostgreSQL v31 HA, shared <code>ConcurrencyPool</code> with water-filling fair-share (+110.0% PG 19.0 drain), 15 Job Groups admin APIs and non-blocking per-group batching, Observable incremental checkpoints, worker execution TTL, zero-dependency OpenTelemetry <code>Telemetry</code>, standalone <code>JobScheduler</code>, PostgreSQL v30 payload-free hot mutations, and Rust/Go SDK speedups.</p>
</div>

<p class="bq-release-byline"><img src="https://github.com/egeominotti.png?size=64" alt="" width="28" height="28" loading="lazy" /> <a class="bq-release-author" href="https://github.com/egeominotti">egeominotti</a></p>

bunqueue v2.10.0 ships 12 commits since v2.9.32 (paired with `bunqueue-client@0.3.0`), advancing SQLite to schema `v41`, PostgreSQL to schema `v31`, and the TCP wire protocol to `146` commands (`34` new commands) with zero runtime dependencies. Every schema migration, server-first TCP upgrade requirement, and observable behavior change is listed in [Before you upgrade](#before-you-upgrade).

#### To install bunqueue v2.10.0

```bash title="curl"
curl -fsSL https://bunqueue.dev/install.sh | sh -s -- --version 2.10.0
```

```powershell title="powershell"
$env:BUNQUEUE_VERSION="2.10.0"; irm https://bunqueue.dev/install.ps1 | iex
```

```bash title="bun"
bun add bunqueue@2.10.0
```

```bash title="npm"
npm install bunqueue@2.10.0
```

```bash title="docker"
TAG=2.10.0
docker run -p 6789:6789 -p 6790:6790 ghcr.io/egeominotti/bunqueue:$TAG
```

#### To upgrade bunqueue

```bash
bunqueue update
```

## Native `Relay` topic pub/sub, Job Groups admin, and `ConcurrencyPool`

### Durable wildcard pub/sub across Embedded, TCP, SQLite WAL, and PostgreSQL HA

`Relay` adds a lock-independent topic pub/sub broker (`new Relay(opts?)`) supporting dot-delimited topics (up to `1,024` UTF-8 bytes and `128` segments), `*` single-segment and trailing `>` multi-segment wildcards, TTL-bounded retained messages delivered strictly before live arrivals on exact-topic subscriptions (`mid` deduplicated), and bounded per-node durable inboxes (`inboxMaxLength` default `10,000`) with oldest-first drop accounting and `'lag'` events.

Node leases (`30,000 ms` default) renew automatically, expired nodes emit `'swept'`, transient `NodeNotRegistered` faults self-heal with `'recovered'`, and `Relay` exposes six admin inspection methods (`getCounts`, `getNodes`, `getSubscriptions`, `getPatterns`, `getRetained`, `getNodeConnections`) plus `getNamespaces` and `deleteRetained`. Persistence is backed by SQLite schema `v41` and PostgreSQL schema `v31` (`PostgresRelayHub` `LISTEN bunqueue_relay_events` with `250 ms` fallback poll) and verified by TLA+/TLC (`RelayBroker.tla`: `5,638,470` + `409,434` generated states, `0` errors, `3/3` injected mutants caught).

```ts
import { Relay } from 'bunqueue/client';

const relay = new Relay({ connection: { host: '127.0.0.1', port: 6789 } });

const sub = await relay.subscribe('agents.gpu.*', (msg) => {
  console.log(msg.topic, msg.mid, msg.retained, msg.data);
});

await relay.publish('agents.gpu.node-1', { vramFreeMb: 24576 }, { retain: 60_000 });
await sub.unsubscribe();
await relay.close();
```

### Shared `ConcurrencyPool`, non-blocking per-group batching, and 15 group admin APIs

`ConcurrencyPool` (`new ConcurrencyPool({ max })`) coordinates pre-pull FIFO slot leasing across multiple `Worker`, `SandboxedWorker`, and `Bunqueue` instances in the same process without barging (TLA+/TLC `ConcurrencyPool.tla`: `145,552` generated / `12,861` distinct states, `0` errors), paired with water-filling max-min fair-share pull sizing (`ConcurrencyPoolFairShare.tla`: `11,879,974` generated / `691,209` distinct states, `0` errors). Batch workers with `batch.groupAffinity: true` now evaluate per-group `minSize` and `timeout` directly on the broker (`GroupBatchMinSize.tla`: `5,688` generated / `2,788` distinct states, `0` errors) so ready groups never block behind below-threshold groups.

`Queue` adds `15` group discovery, metadata, and repair methods (`getGroups`, `getGroupsByStatus`, `getGroupsCount`, `getGroupsCountByStatus`, `getGroupStatus`, `getGroupJobs`, `getCountsPerPriorityForGroup`, `deleteGroup`, `deleteGroups`, `getGroupMeta`, `removeGroupMeta`, `deleteGroupConcurrency`, `removeOrphanedJobs`, `repairMaxedGroup`, `repairStalledKey`), `ConcurrencyOptions.ttlSeconds` auto-expiring global and per-group concurrency caps, live `worker.groupConcurrency` and `sandboxedWorker.groupConcurrency` getters/setters, `GroupMaxSizeExceededError`, and `'groups:paused'` / `'groups:resumed'` events across `QueueEvents`, HTTP SSE, and WebSocket (`/ws` `'groups:*'`).

```ts
import { ConcurrencyPool, Queue, Worker } from 'bunqueue/client';

const gpuSlots = new ConcurrencyPool({ max: 8 });
const queue = new Queue('tenant-batches');
await queue.setGlobalConcurrency(32, { ttlSeconds: 300 });

const fastWorker = new Worker('tenant-batches', async (job) => job.data, {
  concurrency: 6,
  concurrencyPool: gpuSlots,
});
const batchWorker = new Worker('tenant-batches', async (job) => job.getBatch().map((j) => j.id), {
  concurrency: 4,
  concurrencyPool: gpuSlots,
  batch: { size: 16, minSize: 4, timeout: 250, groupAffinity: true },
});

console.log(await queue.getGroupsCountByStatus());
await Promise.all([fastWorker.close(), batchWorker.close(), queue.close()]);
```

<figure class="bqd not-content k8s-iso">
<div class="k8s-iso-head">
<span class="k8s-iso-eyebrow">Native v2.10 Architecture</span>
<p class="k8s-iso-title">Durable Relay Pub/Sub, Fair-Share ConcurrencyPool &amp; PG v30-v31 Engine</p>
</div>
<div class="k8s-iso-body">
<svg class="k8s-iso-svg" viewBox="0 0 760 320" role="img" aria-labelledby="v2100-iso-arch-title">
<title id="v2100-iso-arch-title">2.5D isometric diagram of native Relay durable wildcard pub/sub and ConcurrencyPool fair-share group scheduling across SQLite v41 and PostgreSQL v30-v31 in bunqueue v2.10.0</title>
<rect x="12" y="12" width="362" height="296" rx="12" fill="var(--bqd-panel)" stroke="var(--bqd-line)" stroke-width="1.2" />
<text x="28" y="35" fill="var(--bqd-tone-emerald)" font-size="10.5" font-weight="740" class="k8s-iso-mono">A · NATIVE RELAY PUB/SUB (v41 / PG v31)</text>
<g stroke-width="1.2">
<polygon points="88,76 134,92 88,108 42,92" class="iso-top-teal" />
<polygon points="42,92 88,108 88,126 42,110" class="iso-left-teal" />
<polygon points="88,108 134,92 134,110 88,126" class="iso-right-teal" />
<text x="88" y="96" text-anchor="middle" fill="var(--bqd-ink)" font-size="9.5" font-weight="740">Publish</text>
<polygon points="193,76 239,92 193,108 147,92" class="iso-top-indigo" />
<polygon points="147,92 193,108 193,126 147,110" class="iso-left-indigo" />
<polygon points="193,108 239,92 239,110 193,126" class="iso-right-indigo" />
<text x="193" y="96" text-anchor="middle" fill="var(--bqd-ink)" font-size="9.5" font-weight="740">* / &gt; Match</text>
<polygon points="298,76 344,92 298,108 252,92" class="iso-top-pink" />
<polygon points="252,92 298,108 298,126 252,110" class="iso-left-pink" />
<polygon points="298,108 344,92 344,110 298,126" class="iso-right-pink" />
<text x="298" y="96" text-anchor="middle" fill="var(--bqd-ink)" font-size="9.5" font-weight="740">Inbox CTE</text>
<path d="M 136 94 L 145 94" class="iso-flow" stroke="var(--bqd-tone-emerald)" />
<path d="M 241 94 L 250 94" class="iso-flow" stroke="var(--bqd-tone-indigo)" />
</g>
<text x="28" y="156" fill="var(--bqd-ink)" font-size="10" font-weight="660">1. Exact + * / &gt; wildcards &amp; retained TTL</text>
<text x="28" y="182" fill="var(--bqd-ink)" font-size="10" font-weight="660">2. Retained replayed strictly before live</text>
<text x="28" y="208" fill="var(--bqd-ink)" font-size="10" font-weight="660">3. Bounded 10,000-msg durable node inbox</text>
<text x="28" y="234" fill="var(--bqd-ink)" font-size="10" font-weight="660">4. PG 19 O(1) CTE: 23 -&gt; 3 SQL, +211.7%</text>
<text x="28" y="260" fill="var(--bqd-ink)" font-size="10" font-weight="660">5. TLA+/TLC: 5,638,470 + 409,434 states</text>
<text x="28" y="290" fill="var(--bqd-muted)" font-size="9.5" class="k8s-iso-mono">19 Relay cmds · 146 TCP cmds · LISTEN/NOTIFY</text>
<rect x="386" y="12" width="362" height="296" rx="12" fill="var(--bqd-panel)" stroke="var(--bqd-line)" stroke-width="1.2" />
<text x="402" y="35" fill="var(--bqd-tone-indigo)" font-size="10.5" font-weight="740" class="k8s-iso-mono">B · POOL, GROUPS &amp; PG v30 HOTPATHS</text>
<g stroke-width="1.2">
<polygon points="462,76 508,92 462,108 416,92" class="iso-top-teal" />
<polygon points="416,92 462,108 462,126 416,110" class="iso-left-teal" />
<polygon points="462,108 508,92 508,110 462,126" class="iso-right-teal" />
<text x="462" y="96" text-anchor="middle" fill="var(--bqd-ink)" font-size="9.5" font-weight="740">Fair Pool</text>
<polygon points="567,76 613,92 567,108 521,92" class="iso-top-indigo" />
<polygon points="521,92 567,108 567,126 521,110" class="iso-left-indigo" />
<polygon points="567,108 613,92 613,110 567,126" class="iso-right-indigo" />
<text x="567" y="96" text-anchor="middle" fill="var(--bqd-ink)" font-size="9.5" font-weight="740">Group Lane</text>
<polygon points="672,76 718,92 672,108 626,92" class="iso-top-pink" />
<polygon points="626,92 672,108 672,126 626,110" class="iso-left-pink" />
<polygon points="672,108 718,92 718,110 672,126" class="iso-right-pink" />
<text x="672" y="96" text-anchor="middle" fill="var(--bqd-ink)" font-size="9.5" font-weight="740">PG HOT v30</text>
<path d="M 510 94 L 519 94" class="iso-flow" stroke="var(--bqd-tone-emerald)" />
<path d="M 615 94 L 624 94" class="iso-flow" stroke="var(--bqd-tone-indigo)" />
</g>
<text x="402" y="156" fill="var(--bqd-ink)" font-size="10" font-weight="660">1. Water-filling pool: +110.0% PG19 drain</text>
<text x="402" y="182" fill="var(--bqd-ink)" font-size="10" font-weight="660">2. Non-blocking group minSize + timeout</text>
<text x="402" y="208" fill="var(--bqd-ink)" font-size="10" font-weight="660">3. Observable checkpoints + worker TTL</text>
<text x="402" y="234" fill="var(--bqd-ink)" font-size="10" font-weight="660">4. state_meta overlay: 704 PG HOT updates</text>
<text x="402" y="260" fill="var(--bqd-ink)" font-size="10" font-weight="660">5. 501 SDK APIs certified across 7 cells</text>
<text x="402" y="290" fill="var(--bqd-muted)" font-size="9.5" class="k8s-iso-mono">0 mocks · Rust +41.7% · Go +19.4% · OTel W3C</text>
</svg>
</div>
<figcaption class="k8s-iso-caption"><strong>bunqueue v2.10.0 execution and pub/sub pipeline:</strong> native <code>Relay</code> fanout runs over O(1) PostgreSQL v31 CTEs and cached SQLite v41 statements, while <code>ConcurrencyPool</code> fair-share leasing, non-blocking group batching, Observable checkpoints, and PostgreSQL v30 <code>state_meta</code> overlays accelerate multi-worker throughput.</figcaption>
</figure>

## New in Worker execution: Observable checkpoints, TTL, and OpenTelemetry

- **Observable incremental `returnvalue` checkpointing:** Processors returning a structural `ObservableLike` (`{ subscribe(...) }`) synchronously update `job.returnvalue` and sequentially persist each `next()` emission via lease-fenced `UpdateResult` (TCP), `checkpointResult` (Embedded and `SandboxedWorker` IPC RPC), SQLite `jobs.checkpoint_result`, and PostgreSQL `bunqueue_jobs.result` (`ObservableCheckpoint.tla`: `200,473` generated / `54,206` distinct states, `0` errors). Retried attempts hydrate `job.returnvalue` from the last checkpoint and clear it on completion.
- **Worker-side execution TTL (`WorkerOptions.ttl`, `SandboxedWorkerOptions.ttl`):** Supports global scalar or per-job-name TTL maps (`number | Record<string, number>`). Expirations shorter than broker `job.timeout` abort `ctx.signal`, unsubscribe active Observables, drain pending checkpoints, and post a cooperative `{ type: 'abort' }` IPC grace window (`250..2000 ms`) to `SandboxedWorker` before hard termination.
- **Pluggable zero-dependency OpenTelemetry `Telemetry`:** Structural `Telemetry` (`Tracer`, `ContextManager`, `Meter`, `Gauge`, `MetricNames` with `8` `bunqueue.*` metrics, `TelemetryAttributes` with `37` attributes, `withDetachedContext()`, and `trace()`) propagates W3C trace context across `PUSH`/`PUSHB`/`PUSHF`, SQLite, PostgreSQL, `Worker`, `BatchExecution`, and `SandboxedWorker` with full hook fault isolation.

```ts
import { Worker } from 'bunqueue/client';

const worker = new Worker(
  'document-index',
  (job) => ({
    subscribe(observer) {
      let step = (job.returnvalue as { step?: number } | null)?.step ?? 0;
      const timer = setInterval(() => {
        step += 1;
        observer.next({ step });
        if (step >= 5) {
          clearInterval(timer);
          observer.complete();
        }
      }, 50);
      return () => clearInterval(timer);
    },
  }),
  { ttl: { reindex: 2_000 } }
);
```

## New in `Queue`, `JobScheduler`, `Job`, and `QueueEvents`

- **Standalone `JobScheduler` and repeat windows:** Added `JobScheduler` (`isJobScheduler`, `upsertJobScheduler`, `getScheduler`, `getJobSchedulers`, `getSchedulersCount`, `removeJobScheduler`, `trace`, `close`), `RepeatOpts` (`tz`, `startDate`, `endDate`, `key`), `QueueOptions.settings.repeatStrategy`, `JobSchedulerJson` (`iterationCount`, `tz`, `startDate`, `endDate`, `template`), and `CronJob` `startDate` / `endDate` / `schedulerKey` persistence.
- **`QueueEvents` `lastEventId` replay and `QueueEventsProducer`:** `EventsManager` buffers monotonic `<timestamp>-<seq>` events in a `1,000`-event/queue `QueueEventRing` (paired with PostgreSQL commit-ordered `loadPostgresQueueEventsSince`) so `new QueueEvents(name, { lastEventId })` and TCP reconnects replay missed events without boundary duplicates; `QueueEventsProducer` now extends `EventEmitter` with `opts`, `qualifiedName`, `closing`, `trace()`, and `publishEvent()`.
- **`Job`, `SandboxedJob`, `Queue`, `LockManager`, `AsyncFifoQueue`, and `ErrorCode`:** Added `JobOptions.deferredFailure`, `DeduplicationOptions.reschedule`, `MoveToDelayedOpts` (`fetchNext`, `fieldsToUpdate`, `skipAttempt`), `RetryJobOpts` (`fieldsToUpdate`, `resetAttemptsMade`, `resetAttemptsStarted`, plus `'completed'` retry), cursor-paginated `GetDependenciesOpts` (`processed`, `unprocessed`, `failed`, `ignored`), `Job.{gid, fromJob, optsFromJSON, addJob, toFlowEntry, asJSONSandbox, setBatch, getBatch, prefix, queueQualifiedName, attemptsStarted}`, `Queue.{getVersion, obliterate, getMeta, getRanges, removeRateLimitKey, recordJobCountsMetric, getQueueEvents, token, jobsOpts, defaultJobOptions, qualifiedName, metaValues, jobScheduler, closing}`, `Worker.{qualifiedName, jobScheduler, minimumBlockTimeout, maximumBlockTimeout, processJob, disconnect, trace}`, `WorkerOptions.{maxStartedAttempts, maximumRateLimitDelay, stalledInterval, runRetryDelay, metrics, useWorkerThreads, workerForkOptions, workerThreadsOptions}`, `AsyncFifoQueue<T>`, `LockManager`, and `ErrorCode` (`-1..-11`).

## Performance

| Workload / Subsystem | Before | After (`v2.10.0`) | Delta |
| --- | ---: | ---: | ---: |
| PostgreSQL 19.0 `Relay` `1->10` fanout (`150` publishes) | 129.6 pubs/s (23 SQL/pub) | **403.9 pubs/s** (3 SQL/pub) | **+211.7%** (`3.12x`, `-87.0%` SQL) |
| SQLite WAL `Relay` `1->10` fanout (`1,000` publishes) | 10,294 pubs/s | **11,797 pubs/s** (`18` cached stmts) | **+14.6%** |
| `ConcurrencyPool` 4-worker `max=8` drain (PG 19.0 TCP) | 329 jobs/s | **691 jobs/s** | **+110.0%** |
| `ConcurrencyPool` 4-worker `max=8` drain (SQLite WAL TCP) | 3,805 jobs/s | **5,458 jobs/s** | **+43.4%** |
| PG 19.0 `v30` `seq_addJobLog` (`1.54 ms` VPC RTT) | 12.97 ms | **4.40 ms** | **-66.1%** |
| PG 19.0 `v30` `worker_drain_280` (`1.54 ms` VPC RTT) | 1,181 ms | **653 ms** (`704` HOT updates) | **-44.7%** |
| PG 19.0 `v30` `seq_getJob` / `seq_changePriority` (`1.54 ms` RTT) | 5.28 ms / 17.25 ms | **3.52 ms / 11.93 ms** | **-33.4% / -30.9%** |
| PG 19.0 `v30` loopback `keepJobs` / `flow` (`0` `OFFSET` probes) | 648/s / 107 trees/s | **929/s / 130 trees/s** | **+43.4% / +21.5%** |
| Embedded FIFO groups push (`CompactJob` `butterfly (nil)`) | 244.5K jobs/s | **282.8K jobs/s** | **+15.7%** |
| Rust SDK `--release` worker drain (`RustWorkerAckPool.tla`) | 9,169 jobs/s (`6.3 MiB` HWM) | **12,991 jobs/s** (`5.3 MiB` HWM) | **+41.7%** (`-69.5%` sys, `-70.6%` ctx-sw) |
| Go SDK worker drain (`GoWorkerAsyncAck.tla`) | 18,922 jobs/s (`121.1 MiB` alloc) | **22,591 jobs/s** (`52.9 MiB` alloc) | **+19.4%** (`-56.3%` alloc, `0 ms` ack block) |
| Deno 2.9.9 without `--allow-sys` (`safeHostname`) | `NotCapable` throw | **139.1K/s push · 18,520/s drain** | Zero `--allow-sys` required |

Additional broker hot-path optimizations include microtask TCP write coalescing (`32 KiB` threshold, `64 MiB` cap) paired with zero-`subarray` `FrameParser.forEachFrameSpan` decoding (`-32.6%` SQLite broker `subarray [[native]]` CPU hits), Bun `db.query()` statement caching with fixed `{128, 100, 64, 32, 1..31}` `BatchInsertManager` chunks (`115 -> 0` top-40 `prepare [[native]]` hits), and a bounded `4,096`-entry `shardIndex` cache (`-47%` in-memory `fnv1a` hits).

## Other improvements

- **Repository-wide zero-mock migration and `501`-entry `bunqueue-client@0.3.0` certification:** Eliminated all component mocks, fake brokers, prototype stubs, method monkey-patches, and `mock()` calls across more than `320` test and script files spanning core SQLite, PostgreSQL, S3 backup, TCP/TLS/WebSocket, Workflows, MCP, CLI, `SandboxedWorker`, and all `4` official SDKs, enforced in CI by `test/zero-mocks-policy.test.ts`. Expanded packed-tarball `bunqueue-client@0.3.0` certification from `406` to `501` compiler-discovered public entries across `7/7` runtime cells (`bun-embedded` `442/442`, `bun-tcp` / `node-tcp` / `deno-tcp` / `postgres-tcp` `478/478`, and Cloudflare `workerd` `406/406` across `35/35` routes; `0` mocks, `0` errors).
- **Documentation, TypeDoc `v2.10`, and CI synchronization:** Published engineering and public guides for `Relay`, Job Groups admin, `ConcurrencyPool`, non-blocking group batching, Observable checkpointing, `WorkerOptions.ttl`, OpenTelemetry `Telemetry`, `JobScheduler`, `146` TCP commands, `88` SSE/WebSocket events, SQLite `v41` / PostgreSQL `v31` schemas, and TypeDoc `/reference/v2.10/`, and hardened parallel CI synchronization for PostgreSQL 19.0 and Python `SIGINT` tests.

## Bugfixes

### TypeScript client & SDK

- Fixed: Preserved `debounceId` and `debounceTtl` in TCP `parseJobFromResponse` when hydrating jobs returned by TCP `PULL` and `PULLB`, restoring `job.opts.debounce`, `SandboxedJob.debounceId`, and `job.asJSONSandbox().debounceId` across TCP `Worker`, `worker.getNextJob()`, file-path `Worker`, and `SandboxedWorker`.
- Fixed: Pinned `RegisterWorker`, `Heartbeat`, `UnregisterWorker`, and connect/disconnect lifecycle listeners exclusively to `TcpConnectionPool` `clients[0]` with generation fencing and closing-phase heartbeat suppression, eliminating PostgreSQL `'Worker not found'` heartbeat errors and `SandboxedWorker` re-registration churn when `poolSize > 1` (`WorkerPoolControlRegistration.tla`: `4,231` generated / `1,269` distinct states, `0` errors).
- Fixed: Delivered distinct unaliased `Error` instances per rejected TCP command and connect waiter via `cloneRejectionError()` in `CommandQueue.rejectAll()` / `rejectInFlight()` and `TcpClientConnectivity` so concurrent `.context` mutations never overwrite sibling errors.
- Fixed: Failed closed in `isTlsTransportFailure()` on TLS transport/protocol errors and unnegotiated ciphers when `tls.rejectUnauthorized` is `false` (while accepting completed self-signed handshakes), and deferred `established = true` until `authenticate()` succeeds so pre-`Auth` socket closes reject only in-flight `Auth` and preserve queued user commands (`TcpClientConnectAuthClose.tla`: `409` generated / `175` distinct states, `0` errors).

### TCP server & broker

- Fixed: Preserved tracked `clientJobs` across `LockTimeoutError` retries in `releaseClientJobsWithRetry` (`preserveOnError: true`), removed the trailing dead sleep after the final retry, and gated `forceReleaseClientJobs()` with `isReleasable()` so actively renewed (`renewalCount > 0`) sibling deliveries on pooled connections are never expired (`TcpClientReleaseRetry.tla`: `246` generated / `120` distinct states, `0` errors).

### Go SDK

- Fixed: Kept the `PULLB` socket open during `Worker.Stop()` / `Worker.Close()` while `hasActiveLeasesLocked()` is true, interrupting `PULLB` immediately when idle or once the final active lease finishes or transitions, and releasing any late post-stop `PULLB` batch via `MoveToWait` (`GoWorkerCloseDrain.tla`: `522` generated / `230` distinct states, `0` errors).

## Before you upgrade

- **Automatic SQLite `v39 -> v41` and PostgreSQL `v28 -> v31` schema migrations, rolling-deploy notice, and server-first TCP upgrade (ships with `bunqueue-client@0.3.0`):** Core SQLite advances `SCHEMA_VERSION` from `39` to `41` (`v40` concurrency TTL and `checkpoint_result` columns; `v41` `relay_*` tables and indexes). Core PostgreSQL advances `POSTGRES_SCHEMA_VERSION` and `POSTGRES_MIN_COMPATIBLE_SCHEMA_VERSION` from `28` to `31` (`v29` concurrency TTL columns; `v30` `last_heartbeat`, `state_meta`, O(1) completion-retention tables/triggers, and 1-RTT job-log functions; `v31` `bunqueue_relay_*` tables, `bunqueue_relay_mid_seq`, and `LISTEN bunqueue_relay_events`). Workflow SQLite stays on `v3`, and Workflow PostgreSQL stays on `v2`. Back up databases before upgrading and do not downgrade a migrated `v41` SQLite or `v31` PostgreSQL database to `v2.9.32`. Multi-broker PostgreSQL HA deployments cannot run mixed `v2.9.32` (`v28`) and `v2.10.0` (`v31`) brokers against the same database and prefix simultaneously because `v2.9.32` rejects `schema_version = 31`; stop `v2.9.32` brokers or drain traffic before starting `v2.10.0`. In TCP deployments, upgrade `bunqueue` servers to `v2.10.0` before deploying `bunqueue-client@0.3.0` (`Queue.getGroupJobs()`, `Queue.getCountsPerPriorityForGroup()`, `14` group admin commands, `UpdateResult`, and `19` `Relay` commands require a `v2.10.0` broker).
- **Native `Relay`, standalone `JobScheduler`, and v6/v7 APIs on standard classes (zero separate tier naming, zero runtime dependencies):** All new capabilities ship directly on `Relay`, `JobScheduler`, `Queue`, `Worker`, `Job`, `FlowProducer`, `QueueEvents`, `QueueEventsProducer`, `SandboxedWorker`, `Bunqueue`, `ConcurrencyPool`, `AsyncFifoQueue`, and `LockManager` with zero runtime dependencies.
- **`GroupMaxSizeExceededError` on group `maxSize` overflow and numeric `BunqueueError.code` (`ErrorCode` `-1..-11`):** Exceeding `group.maxSize` in `Queue.add`, `Queue.addBulk`, or `FlowProducer.add` / `addBulk` now throws `GroupMaxSizeExceededError` (`instanceof GroupMaxSizeExceededError`, `instanceof BunqueueError`, `err.name === 'GroupMaxSizeExceededError'`, preserving `'maximum size'`) across Embedded and TCP modes instead of a plain `Error`.
- **`prefix` colon normalization (`resolvePrefixKey`) vs verbatim `prefixKey`:** `Queue`, `Worker`, `SandboxedWorker`, `FlowProducer`, `QueueEvents`, `QueueEventsProducer`, and `JobScheduler` normalize `prefix` to `<prefix>:<name>` while `prefixKey` remains verbatim concatenation (`opts.prefixKey + name`), and `job.toJSON().queueQualifiedName` reflects `<prefix>:<queue>` instead of hardcoded `'bull:<queue>'`. Callers passing `{ prefix: 'app_' }` without `:` to `FlowProducer`, `QueueEvents`, or `QueueEventsProducer` expecting `'app_<name>'` must switch to `{ prefixKey: 'app_' }`.
- **`Queue.obliterate(opts?)`, cross-queue dependency keys, and `MoveToDelayed` / `MoveToWait` (`retry`) semantics:** `obliterate({ force: false })` rejects when active jobs exist (omitting `force` preserves unconditional obliteration and clears the queue's `lastEventId` ring). `getDependencies*` and `getJobDependencies*` key children by `<childQueue>:<childId>` and include `failed` and `ignored` buckets when non-empty or requested. `MoveToDelayed` with `skipAttempt: false` increments `job.attempts`, and `MoveToWait` / `retry` supports `'completed'` state retry, rejects state mismatches, clears `deferredFailure`, honors `resetAttemptsMade` and `resetAttemptsStarted`, and validates whitelisted `fieldsToUpdate`.
- **Claim-time `attemptsStarted` and `deferredFailure`, strict v6/v7 Worker option validation, manual pull `5,000 ms` floor, and `close()` teardown:** Every job claim increments `job.attemptsStarted` (with handoff-abort rollback); non-empty `deferredFailure` (`<= 65,536` chars) fails jobs unrecoverably on claim; `Worker` and `SandboxedWorker` synchronously validate v6/v7 constructor options (`TypeError` / `RangeError`, with `useWorkerThreads: false` selecting child-process isolation when `isolation` is omitted); `worker.getNextJob(token, { block: true })` uses a `5,000 ms` block floor when `pollTimeout` is `0` and aborts on `worker.close()`; and `queue.close()` / `worker.close()` close lazy `jobScheduler` and `getQueueEvents()` instances.
- **Observable checkpoint `returnvalue` hydration, `JobJson` / `SchedulerInfo` / `Cron` fields, monotonic `JobEvent.eventId` replay, group events, and HTTP `ttlSeconds`:** Active or retrying jobs with a durable Observable checkpoint expose `checkpointResult` on `job.returnvalue` until completion clears it; `job.toJSON()`/`asJSON()` include `gid` and `deferredFailure` and TCP `parseJobFromResponse` preserves `debounceId` and `debounceTtl`; `SchedulerInfo` and TCP `Cron`/`CronList` expose `key`/`schedulerKey`, `iterationCount`, `tz`, `startDate`, `endDate`, and `template`; broadcast `JobEvent` frames carry `<timestamp>-<seq>` `eventId` values buffered in a `1,000`-event/queue ring with `SubscribeEvents.lastEventId` (`<= 128` chars) and automatic TCP reconnect resume; `pauseGroup`/`resumeGroup` emit `'groups:paused'`/`'groups:resumed'` across `QueueEvents`, SSE, and WebSocket `/ws` (`'groups:*'`); and HTTP `PUT /queues/:queue/concurrency` forwards optional `ttlSeconds`.
- **Transport, TLS, pool control pinning, TCP server coalescing, Deno `--allow-sys`, and Go SDK drain:** `TcpClient` `tls: { rejectUnauthorized: false }` fails closed on TLS transport/protocol errors while accepting completed self-signed handshakes; pre-`Auth` socket closes preserve queued user commands and `cloneRejectionError()` delivers distinct `Error` instances per rejected command/waiter; `Worker` and `SandboxedWorker` pin lifecycle RPCs to `TcpConnectionPool` `clients[0]`; server `releaseClientJobsWithRetry` preserves `clientJobs` across `LockTimeoutError` retries and `forceReleaseClientJobs` skips `renewalCount > 0` leases; `SocketWriteQueue` coalesces `< 32 KiB` TCP frames per microtask (`<= 64 MiB` cap) and adds `UpdateResult`, `RelayHeartbeat`, `RelayAck`, and `RelayUnregisterNode` to `SETTLEMENT_COMMANDS`; Deno without `--allow-sys` uses `'unknown'` hostname and UID-free sandbox temp paths; and Go SDK `Worker.Stop()` / `Close()` keeps `PULLB` open until active unrenewed leases finish ACKing.

## Thanks to 1 contributor!

- [@egeominotti](https://github.com/egeominotti)

---

[← bunqueue v2.9.32](/blog/bunqueue-v2-9-32/) · [Release on GitHub](https://github.com/egeominotti/bunqueue/releases/tag/v2.10.0) · [Commits since v2.9.32](https://github.com/egeominotti/bunqueue/compare/v2.9.32...v2.10.0) · [Full changelog](/changelog/) · [All posts](/blog/)
