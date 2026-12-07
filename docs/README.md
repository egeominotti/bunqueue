# bunqueue: Internal Technical Documentation

This folder is the **internal engineering reference** for bunqueue: a deep, code-accurate description of every subsystem, intended for contributors and operators who need to understand _how the system actually works_.

> **Scope.** This is distinct from the user-facing documentation site that lives under [`src/content/docs/`](./src/content/docs/) (an Astro Starlight site published to the web) and from the release [`changelog`](./src/content/docs/changelog.md), the only copy of the release history (the root [`CHANGELOG.md`](../CHANGELOG.md) is a pointer to it). The site teaches _how to use_ bunqueue; this reference explains _how bunqueue is built_. Both must stay in sync with the code (see [Keeping these docs in sync](#keeping-these-docs-in-sync)).

bunqueue is a high-performance job queue for [Bun](https://bun.sh): the default
single-process engine uses sharded in-memory priority queues backed by a
write-behind SQLite store, while an optional PostgreSQL 17–19 server engine uses
database-authoritative transactions and leases for multi-broker deployments;
19.0 is the pinned and recommended release.
Both are fronted by binary-TCP and HTTP transports; the project also includes an
embedded SDK (`Queue`/`Worker`), a saga workflow engine, and a native MCP server
for AI agents.

---

## Start here

For production bases, health checks, and native publication gates, see
[Docker images](./features/docker-images.md).

For contributor gate verdicts, resource ownership and audit regressions, see
[Agent harness reliability](./features/agent-harness.md).

For the shared Bun/Node/Deno client build and its blocking compatibility
checks, see [Canonical client parity](./features/client-runtime-parity.md).

| Document                                                                                                    | What it covers                                                                                                                                                                                                                                                                |
| ----------------------------------------------------------------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| [Architecture](./architecture.md)                                                                           | System overview, technology stack & rationale, layered design, component diagram, deployment modes, request data flows (PUSH/PULL/ACK/FAIL), sharding, lock hierarchy, persistence model, performance characteristics, and the full module map.                               |
| [Data Model](./data-model.md)                                                                               | Authoritative reference for the `Job` model & state machine, `JobOptions`, queue/DLQ/cron/worker/webhook types, the TCP `Command`/`Response` wire shapes, the complete SQLite schema (tables, indexes, migrations), and the in-memory collections with their eviction bounds. |
| [Test Isolation](./testing.md)                                                                              | Parallel disposable Docker validation, per-file TCP server/SQLite isolation, resource telemetry and anomaly KPIs, CI equivalence, cleanup guarantees, and the separate native-only benchmark policy.                                                                          |
| [Agent Harness](./agents/README.md)                                                                         | How coding agents start, stay in scope, verify and hand over work: the `CLAUDE.md`/`AGENTS.md` routing pages, `feature_list.json`, `progress.md`, `session-handoff.md`, the `./init.sh` startup check, the contract test, and the agent reference pages.                      |
| [Documented Feature Verification](./features/documented-feature-verification.md)                            | Queue, Worker, Cron, DLQ and Workflow evidence in real TCP and embedded contracts, including shared workflow scenarios and test-owned maintenance brokers.                                                                                                                    |
| [Documented Guide and Core Engine Audit](./features/documented-guide-audit.md)                              | Executable contracts for 38 public Queue, Worker, Cron, DLQ, and Flow guide pages run against real embedded SQLite and dynamic-port TCP SQLite brokers.                                                                                                                       |
| [Core Public API End-to-End Matrix](./features/core-public-api-e2e.md)                                      | Compiler-discovered, fail-closed coverage of every Queue, Worker, Job, Cron, DLQ, Flow, Workflow, and related facade method against embedded and real TCP SQLite runtimes.                                                                                                    |
| [Benchmarking and Performance Evidence](./features/benchmarks.md)                                           | Evidence levels, native measurement contract, persistence/topology labels, maintained runner catalogue, Workflow Engine harness, environment controls, and publication checklist.                                                                                             |
| [Performance and Compatibility Assessment (2026-11-15)](./benchmarks/performance-stability-2026-11-15.md)   | Native Apple M5 Max A/B evaluation of monitoring active-count reuse and native `Buffer.indexOf` MessagePack prototype-key scanning across 140 retained measurements.                                                                                                          |
| [PostgreSQL 15-18 Hot-Path Optimization Verification (2026-09-03)](./benchmarks/postgres-hot-path-optimizations-2026-09-03.md) | Native PostgreSQL 18.6 before/after verification of set-based lease renewal, under-cap event retention accounting, and dependency-free `PUSHB` snapshot bypass.                                                                                          |
| [Job Group Scheduling Benchmark (2026-08-31)](./benchmarks/job-groups-2026-08-31.md)                        | Native Apple M1 Max A/B benchmark verifying blocked-tenant head-of-line lookup removal and round-robin FIFO group scheduling correctness.                                                                                                                                      |
| [Native PostgreSQL 15–18 Benchmark (2026-08-26)](./benchmarks/postgres-versions-2026-08-26.md)              | Repeated native PostgreSQL 15.19/16.15/17.11/18.6 comparison across one, two, and four independent brokers, with exact ID conservation, tail latency, WAL, deadlock, spill, fairness, CV, and CI95 evidence.                                                                  |
| [PostgreSQL 18 Performance Analysis (2026-08-26)](./benchmarks/postgres-performance-analysis-2026-08-26.md) | Four-broker bottleneck profile and controlled batch, pool, `work_mem`, transaction, WAL, spill, tail-latency, and before/after analysis, including rejected optimizations.                                                                                                    |
| [Executable PostgreSQL Multi-Broker Example](../examples/postgres-multibroker/README.md)                    | Disposable PostgreSQL 18.6 plus three-broker Compose topology and public-SDK scenarios for health/auth, N queues and workers, retries/DLQ/shared limits, and durable cross-queue flows, with teardown built into the verifier.                                                |
| [Documentation Tooling](./features/documentation-tooling.md)                                                | Astro content validation, generated API metadata, and the split Open Graph cover-data/rendering pipeline.                                                                                                                                                                     |
| [Model-Based Queue Verification](./features/model-based-testing.md)                                         | `fast-check` lifecycle and cross-queue/shard state machines against a real TCP broker and SQLite, with shrinking, seed replay, aggregate invariants, cache-boundary checks, and actual `SIGKILL` recovery.                                                                    |
| [Production Readiness End-to-End Test](./features/production-readiness-testing.md)                          | Company-style durable mixed workload over real TCP and SQLite, with concurrent workers, retry/DLQ/idempotency, health/metrics, and two broker restarts.                                                                                                                       |
| [Native Engineering Benchmark (2026-08-03)](./benchmarks/native-engineering-2026-08-03.md)                  | Final native macOS v2.8.56 benchmark campaign covering queue, transport, Workflow, Flow, dependency, event, stress, and million-job runners with exact ID reconciliation.                                                                                                     |
| [Native Engineering Benchmark (2026-08-02)](./benchmarks/native-engineering-2026-08-02.md)                  | Apple M1 Max v2.8.56 release-candidate campaign: repeated Workflow distributions, queue/transport diagnostics, exact integrity gates, default protocol-limit evidence, and benchmark-runner regressions found during measurement.                                             |
| [Native Engineering Benchmark (2026-07-30)](./benchmarks/native-engineering-2026-07-30.md)                  | Native Ryzen 9 queue and Workflow Engine campaign: repeated Embedded/TCP throughput and latency, durable writes, tuning sweeps, default protocol cap, horizontal scaling, resource sampling, and integrity totals.                                                            |
| [Core Fix Impact Benchmark (2026-07-16)](./benchmarks/fix-impact-2026-07-16.md)                             | Reproducible before/after correctness and performance evidence for recovery, job queries, FIFO groups, statistics, temporal indexes, waiters, and delayed-heap retention.                                                                                                     |
| [Generated API Reference](./generated-api-reference.md)                                                     | How `bun run docs:api` turns the source into the per-version TypeDoc reference at `/reference/<version>/`, which entry points it covers, and the two collisions its layout avoids.                                                                                            |
| [Cloud Wire Contract](./CLOUD_CONTRACT.md)                                                                  | Exact HTTP ingest (`zstd` MessagePack), WebSocket remote command channel (`/api/v1/commands`), `CloudSnapshot` schema, circuit breaker, redaction, and Cloud env configuration.                                                                                               |

**Suggested reading order:** Architecture → Data Model → the feature docs for the area you are touching.

For optional provider-independent session, progress and effect journaling, see
[Agent Integrations](./features/agent-integrations.md).

For offline real-MCP task checks and current complete descriptor measurements,
see [MCP Evaluation](./features/mcp-evaluation.md).

---

## Feature reference (`features/`)

Each module has one file documenting its purpose, responsibilities, dependencies, public interface (real signatures / TCP commands / HTTP endpoints / events), data models, control flow with `path:line` citations, concurrency behavior, edge cases & failure modes, and configuration.

### Engine internals

| Document                                                       | Purpose                                                                                                                                                                                                                        |
| -------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| [Core Queue Engine](./features/core-queue-engine.md)           | Central coordinator that shards queues, owns the global job indexes, and orchestrates all job operations by delegating to operation modules via context objects.                                                               |
| [Data Structures](./features/data-structures.md)               | Dependency-free in-memory building blocks: an indexed 4-ary priority heap, queue-local temporal skip-lists with reverse job-ID lookup, a compacting delayed min-heap, and bounded/LRU/TTL containers plus a latency histogram. |
| [Concurrency & Locking](./features/concurrency-and-locking.md) | In-process synchronization primitives (RWLock, Semaphore) plus job-leasing and stall detection that keep the sharded state consistent under concurrent access.                                                                 |
| [Shared Timers & Durations](./features/shared-timers.md)       | Timers for delays of any length past the runtime's 2^31 - 1 ms limit (`safeTimeout`/`safeInterval`/`safeDeadline`/`clampTimerDelay`) and boundary validation for duration options and env vars.                                |

### Jobs & lifecycle

| Document                                                                   | Purpose                                                                                                                                                                                                                                 |
| -------------------------------------------------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| [Job Lifecycle](./features/job-lifecycle.md)                               | The push/pull/ack/fail state machine, including focused single/batch admission modules and the persistence-before-RAM publication boundary shared by TCP and embedded runtimes.                                                         |
| [Job Options Validation](./features/job-options-validation.md)             | The one job-option validator (`src/domain/job/options.ts`) shared by TCP/HTTP, flows, embedded adds and cron templates, the 2.9.10-compatible rules and stored form (`normalizeJobInput`), the command argument rules, and the engine guards that keep a NaN run time, backoff or lease from looping or being dropped. |
| [Job Queries & Queue Control](./features/job-queries-and-control.md)       | Read/control surface of the engine: point/list job queries, single-job mutations, and queue-wide lifecycle operations (pause/resume/drain/obliterate/clean).                                                                            |
| [Dead Letter Queue](./features/dead-letter-queue.md)                       | Terminal sink for jobs that exhausted retries / stalled / lost their lock, with inspect/filter/retry/purge plus opt-in time-based auto-retry and age-based auto-purge.                                                                  |
| [Deduplication & Unique Jobs](./features/deduplication-and-unique.md)      | Prevents duplicate jobs via custom job-ID idempotency and TTL-scoped unique keys with reject/extend/replace strategies, checked atomically inside the shard write lock.                                                                 |
| [Rate Limiting & Concurrency](./features/rate-limiting-and-concurrency.md) | Per-queue rate limits and concurrency caps, enforced server-side and honored by workers, via the `RateLimit`/`RateLimitClear`/`SetConcurrency`/`ClearConcurrency` commands.                                                             |
| [Job Groups](./features/job-groups.md)                                     | BullMQ Pro-compatible round-robin groups with durable priority/FIFO claim order, atomic `maxSize`, pause/resume, manual and fixed-window rate limits, concurrency overrides, SQLite recovery, and PostgreSQL multi-broker coordination. |

### Scheduling & background work

| Document                                             | Purpose                                                                                                                                                                 |
| ---------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| [Scheduler & Cron](./features/scheduler-and-cron.md) | Event-driven server engine that fires recurring cron/interval jobs onto queues, persisting next-run/execution state for crash-safe at-most-once-per-slot scheduling.    |
| [Background Tasks](./features/background-tasks.md)   | Periodic server-side maintenance: timeouts, stall/lock recovery, DLQ upkeep, dependency resolution, memory-bound cleanup, monitoring, and startup recovery from SQLite. |

### Orchestration

| Document                                                       | Purpose                                                                                                                                                                                                               |
| -------------------------------------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| [FlowProducer & Job Dependencies](./features/flow-producer.md) | Atomic multi-queue graph creation, parent/child failure recovery, traversal safety, and the server-side [`DependencyResultTracker`](../src/application/dependencyResultTracker.ts).                                   |
| [Workflow Engine](./features/workflow-engine.md)               | Multi-step saga orchestration on a Queue/Worker pair: a typed DSL of nodes driven one-node-per-job, with retries, parallelism, signals, loops, sub-workflows, SQLite-persisted state, and reverse-order compensation. |

### Transport & protocol

| Document                                                         | Purpose                                                                                                                                                                                                          |
| ---------------------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| [Wire Protocol Specification](./protocol.md)                     | The normative, versioned client-facing spec of the TCP protocol (framing, envelope, command shapes, semantics, conformance requirements); the contract every SDK is certified against via `sdk/conformance/`.   |
| [Rust Client SDK](./features/rust-sdk.md)                        | Official Rust Queue/Worker/Flow client, verified TLS transport, and protocol conformance driver.                                                                                                                 |
| [Polyglot SDK Quality Contract](./features/polyglot-sdks.md)     | Shared production invariants, audited core-feature parity matrix, known semantic gaps, telemetry behavior, and isolated SDK validation gate.                                                                     |
| [TCP Wire Protocol & Framing](./features/tcp-protocol.md)        | Binary length-prefixed MessagePack transport that frames, pipelines, and backpressure-manages all TCP client/server commands and responses.                                                                      |
| [TCP Server Command Handlers](./features/tcp-server-handlers.md) | Request-handling layer that authenticates decoded commands, dispatches them through category routers to thin handler adapters, and shapes results into typed responses; also wires the full server in bootstrap. |
| [HTTP / REST / SSE / WebSocket API](./features/http-api.md)      | HTTP transport (port 6790) exposing the queue control surface as REST plus SSE/WebSocket real-time event streams, diagnostics, and metrics, all over the shared `handleCommand` dispatcher.                     |
| [Security: TLS, Auth, CORS](./features/security-tls-auth.md)     | Transport TLS (TCP+HTTP), bearer-token auth on both transports, CORS, webhook SSRF validation, and HMAC signing for webhooks and the Cloud uplink.                                                               |

### Persistence & operations

| Document                                                                        | Purpose                                                                                                                                                                                                                                                                                          |
| ------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| [Persistence](./features/persistence.md)                                        | Durable SQLite-backed store (WAL + msgpack + buffered/double-buffered WriteBuffer), including transactional lifecycle-state/telemetry batches, atomic admission metadata for terminal-ID retirement and dependency pins, plus batched recovery reads.                                            |
| [PostgreSQL 17–19 Multi-Broker Persistence](./features/postgres-multibroker.md) | Optional database-authoritative server backend: focused admission/completion/destruction modules, generation-safe dependency locking and bounded proofs, atomic shared-child removal, lifecycle admission/drain, set-based claim/ACK, lease fencing/recovery, and commit-ordered durable replay. |
| [S3 Backup](./features/backup-s3.md)                                            | Periodic gzip-compressed, SHA-256-checksummed SQLite snapshots to S3-compatible storage with retention pruning and validate-before-replace restore.                                                                                                                                              |
| [Configuration & Entrypoint](./features/configuration.md)                       | Config layer and process entrypoint: resolves and validates CLI/config-file/env/default precedence into typed config (an invalid setting stops startup, naming it), dispatches the executable, and provides the Logger, VERSION, and Bun-only runtime guards. |

### Client SDK

| Document                                                               | Purpose                                                                                                                                                               |
| ---------------------------------------------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| [Client Transport](./features/client-transport.md)                     | Wire-level TCP transport (pool, pipelining, reconnect, health, TLS, add-batching) used by the Queue and Worker SDKs.                                                  |
| [Client SDK: Queue](./features/client-queue-sdk.md)                    | Producer-side BullMQ-style `Queue<T>` SDK with Pro group admission, queries and controls over embedded or TCP backends, plus `QueuePro`/`QueueEventsPro` aliases.     |
| [Client SDK: Worker](./features/client-worker-sdk.md)                  | BullMQ-style consumer with Pro native batches, group controls, AbortSignal/Observable processors, coalesced polling, embedded/TCP execution, and `WorkerPro`.         |
| [Public API Completeness](./features/public-api-completeness.md)       | Audited public-method contract, exact missing/partial-method count, embedded/TCP parity rules, and per-method regression/E2E coverage.                                |
| [Core Public API End-to-End Matrix](./features/core-public-api-e2e.md) | Automatically discovers callable core client instance methods and requires successful no-mock scenarios in every applicable embedded or real-TCP runtime.             |
| [Simple Mode (Bunqueue)](./features/simple-mode.md)                    | Thin all-in-one wrapper pairing a Queue and Worker with opt-in conveniences (routes, middleware, retry, circuit breaker, batching, aging, TTL, triggers, dedup, DLQ). |
| [Store-and-Forward](./features/store-and-forward.md)                   | Client-side edge store-and-forward (idempotently drain a local queue to a remote bunqueue server) plus partial BullMQ v5 read-API shims on `Queue`.                   |

### Observability

| Document                                                          | Purpose                                                                                                                                                                                                                                                                                   |
| ----------------------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| [Stats, Metrics & Monitoring](./features/stats-and-monitoring.md) | Read-only global and one-pass batch per-queue aggregation, coalesced WS/SSE count updates, cumulative counters, memory sizes, EMA throughput rates, latency histograms, and the client-safe storage-health projection in [`src/shared/storageHealth.ts`](../src/shared/storageHealth.ts). |
| [Webhooks, Events & Job Logs](./features/webhooks-and-events.md)  | Server-side observability: outbound HTTP webhooks, in-process event pub/sub, bounded per-job logs, and client-job ownership/disconnect release.                                                                                                                                           |
| [Worker Registry & Management](./features/workers-management.md)  | Server-side in-memory registry of connected workers tracking liveness, queues, concurrency, and per-worker job counters; backs `skipIfNoWorker` crons and dashboard/HTTP/CLI worker visibility.                                                                                           |

### Integrations & interfaces

| Document                                                      | Purpose                                                                                                                                                                           |
| ------------------------------------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| [CLI](./features/cli.md)                                      | The `bunqueue` executable: server boot or one-shot TCP commands, safe boolean/positional parsing, authoritative result formatting, and shared IPv4/IPv6 health endpoints (`src/cli/healthEndpoint.ts`). |
| [Native MCP Server](./features/mcp-server.md)                 | Exposes bunqueue to AI agents via the `bunqueue-mcp` binary over MCP stdio or the opt-in Streamable HTTP transport, registering 79 primary tools, resources, and prompts backed by either an embedded engine or a remote TCP server; opt-in toolsets, guarded-call confirmation, SystemOne decision models and workflow-engine execution/signal tools. |
| [bunqueue Cloud Integration](./features/cloud-integration.md) | Opt-in agent that pushes full server telemetry snapshots to the bunqueue.io dashboard over HTTP and receives whitelisted remote commands over WebSocket.                          |

---

## How the source maps to these docs

The runtime lives under [`src/`](../src) and follows a layered architecture (see [Architecture](./architecture.md)):

```
src/
├── domain/          # Pure business logic & types (Shard, PriorityQueue, DlqShard, types)
├── application/     # Use cases: QueueManager, operations/, managers, background tasks
├── infrastructure/  # External edges: SQLite/PostgreSQL persistence, servers, scheduler, backup, cloud
├── client/          # Embedded SDK: queue/, worker/, tcp/, workflow/, bunqueue (simple mode), forwarder
├── agents/          # Provider-independent agent session, progress, and effect journaling
├── shared/          # Utilities: hash, lock, semaphore, lru/bounded/ttl maps, skipList, minHeap, histogram
├── cli/             # Command-line interface
├── mcp/             # Native MCP server + tools
└── config/          # Config resolution + entrypoint glue
```

Source directories under `src/benchmark/`, `bench/`, and `test/` are tooling
rather than runtime feature modules. They are covered by [Test
Isolation](./testing.md), the _Performance Characteristics_ and _Reliability &
Battle-Testing_ sections of [Architecture](./architecture.md), and the
reproducible reports under `docs/benchmarks/`.

Documentation tooling spans `docs/scripts/` and `docs/src/lib/`. The Open Graph
generator separates cover definitions from rendering; `reference-seo.ts` adds
current API canonicals, metadata and social images, while `sitemap.ts` owns
sitemap priorities and `docs/src/routeData.ts` removes a repeated brand suffix from
page titles.
After the Astro build, `docs/scripts/validate-discovery.ts` checks generated
full-text coverage and executable examples, canonical HTML metadata, reference
indexing rules, sitemaps, robots directives, and curated `docs/public/llms.txt` links.
Curated same-site links must target canonical HTML, with one exact resource
exception for `https://bunqueue.dev/llms-full.txt`, whose generated content is
validated first. Other text resources, query variants, and noncanonical paths
remain invalid.
Shared documentation navigation (`docs/src/lib/siteNav.ts`), reading/table
styles, unified 2D diagram primitives (`docs/src/components/diagrams/`), and
the full-width homepage (`docs/src/components/home/HomeHero.astro`,
`HomeSectionNav.astro`, `HomeTopShowcase.astro`, `HomeBento*.astro`,
`HomeCapabilities.astro`, `HomeKubernetes*.astro`, `HomeInstaller.astro`,
`HomeQuickstart.astro`, and `HomeTrustFooter.astro`, plus bunqueue Academy
episodes in `docs/src/data/academy.ts` played through `VideoPlayer.astro`) live
in `docs/src/components/` and `docs/src/styles/`; see
[Documentation Tooling](./features/documentation-tooling.md).

The Queue query split (`client/queue/operations/query.ts`, `queryStates.ts`, and
`queryTcpPages.ts`) is documented in [Client SDK: Queue](./features/client-queue-sdk.md).
The job-admission split (`application/operations/push.ts`, `pushBatch.ts`,
`pushAdmission.ts`, `customId.ts`, `pushDeduplication.ts`, and `parentLink.ts`)
is documented in [Job Lifecycle](./features/job-lifecycle.md), with its
`persistence/sqlite/admission.ts` transaction contract documented in
[Persistence](./features/persistence.md).
The pull split between orchestration, atomic dequeue state, and durable handoff
is implemented by `operations/pull.ts`, `operations/pullStateTransition.ts`,
and [`operations/pullFinalization.ts`](../src/application/operations/pullFinalization.ts).
SQLite batch telemetry semantics live in
[`persistence/sqlite/telemetryWrites.ts`](../src/infrastructure/persistence/sqlite/telemetryWrites.ts),
with statement/transaction lifetime and exact retention counts isolated in
[`persistence/sqlite/telemetryStore.ts`](../src/infrastructure/persistence/sqlite/telemetryStore.ts);
both are documented in the same lifecycle and persistence references.
Buffered admission/state transitions are isolated in
[`persistence/sqlite/jobLifecycle.ts`](../src/infrastructure/persistence/sqlite/jobLifecycle.ts),
while [`writeBufferPending.ts`](../src/infrastructure/persistence/writeBufferPending.ts)
owns pending-buffer lookup, removal, and explicit lifecycle-state stamping.
SQLite-authoritative completed cleanup is split between
[`application/completedCleanup.ts`](../src/application/completedCleanup.ts) and
[`persistence/sqlite/completed.ts`](../src/infrastructure/persistence/sqlite/completed.ts)
(`Cancel` of a single completed job, in
[`application/operations/completedRemoval.ts`](../src/application/operations/completedRemoval.ts),
reuses its projection release after the `removeOnComplete` proof transaction),
with exact counters/triggers in
[`completedJobCountSchema.ts`](../src/infrastructure/persistence/completedJobCountSchema.ts).
Cold completed-job retry is isolated in
[`application/completedRetry.ts`](../src/application/completedRetry.ts); it
reads SQLite in bounded oldest-first pages instead of depending on the hot
completed cache.
The final queue-name reconciliation lives in
[`application/emptyQueueCleanup.ts`](../src/application/emptyQueueCleanup.ts): it
keeps durable completed-only queues discoverable while removing their names
after the last row disappears, without discarding live jobs, explicit policies,
or push/batch/flow admissions that are still in flight. Expired temporary rate
limits and DLQ/stall configurations equal to the defaults do not pin an empty
queue.
Observable resumable startup upgrades are coordinated by
[`sqliteMigration.ts`](../src/infrastructure/persistence/sqliteMigration.ts),
using the durable table from
[`migrationProgressSchema.ts`](../src/infrastructure/persistence/migrationProgressSchema.ts).
These modules are covered by [Persistence](./features/persistence.md),
[Background Tasks](./features/background-tasks.md), and
[Stats, Metrics & Monitoring](./features/stats-and-monitoring.md).
The optional server-only PostgreSQL runtime lives under
`persistence/postgres/`, with its manager adapter under
`application/postgres-queue-manager/`; see
[PostgreSQL 17–19 Multi-Broker Persistence](./features/postgres-multibroker.md).
That feature reference covers the `admissionStore`, its typed
[`admissionResult.ts`](../src/infrastructure/persistence/postgres/admissionResult.ts)
contract and
[`serialAdmission.ts`](../src/infrastructure/persistence/postgres/serialAdmission.ts)
reconciler, the domain-separated 64-bit lock identities in
[`advisoryLocks.ts`](../src/infrastructure/persistence/postgres/advisoryLocks.ts),
the rollback-certain core transition replay in
[`transactionRetry.ts`](../src/infrastructure/persistence/postgres/transactionRetry.ts),
transient startup failover/connection retries in
[`startupRetry.ts`](../src/infrastructure/persistence/postgres/startupRetry.ts),
commit-deferred metric staging and bucket pruning in
[`metricSchema.ts`](../src/infrastructure/persistence/postgres/metricSchema.ts),
catalog object fingerprinting in
[`schemaFingerprint.ts`](../src/infrastructure/persistence/postgres/schemaFingerprint.ts),
completion lifecycle/query, dependency destruction, destructive
mutation, queue destruction, DLQ repair/retry-plan facades, and manager-side
Snapshot/view, terminal-delivery, and operation-gate modules added to keep lock
plans, bounded read models, and shutdown draining independently testable. The
manager constructor contract is isolated in
[`config.ts`](../src/application/postgres-queue-manager/config.ts), while
[`removeUnprocessedChildren.ts`](../src/infrastructure/persistence/postgres/removeUnprocessedChildren.ts)
owns the atomic fixed-point transaction for direct pending children and shared
consumers. Server
teardown uses `infrastructure/server/shutdownCoordinator.ts` so cleanup retries,
timeouts, duplicate signals, and exit status can be tested without binding a
production server.

---

## Keeping these docs in sync

> **This documentation is part of the codebase and must never drift from it.**

Per the project's [`CLAUDE.md`](../CLAUDE.md) and [`AGENTS.md`](../AGENTS.md), **any code change must update the corresponding docs in this folder in the same change-set**, never as a follow-up:

- Touching a module → update its `features/<slug>.md` (purpose, public interface, control flow, edge cases, config).
- New module → add a `features/<slug>.md` and link it from this README and from [Architecture](./architecture.md)'s module map.
- Changing a type, SQLite table/index, TCP command, HTTP endpoint, env var, or default → update [data-model.md](./data-model.md) and the relevant feature doc.
- Adding/removing a component or changing a data flow → update [architecture.md](./architecture.md) (component diagram, flows, module map).

A code change is not complete until `/docs` reflects it.
