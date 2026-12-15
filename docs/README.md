# bunqueue: Internal Technical Documentation

This folder is the **internal engineering reference** for bunqueue: a code-accurate
description of every subsystem for contributors and operators.

> **Scope.** Separate from the Astro Starlight user site under
> [`src/content/docs/`](./src/content/docs/) and the release
> [`changelog`](./src/content/docs/changelog.md) (root [`CHANGELOG.md`](../CHANGELOG.md)
> points to it). Both must stay in sync with code ([Keeping these docs in sync](#keeping-these-docs-in-sync)).

bunqueue is a job queue for [Bun](https://bun.sh): the default single-process engine uses
sharded in-memory priority queues backed by a write-behind SQLite store, while the
optional server-only PostgreSQL 17-19 engine uses database-authoritative transactions and
leases for multi-broker deployments (19.0 is pinned and recommended). Both are fronted by
binary-TCP and HTTP transports alongside an embedded SDK, a saga workflow engine, and a
native MCP server.

---

## Start here

**Suggested reading order:** Architecture -> Data Model -> the feature doc for the area you are touching.

| Document | What it covers |
| --- | --- |
| [Architecture](./architecture.md) | Layered design, deployment modes, request flows (PUSH/PULL/ACK/FAIL), sharding, lock hierarchy, persistence, and module map. |
| [Data Model](./data-model.md) | Authoritative `Job` state machine, `JobOptions`, queue/DLQ/cron/worker/webhook/journal types, wire commands, SQLite/PG schemas, and memory bounds. |
| [Test Isolation](./testing.md) | Parallel disposable Docker sandboxes, Proxmox Debian 13 VM gates, TLA+/TLC and model-campaign rules, CI, and native benchmark policy. |
| [Agent Harness](./agents/README.md) | `CLAUDE.md`/`AGENTS.md` routing, `feature_list.json`, `progress.md`, `session-handoff.md`, `./init.sh`, contract tests, and agent references. |
| [Agent Harness Reliability](./features/agent-harness.md) | Contributor gate verdicts, resource ownership, and audit regressions. |
| [Docker Images](./features/docker-images.md) | Production base images, health checks, and native publication gates. |
| [Canonical Client Parity](./features/client-runtime-parity.md) | Shared Bun/Node/Deno/Workerd client build and blocking compatibility checks. |
| [Documented Feature Verification](./features/documented-feature-verification.md) | Queue, Worker, Cron, DLQ, and Workflow contracts across real TCP and embedded runtimes. |
| [Documented Guide and Core Engine Audit](./features/documented-guide-audit.md) | Executable contracts for public Queue, Worker, Cron, DLQ, and Flow guides against real SQLite runtimes. |
| [Core Public API End-to-End Matrix](./features/core-public-api-e2e.md) | Compiler-discovered, fail-closed E2E coverage of core client facade methods in embedded and TCP modes. |
| [TypeScript SDK Certification & Profiling](./features/sdk-client-certification.md) | Compiler-discovered unpacked-tarball certification (406 entries across 7 runtime cells) and multi-runtime profiling with 5-cycle post-GC leak-proofs. |
| [Model-Based Queue Verification](./features/model-based-testing.md) | `fast-check` lifecycle/cross-queue state machines against a real TCP broker and SQLite, including `SIGKILL` recovery. |
| [Production Readiness End-to-End Test](./features/production-readiness-testing.md) | Durable mixed workload over real TCP and SQLite with restarts, retries, DLQ, and metrics. |
| [Benchmarking & Evidence](./features/benchmarks.md) | Evidence levels, native measurement contract, maintained runners, and dated reports under [`docs/benchmarks/`](./benchmarks/). |
| [PostgreSQL Multi-Broker Example](../examples/postgres-multibroker/README.md) | Disposable PostgreSQL + three-broker Compose topology and public-SDK scenarios. |
| [Documentation Tooling](./features/documentation-tooling.md) | Astro build/SEO/discovery validation, `bun check`/`bun fmt`, Open Graph pipeline, and unified diagram primitives. |
| [Generated API Reference](./generated-api-reference.md) | `bun run docs:api` per-version TypeDoc reference at `/reference/<version>/`. |
| [Cloud Wire Contract](./CLOUD_CONTRACT.md) | HTTP ingest (`zstd` MessagePack), WebSocket remote commands, `CloudSnapshot`, circuit breaker, and redaction. |

---

## Feature reference (`features/`)

### Engine internals

| Document | Purpose |
| --- | --- |
| [Core Queue Engine](./features/core-queue-engine.md) | Central `QueueManager` coordinator, shard ownership, global indexes, and operation context dispatch. |
| [Data Structures](./features/data-structures.md) | Indexed 4-ary priority heap, queue-local temporal skip-lists, compacting delayed heap, bounded/LRU/TTL maps, and histogram. |
| [Concurrency & Locking](./features/concurrency-and-locking.md) | In-process `RWLock`, `Semaphore`, job leasing, and stall detection under the lock hierarchy. |
| [Shared Timers & Durations](./features/shared-timers.md) | Chunked timers past `2^31 - 1` ms (`safeTimeout`/`safeInterval`/`safeDeadline`) and duration validation. |

### Jobs & lifecycle

| Document | Purpose |
| --- | --- |
| [Job Lifecycle](./features/job-lifecycle.md) | Push/pull/ack/fail state machine, single/batch admission, and persistence-before-RAM publication boundary. |
| [Job Options Validation](./features/job-options-validation.md) | Shared `src/domain/job/options.ts` validator, normalized stored options, command argument rules, and engine guards. |
| [Job Queries & Queue Control](./features/job-queries-and-control.md) | Point/list queries, single-job mutations, and queue control (`pause`/`resume`/`drain`/`obliterate`/`clean`). |
| [Dead Letter Queue](./features/dead-letter-queue.md) | Terminal failure sink with inspect/filter/retry/purge and opt-in auto-retry/auto-purge. |
| [Deduplication & Unique Jobs](./features/deduplication-and-unique.md) | Custom job-ID idempotency and TTL-scoped unique keys (`reject`/`extend`/`replace`) inside the shard write lock. |
| [Rate Limiting & Concurrency](./features/rate-limiting-and-concurrency.md) | Per-queue rate limits and concurrency caps enforced server-side and honored by workers. |
| [Job Groups](./features/job-groups.md) | BullMQ Pro-compatible round-robin groups with durable priority/FIFO claim order, atomic `maxSize`, and per-group limits. |

### Scheduling & orchestration

| Document | Purpose |
| --- | --- |
| [Scheduler & Cron](./features/scheduler-and-cron.md) | Event-driven cron/interval scheduler with persisted next-run state for crash-safe firing. |
| [Background Tasks](./features/background-tasks.md) | Timeouts, stall/lock recovery, DLQ upkeep, dependency resolution, memory cleanup, and startup recovery. |
| [FlowProducer & Job Dependencies](./features/flow-producer.md) | Atomic multi-queue graph creation, parent/child failure policies, and `DependencyResultTracker`. |
| [Workflow Engine](./features/workflow-engine.md) | Multi-step saga orchestration (`Workflow`/`Engine`) over `__wf:steps` with SQLite or PostgreSQL durability and reverse compensation. |
| [Native Relay (Topic Pub/Sub)](./features/relay.md) | Namespace-partitioned topic pub/sub (`Relay`) with `*`/`>` wildcards, retained messages, bounded durable inboxes (SQLite v41 / PG v31 HA), lease recovery, and TLA+ verification. |
| [Agent Integrations](./features/agent-integrations.md) | Provider-independent session, progress, and effect journaling (`src/agents/`). |

### Transport, persistence & operations

| Document | Purpose |
| --- | --- |
| [Wire Protocol Specification](./protocol.md) | Normative, versioned client-facing TCP specification certified by `sdk/conformance/`. |
| [TCP Wire Protocol & Framing](./features/tcp-protocol.md) | Length-prefixed binary MessagePack transport with pipelining and backpressure. |
| [TCP Server Command Handlers](./features/tcp-server-handlers.md) | Command authentication, category routing, thin handler adapters, and server bootstrap. |
| [HTTP / REST / SSE / WebSocket API](./features/http-api.md) | HTTP transport (port 6790) exposing REST, SSE/WS streams, health, and metrics over `handleCommand`. |
| [Security: TLS, Auth, CORS](./features/security-tls-auth.md) | Transport TLS (TCP+HTTP), bearer auth, CORS, webhook SSRF protection, and HMAC signing. |
| [Persistence](./features/persistence.md) | SQLite WAL store, MessagePack serialization, double-buffered `WriteBuffer`, atomic admission, and recovery reads. |
| [PostgreSQL 17-19 Multi-Broker Persistence](./features/postgres-multibroker.md) | Database-authoritative backend: fencing, leases, set-based claim/ACK, dependency locking, and commit-ordered replay. |
| [S3 Backup](./features/backup-s3.md) | Periodic gzip + SHA-256 SQLite snapshots to S3-compatible storage with validate-before-replace restore. |
| [Configuration & Entrypoint](./features/configuration.md) | CLI/file/env/default config resolution, validation, Logger, VERSION, and Bun runtime guards. |

### Client SDKs, observability & interfaces

| Document | Purpose |
| --- | --- |
| [Client Transport](./features/client-transport.md) | TCP connection pool, pipelining, reconnect, health probes, TLS, and add-batching. |
| [Client SDK: Queue](./features/client-queue-sdk.md) | Producer-side `Queue<T>` / `QueuePro` / `QueueEvents` over embedded or TCP backends. |
| [Client SDK: Worker](./features/client-worker-sdk.md) | Consumer `Worker` / `WorkerPro` / `SandboxedWorker` with native batches, groups, and `AbortSignal`/Observable support. |
| [Polyglot SDK Quality Contract](./features/polyglot-sdks.md) | Shared production invariants, parity matrix, and isolated multi-SDK validation gate. |
| [Rust Client SDK](./features/rust-sdk.md) | Official Rust Queue/Worker/Flow client, verified TLS transport, and conformance driver. |
| [Public API Completeness](./features/public-api-completeness.md) | Audited public-method contract, parity rules, and per-method coverage tracking. |
| [Simple Mode (Bunqueue)](./features/simple-mode.md) | All-in-one Queue + Worker wrapper with routes, middleware, circuit breaker, batching, and triggers. |
| [Store-and-Forward](./features/store-and-forward.md) | Local-to-remote edge forwarder plus partial BullMQ v5 read-API shims. |
| [Stats, Metrics & Monitoring](./features/stats-and-monitoring.md) | Global/per-queue aggregation, coalesced WS/SSE counts, histograms, and storage health. |
| [Webhooks, Events & Job Logs](./features/webhooks-and-events.md) | Outbound HTTP webhooks, in-process pub/sub, bounded job logs, and disconnect ownership release. |
| [Worker Registry & Management](./features/workers-management.md) | Server-side registry of connected workers backing `skipIfNoWorker` and dashboard/CLI visibility. |
| [CLI](./features/cli.md) | `bunqueue` server boot, one-shot TCP commands, and shared health endpoints. |
| [Native MCP Server](./features/mcp-server.md) | `bunqueue-mcp` stdio/Streamable HTTP server registering 79 primary tools, resources, and prompts. |
| [MCP Evaluation](./features/mcp-evaluation.md) | Offline real-MCP task checks and complete tool descriptor measurements. |
| [bunqueue Cloud Integration](./features/cloud-integration.md) | Opt-in telemetry snapshot uplink (`zstd` MessagePack) and whitelisted WebSocket remote commands. |

---

## Source map & key subsystem splits

| Directory / Module split | Owns | Reference |
| --- | --- | --- |
| `src/domain/`, `src/shared/` | Pure entities (`Shard`, `PriorityQueue`, `DlqShard`, `RelayStore`, types) and primitives (`RWLock`, `Semaphore`, skip-list, heaps, MessagePack, timers). | [Architecture](./architecture.md), [Data Structures](./features/data-structures.md), [Native Relay](./features/relay.md) |
| `src/application/` (`operations/push*`, `pull*`, `jobFieldsUpdate.ts`, `completedCleanup.ts`, `completedRetry.ts`, `emptyQueueCleanup.ts`, `relayManager.ts`) | `QueueManager` facade, atomic admission/dequeue/handoff, SQLite-authoritative completed cleanup/retry, empty-queue reconciliation, `EventsManager` replay ring, and lock-independent `RelayManager`. | [Core Queue Engine](./features/core-queue-engine.md), [Job Lifecycle](./features/job-lifecycle.md), [Native Relay](./features/relay.md) |
| `src/infrastructure/persistence/sqlite/` (`jobLifecycle.ts`, `admission.ts`, `completed.ts`, `telemetryStore.ts`, `telemetryWrites.ts`, `writeBufferPending.ts`, `sqliteMigration.ts`, `relay.ts`) | Buffered/durable SQLite writes, two-phase admission, exact trigger-maintained completion counts, bounded telemetry, resumable migrations (`v41`), and Relay persistence. | [Persistence](./features/persistence.md), [Native Relay](./features/relay.md) |
| `src/infrastructure/persistence/postgres/` & `src/application/postgres-queue-manager/` (`admissionResult.ts`, `serialAdmission.ts`, `advisoryLocks.ts`, `transactionRetry.ts`, `startupRetry.ts`, `metricSchema.ts`, `schemaFingerprint.ts`, `removeUnprocessedChildren.ts`, `relay*.ts`) | Database-authoritative PG 17-19 backend (`v31`): advisory lock domains, rollback-certain retries, commit-deferred metrics, schema fingerprinting, atomic child removal, `lastEventId` event replay, and `PostgresRelayHub` LISTEN/NOTIFY HA. | [PostgreSQL Multi-Broker](./features/postgres-multibroker.md), [Native Relay](./features/relay.md) |
| `src/infrastructure/server/` (`shutdownCoordinator.ts`, `handlers/relay.ts`, `tcp/relaySubscriptions.ts`) | TCP/HTTP listeners, auth/TLS, command routing (146 TCP commands), live event/stream/relay subscriptions, and testable graceful teardown. | [TCP Handlers](./features/tcp-server-handlers.md), [HTTP API](./features/http-api.md), [Native Relay](./features/relay.md) |
| `src/client/` (`queue/operations/query*.ts`, `jobScheduler.ts`, `relay/`, `asyncFifoQueue.ts`, `lockManager.ts`, `worker/`, `tcp/`, `workflow/`), `src/agents/`, `src/cli/`, `src/mcp/`, `src/config/` | Embedded/TCP SDKs (`Queue`, `JobScheduler`, `Relay`, `Worker`, `SandboxedWorker`, `AsyncFifoQueue`, `LockManager`), saga workflow engine, agent journal, CLI, MCP server, and config bootstrap. | Feature docs above |
| `docs/scripts/`, `docs/src/lib/`, `docs/src/components/` | Astro site, `validate-discovery.ts`, `reference-seo.ts`, `sitemap.ts`, `routeData.ts`, OG cover generator, and unified 2D/2.5D diagram primitives. | [Documentation Tooling](./features/documentation-tooling.md) |
| `src/benchmark/`, `bench/`, `test/` | Tooling, native benchmark harnesses, and isolated unit/TCP/model test suites. | [Test Isolation](./testing.md), [Benchmarks](./features/benchmarks.md) |

---

## Keeping these docs in sync

> **This documentation is part of the codebase and must never drift from it.**

Per [`CLAUDE.md`](../CLAUDE.md) and [`AGENTS.md`](../AGENTS.md), every code change must update the corresponding internal docs in the same change-set:

- Touching a module -> update its `features/<slug>.md`.
- Adding a module -> add `features/<slug>.md` and link it from this README and [Architecture](./architecture.md).
- Changing a type, SQLite/PG table or index, TCP command, HTTP endpoint, env var, or default -> update [data-model.md](./data-model.md) and the feature doc.
- Changing components, data flows, or the module map -> update [architecture.md](./architecture.md).
