# Documented Feature Verification

> **Category:** Verification · **Source:** `test/documented-feature-coverage.test.ts`, `test/docs-*-guide/`, `scripts/tcp/`, `scripts/embedded/`, `scripts/shared/`

## Purpose

Traceability matrix mapping the canonical Core Guides (12 pages across `guide/queue/`, `guide/worker/`, `guide/cron/`, `guide/dlq/`, `guide/flow/`, `guide/rate-limiting.mdx`, and `guide/cpu-intensive-workers.mdx`, with 32 permanent `308` redirects in `docs/vercel.json`) to real embedded and TCP broker evidence.

Guard suites:

- `test/documented-feature-coverage.test.ts`: enforces every Queue, Worker, Cron, and DLQ guide section has live TCP and embedded script evidence and symmetric `scripts/shared/` wrappers.
- `test/docs-queue-snippets.test.ts`: checks lexical validity of Queue TypeScript fences and guards the custom-job-ID vs TTL-deduplication distinction.
- `test/docs-language-tabs.test.ts`: guards the 4-language Quick Start and SDK hubs and rejects stub tabs under `docs/src/content/docs/guide/`.

## Per-Page Guide Suites (`test/docs-*-guide/`)

42 dual-mode functional suites share `test/docs-guide-support.ts` and `CoreE2eHarness` (embedded manager + fresh dynamic-port TCP server, zero test doubles):

| Area | Suites |
| --- | --- |
| Queue (15) | `overview`, `adding-jobs`, `deduplication`, `querying`, `control`, `progress`, `limits`, `rate-limiting`, `job-groups`, `queue-group`, `metrics`, `advanced-prefix`, `advanced-batching`, `advanced-forward`, `options` (`test/docs-queue-guide/*.test.ts`) |
| Worker (12) | `overview`, `concurrency`, `job-object`, `events`, `errors`, `lifecycle`, `stalls`, `stall-detection`, `cpu-intensive`, `sandboxed`, `options`, `retention` (`test/docs-worker-guide/*.test.ts`) |
| Cron (5) | `overview`, `recipes`, `repeat-pattern-runaway`, `repeat-pattern-chain`, `reference` (`test/docs-cron-guide/*.test.ts`) |
| DLQ (6) | `overview`, `operations`, `queue-api`, `auto-retry`, `configuration`, `reference` (`test/docs-dlq-guide/*.test.ts`) |
| Flow (4) | `overview`, `patterns`, `failures`, `reference` (`test/docs-flow-guide/*.test.ts`) |

Fail-closed durable persistence faults are additionally covered by `test/repro-durable-persistence-rejection.test.ts` (deterministic rejection across single/batch/parent-link/pin/retry) and `test/repro-disk-full.test.ts` (real 16 MiB tmpfs `SQLITE_FULL` recovery in the Proxmox Debian 13 VM gate, embedded and TCP).

## Script Evidence Matrix (`scripts/tcp/` & `scripts/embedded/`)

`run-all-tests.ts` discovers every `test-*.ts` file automatically. Shared parity contracts live in `scripts/shared/` (`scripts/shared/test-summary.ts` is the summary parser; see [Testing](../testing.md#tcp-suite-isolation)).

### Queue

| Guide section | TCP (`scripts/tcp/`) | Embedded (`scripts/embedded/`) |
| --- | --- | --- |
| Overview & Adding Jobs | `test-basic-operations.ts`, `test-batch-operations.ts` | `test-basic-operations.ts`, `test-batch-operations.ts` |
| Deduplication | `test-unique-jobs.ts`, `test-dedup-tcp.ts` | `test-unique-jobs.ts` |
| Querying & Control | `test-query-operations.ts`, `test-queue-control.ts`, `test-bullmq-queue-methods.ts` | `test-query-operations.ts`, `test-queue-control.ts`, `test-bullmq-queue-methods.ts` |
| Progress, Logs & Deps | `test-job-progress.ts`, `test-job-dependencies.ts` | `test-job-progress.ts`, `test-job-dependencies.ts` |
| Rate Limits & Concurrency | `test-rate-limiting.ts`, `test-concurrency.ts`, `test-rate-limit-window-parity.ts` | `test-rate-limiting.ts`, `test-concurrency.ts`, `test-rate-limit-window-parity.ts` |
| Job Groups & Queue Groups | `test-job-groups.ts`, `test-queue-group.ts`, `test-queue-group-advanced.ts` | `test-job-groups.ts`, `test-queue-group.ts` |
| Workers & Metrics | `test-worker-management.ts`, `test-monitoring.ts` | `test-worker-management.ts`, `test-monitoring.ts` |
| Namespaces & Batching | `test-prefix-key-parity.ts`, `test-batch-operations.ts` | `test-prefix-key-parity.ts`, `test-batch-operations.ts` |
| Job Options Reference | `test-advanced-job-options.ts`, `test-backoff-strategies.ts` | `test-advanced-job-options.ts`, `test-bullmq-job-options.ts`, `test-backoff-strategies.ts` |

### Worker

| Guide section | TCP (`scripts/tcp/`) | Embedded (`scripts/embedded/`) |
| --- | --- | --- |
| Overview & Concurrency | `test-basic-operations.ts`, `test-concurrency.ts`, `test-batch-operations.ts` | `test-basic-operations.ts`, `test-concurrency.ts`, `test-batch-operations.ts` |
| Job Object & Events | `test-job-progress.ts`, `test-job-management.ts`, `test-job-lifecycle-events.ts` | `test-job-progress.ts`, `test-job-advanced-methods.ts`, `test-queue-events.ts` |
| Errors, Retries & Shutdown | `test-retry-backoff.ts`, `test-timeout.ts`, `test-worker-lifecycle-parity.ts`, `test-graceful-shutdown.ts` | `test-retry-backoff.ts`, `test-timeout.ts`, `test-worker-lifecycle-parity.ts` |
| Heartbeats, Locks & Stalls | `test-stall-detection.ts`, `test-long-running-timeout.ts` | `test-stall-detection.ts`, `test-timeout.ts` |
| CPU-Intensive & Sandboxed | `test-sandboxed-workers.ts`, `test-sandboxed-worker-advanced.ts`, `test-stall-detection.ts` | `test-sandboxed-workers.ts`, `test-stall-detection.ts` |
| Options Reference | `test-concurrency.ts`, `test-worker-advanced.ts`, `test-timeout.ts` | `test-concurrency.ts`, `test-worker-advanced.ts`, `test-timeout.ts` |

For non-yielding CPU handlers, `test/docs-worker-guide/broker-process.ts` isolates the broker in a separate process so stall sweeps run while the worker event loop blocks and reclaim the stalled job.

### Cron & Dead Letter Queue

| Area / Section | TCP (`scripts/tcp/`) | Embedded (`scripts/embedded/`) |
| --- | --- | --- |
| Cron: Overview, Recipes, Schedulers, Reference | `test-cron-jobs.ts`, `test-cron-server.ts`, `test-cron-advanced.ts`, `test-bullmq-queue-methods.ts` | `test-cron-jobs.ts`, `test-cron-server.ts`, `test-cron-event-driven.ts`, `test-bullmq-queue-methods.ts` |
| DLQ: Overview, Operations, Queue API, Auto-Retry, Config, Reference | `test-dlq.ts`, `test-advanced-dlq.ts`, `test-dlq-patterns.ts`, `test-timeout.ts` | `test-dlq.ts`, `test-advanced-dlq.ts`, `test-timeout.ts` |

Key shared contracts in `scripts/shared/`:

- `advanced-dlq-contract.ts` & `advanced-dlq-auto-retry-contract.ts`: full failure history, filtering, deterministic pagination, stats, selective retry, `maxEntries`/`maxAge`, purge, and 100 ms background auto-retry bounded to terminal state (with 650 ms post-exhaustion observation).
- `stall-detection-contract.ts` & `timeout-contract.ts`: 100 ms sweep with 200 ms stall policy + 50 ms grace, 1 s heartbeat-protected execution, counter/event checks, and timeout failure-reason semantics (`maintenance-contract-support.ts` exposes cleanup errors).
- `workflow-contract.ts` (invoked by both `test-workflow-engine.ts` wrappers): 19 scenarios covering graphs, barriers, signals, 200 ms step / 1,000 ms signal timeouts, retries, compensation order, archival, and observers (default concurrency 5; 10 for the 5-execution fixture).

## Release Gate

```bash
bun run test:sandbox
bun run test:sandbox:sdk # required whenever sdk/ changes
```

## Related Docs

- [Documented Guide Audit](./documented-guide-audit.md) · [Core Public API E2E](./core-public-api-e2e.md) · [Testing](../testing.md)
