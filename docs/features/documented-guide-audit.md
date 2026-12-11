# Documented Guide and Core Engine Audit

> **Category:** Verification · **Source:** `test/docs-queue-guide/`, `test/docs-worker-guide/`, `test/docs-cron-guide/`, `test/docs-dlq-guide/`, `test/docs-flow-guide/`, `test/core-e2e/`

## Purpose

Executable documentation contract proving every applicable claim in the public Queue, Worker, Cron, DLQ, and Flow guides against both real broker paths:

- **Embedded:** in-process `QueueManager` backed by a unique temporary SQLite file.
- **TCP:** real TCP client connected to a fresh dynamic-port broker backed by a separate temporary SQLite file.

All tests exercise real queues, workers, locks, schedulers, restarts, Bun Worker threads, event subscriptions, persistence, and protocol frames — zero mock brokers or sentinel responses.

## Suite Scope

| Area | Guide pages | Executable files |
| --- | ---: | ---: |
| Queue | 13 | 15 |
| Worker | 11 | 12 |
| Cron and job schedulers | 4 | 5 |
| Dead-letter queue | 6 | 6 |
| FlowProducer | 4 | 4 |
| **Total** | **38** | **42** |

```bash
bun test test/docs-queue-guide/ test/docs-worker-guide/ \
  test/docs-cron-guide/ test/docs-dlq-guide/ test/docs-flow-guide/
# 652 tests, 1,944 assertions across 42 files
```

Adding the language-tab inventory and Queue snippet compiler brings the documentation contract to **721 tests / 2,140 assertions across 44 files**. Separately, the fail-closed public API compiler (`test/core-e2e/`) discovers **327 callable instance methods** and requires **617 applicable runtime cells** (313 embedded, 304 TCP; 621 tests total), outputting `artifacts/core-e2e/public-api-matrix.{md,json}`. Page-to-script traceability lives in [Documented Feature Verification](./documented-feature-verification.md).

## Verified Normative Contracts

Every guide suite proves the following contracts across embedded and TCP modes:

- **Queue & deduplication:** single/bulk adds, first-class `Job.name` separated from `job.data` (across engine, SQLite, protocol v3, MCP, Flow, DLQ, Worker, and all official SDKs), atomic TTL deduplication replacement across memory/write-buffer/SQLite, broker-wide custom-ID idempotency, terminal ID reuse, mixed priority + LIFO-before-FIFO total ordering, all per-state/generic queries with deterministic pagination and `end: -1` exhaustion past 1,000 TCP rows, bounded per-queue SQLite metrics/event journal (`getMetrics`, `trimEvents`), pause/resume/drain/obliterate/clean/promote/retry, global concurrency, token-bucket rate limits, `QueueGroup` isolation, BullMQ Pro job groups, namespaces, auto-batching, and store-and-forward fallback.
- **Worker & transport:** autorun/manual processing (`getNextJob()` exposing `ManualJob` with lease token), generation-aware redelivery and active-state lock-token enforcement, atomic rate and group-concurrency admission, broker-authoritative timeout/lease outcomes across Bun and all official SDKs (positional `ignoredIndices` on ACK batches), ordered non-blocking per-socket TCP write queues under backpressure, next-deadline timeout scheduling with chunked long timers, single-winner lock-expiry recovery emitting `stalled` before `failed`, unified `Job` lifecycle metadata serialization, `AbortSignal` cancellation, structural Observable results, `SandboxedWorker` threads, and graceful/forced shutdown.
- **Cron & schedulers:** CRUD/move/list/count/remove, inclusive zero-based `getJobSchedulers(start, end, asc)` pagination ordered by next run with scheduler-ID tie-breaker (`end: -1` remainder, descending default), 5/6-field expressions and shortcuts, SQLite restart recovery, overlap prevention, timezone, `skipIfNoWorker`, chunked far-future timers, and completion-chained `repeat` policies (`pattern`/`every`, offsets, limits, date windows, `updateData`).
- **DLQ:** terminal attempt history, retention/eviction (`maxEntries`, `maxAge`), filters, deterministic pagination, per-queue stats (`byQueue`), manual/filtered retry (`retryDlqByFilterAsync`), purge, and persistent exponential auto-retry.
- **Flow & workflow:** atomic graph creation/rollback, durable `parent: { id, queue }` dependency edges, cross-queue dependencies, falsy/null parent result reads, all child-failure policies, detach, unprocessed-child removal, stable `closing` promise, and owner-scoped workflow compensation recovery.
- **Isolation:** TCP suites always bind ephemeral OS-assigned listener ports and reject invalid endpoints before constructing clients.

## Explicit Capability Boundaries

Deliberate documented boundaries (not missing implementations):

- **23 legacy synchronous snapshot methods** are embedded-only because sync functions cannot await TCP round trips; their async companions are authoritative in both modes.
- **14 `TcpConnectionPool` methods** are TCP-only (no embedded cell).
- Synchronous TCP `retryDlqByFilter()` is a fire-and-forget compatibility call returning `0`; `retryDlqByFilterAsync()` returns the authoritative count.
- Non-yielding CPU work must run in a `SandboxedWorker` or yield to the event loop so broker lock, heartbeat, timeout, and stall loops can execute.
- `removeOnComplete` / `removeOnFail` accept `boolean`, integer `>= -1` (`0` = immediate removal, `N > 0` = keep newest `N`), or BullMQ `KeepJobs` objects `{ age?, count?, limit? }` (`age` in seconds, default `limit = 1000`).
- Direct debounce options are metadata-only; last-write-wins uses deduplication with `replace` (and optional `extend`).
- Atomic Flow creation rejects repeat, deduplication, debounce, and external-parent combinations that cannot roll back as one graph.
- Active-state transitions require an active lease and exact token when locked; administrative transitions apply only when unlocked.

## Verification Rules

- Every confirmed defect keeps a focused regression test that failed before the fix and exercises real public/persistence paths (no `test.failing`, skips, or mocks).
- Transport-neutral claims run the same assertion body in embedded and TCP harnesses.
- New public instance methods fail `bun run test:core-e2e` until every applicable runtime cell executes a real operation.
- Lifecycle, persistence, ordering, dependency, dedup, lease, limiter, counter, or temporal-index changes require `bun run test:model`; every code change requires `bun run test:sandbox` (plus `bun run test:sandbox:sdk` for `sdk/`).

## Related Docs

- [Documented Feature Verification](./documented-feature-verification.md) · [Core Public API E2E](./core-public-api-e2e.md) · [Model-Based Testing](./model-based-testing.md) · [Testing](../testing.md)
