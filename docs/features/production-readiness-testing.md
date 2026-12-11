# Production Readiness End-to-End Testing

> **Category:** Verification · **Source:** `test/production-readiness-e2e.test.ts`, `test/production-backpressure-torture.test.ts`

## Purpose

Deterministic end-to-end acceptance and durable-backlog stress suites driving public `Queue`/`Worker` APIs over real loopback TCP sockets backed by temporary SQLite databases. They complement unit, embedded, TCP script, model-based, and sandbox suites (they are acceptance/stress evidence, not publishable throughput benchmarks or `SIGKILL` crash tests).

## Production Readiness Scenario (`test/production-readiness-e2e.test.ts`)

Models a durable order-processing workload across two graceful broker restarts:

1. Producer connects over TCP, sets a server-side concurrency limit, and enqueues a durable mixed batch (normal, prioritized, delayed, transient-failing, permanent-failing, and duplicate custom-ID jobs).
2. Broker gracefully restarts before workers connect.
3. Two workers with combined local concurrency exceeding the broker limit process jobs with lock renewal, retry transient errors, and route exhausted failures to DLQ while HTTP health and Prometheus metrics are checked.
4. Broker restarts a second time; a fresh client verifies final state from recovered SQLite.

**Checked invariants:** zero job loss across both restarts; duplicate custom ID executes once; successful application effects occur exactly once despite retries; priority and delay ordering respected; persisted server concurrency limit enforced across restarts; final counts, individual states, health, global completion gauge, and per-queue DLQ gauge agree; zero resurrected work after the second restart.

```bash
BUNQUEUE_EMBEDDED=1 bun test test/production-readiness-e2e.test.ts
```

Uses dynamic ports, unique queue/temp SQLite dirs, and full cleanup on failure.

## Flow Durability Crash Matrix

Deterministic crash/retention regressions complementing production readiness:

- `test/repro-model-flow-batch-parent-persistence.test.ts`: interrupts single and optimized batch ACK paths before dependency flushing.
- `test/repro-dependency-completion-retention.test.ts`: low retention caps, restart/eviction pressure, custom-ID reuse, late ACK after stall, obliterate, and injected SQLite transaction failure.
- `test/repro-dependency-completion-pinning.test.ts`: oversized `ACKB`, late/shared parents, reduced-cap recovery, and parent obliteration.

Together they prove a removed child retains either its live row or one durable payload-free proof (never neither), live reverse edges own their proof until checkpoint, and recovery is idempotent.

## Durable Backpressure Torture (`test/production-backpressure-torture.test.ts`)

Enqueues a full durable backlog offline, restarts the broker to verify SQLite reconstruction, then drains with 4 TCP workers (128 aggregate slots), batched pulls/ACKs, lock renewal, and concurrent HTTP health probes. Asserts unique IDs, zero errors/failures, exact single effect + completion event per job, bounded health p99, and exact SQLite terminal count (default `5,000` jobs in sandbox):

```bash
PRODUCTION_BACKPRESSURE_JOBS=100000 \
RATE_LIMIT_MAX_REQUESTS=1000000 \
bun test test/production-backpressure-torture.test.ts
```

Raise `RATE_LIMIT_MAX_REQUESTS` explicitly above the `10,000 / 60 s` anti-abuse default when benchmarking raw protocol capacity.

## Weekly SDK Soaks & Fixture Isolation

- Scheduled 15-minute SDK soak profiles run with `RATE_LIMIT_MAX_REQUESTS=1000000` so long-lived test connections do not hit the anti-abuse cap; push/PR CI retains the `10,000` production default. Weekly dependency advisories run in the separate `SDK Security` workflow.
- **Fixture port rule:** TypeScript SDK fixtures reserve only `TCP_PORT` and set `HTTP_PORT=0` for kernel-allocated HTTP ports — never derive HTTP as `TCP_PORT + 1` (causes bind collisions in parallel runs).

## Related Docs

- [Model-Based Testing](./model-based-testing.md) · [Core Public API E2E](./core-public-api-e2e.md) · [Benchmarks](./benchmarks.md) · [Testing](../testing.md)
