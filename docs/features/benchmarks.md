# Benchmarking and Performance Evidence

> **Category:** Engineering tooling · **Primary runners:** `bench/{workflow-engine.ts,workflow-engine/scale.ts,postgres-versions.ts,tcp-bench.ts,fix-impact.ts,comparison/run.ts,vs-bullmq/src/run.ts}`, `src/benchmark/million-jobs.bench.ts`

## Evidence Levels & Measurement Contract

Tests prove correctness; benchmarks measure a named operation under a named topology. Docker results are **never** publishable performance figures (containers share host kernel/scheduler/I/O).

| Level | Requirements | Intended use |
| --- | --- | --- |
| Publication | Fresh process/state per sample, warm-up discarded, repeated samples, median + p05/p95/CV, native host, exact integrity checks, raw JSON artifacts | Public docs, release notes, capacity planning |
| Engineering | Controlled fresh state + correctness checks, fewer samples or narrow harness | Regression analysis and tuning |
| Diagnostic | Single process, accumulated state, or timing-only | Bottleneck hunting (never headline claims) |
| Functional | Correctness script printing incidental timings | Correctness only |

**Publishable native contract:**
1. Record Git revision, worktree status, Bun version, OS, CPU/cores, RAM, power mode, and virtualization status; stop containers and competing workloads first.
2. Use a fresh Bun process, unique queue names, dynamic ports, and fresh SQLite paths per sample (TCP Workflow samples use separate client workflow DB and broker DB).
3. Discard >= 1 warm-up process; report median, tails (p05/p95 or min/max), CV, and latency percentiles (never max alone).
4. Reconcile exact accepted/delivered/completed/failed/duplicate/missing IDs (plus steps/signals/compensations for workflows) and close/remove DB + `-wal`/`-shm` files cleanly.
5. Retain raw JSON/logs alongside derived reports (public PostgreSQL reports publish raw artifacts + SHA-256 manifest under `docs/public/benchmarks/postgres/<date>/`).
6. Label persistence and topology explicitly: **embedded in-memory**, **embedded on-disk**, **TCP on-disk**, **buffered** vs **`durable: true`**, and disclose any override of `RATE_LIMIT_MAX_REQUESTS` (default 10,000 req/60 s).

## Runner Catalogue

### Maintained Publication & Engineering Runners

| Runner | Scope & Notes |
| --- | --- |
| `bench/vs-bullmq/src/run.ts` | Isolated-CPU (`taskset`, `BROKER_CPUS`/`CLIENT_CPUS`) bunqueue vs BullMQ + Redis (Node & Bun clients); `export.ts` (with optional `BENCH_BUNQUEUE_VERSION` override) writes `docs/src/data/benchmark-vs-bullmq.json` and `page.ts` regenerates `/guide/bullmq-benchmark/`. Latest campaign: `2026-12-19T22-39-57-668Z` (bunqueue 2.10.2 on Bun 1.5.0 vs BullMQ 6.7.12 + Redis 8.10.2 on Ryzen 9 9950X Debian 13 Proxmox KVM VM, 5 reps + warm-up). |
| `bench/postgres-versions.ts` | Native PostgreSQL 17–19 (1, 2, 4 brokers), fresh cluster/processes per sample, rotated order, exact deadlock/spill/ID evidence. |
| `bench/workflow-engine.ts` (`bun run bench:workflow`) | 4 scenarios (`linear`, `parallel`, `compensation`, `signal`), embedded & TCP, fresh process/DB per sample; controlled via `BENCH_{MODE,SCENARIOS,RUNS,WARMUPS,N_*,CONCURRENCY,START_BATCH,OUTPUT,COMMAND_TIMEOUT}`. Non-zero exit, conservation error, or unexpected stderr aborts. |
| `bench/workflow-engine/scale.ts` (`bun run bench:workflow:scale`) | Horizontal multi-engine scale curve (`1,4,8,12` instances, wall-clock barrier, speedup/efficiency/RSS/CPU). Set and disclose `RATE_LIMIT_MAX_REQUESTS` when measuring above the 10k safety cap. |
| `bench/fix-impact.ts` | Cross-revision A/B harness with exact correctness oracle (`--only=pull-group-head-of-line`, `--only=queue-paths`); failed oracles mark results non-comparable. |
| `bench/tcp-bench.ts` | Pipelined push, `PUSHB`, sequential RTT on fresh broker/DB with derived non-bottlenecking rate limit. |
| `bench/comparison/run.ts` | bunqueue TCP/SQLite vs BullMQ/Redis (`BENCH_{BUNQUEUE,REDIS}_{HOST,PORT}`, `BENCH_RUN_ID`, `BENCH_ITERATIONS`). |
| `src/benchmark/million-jobs.bench.ts` | Internal in-memory batched push/process lifecycle with dual integrity sets. |

### Targeted Diagnostics (Non-Publication)

`bench/comprehensive.ts` (embedded is in-memory unless `BUNQUEUE_DATA_PATH` is set; resets manager per scale), `bench/pushbulk-delta.ts` (embedded in-memory unless `BUNQUEUE_DATA_PATH` is set), `bench/tcp-process-sweep.ts`, `bench/local-autobatch.ts`, `bench/job-list-perf.ts`, `bench/sqlite-lifecycle-batching.ts`, `scripts/bench-tcp-batch-notify.ts`, `scripts/tcp/bench-flow-parallel.ts`, and `src/benchmark/{dependency-latency,algorithm-optimizations,throughput,worker,stress}.bench.ts`. Scripts `src/benchmark/{completed-events,event-payload-test,full-client-test,full-features-test,ultimate-test}.bench.ts` are functional exercises only.

## Related Docs

- [Testing](../testing.md) · [Workflow Engine](./workflow-engine.md) · [Client Transport](./client-transport.md) · [Persistence](./persistence.md)
- Historical reports in `docs/benchmarks/` (`performance-stability-2026-11-15.md`, `postgres-hot-path-optimizations-2026-09-03.md`, `job-groups-2026-08-31.md`, `postgres-versions-2026-08-26.md`, `postgres-performance-analysis-2026-08-26.md`, `native-engineering-2026-08-03.md`).
