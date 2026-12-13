# Debugging and Profiling (agents)

Debug endpoints, memory inspection, and mandatory profiling rules. For the step-by-step 5-layer workflow, load [bunqueue-profiling](../../.agents/skills/bunqueue-profiling/SKILL.md) and its references ([Linux perf & leaks](../../.agents/skills/bunqueue-profiling/references/linux-perf-and-leaks.md), [Level 2 eBPF, Off-CPU, Open-Loop HDR, GC & SQLite](../../.agents/skills/bunqueue-profiling/references/advanced-ebpf-and-openloop.md), [Level 3 Zero-Blind-Spot Sandbox](../../.agents/skills/bunqueue-profiling/references/level3-zero-blind-spot-sandbox.md)). Benchmarks follow [Benchmarks are native](../testing.md#benchmarks-are-native) and [Benchmarks](../features/benchmarks.md). Index: [docs/agents/README.md](./README.md).

## Debug Endpoints & Memory Inspection

```bash
curl http://localhost:6790/health                                        # Health + memory (unauthenticated; also /healthz, /live, /ready)
curl -H "Authorization: Bearer <token>" http://localhost:6790/heapstats  # Object breakdown (auth required when AUTH_TOKENS set)
curl -X POST -H "Authorization: Bearer <token>" http://localhost:6790/gc # Force GC (auth required when AUTH_TOKENS set)
```

```typescript
import { heapStats } from 'bun:jsc';
Bun.gc(true);
const stats = heapStats();                     // objectCount, objectTypeCounts
const mem = queueManager.getMemoryStats();     // jobIndex, completedJobs, processingTotal, queuedTotal, temporalIndexTotal
```

## Mandatory Full-Surface Profiling Coverage

Every full profiling campaign MUST cover **all features, all server/storage/transport APIs, and all 4 official SDKs + every SDK function**:

- **Server, Storage & Protocol:** Embedded, SQLite WAL, TCP, PostgreSQL 17-19, and `1.5 ms` Cloud VPC RTT (`PUSH`/`PULL`/`ACK`/`FAIL` single & batch, retries/DLQ, delayed, priorities, FIFO groups, weighted TPM rate limits, capability tags + PG partial GIN, `minWaitMs`/`minWaiting` overflow, FlowProducer DAGs, obliterate, crash recovery).
- **Workflow Engine (`bunqueue/workflow`):** linear, parallel, saga rollbacks, `waitFor`/signal, timers/sleep, idempotency on SQLite WAL (`PRAGMA` + `EXPLAIN QUERY PLAN`) and PostgreSQL (`pg_stat_statements` + `auto_explain`).
- **HTTP, Streaming, Observability & AI:** REST throughput, paginated `/jobs/list?asc=false` (`10k+` jobs), `/dashboard` + `/dashboard/queues` + `/prometheus` (`100+` queues), 100-client live SSE fan-out (`GET /jobs/:id/stream` + silent TTFT/idle checks), 100-client WebSocket fan-out, `SandboxedWorker` IPC vs direct Worker, `Bunqueue` Simple Mode (`middleware`, `batch`, `priorityAging`), high-density Crons (`1,000+` SQLite / `500+` PG), `AgentJournal` SQLite, `bunqueue-mcp` Streamable HTTP (`25+` concurrent sessions), native TLS + live `SIGHUP` + Unix socket.
- **All 4 Official SDKs (`sdk/`):** single/batch push, worker pull/concurrency/ack-batching/heartbeat/drain, FlowProducer, Cron/Schedulers, streaming/SSE, groups/limits/tags/overflow, framing/allocations, and lock/loop contention across:
  - **TypeScript (`bunqueue/client`):** Bun, Node.js, Deno, Cloudflare Workers (`--cpu-prof` / `--cpu-prof-md`)
  - **Python (`sdk/python`):** `cProfile` + `pstats` (`tottime`/`cumtime`), RSS, msgpack/asyncio framing
  - **Go (`sdk/go`):** `runtime/pprof` CPU, heap (`alloc_space`/`alloc_objects`), block, mutex + `runtime.MemStats`
  - **Rust (`sdk/rust`):** `--release` throughput, phase timing, serialization/buffer/lock audit

## CPU and Memory Profiling Rules

- Profile representative full workloads on fresh processes against a separate unprofiled baseline; profiled runs are diagnostic, never publishable benchmarks.
- **CPU (both formats in one 4,000 Hz run):** `bun --cpu-prof --cpu-prof-md --cpu-prof-interval=250 --cpu-prof-dir=<artifact-dir> <workload>`. Triage Markdown first, then inspect `.cpuprofile` in Chrome DevTools or VS Code.
- **Heap (two separate runs — `--heap-prof-md` overrides `--heap-prof`):** run `--heap-prof` and `--heap-prof-md` separately with cleanup and graceful exit (`SIGTERM` on `src/main.ts`, never `SIGKILL`) so snapshots flush.
- **Leak proof (`C1 -> C5`):** repeat workload + cleanup cycles; after double `Bun.gc(true)`, record `heapStats()`, `process.memoryUsage()`, `QueueManager.getMemoryStats()`, Linux `/proc/self/smaps_rollup`, and `C1`/`C5` `Bun.generateHeapSnapshot('v8')`. Compare retained types and retainer chains — RSS growth alone is not proof of a leak.
- **Native heap & kernel attribution:** pair JS snapshots with opt-in `Bun.unsafe.mimallocDump()` (writes to `stderr`, returns `undefined`) for native memory. On dedicated Proxmox Linux VMs (`--cpu host`, `perf_event_paranoid=-1`, `kptr_restrict=0`), pair with `perf stat -p <pid> -- <driver>` and `perf record -F 999 -e cpu-clock -g --call-graph dwarf,16384 -p <pid>` + FlameGraph SVG.
- **Verify findings before reporting (no unverified theories):** never report a profiler sample, synthetic `EXPLAIN` probe, or sanitized client error (`Internal server error`, `Command timeout`) as a confirmed bug or missing index without first reading `file:line`, grepping real production callers and migrations, checking intentional security/concurrency invariants, and inspecting raw server/DB logs.
- **Security & hygiene:** never expose profiling on an unauthenticated endpoint (snapshots may contain job payloads or secrets); write all outputs only under ignored `artifacts/`.
