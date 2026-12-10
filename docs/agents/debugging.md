# Debugging and Profiling (agents)

Debug endpoints, memory debugging and the CPU/heap profiling rules, moved verbatim
from the root `CLAUDE.md`; this introduction is new. `AGENTS.md` carried the same
five profiling rules in equivalent wording; its explicit sentences are kept at the
end ([From AGENTS.md](#from-agentsmd)). For the step-by-step 5-layer workflow
(baseline, 4,000 Hz CPU profiles, separate JSON/Markdown heap profiles, 5-cycle
leak proof, `mimallocDump`, Linux `perf` + FlameGraph SVG, and Proxmox VM lab
setup), load the [bunqueue-profiling](../../.agents/skills/bunqueue-profiling/SKILL.md)
skill, its [Linux perf & leaks reference](../../.agents/skills/bunqueue-profiling/references/linux-perf-and-leaks.md),
its [Level 2 eBPF, Off-CPU, Open-Loop HDR, GC & SQLite plan reference](../../.agents/skills/bunqueue-profiling/references/advanced-ebpf-and-openloop.md),
and its [Level 3 Zero-Blind-Spot Sandbox reference](../../.agents/skills/bunqueue-profiling/references/level3-zero-blind-spot-sandbox.md).
Benchmarks follow [Benchmarks are native](../testing.md#benchmarks-are-native)
and [Benchmarking and Performance Evidence](../features/benchmarks.md). Index:
[docs/agents/README.md](./README.md).

## Debug Endpoints

```bash
curl http://localhost:6790/health     # Health + memory (unauthenticated; same for /healthz, /live, /ready)
# When AUTH_TOKENS is configured, /heapstats and POST /gc require -H "Authorization: Bearer <token>":
curl -H "Authorization: Bearer <token>" http://localhost:6790/heapstats  # Object breakdown
curl -X POST -H "Authorization: Bearer <token>" http://localhost:6790/gc # Force GC
```

## Memory Debugging

```typescript
import { heapStats } from 'bun:jsc';
Bun.gc(true);
const stats = heapStats();
console.log(stats.objectCount, stats.objectTypeCounts);

// Check internal collections
const mem = queueManager.getMemoryStats();
// jobIndex, completedJobs, processingTotal, queuedTotal, temporalIndexTotal
```

## Mandatory Extended Full-Surface Profiling (Features, APIs & All SDKs)

Every full bunqueue profiling campaign MUST extend across **all features, every server/storage/transport API, and all 4 official SDKs + every SDK function** (never stop at core `PUSH`/`PULL`/`ACK` benchmarks):

- **Server, Storage & Protocol APIs:** Embedded, SQLite WAL, TCP, PostgreSQL 17-19, and `1.5 ms` Cloud VPC RTT (`PUSH`/`PULL`/`ACK`/`FAIL` single & batch, retries/DLQ, delayed, priorities, FIFO groups, weighted TPM rate limits, capability tags + PG partial GIN, `minWaitMs`/`minWaiting` overflow, FlowProducer DAGs, obliterate, crash recovery).
- **Workflow Engine (`bunqueue/workflow`):** linear, parallel, saga rollbacks, `waitFor`/signal, timers/sleep, idempotency on both SQLite WAL (`PRAGMA` + `EXPLAIN QUERY PLAN`) and PostgreSQL (`pg_stat_statements` + `auto_explain`).
- **HTTP, Streaming, Observability & AI Surfaces:** REST throughput, paginated `/jobs/list?asc=false` (`10k+` jobs), `/dashboard` + `/dashboard/queues` + `/prometheus` (`100+` queues), 100-client live SSE fan-out (`GET /jobs/:id/stream` including silent TTFT/idle-timeout checks), 100-client WebSocket fan-out, `SandboxedWorker` IPC vs direct Worker, `Bunqueue` Simple Mode (`middleware`, `batch`, `priorityAging`), high-density Crons (`1,000+` SQLite / `500+` PG), `AgentJournal` SQLite, `bunqueue-mcp` Streamable HTTP (`25+` concurrent sessions), and native TLS + live `SIGHUP` + Unix socket.
- **All 4 Official SDKs + Every SDK Function (`sdk/`):** profile single & batch `push`/`addBulk`, Worker pull/concurrency/ack-batching/heartbeat/drain, FlowProducer, Cron/JobSchedulers, streaming/SSE, groups/rate-limits/tags/overflow, serialization/framing allocations, and mutex/event-loop contention across:
  - **TypeScript (`bunqueue/client`):** Bun, Node.js, Deno, Cloudflare Workers (`--cpu-prof` / `--cpu-prof-md`)
  - **Python (`sdk/python`):** `cProfile` + `pstats` (`tottime`/`cumtime`), RSS, msgpack/asyncio framing
  - **Go (`sdk/go`):** `runtime/pprof` CPU, heap (`alloc_space`/`alloc_objects`), block, and mutex profiles + `runtime.MemStats`
  - **Rust (`sdk/rust`):** `--release` throughput, phase timing, serialization/buffer/lock audit

## CPU and Memory Profiling

- Profile a representative full workload for long enough to collect meaningful
  samples; a smoke run only validates the harness. Use fresh process/state and a
  separate unprofiled baseline. Profiled timings are diagnostic, not publishable
  benchmark results.
- Generate both CPU views in one native run (use `--cpu-prof-interval=250` for
  4,000 Hz resolution):
  `bun --cpu-prof --cpu-prof-md --cpu-prof-interval=250 --cpu-prof-dir=<artifact-dir> <workload>`.
  Triage self/total time and callers in Markdown, then inspect the `.cpuprofile`
  in Chrome DevTools or VS Code.
- Generate heap formats in separate native runs because `--heap-prof-md`
  overrides `--heap-prof` when combined:
  `bun --heap-prof --heap-prof-dir=<artifact-dir> <workload>` and
  `bun --heap-prof-md --heap-prof-dir=<artifact-dir> <workload>`. Exercise cleanup
  and exit normally (`SIGTERM` on `src/main.ts`, never `SIGKILL`) so the
  snapshots are written.
- Prove leaks with repeated workload/cleanup cycles (`C1 -> C5`) at equivalent
  checkpoints. After double `Bun.gc(true)`, record `bun:jsc` `heapStats()`,
  `process.memoryUsage()`, `QueueManager.getMemoryStats()`, Linux
  `/proc/self/smaps_rollup`, and `C1`/`C5` `Bun.generateHeapSnapshot('v8')`
  snapshots; compare retained types and retainer chains, not RSS alone.
- Bun has separate JavaScriptCore and native heaps. Use snapshots/stats for JS
  retention and opt-in `Bun.unsafe.mimallocDump()` (writes directly to `stderr`,
  returns `undefined`) for native allocation. On dedicated Linux/Proxmox VMs
  (`--cpu host`, `perf_event_paranoid=-1`, `kptr_restrict=0`), pair with
  `perf stat -p <pid> -- <driver>` and
  `perf record -F 999 -e cpu-clock -g --call-graph dwarf,16384 -p <pid>` +
  FlameGraph SVG to attribute C++, JSC GC, SQLite `fsync`, and syscall hotspots.
  Never expose profiles through an unauthenticated endpoint: snapshots may
  contain job payloads or secrets. Keep outputs under ignored `artifacts/`.

## From AGENTS.md

Sentences of the `AGENTS.md` profiling rules that the list above words differently,
moved verbatim:

- RSS growth alone is not proof of a leak.
- Never expose profiling as an unauthenticated endpoint; snapshots may contain job
  payloads or secrets. Store outputs only under ignored `artifacts/`.
