---
name: bunqueue-profiling
description: 'Runs professional multi-layer CPU, memory, heap, leak-proof, native allocator (mimalloc), and Linux kernel perf/FlameGraph profiling on bunqueue with Bun 1.4+. Use when profiling CPU hotspots, investigating memory growth or leaks, capturing Chrome DevTools CPU/heap snapshots, separating JSC JS heap from native SQLite/mimalloc memory, or running a dedicated Linux/Proxmox profiling lab. Not for publishable macOS benchmark tables (docs/features/benchmarks.md) or validation gates (bunqueue-running-gates).'
license: MIT
metadata:
  short-description: Professional 5-layer CPU, heap, leak, mimalloc, and Linux perf profiling for bunqueue
---

# Profiling bunqueue

Use this procedure for rigorous, evidence-backed CPU, memory, native-allocator, and Linux kernel profiling of bunqueue (server, SQLite WAL, PostgreSQL HA, embedded runtime, or client). The repository rules live in [CLAUDE.md](../../../CLAUDE.md), [AGENTS.md](../../../AGENTS.md), and [docs/agents/debugging.md](../../../docs/agents/debugging.md); this skill defines the repeatable 5-layer workflow and its traps.

Full runnable templates, Linux `perf` + FlameGraph commands, `smaps_rollup` / `mimalloc` interpretation tables, and Proxmox VM setup live in [references/linux-perf-and-leaks.md](references/linux-perf-and-leaks.md). When a bottleneck needs deeper kernel, Off-CPU, open-loop tail-latency, GC-pause, or SQLite query-plan attribution, escalate to [references/advanced-ebpf-and-openloop.md](references/advanced-ebpf-and-openloop.md). For pre-release zero-blind-spot audits (PostgreSQL 18/19 nested `COMMIT` trigger plans + `pg_stat_io` bytes, `bun:jsc` JIT tier/OSR/`StructureID` Butterfly polymorphism, Red/Blue Differential FlameGraphs, core-pinned `A-B-B-A` Zen 5 PMU, eBPF `io_uring`/TCP byte histograms, SQLite VDBE opcodes, and `1.5 ms` Cloud VPC `tc netem` RTT amplification), escalate to [references/level3-zero-blind-spot-sandbox.md](references/level3-zero-blind-spot-sandbox.md).

## Full-Surface Coverage Mandate (Every Function, API & SDK)

Never restrict a profiling campaign to only core `PUSH`/`PULL`/`ACK`. Every full bunqueue profiling pass MUST cover **all subsystems, public APIs, storage backends, transports, and official SDKs** so hidden bottlenecks, timeout mismatches, or `PRAGMA`/SQL regressions cannot hide outside the hot queue path:

1. **Core Queue & Worker Hot Paths (Embedded, SQLite WAL, TCP, PostgreSQL 17-19, VPC `1.5 ms` RTT):** single + batch `PUSH`/`PULL`/`ACK`/`FAIL`, retries/backoff, delayed jobs, priorities, FIFO groups (`groupId`), weighted TPM rate limits (`weight`), capability tags (`tags` + PG partial GIN), overflow predicates (`minWaitMs`/`minWaiting`), FlowProducer DAGs, DLQ/obliterate, and crash recovery.
2. **Workflow Engine (`bunqueue/workflow` on SQLite WAL & PostgreSQL):** linear chains, parallel branches, saga compensations, `waitFor`/signal park+resume, timers/sleep, idempotency, SQLite `PRAGMA` + `EXPLAIN QUERY PLAN`, and PostgreSQL `pg_stat_statements` + `auto_explain`.
3. **HTTP REST, SSE, WebSocket & Observability:** high-concurrency REST writes, paginated `/jobs/list?asc=false` on large queues (`10k+` jobs), `/dashboard` + `/dashboard/queues` + `/prometheus` on `100+` queues, 100-client live SSE fan-out (`GET /jobs/:id/stream` including silent TTFT/idle-timeout checks before first token!), and 100-client WebSocket fan-out (`/ws/queues/:q`).
4. **Isolation & Developer Modes:** `SandboxedWorker` multi-process IPC overhead vs direct `Worker`, plus `Bunqueue` Simple Mode (`middleware`, `batch` accumulator, `priorityAging` sweeps).
5. **High-Density Cron Scheduler:** `1,000+` concurrent interval + 5/6-field crons on SQLite WAL and `500+` on PostgreSQL (`upsert`, `CronList`, live tick firing, `pg_stat_statements`).
6. **AI Agent Infrastructure:** `AgentJournal` SQLite throughput (`events`, fresh & cached `runAgentEffect`, `replay()`, `PRAGMA`/`EXPLAIN QUERY PLAN`) and `bunqueue-mcp` Streamable HTTP (`25+` concurrent authenticated sessions, `tools/call` latency/RSS).
7. **Transport Security & Operations:** Native TLS vs Plain TCP throughput across `1 KB` and `64 KB` payloads, live `SIGHUP` certificate reload latency mid-drain, and Unix domain socket transport.
8. **All 4 Official SDKs + Every SDK Function (`sdk/`):** profile **every public SDK function and worker path** — single & batch `push`/`addBulk`, Worker pull/concurrency/ack-batching/heartbeat/drain, FlowProducer DAGs, Cron/JobSchedulers, live job streaming/SSE, FIFO groups/TPM weights/tags/overflow, TLS, serialization/framing allocations, and mutex/event-loop contention — across:
   - **TypeScript (`bunqueue/client`):** Bun, Node.js, Deno, and Cloudflare Workers (`--cpu-prof` / `--cpu-prof-md`)
   - **Python (`sdk/python`):** `cProfile` + `pstats` (`tottime` & `cumtime`), RSS, msgpack/asyncio framing
   - **Go (`sdk/go`):** `runtime/pprof` CPU, heap (`alloc_space` / `alloc_objects`), block, and mutex profiles + `runtime.MemStats`
   - **Rust (`sdk/rust`):** `--release` throughput, phase breakdown, serialization/buffer/lock audit

## The 5-layer profiling workflow (+ Level 2 & Level 3 escalation)

Always start each run with a **fresh process, fresh temporary SQLite directory (or isolated PostgreSQL namespace), and loopback/authenticated endpoints**. Keep all output under gitignored `artifacts/profiling-<tag>/` because CPU/heap snapshots may contain payloads or tokens.

1. **Layer 1: Unprofiled baseline.**
   Run the representative full workload (not a tiny smoke test) with zero profiler flags first. Record throughput (`pushJobsPerSec`, `endToEndJobsPerSec`), pickup latency (`p50`/`p95`/`p99`/`p99.9`), authenticated `GET /heapstats` (`memory`, `heap`, `collections`), and OS CPU/RSS via `pidstat`. Profiled runs are diagnostic only, never publishable benchmark claims.
2. **Layer 2: High-resolution native Bun CPU profile (`4,000 Hz`).**
   Generate both Chrome DevTools/Speedscope JSON and grep-friendly Markdown in one fresh run:
   ```bash
   bun --cpu-prof --cpu-prof-md --cpu-prof-interval=250 \
     --cpu-prof-dir=artifacts/profiling/cpu --cpu-prof-name=broker-cpu \
     run src/main.ts
   ```
   Triage `Self%` and `Total%` hot functions in `broker-cpu.md`, then inspect full call trees in `broker-cpu.cpuprofile`.
3. **Layer 3: Separate heap profiles + 5-cycle leak-proof + native heap split.**
   - **Run 3A (JSON):** `bun --heap-prof --heap-prof-dir=artifacts/profiling/heap-json --heap-prof-name=broker-heap.heapprofile run src/main.ts`
   - **Run 3B (Markdown):** `bun --heap-prof-md --heap-prof-dir=artifacts/profiling/heap-md --heap-prof-name=broker-heap.md run src/main.ts`
   - **Run 3C (Leak-proof & JSC vs native split):** Run `5` identical `workload -> drain -> obliterate` cycles (plus a peak retention checkpoint such as `1,000,000` queued `CompactJob`s if testing footprint). At `C0` and every `C1..C5` checkpoint, call `Bun.gc(true)` twice with a short yield and record:
     - `bun:jsc` `heapStats()` (`heapSize`, `heapCapacity`, `extraMemorySize`, `objectCount`, `protectedObjectCount`, `objectTypeCounts` C1->C5 delta)
     - `Bun.generateHeapSnapshot('v8')` at `C1` and `C5` for retainer-chain diffing in Chrome DevTools
     - `QueueManager.getMemoryStats()` (every internal collection must return to `0` after `obliterate`)
     - `process.memoryUsage()` (`rss`, `heapUsed`, `external`, `arrayBuffers`)
     - `Bun.unsafe.mimallocDump()` (native allocator bins/arenas/purges) and Linux `/proc/self/smaps_rollup` (`Rss`, `Pss`, `Anonymous`, `Private_Dirty`) + `/proc/self/status` (`VmHWM`, `Threads`, `FDSize`)
4. **Layer 4: Linux kernel `perf` hardware counters & native FlameGraph SVG.**
   On a dedicated Linux host or Proxmox VM (`--cpu host`, `kernel.perf_event_paranoid=-1`, `kernel.kptr_restrict=0`):
   - Capture IPC, cache misses, branch misses, context switches, and page faults by wrapping the driver directly with `perf stat -p "$BROKER_PID"` (auto-falling back to software counters if PMU events are unavailable).
   - Capture C++/JSC GC/SQLite WAL/Zig/kernel syscall stacks at `999 Hz` with `perf record -F 999 -e cpu-clock -g --call-graph dwarf,16384 -p "$BROKER_PID"` and render an interactive SVG via `stackcollapse-perf.pl | flamegraph.pl` plus `perf report --stdio --no-children`.
5. **Layer 5: Triage, Level 2 escalation, and root-cause attribution.**
   Correlate all four layers before proposing an optimization or declaring a leak:
   - **JS leak:** `objectCount` / `jscHeapSize` / specific `objectTypeCounts` climb linearly from `C1` to `C5` after `Bun.gc(true)`, or `QueueManager.getMemoryStats()` fails to return to `0` (also check `clientJobsTotal` and `temporalIndexTotal` immediately after bursts!).
   - **Native/SQLite/mimalloc growth vs churn:** `objectCount` and `jscHeapSize` stay flat (`delta <= 0`), `protectedObjectCount` stays flat, all `QueueManager` collections return to `0`; compare `C1` vs `C5` `mimallocDump` `current` + `peak rss` (leak) against `total` + `total#` (hot buffer churn).
   - **CPU bound vs Off-CPU I/O bound:** when CPU utilization is low (`< 60%`) or `bun:sqlite` dominates `> 60%`, escalate to [references/advanced-ebpf-and-openloop.md](references/advanced-ebpf-and-openloop.md):
     1. **eBPF `bpftrace` kernel latency histograms + Off-CPU FlameGraph** (`fsync`/`fdatasync`, `pwrite64` write amplification, `futex`, `epoll_wait`/`epoll_pwait2`, `sched_switch` -> `broker-offcpu.svg`).
     2. **Coordinated-omission-free open-loop saturation knee** (`p50/p90/p95/p99/p99.9/p99.99/max` HDR across stepped arrival rates).
     3. **Paired In-Memory (`DATA_PATH=""`) 4,000 Hz CPU profile** to unmask pure TypeScript/MessagePack/heap/lock hotspots hidden behind disk I/O.
     4. **`BUN_JSC_logGC=1` GC pause tracing + `--preload` Event-Loop Lag HDR** to isolate JSC Eden/Full GC pauses from `fsync`/checkpoint stalls.
     5. **Extended PMU (`L1-dcache`, `dTLB`, `LLC`, `IPC`) + SQLite `PRAGMA` / `EXPLAIN QUERY PLAN` audit**.
   - **Zero-blind-spot release & Cloud/VPC audit (Level 3):** escalate to [references/level3-zero-blind-spot-sandbox.md](references/level3-zero-blind-spot-sandbox.md) to uncover sub-millisecond PostgreSQL `DEFERRABLE` `COMMIT` trigger plans (`auto_explain.log_nested_statements` + `pg_stat_io` bytes), JSC JIT OSR exits & `StructureID`/Butterfly spills (`bun:jsc` `profile()` + `jscDescribe()`), normalized Red/Blue Differential FlameGraphs (`difffolded.pl -n`), `<0.3%` CV core-pinned `A-B-B-A` Zen 5 PMU deltas, eBPF `sys_exit_*` transferred TCP byte histograms, SQLite VDBE opcodes, and hidden multi-round-trip SQL/TCP chatter under `1.5 ms` `tc netem` VPC RTT.

See [references/linux-perf-and-leaks.md](references/linux-perf-and-leaks.md) for the base 5-layer scripts, [references/advanced-ebpf-and-openloop.md](references/advanced-ebpf-and-openloop.md) for Level 2 eBPF/open-loop/GC-lag suites, and [references/level3-zero-blind-spot-sandbox.md](references/level3-zero-blind-spot-sandbox.md) for the Level 3 zero-blind-spot sandbox.

## Gotchas

- **Load PostgreSQL `auto_explain` across `Bun.sql` pools via single-statement `ALTER SYSTEM SET session_preload_libraries = 'auto_explain'`:** never batch `ALTER SYSTEM` inside a multi-statement SQL string (`25001: ALTER SYSTEM cannot run inside a transaction block`), and never rely on `ALTER DATABASE ... SET auto_explain.*` without `session_preload_libraries` or `shared_preload_libraries` loaded first.
- **Wrap `bun:jsc` `profile(thunk, intervalUs)` targets in a zero-arg closure:** `jsc.profile(() => fn(arg), 100)` invokes its callback with zero arguments; passing `fn` directly throws `TypeError` when `fn` dereferences parameters.
- **Histogram `args->ret > 0` on `sys_exit_*` (not `args->size` on `sys_enter_recvfrom` or `args->vlen` on `sys_enter_writev`) in `bpftrace`:** `sys_enter` arguments reflect receive-buffer capacity or `iovec` count rather than actual transferred TCP/file bytes.
- **Always guard `tc qdisc replace dev lo root netem delay 0.75ms` and `ALTER SYSTEM` with `trap cleanup EXIT`:** `0.75 ms` on `lo` yields `~1.54 ms` round-trip (`lo` traverses twice) without touching `eth0` SSH, but an untrapped abort leaves `lo` delayed and poisons all later benchmarks.

- **Use `BUN_JSC_logGC=1` (not `JSC_logGC=1`) in Bun 1.4+:** Bun prefixes JavaScriptCore options with `BUN_JSC_`; bare `JSC_logGC=1` produces no output.
- **Use `bun --preload=./file.ts src/main.ts` (without `run`) for event-loop lag monitors:** inserting `run` after `--preload` invokes `bun run` help instead of starting `src/main.ts`, and `await import('./src/main.ts')` skips `if (import.meta.main)`.
- **Trace `epoll_pwait2` alongside `epoll_wait`/`epoll_pwait` on Linux 6.x:** modern Bun/glibc event loops use `epoll_pwait2`, so tracing only `epoll_wait`/`epoll_pwait` reports `0` events.
- **Never combine `--heap-prof` and `--heap-prof-md` in one command:** `--heap-prof-md` overrides `--heap-prof`, so only the Markdown file is written. Always run them in two separate processes (unlike `--cpu-prof --cpu-prof-md`, which write both in one run).
- **Graceful exit is required to flush Bun profiles:** `--cpu-prof` and `--heap-prof` write on normal exit. Stop `src/main.ts` with `SIGTERM` and wait for clean shutdown (`SIGKILL` drops the profile files).
- **`Bun.unsafe.mimallocDump()` writes directly to `stderr` and returns `undefined`:** redirect `stderr` (or capture the child process `stderr`) rather than writing its return value to a file.
- **Never use `perf stat -p $PID -- sleep 300 &` in a non-interactive background shell:** background jobs ignore `SIGINT`, causing `wait` to stall the full 300 seconds. Wrap the workload driver command directly instead: `perf stat -e ... -p "$BPID" -o perf-stat.txt -- bun run driver.ts`.
- **Use `-e cpu-clock` for `perf record` inside VMs:** hardware PMU sampling events may fail or lose samples under virtualized CPUs; `-e cpu-clock -F 999 --call-graph dwarf,16384` works reliably on bare metal and KVM/Proxmox VMs alike.
- **RSS growth alone never proves a leak:** Bun separates JavaScriptCore's GC heap from native `mimalloc` arenas and SQLite page caches. Always prove leaks with repeated `C1 -> C5` post-GC `heapStats()` + `QueueManager.getMemoryStats()` + V8 snapshot retainer diffs.
- **Never expose profiling endpoints unauthenticated and never commit artifacts:** pass `AUTH_TOKENS` and bind `HOST=127.0.0.1` when polling `/heapstats` or `POST /gc`; store all outputs under gitignored `artifacts/`.
- **Never report unverified theories as findings:** before reporting any bug, missing index, bottleneck, or removable lock/validator, verify the exact `file:line` implementation, grep real production callers and migration history (never flag a missing index from a synthetic `EXPLAIN` query without proving production code executes it), verify whether a lock/validator/PRAGMA is an intentional security or formal concurrency invariant, and inspect raw server/DB logs behind any sanitized error (`Internal server error`, `Command timeout`).
- **Benchmarks vs profiling:** never publish timings measured under `--cpu-prof`, `--heap-prof`, or `perf record` as benchmark numbers; official benchmarks follow [docs/testing.md](../../../docs/testing.md#benchmarks-are-native).
