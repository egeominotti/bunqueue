# Level 3 Zero-Blind-Spot Profiling Sandbox

## Contents

- [When to Escalate to Level 3](#when-to-escalate-to-level-3)
- [1. PostgreSQL 18/19 Nested Trigger Plans and Byte-Level `pg_stat_io`](#1-postgresql-1819-nested-trigger-plans-and-byte-level-pg_stat_io)
- [2. JavaScriptCore JIT Tiers, Verbose OSR Exits, and `StructureID` / Butterfly Audit](#2-javascriptcore-jit-tiers-verbose-osr-exits-and-structureid--butterfly-audit)
- [3. Red/Blue Differential FlameGraphs (`difffolded.pl`)](#3-redblue-differential-flamegraphs-difffoldedpl)
- [4. Core-Pinned (`taskset`) Interleaved `A-B-B-A` and AMD Zen 5 PMU](#4-core-pinned-taskset-interleaved-a-b-b-a-and-amd-zen-5-pmu)
- [5. eBPF `io_uring_enter` and Actual Transferred Socket/Disk Byte Histograms](#5-ebpf-io_uring_enter-and-actual-transferred-socketdisk-byte-histograms)
- [6. SQLite VDBE Bytecode (`EXPLAIN`) and Live Reader-vs-Checkpoint WAL Contention](#6-sqlite-vdbe-bytecode-explain-and-live-reader-vs-checkpoint-wal-contention)
- [7. Cloud/Kubernetes VPC `1.5 ms` RTT (`tc netem`) Latency Amplification Probe](#7-cloudkubernetes-vpc-15-ms-rtt-tc-netem-latency-amplification-probe)
- [Mandatory Cleanup Trap](#mandatory-cleanup-trap)

## When to Escalate to Level 3

Escalate beyond Level 2 ([advanced-ebpf-and-openloop.md](advanced-ebpf-and-openloop.md)) when you need zero blind spots before a major engine or PostgreSQL release:

- **PostgreSQL `COMMIT` triggers and byte-level WAL/relation I/O:** `pg_stat_statements` hides work inside `DEFERRABLE INITIALLY DEFERRED` triggers under bare `COMMIT` time.
- **JSC JIT deoptimizations and inline-cache polymorphism:** CPU flamegraphs show `[[anon:JSJITCode]]` or `msgpackr` without telling you whether functions stay in `FTL`/`DFG`, bail out via OSR exits, or spill properties into out-of-line JSC Butterflies.
- **Before-vs-after regression proof (`< 0.5%` noise):** Single-FlameGraph inspection and sequential `A -> B` runs miss `1-3%` regressions masked by VM thermal drift or core migration.
- **TCP frame coalescing and `io_uring` vs `epoll_pwait2` verification:** Syscall counts alone do not show whether responses coalesce into `16-32 KiB` socket writes or fragment into tiny `24 B` writes.
- **Cloud/Kubernetes VPC round-trip chatter:** `0.03 ms` localhost loopback hides `10-15` serial SQL round-trips inside a transaction (`0.4 ms` on loopback vs `+22 ms` across a `1.5 ms` RDS/Cloud SQL VPC hop).

## 1. PostgreSQL 18/19 Nested Trigger Plans and Byte-Level `pg_stat_io`

Never restart PostgreSQL just to load `auto_explain`, and never batch `ALTER SYSTEM` inside a multi-statement SQL string (PostgreSQL rejects multi-statement SimpleQuery `ALTER SYSTEM` with `25001: ALTER SYSTEM cannot run inside a transaction block`). Execute each `ALTER SYSTEM` statement individually and use `session_preload_libraries = 'auto_explain'` + `SELECT pg_reload_conf()` so every new `Bun.sql` pool connection loads `auto_explain` automatically:

```typescript
const statements = [
  `ALTER SYSTEM SET session_preload_libraries = 'auto_explain'`,
  `ALTER SYSTEM SET auto_explain.log_min_duration = '1ms'`, // lower to '10us' on a short sample to inspect sub-ms triggers
  `ALTER SYSTEM SET auto_explain.log_nested_statements = 'on'`,
  `ALTER SYSTEM SET auto_explain.log_buffers = 'on'`,
  `ALTER SYSTEM SET auto_explain.log_wal = 'on'`,
  `ALTER SYSTEM SET auto_explain.log_format = 'json'`,
  `SELECT pg_reload_conf()`,
];
for (const stmt of statements) await admin.unsafe(stmt);
await admin.unsafe(
  `SELECT pg_stat_reset_shared('io'), pg_stat_reset_shared('wal'), pg_stat_statements_reset()`
);
```

After running a multi-feature workload (`PostgresQueueManager` with `poolSize: 16`), query PostgreSQL 18/19 `pg_stat_io` byte columns (`read_bytes`, `write_bytes`, `extend_bytes`) alongside `pg_stat_wal` and `pg_stat_statements`:

```sql
SELECT
  backend_type, object, context,
  reads, read_bytes, ROUND(COALESCE(read_time, 0)::numeric, 3) AS read_ms,
  writes, write_bytes, ROUND(COALESCE(write_time, 0)::numeric, 3) AS write_ms,
  extends, extend_bytes, ROUND(COALESCE(extend_time, 0)::numeric, 3) AS extend_ms,
  hits, evictions, fsyncs, ROUND(COALESCE(fsync_time, 0)::numeric, 3) AS fsync_ms
FROM pg_stat_io
WHERE COALESCE(reads, 0) + COALESCE(writes, 0) + COALESCE(extends, 0) + COALESCE(hits, 0) + COALESCE(fsyncs, 0) > 0
ORDER BY (COALESCE(writes, 0) + COALESCE(extends, 0) + COALESCE(fsyncs, 0)) DESC;
```

Check for:

- Nested trigger plans (`bunqueue_apply_metric_pending`, `bunqueue_assign_event_commit`) staying well below `1 ms` (`~0.03-0.05 ms` mean).
- `evictions = 0`, `wal_buffers_full = 0`, and `hits / (hits + reads) > 99.9%` on hot working sets.

## 2. JavaScriptCore JIT Tiers, Verbose OSR Exits, and `StructureID` / Butterfly Audit

Use `bun:jsc` directly inside a dedicated probe script:

1. **`StructureID` and Butterfly inline-cache polymorphism (`jscDescribe`):**
   - Inspect every hot domain and wire shape (`CompactJob`, `CompactJob.toJSON()`, unpacked `msgpackr` commands).
   - `with butterfly (nil)` and slots `(used/inlineCap, 0/0)` confirm zero out-of-line Butterfly heap allocations.
   - Note that dynamically unpacked plain JS objects (`msgpackr` `unpack()`) default to `6` inline slots (`0..5`); a 7th top-level property spills into an out-of-line Butterfly (`(6/6, 1/4)`), whereas class instances (`CompactJob`) reserve inline slots for declared fields (`(47/52, 0/0)`).
   - Keep hot domain records monomorphic (`1` `StructureID`) or bimorphic (`2` `StructureID`s); `> 4` distinct `StructureID`s degrade JSC inline caches to megamorphic lookups.
2. **10,000 Hz JIT Tier Breakdown (`jsc.profile(thunk, 100)`):**
   - `jsc.profile(callback, intervalUs)` invokes `callback()` with **zero arguments** — always wrap target functions in a zero-arg closure `() => runHotLoop()`.
   - Read `result.bytecodes` (`LLInt`, `Baseline`, `DFG`, `FTL`, `js builtin`) and `result.functions`. Healthy hot loops spend `>= 70%` in `DFG + FTL` and `< 0.5%` in `LLInt`.
3. **OSR Exit and Deoptimization Audit (`BUN_JSC_verboseOSR=1`):**
   - Run a warmed subprocess with `BUN_JSC_verboseOSR=1 BUN_JSC_reportCompileTimes=1` and group `OSR exit` lines by exit kind (`InadequateCoverage` during warmup is benign; repeated `BadType`, `BadCache`, `UncountableInvalidation`, or `Overflow` inside steady-state loops flags a real type/shape instability).

## 3. Red/Blue Differential FlameGraphs (`difffolded.pl`)

Compare fixed-work `perf record -F 999 -e cpu-clock -g --call-graph dwarf,16384` captures of the baseline ref and candidate ref with normalized sample counts (`-n`):

```bash
"$HOME/FlameGraph/difffolded.pl" -n baseline.folded candidate.folded > diff.folded
"$HOME/FlameGraph/flamegraph.pl" \
  --title "bunqueue Differential FlameGraph (Baseline -> Candidate, Blue=Reduced, Red=Grown)" \
  --width 1600 diff.folded > diff-baseline-vs-candidate.svg
```

Interpretation:

- Frame widths show the **candidate** profile (`v2.9.27`).
- **Blue** frames shrank (CPU hotspots eliminated); **Red** frames grew (more share of remaining CPU or a new regression).
- To visualize stacks that **vanished completely** (`0` samples in candidate), generate an inverted companion SVG by swapping the two `.folded` arguments and passing `--negate` to `flamegraph.pl`.

## 4. Core-Pinned (`taskset`) Interleaved `A-B-B-A` and AMD Zen 5 PMU

Eliminate scheduler migration and thermal drift on a 6-core Proxmox VM (`--cpu host`) by isolating every tier onto dedicated cores and interleaving `A1 (baseline) -> B1 (candidate) -> B2 (candidate) -> A2 (baseline)`:

- Cores `0,1`: PostgreSQL container (`sudo docker update --cpuset-cpus="0,1" <pg-container>`)
- Cores `2,3`: `bunqueue` broker (`taskset -c 2,3 bun src/main.ts`)
- Cores `4,5`: benchmark/load driver (`taskset -c 4,5 bun driver.ts`)

Wrap the driver with hardware PMU events supported cleanly on AMD Zen 5 KVM (`stalled-cycles-backend` is Intel-only and reports `<not supported>` on Zen 5):

```bash
PMU="cpu-cycles,instructions,stalled-cycles-frontend,branch-instructions,branch-misses,cache-references,cache-misses,L1-dcache-loads,L1-dcache-load-misses,context-switches,page-faults"
sudo perf stat -e "$PMU" -p "$BROKER_PID" -o run-B1.perf.txt -- \
  taskset -c 4,5 bun driver.ts
```

Compute:

- Coefficient of variation `CV%` across `[A1, A2]` and `[B1, B2]` (target `< 1.0%`; pinned Zen 5 typically achieves `0.08% - 0.25%`).
- `IPC = instructions / cpu-cycles`, `FrontendStall% = stalled-cycles-frontend / cpu-cycles`, `L1dMiss%`, `LLCMiss%`, `BranchMiss%`, `Cycles/Job`, and `Instructions/Job`.

## 5. eBPF `io_uring_enter` and Actual Transferred Socket/Disk Byte Histograms

Never histogram `args->size` on `sys_enter_recvfrom` / `sys_enter_read` (that records the `64 KiB` receive buffer capacity, not actual payload bytes) or `args->vlen` on `sys_enter_writev` (that records `iovec` count). Always histogram `args->ret` on `sys_exit_* /pid == $1 && args->ret > 0/` to capture true transferred bytes across all threads (`pid` in `bpftrace` is the process TGID):

```bt
tracepoint:syscalls:sys_enter_io_uring_enter /pid == $1/ {
  @iouring_enter_count = count();
  @iouring_to_submit = hist(args->to_submit);
}
tracepoint:syscalls:sys_exit_write,
tracepoint:syscalls:sys_exit_writev,
tracepoint:syscalls:sys_exit_sendto,
tracepoint:syscalls:sys_exit_sendmsg /pid == $1 && args->ret > 0/ {
  @tx_syscalls = count();
  @tx_total_bytes = sum(args->ret);
  @tx_bytes_per_syscall = hist(args->ret);
}
tracepoint:syscalls:sys_exit_read,
tracepoint:syscalls:sys_exit_readv,
tracepoint:syscalls:sys_exit_recvfrom,
tracepoint:syscalls:sys_exit_recvmsg /pid == $1 && args->ret > 0/ {
  @rx_syscalls = count();
  @rx_total_bytes = sum(args->ret);
  @rx_bytes_per_syscall = hist(args->ret);
}
```

Use `@tx_bytes_per_syscall` to verify batched frames coalesce into `[2K, 4K)` / `[16K, 32K)` writes rather than fragmenting into `2x` syscalls per small frame (header + body split).

## 6. SQLite VDBE Bytecode (`EXPLAIN`) and Live Reader-vs-Checkpoint WAL Contention

Go below `EXPLAIN QUERY PLAN` by running raw `EXPLAIN <sql>` on actual `SqliteStorage` statements and checking VDBE opcodes:

- Flag unexpected `SorterOpen` / `OpenEphemeral` (temporary B-tree sorts) on paginated queries.
- Distinguish `DeferredSeek` (non-covering index lookup) from `COVERING INDEX` (`0` table cursor seeks).

Then run a concurrent read-only observer loop (`SELECT state, COUNT(*) FROM jobs GROUP BY state` every `2 ms`) against a heavy `durable: true` writer while polling `PRAGMA wal_checkpoint(PASSIVE)` (`busy`, `log`, `checkpointed`) and comparing `PRAGMA mmap_size`:

- `busy` must remain `0` (readers never starve passive WAL checkpoints).
- Verify live connection PRAGMAs (`journal_mode = wal`, `synchronous = 1`, `wal_autocheckpoint = 8000`, `mmap_size = 268435456`, `cache_size = -64000`, `temp_store = 2`).

## 7. Cloud/Kubernetes VPC `1.5 ms` RTT (`tc netem`) Latency Amplification Probe

`0.03 ms` localhost loopback hides N+1 TCP or SQL chatter inside transactions. Shape `lo` only (`eth0` SSH remains untouched). Because both request and response traverse `lo`, a `0.75 ms` one-way `netem` delay produces a realistic `~1.54 ms` VPC RTT:

```bash
# Run A: native 0.03 ms loopback
sudo tc qdisc del dev lo root 2>/dev/null || true
PHASE_LABEL=loopback bun probe7-vpc-netem.ts

# Run B: 1.54 ms Cloud VPC RTT
sudo tc qdisc replace dev lo root netem delay 0.75ms
PHASE_LABEL=vpc-1.5ms bun probe7-vpc-netem.ts
sudo tc qdisc del dev lo root 2>/dev/null || true
```

Measure sequential (`concurrency = 1`, `autoBatch: false`), pipelined (`Promise.all`), and bulk (`addBulk` / `batchSize: 32`) operations, then compute:

```text
addedMsPerOp             = vpcMsPerOp - loopbackMsPerOp
estimatedSerialRttsPerOp = addedMsPerOp / 1.54
```

Interpretation:

- `~1.0` serial RTT/op on TCP + SQLite (`Client <-> Broker`) is physically optimal.
- `~2.0` serial RTTs/op on TCP + PostgreSQL single-CTE endpoints (`Client <-> Broker` + `1` `Broker <-> PG` query, such as `job.stream()`) is physically optimal.
- `> 5` serial RTTs/op on a single-operation path exposes multi-statement transaction chatter (`BEGIN` + multiple advisory locks / probes / `INSERT` / `NOTIFY` + `COMMIT`) that will bottleneck Cloud/RDS deployments even when localhost benchmarks look fast.

## Mandatory Cleanup Trap

Always register an `EXIT` trap in every Level 3 shell runner so an aborted run never leaves `lo` delayed by `1.5 ms`, `cpuset-cpus` restricted, or `auto_explain` flooding PostgreSQL logs:

```bash
cleanup() {
  sudo tc qdisc del dev lo root 2>/dev/null || true
  sudo docker update --cpuset-cpus="0-5" "$PG_CONTAINER" >/dev/null 2>&1 || true
  PGPASSWORD=bunqueue psql -h 127.0.0.1 -U bunqueue -d bunqueue \
    -c "ALTER SYSTEM RESET session_preload_libraries" \
    -c "ALTER SYSTEM RESET auto_explain.log_min_duration" \
    -c "ALTER SYSTEM RESET auto_explain.log_nested_statements" \
    -c "ALTER SYSTEM RESET auto_explain.log_buffers" \
    -c "ALTER SYSTEM RESET auto_explain.log_wal" \
    -c "ALTER SYSTEM RESET auto_explain.log_format" \
    -c "SELECT pg_reload_conf()" >/dev/null 2>&1 || true
}
trap cleanup EXIT
```
