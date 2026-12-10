# Advanced Level 2 Profiling: eBPF, Off-CPU FlameGraphs, Open-Loop HDR, GC & SQLite Plans

## Contents

- [When to Escalate to Level 2](#when-to-escalate-to-level-2)
- [1. eBPF Kernel Latency Histograms & Off-CPU FlameGraph (`bpftrace`)](#1-ebpf-kernel-latency-histograms--off-cpu-flamegraph-bpftrace)
- [2. Coordinated-Omission-Free Open-Loop Saturation Knee (HDR)](#2-coordinated-omission-free-open-loop-saturation-knee-hdr)
- [3. Dual-Mode In-Memory vs SQLite WAL 4,000 Hz CPU Microscope](#3-dual-mode-in-memory-vs-sqlite-wal-4000-hz-cpu-microscope)
- [4. JSC GC Pause Tracing (`BUN_JSC_logGC=1`) & Event-Loop Lag HDR](#4-jsc-gc-pause-tracing-bun_jsc_loggc1--event-loop-lag-hdr)
- [5. Extended Hardware PMU (`L1`, `dTLB`, `LLC`, `IPC`)](#5-extended-hardware-pmu-l1-dtlb-llc-ipc)
- [6. SQLite `PRAGMA` & `EXPLAIN QUERY PLAN` Audit](#6-sqlite-pragma--explain-query-plan-audit)
- [7. Native `mimalloc` C1 vs C5 Churn vs Leak Diff](#7-native-mimalloc-c1-vs-c5-churn-vs-leak-diff)

## When to Escalate to Level 2

Use these Principal-grade techniques on top of the baseline 5-layer workflow when:

- CPU utilization is low (`< 60%`) yet throughput plateaus or tail latency (`p99`/`p99.9`) spikes (Off-CPU / I/O / lock waits).
- You need to separate JavaScriptCore GC stalls from SQLite `fsync`/WAL checkpoint stalls or event-loop blocking.
- Disk I/O (`bun:sqlite` `run`) dominates `> 60%` of the CPU profile and masks pure TypeScript engine hotspots (MessagePack, heap, locks).
- You need true saturation-knee curves free of closed-loop coordinated omission.

## 1. eBPF Kernel Latency Histograms & Off-CPU FlameGraph (`bpftrace`)

Install `bpftrace` on the dedicated Linux/Proxmox VM (`sudo apt-get install -y bpftrace`) and attach strictly to the broker PID (`$BPID`). Remember Linux 6.x uses `epoll_pwait2` as well as `epoll_wait`/`epoll_pwait`.

```bt
// ebpf-broker.bt — run with: sudo bpftrace ebpf-broker.bt "$BPID" > bpftrace-raw.txt
tracepoint:syscalls:sys_enter_fsync,
tracepoint:syscalls:sys_enter_fdatasync /pid == $1/ { @fsync_ts[tid] = nsecs; }
tracepoint:syscalls:sys_exit_fsync,
tracepoint:syscalls:sys_exit_fdatasync /pid == $1 && @fsync_ts[tid]/ {
  $us = (nsecs - @fsync_ts[tid]) / 1000;
  @fsync_latency_us = hist($us);
  @fsync_count = count();
  @fsync_total_us = sum($us);
  delete(@fsync_ts[tid]);
}

tracepoint:syscalls:sys_enter_pwrite64 /pid == $1/ {
  @pwrite_ts[tid] = nsecs;
  @pwrite_bytes = sum(args->count);
}
tracepoint:syscalls:sys_exit_pwrite64 /pid == $1 && @pwrite_ts[tid]/ {
  @pwrite64_latency_us = hist((nsecs - @pwrite_ts[tid]) / 1000);
  @pwrite64_count = count();
  delete(@pwrite_ts[tid]);
}

tracepoint:syscalls:sys_enter_futex /pid == $1/ { @futex_ts[tid] = nsecs; }
tracepoint:syscalls:sys_exit_futex /pid == $1 && @futex_ts[tid]/ {
  @futex_latency_us = hist((nsecs - @futex_ts[tid]) / 1000);
  @futex_count = count();
  delete(@futex_ts[tid]);
}

tracepoint:syscalls:sys_enter_epoll_wait,
tracepoint:syscalls:sys_enter_epoll_pwait,
tracepoint:syscalls:sys_enter_epoll_pwait2 /pid == $1/ { @epoll_ts[tid] = nsecs; }
tracepoint:syscalls:sys_exit_epoll_wait,
tracepoint:syscalls:sys_exit_epoll_pwait,
tracepoint:syscalls:sys_exit_epoll_pwait2 /pid == $1 && @epoll_ts[tid]/ {
  @epoll_latency_us = hist((nsecs - @epoll_ts[tid]) / 1000);
  @epoll_count = count();
  delete(@epoll_ts[tid]);
}

tracepoint:sched:sched_switch {
  if (args->prev_pid == $1 || pid == $1) {
    if (args->prev_pid != 0) {
      @offcpu_ts[args->prev_pid] = nsecs;
      @offcpu_kstack[args->prev_pid] = kstack;
    }
  }
  if (@offcpu_ts[args->next_pid]) {
    $dur_us = (nsecs - @offcpu_ts[args->next_pid]) / 1000;
    if ($dur_us >= 10 && $dur_us < 10000000) {
      @offcpu_us[comm, @offcpu_kstack[args->next_pid]] = sum($dur_us);
    }
    delete(@offcpu_ts[args->next_pid]);
    delete(@offcpu_kstack[args->next_pid]);
  }
}

END { clear(@fsync_ts); clear(@pwrite_ts); clear(@futex_ts); clear(@epoll_ts); clear(@offcpu_ts); clear(@offcpu_kstack); }
```

Fold `@offcpu_us[comm, kstack]` (reverse each kernel stack so root is first) and render an I/O-colored Off-CPU FlameGraph:

```bash
"$HOME/FlameGraph/flamegraph.pl" --color=io --countname=us \
  --title "bunqueue Off-CPU FlameGraph (eBPF sched_switch, us)" --width 1600 \
  offcpu.folded > broker-offcpu.svg
```

Key signals to read immediately:

- `@fsync_total_us / elapsed_us`: exact % of wall time blocked waiting on disk sync (`jbd2_log_wait_commit` / `ext4_sync_file`).
- `@pwrite_bytes / total_jobs`: real write amplification (bytes written to disk per job). Compare against `wal_autocheckpoint * page_size` (`1000 * 4096 = 4 MiB` default) to see how often synchronous WAL checkpoints stall the writer.

## 2. Coordinated-Omission-Free Open-Loop Saturation Knee (HDR)

Closed-loop drivers back off when the server stalls, hiding tail latency. Use an **open-loop** schedule where every batch records its intended calendar slot `scheduledAtMs = startPerf + b * intervalMs` and dispatches on schedule regardless of earlier completions:

1. Step through increasing target rates (for example `3k / 8k / 15k / 25k jobs/s` for In-Memory; `500 / 1.5k / 3k / 5k jobs/s` for SQLite WAL).
2. Measure end-to-end latency as `completedAtMs - job.data.scheduledAtMs` and report `p50`, `p90`, `p95`, `p99`, `p99.9`, `p99.99`, and `max`.
3. Poll authenticated `GET /heapstats` and `-wal` file size after each step to catch both the **saturation knee** (where `p99` jumps nonlinearly) and **transient memory/collection buildup** (`clientJobsTotal`, `temporalIndexTotal`).

## 3. Dual-Mode In-Memory vs SQLite WAL 4,000 Hz CPU Microscope

When profiling SQLite WAL alone, `bun:sqlite` `run` often accounts for `60-75%` of total samples, hiding wire and data-structure overhead. Always run a paired **In-Memory** (`DATA_PATH=""`) `4,000 Hz` CPU profile (`--cpu-prof --cpu-prof-md --cpu-prof-interval=250`) and On-CPU `perf` FlameGraph on the exact same TCP driver so you can inspect:

- MessagePack `pack`/`readMap`/`validateSpan` and socket `write` share.
- Lock/mutex overhead (`withWriteLock`) and hot data structures (`priorityHeapStorage.bubbleDown`/`compareAt`, `clientOwnership`, `eventSubscriberIndex`).

## 4. JSC GC Pause Tracing (`BUN_JSC_logGC=1`) & Event-Loop Lag HDR

In Bun 1.4+, JavaScriptCore GC logging uses the **`BUN_JSC_`** prefix (`BUN_JSC_logGC=1`, not `JSC_logGC=1`). Pair it with a non-invasive `--preload` Event-Loop Lag HDR monitor (5 ms `Bun.nanoseconds()` ticker that `.unref()`s itself and flushes `p50/p90/p95/p99/p99.9/p99.99/max` + `>5ms / >20ms / >50ms` stall counts on `exit`):

```bash
BUN_JSC_logGC=1 LAG_OUT="$OUT/gc/event-loop-lag.json" \
  HOST=127.0.0.1 TCP_PORT=16789 HTTP_PORT=16790 DATA_PATH="$DB" \
  AUTH_TOKENS="prof-secret" S3_BACKUP_ENABLED=0 \
  bun --preload=./lag-preload.ts src/main.ts >"$OUT/gc/broker.out" 2>"$OUT/gc/broker.log" &
```

Note the exact Bun CLI syntax: **`bun --preload=./lag-preload.ts src/main.ts`** (do not insert `run` after `--preload`, or Bun prints `bun run` help instead of executing `src/main.ts`).

Parse `=> (EdenCollection|FullCollection),.*?p=([\d.]+)ms.*?cycle ([\d.]+)ms` and `Full sweep:.*?([\d.]+)ms` from `broker.log` and compare against `event-loop-lag.json`:

- If `edenPause.maxMs < 1 ms` and `fullPause.maxMs < 2 ms` while `eventLoopLag.p99 > 50 ms`, the stall is **not GC** — it is synchronous I/O (`fsync`/WAL checkpoint) or synchronous JS work.

## 5. Extended Hardware PMU (`L1`, `dTLB`, `LLC`, `IPC`)

On a bare-metal Linux host or Proxmox VM with `--cpu host`, wrap the driver directly with extended PMU counters:

```bash
PMU="cycles,instructions,L1-dcache-loads,L1-dcache-load-misses,dTLB-loads,dTLB-load-misses,cache-references,cache-misses,task-clock,context-switches,page-faults"
perf stat -e "$PMU" -p "$BPID" -o perf-stat.txt -- bun run driver.ts
```

Compare In-Memory vs SQLite WAL side-by-side:

- High `dTLB-load-misses` (`> 20%`) on SQLite WAL indicates wide mmap/page-cache working sets across WAL + DB + heap.
- High `cache-misses` (`> 20%`) with `IPC < 1.3` points to pointer-heavy structures or B-tree traversals.

## 6. SQLite `PRAGMA` & `EXPLAIN QUERY PLAN` Audit

Inspect live PRAGMAs **on the broker's own connection** (remember `synchronous`, `cache_size`, `mmap_size`, `temp_store`, and `busy_timeout` are per-connection, whereas `journal_mode` and `wal_autocheckpoint` default/persist differently) and run `EXPLAIN QUERY PLAN` on every hot SQL query (`jobs`, `job_results`, `queue_events`, `trimEvents`, `queue_metric_buckets`, `dlq`, `flow_failures`). Flag:

- Any `SCAN` without `COVERING INDEX` (full-table scan).
- Any `USE TEMP B-TREE FOR ORDER BY` on high-frequency sorted queries.
- Default `wal_autocheckpoint = 1000` (4 MiB) under high write amplification.

## 7. Native `mimalloc` C1 vs C5 Churn vs Leak Diff

Run 5 identical `push -> pull -> ack -> obliterate -> double Bun.gc(true)` cycles and call `Bun.unsafe.mimallocDump()` at `C1` and `C5` while redirecting `stderr` (`2>mimalloc-c1-c5.txt`). Distinguish:

- **Native leak:** `current` bytes and `peak rss` climb linearly from `C1` to `C5`.
- **Allocator churn (not a leak):** `current` and `peak rss` stay flat from `C1` to `C5`, while `total` bytes and `total#` counts grow linearly across specific bins (for example `bin S 25` `1.2 KiB` or `bin S 33` `5.0 KiB`) — indicating hot temporary buffer allocations that can be pooled or reduced.
