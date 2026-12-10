# Linux `perf`, FlameGraphs, and Leak-Proof Profiling Reference

## Contents

- [Layer 1: Unprofiled Baseline](#layer-1-unprofiled-baseline)
- [Layer 2: High-Resolution Native Bun CPU Profiling](#layer-2-high-resolution-native-bun-cpu-profiling)
- [Layer 3: Heap Profiles, 5-Cycle Leak Proof, and Native Allocator Split](#layer-3-heap-profiles-5-cycle-leak-proof-and-native-allocator-split)
- [Layer 4: Linux `perf stat`, `perf record`, and FlameGraph SVG](#layer-4-linux-perf-stat-perf-record-and-flamegraph-svg)
- [Dedicated Proxmox / Linux VM Setup](#dedicated-proxmox--linux-vm-setup)
- [Diagnostic Interpretation Matrix](#diagnostic-interpretation-matrix)

## Layer 1: Unprofiled Baseline

Always capture an unprofiled baseline first with a fresh broker process, a fresh temporary SQLite database, and authenticated loopback endpoints:

```bash
OUT="artifacts/profiling-$(date -u +%Y%m%dT%H%M%SZ)"
mkdir -p "$OUT/cpu" "$OUT/heap-json" "$OUT/heap-md" "$OUT/perf"
DB="/tmp/bq-prof-baseline.db"
rm -f "$DB" "${DB}-wal" "${DB}-shm"

HOST=127.0.0.1 TCP_PORT=16789 HTTP_PORT=16790 DATA_PATH="$DB" \
  AUTH_TOKENS="prof-secret" S3_BACKUP_ENABLED=0 \
  bun run src/main.ts >"$OUT/broker-baseline.log" 2>&1 &
BPID=$!

# Wait for /ready, sample CPU/RSS with pidstat, run workload driver, poll /heapstats:
pidstat -u -r -h -p "$BPID" 1 >"$OUT/pidstat-baseline.log" 2>&1 &
PSPID=$!
bun run your-workload-driver.ts >"$OUT/baseline-summary.json"
curl -fsS -H "Authorization: Bearer prof-secret" http://127.0.0.1:16790/heapstats >"$OUT/baseline-heapstats.json"
kill "$PSPID" 2>/dev/null || true
kill -TERM "$BPID" && wait "$BPID" || true
```

## Layer 2: High-Resolution Native Bun CPU Profiling

Bun 1.4+ writes both Chrome DevTools/Speedscope `.cpuprofile` and Markdown `.md` in one run. Lower `--cpu-prof-interval` from the default `1000` us (`1,000 Hz`) to `250` us (`4,000 Hz`) for crisp short-function attribution:

```bash
HOST=127.0.0.1 TCP_PORT=16789 HTTP_PORT=16790 DATA_PATH="/tmp/bq-prof-cpu.db" \
  AUTH_TOKENS="prof-secret" S3_BACKUP_ENABLED=0 \
  bun --cpu-prof --cpu-prof-md --cpu-prof-interval=250 \
    --cpu-prof-dir="$OUT/cpu" --cpu-prof-name="broker-cpu" \
    run src/main.ts >"$OUT/broker-cpu.log" 2>&1 &
BPID=$!
# Run the identical workload driver, then shut down gracefully with SIGTERM:
bun run your-workload-driver.ts >"$OUT/cpu-run-summary.json"
kill -TERM "$BPID" && wait "$BPID" || true
```

Triage immediately from CLI:

- `head -n 60 "$OUT/cpu/broker-cpu.md"` shows `Self%`, `Total%`, and file/line hotspots.
- Open `$OUT/cpu/broker-cpu.cpuprofile` in Chrome DevTools (`Performance -> Load profile`) or Speedscope for interactive flame charts.

## Layer 3: Heap Profiles, 5-Cycle Leak Proof, and Native Allocator Split

### 3A and 3B: Separate `--heap-prof` and `--heap-prof-md` Runs

`--heap-prof-md` overrides `--heap-prof` when combined, so run them in two separate fresh processes:

```bash
# Run 3A: Chrome DevTools Memory tab profile (.heapprofile)
bun --heap-prof --heap-prof-dir="$OUT/heap-json" --heap-prof-name="broker-heap.heapprofile" \
  run src/main.ts &

# Run 3B: CLI / grep-friendly Markdown heap breakdown (.md)
bun --heap-prof-md --heap-prof-dir="$OUT/heap-md" --heap-prof-name="broker-heap.md" \
  run src/main.ts &
```

Always shut down with `SIGTERM` and wait for normal exit so Bun flushes the heap profile.

### 3C: Repeated Cycle Leak-Proof & Native vs JS Heap Audit

A single snapshot cannot prove a leak. Run **5 identical `push -> pull -> stream/process -> ack -> obliterate` cycles** and compare `C1_post_obliterate` against `C5_post_obliterate` (skipping `C0` warm-up noise):

```typescript
import { heapStats } from 'bun:jsc';
import { readFileSync, writeFileSync } from 'node:fs';

async function checkpoint(label: string, qm: QueueManager) {
  Bun.gc(true);
  await Bun.sleep(60);
  Bun.gc(true);
  await Bun.sleep(40);
  const hs = heapStats();
  const mu = process.memoryUsage();
  const smaps = readFileSync('/proc/self/smaps_rollup', 'utf8'); // Linux only
  return { label, hs, mu, smaps, collections: qm.getMemoryStats() };
}

// Capture C1 and C5 V8 heap snapshots for Chrome DevTools Comparison view:
const snap = Bun.generateHeapSnapshot('v8');
writeFileSync(
  `${outDir}/cycle${cycle}.heapsnapshot`,
  typeof snap === 'string' ? snap : JSON.stringify(snap)
);

// Dump native mimalloc bins/arenas/purges (NOTE: writes to stderr, returns undefined):
Bun.unsafe.mimallocDump();
```

To capture `mimallocDump()` into a file cleanly, redirect the script's `stderr` (`2>"$OUT/mimalloc.txt"`).

For 1M-job footprint regressions (`CompactJob`), measure `pre`, `1M_queued_peak`, and `post_obliterate` with `bytesPerJobRss`, `bytesPerJobJscHeap`, `objectsPerJob`, and verify all `QueueManager.getMemoryStats()` counters return to `0`.

## Layer 4: Linux `perf stat`, `perf record`, and FlameGraph SVG

Inside a dedicated Linux VM (with `kernel.perf_event_paranoid=-1` and `kernel.kptr_restrict=0`):

```bash
# Auto-select hardware PMU counters when exposed (e.g., KVM --cpu host), else software counters:
PERF_EVENTS="task-clock,context-switches,cpu-migrations,page-faults,minor-faults,major-faults"
if perf stat -e cycles,instructions true >/dev/null 2>&1; then
  PERF_EVENTS="cycles,instructions,cache-references,cache-misses,branches,branch-misses,task-clock,context-switches,cpu-migrations,page-faults"
fi

# Start DWARF stack sampler at 999 Hz on the broker PID:
perf record -F 999 -e cpu-clock -g --call-graph dwarf,16384 -p "$BPID" -o "$OUT/perf/broker.data" >/dev/null 2>&1 &
PREC_PID=$!

# Wrap the driver command directly with perf stat (never use background `sleep 300`):
perf stat -e "$PERF_EVENTS" -p "$BPID" -o "$OUT/perf/perf-stat.txt" -- \
  bun run your-workload-driver.ts >"$OUT/perf-run-summary.json"

kill -INT "$PREC_PID" 2>/dev/null || true
wait "$PREC_PID" 2>/dev/null || true
kill -TERM "$BPID" && wait "$BPID" || true

# Fold DWARF stacks into an interactive FlameGraph SVG + top native self-time report:
perf script -i "$OUT/perf/broker.data" \
  | "$HOME/FlameGraph/stackcollapse-perf.pl" \
  | "$HOME/FlameGraph/flamegraph.pl" --title "bunqueue Broker CPU FlameGraph" --width 1600 \
  > "$OUT/perf/broker-flamegraph.svg"
perf report -i "$OUT/perf/broker.data" --stdio --no-children --percent-limit 0.5 >"$OUT/perf/perf-report-self.txt"
```

## Dedicated Proxmox / Linux VM Setup

When profiling on a fresh disposable Linux VM (e.g., Proxmox Ubuntu 24.04 cloned from a read-only template):

1. Configure `--cpu host` and `--balloon 0` so hardware PMU counters (`cycles`, `instructions`, `cache-misses`, `branch-misses`) and RSS measurements are accurate.
2. Never touch live soak, production, or unrelated VMs on the hypervisor.
3. Install profiling tools and Bun matching `.github/workflows/ci.yml`:
   ```bash
   sudo apt-get update -qq
   sudo DEBIAN_FRONTEND=noninteractive apt-get install -y -qq \
     ca-certificates curl unzip jq git sysstat procps \
     linux-tools-common linux-tools-generic "linux-tools-$(uname -r)"
   sudo sysctl -w kernel.perf_event_paranoid=-1 kernel.kptr_restrict=0
   git clone --depth 1 https://github.com/brendangregg/FlameGraph.git "$HOME/FlameGraph"
   curl -fsSL https://bun.sh/install | bash -s "bun-v1.4.5"
   ```
4. Copy the resulting `out/` directory back to gitignored local `artifacts/profiling-<tag>/` and never commit raw profiles or snapshots.

## Diagnostic Interpretation Matrix

| Signal                                                                                                           | Likely Cause                                                | Next Action                                                                                                                                     |
| ---------------------------------------------------------------------------------------------------------------- | ----------------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------- |
| `C1 -> C5` `objectCount` and `jscHeapSize` grow linearly after `Bun.gc(true)`                                    | Genuine JS object leak                                      | Diff `cycle1.heapsnapshot` vs `cycle5.heapsnapshot` in Chrome DevTools Memory tab; inspect retainer chain and `objectTypeCounts` top delta      |
| `QueueManager.getMemoryStats()` counter `> 0` after `obliterate` / drain                                         | Unreclaimed map/set/index entry                             | Inspect lifecycle transition (`push`/`ack`/`fail`/`cancel`/`obliterate`) so every index transitions exactly once                                |
| `objectCount` & `jscHeapSize` flat, `smaps_rollup` `Pss`/`Anonymous` rises steadily across cycles                | Native C++/SQLite/`mimalloc` leak or arena retention        | Capture `Bun.unsafe.mimallocDump()` on `stderr` at `C1` vs `C5`; check which size bin grows and inspect `ArrayBuffer`/SQLite statements/buffers |
| `rss` jumps once on `C1` then flattens (`C3 ~= C4 ~= C5`)                                                        | Normal SQLite page cache + `mimalloc` arena high-water mark | Not a leak; confirm `objectCountDelta <= 0` and `protectedObjectCount` flat                                                                     |
| `broker-cpu.md` shows `bun:sqlite` `run`/`safeWrite` `> 60%` and `perf` shows `ext4_sync_file`/`vfs_fsync_range` | Disk durability (`fsync`) bound                             | Batch writes (`pushBatch`, `ackBatch`, `WriteBuffer`) rather than micro-optimizing cold JS code                                                 |
| `broker-cpu.md` shows `msgpackr` `pack`/`readMap` + `validateSpan` high                                          | Wire serialization / frame overhead                         | Reduce redundant allocations, object clones, or optional default fields on wire payloads                                                        |
| `perf stat` shows high `cache-misses` (`> 20%`) and low IPC (`< 1.2`)                                            | Pointer chasing / fragmented object graphs                  | Prefer flat typed arrays / parallel-column storage (`CompactJob`, `PriorityHeapStorage`, `TemporalIndex`)                                       |
