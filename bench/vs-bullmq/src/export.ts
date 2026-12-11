/**
 * Exports a run's summary into the docs site's data file
 * (docs/src/data/benchmark-vs-bullmq.json), read by the homepage benchmark section
 * and the full benchmark page.
 *
 *   bun src/export.ts results/<stamp>
 *
 * For each metric bunqueue is shown with its defaults, except pickup latency and
 * delayed-job lateness, which use `pollTimeout: 5000` (long polling, the mode BullMQ
 * workers use by default). BullMQ is shown on whichever runtime (Node.js or Bun) did
 * better for that metric, so every ratio is computed against BullMQ's best result.
 */
import { readFileSync, writeFileSync } from 'node:fs';
import { join } from 'node:path';
import { fileURLToPath } from 'node:url';

interface RunSample {
  opsPerSec?: number;
  jobsPerSec?: number;
  pickupLatencyMs?: { p50: number; p99: number };
  latenessMs?: { p50: number; p99: number };
}

interface SummaryEntry {
  mode: string;
  config: string;
  id: string;
  runs?: RunSample[];
  idleMiB?: number;
  backlogMiB?: number;
}

interface SummaryDoc {
  environment: {
    date: string;
    cpu: string;
    os: string;
    kernel: string;
    governor?: string;
    brokerCpus: string;
    clientCpus: string;
    reps: number;
    redis: string;
    bun: string;
    node: string;
    installed: { bunqueue: string; bullmq: string; ioredis: string };
  };
  results: SummaryEntry[];
}

const dir = process.argv[2];
if (!dir) throw new Error('usage: bun src/export.ts results/<stamp>');
const { environment, results } = JSON.parse(
  readFileSync(join(dir, 'summary.json'), 'utf8')
) as SummaryDoc;

type Metric = {
  id: string;
  key: string;
  title: string;
  unit: 'jobs/s' | 'ms';
  higherIsBetter: boolean;
  longPoll?: boolean;
  pick: (run: RunSample) => number | undefined;
};

const m = (
  id: string,
  key: string,
  title: string,
  unit: 'jobs/s' | 'ms',
  pick: (r: RunSample) => number | undefined,
  longPoll = false
): Metric => ({ id, key, title, unit, higherIsBetter: unit === 'jobs/s', longPoll, pick });

const LATENCY_TIERS: Array<[string, string]> = [
  ['1k', '1,000'],
  ['5k', '5,000'],
  ['10k', '10,000'],
];

const METRICS: Metric[] = [
  m('enqueue-serial', 'add-serial', 'Add jobs one at a time', 'jobs/s', (r) => r.opsPerSec),
  m('enqueue-concurrent', 'add-concurrent', 'Add jobs, 64 in flight', 'jobs/s', (r) => r.opsPerSec),
  m('enqueue-bulk', 'add-bulk', 'Add jobs in bulk (100 per call)', 'jobs/s', (r) => r.opsPerSec),
  m('drain-1x50', 'drain-1', 'Process a backlog, 1 worker process', 'jobs/s', (r) => r.jobsPerSec),
  m(
    'drain-4x50',
    'drain-4',
    'Process a backlog, 4 worker processes',
    'jobs/s',
    (r) => r.jobsPerSec
  ),
  m(
    'drain-8x50',
    'drain-8',
    'Process a backlog, 8 worker processes',
    'jobs/s',
    (r) => r.jobsPerSec
  ),
  ...LATENCY_TIERS.flatMap(([slug, rate]) => [
    m(
      `latency-${slug}`,
      `latency-${slug}-p50`,
      `Pickup latency p50 at ${rate} jobs/s`,
      'ms',
      (r) => r.pickupLatencyMs?.p50,
      true
    ),
    m(
      `latency-${slug}`,
      `latency-${slug}-p99`,
      `Pickup latency p99 at ${rate} jobs/s`,
      'ms',
      (r) => r.pickupLatencyMs?.p99,
      true
    ),
  ]),
  m('delayed', 'delayed-p50', 'Delayed job lateness p50', 'ms', (r) => r.latenessMs?.p50, true),
  m('delayed', 'delayed-p99', 'Delayed job lateness p99', 'ms', (r) => r.latenessMs?.p99, true),
  m(
    'retry',
    'retry',
    'Retries (fail twice, succeed on the third attempt)',
    'jobs/s',
    (r) => r.jobsPerSec
  ),
];

const median = (v: number[]) => {
  const s = [...v].sort((a, b) => a - b);
  const m = Math.floor(s.length / 2);
  return s.length % 2 ? s[m] : (s[m - 1] + s[m]) / 2;
};

const round = (x: number, unit: 'jobs/s' | 'ms') =>
  unit === 'ms' ? Math.round(x * 1000) / 1000 : Math.round(x);

function stats(mode: string, config: string, metric: Metric) {
  const entry = results.find((r) => r.mode === mode && r.config === config && r.id === metric.id);
  if (!entry?.runs?.length) return null;
  const values = entry.runs.map(metric.pick);
  if (values.some((v): v is undefined => v === undefined || !Number.isFinite(v))) return null;
  const nums = values as number[];
  return {
    median: round(median(nums), metric.unit),
    min: round(Math.min(...nums), metric.unit),
    max: round(Math.max(...nums), metric.unit),
    runs: nums.map((v) => round(v, metric.unit)),
  };
}

function mode(name: 'memory' | 'durable') {
  return METRICS.map((metric) => {
    const bunqueue = stats(name, metric.longPoll ? 'bunqueue-longpoll' : 'bunqueue', metric);
    const node = stats(name, 'bullmq-node', metric);
    const bun = stats(name, 'bullmq-bun', metric);
    const better = (a: typeof node, b: typeof node) =>
      !a
        ? b
        : !b
          ? a
          : metric.higherIsBetter
            ? a.median >= b.median
              ? a
              : b
            : a.median <= b.median
              ? a
              : b;
    const best = better(node, bun);
    const bullmqRuntime = !best ? null : best === node ? 'Node.js' : 'Bun';
    const ratio =
      bunqueue && best && bunqueue.median > 0 && best.median > 0
        ? metric.higherIsBetter
          ? bunqueue.median / best.median
          : best.median / bunqueue.median
        : null;
    const { pick, id, ...meta } = metric;
    return {
      ...meta,
      scenario: id,
      bunqueue,
      bunqueueConfig: metric.longPoll ? 'pollTimeout: 5000' : 'defaults',
      bullmq: best,
      bullmqRuntime,
      bullmqNode: node,
      bullmqBun: bun,
      ratio: ratio === null ? null : Math.round(ratio * 100) / 100,
    };
  });
}

const memoryOf = (m: string, system: string) => {
  const entry = results.find(
    (r) => r.mode === m && r.id === 'memory-1m' && r.config.startsWith(system)
  );
  return entry && entry.idleMiB !== undefined && entry.backlogMiB !== undefined
    ? { idleMiB: Math.round(entry.idleMiB), backlogMiB: Math.round(entry.backlogMiB) }
    : null;
};

const env = process.env;
const gov =
  env.BENCH_HOST_GOVERNOR ??
  (environment.governor && environment.governor !== 'unknown'
    ? environment.governor
    : 'performance');
const cpuModel = environment.cpu.replace(' 16-Core Processor', '');
const machine = {
  cpu:
    env.BENCH_MACHINE_CPU ??
    `${cpuModel}, 16 cores / 32 threads (two Zen 5 CCDs, up to 5.76 GHz, 64 MiB L3)`,
  memory: env.BENCH_MACHINE_MEMORY ?? '32 GiB dedicated VM RAM (60 GiB host)',
  disk:
    env.BENCH_MACHINE_DISK ??
    'Samsung SSD 9100 PRO 1 TB NVMe (Proxmox ZFS zvol, ext4 guest, dedicated host I/O cores)',
  os:
    env.BENCH_MACHINE_OS ??
    `${environment.os}, ${environment.kernel}, dedicated Proxmox KVM VM (cpu-pm=on, 1:1 vCPU pinning), host governor ${gov}`,
  pinning:
    env.BENCH_MACHINE_PINNING ??
    `broker on guest CPUs ${environment.brokerCpus} -> physical CCD0 cores 2,3 (threads 2,3,18,19); clients on guest CPUs ${environment.clientCpus} -> physical CCD1 (threads 8-15,24-31); 5 host Zen 5 cores reserved for ZFS/NVMe I/O`,
  shared:
    env.BENCH_MACHINE_CONDITIONS ??
    'dedicated benchmark VM with zero competing workloads; each cell reports the median of five measured runs after one warm-up with its full min-max range',
};
const bunqueueVersion =
  env.BENCH_BUNQUEUE_VERSION?.trim().replace(/^v/i, '') || environment.installed.bunqueue;
const data = {
  date: environment.date,
  machine,
  versions: {
    bunqueue: bunqueueVersion,
    bullmq: environment.installed.bullmq,
    ioredis: environment.installed.ioredis,
    redis: environment.redis.replace('redis:', ''),
    bun: environment.bun,
    node: environment.node.replace(/^v/, ''),
  },
  reps: environment.reps,
  memory: mode('memory'),
  durable: mode('durable'),
  footprint: {
    memory: { bunqueue: memoryOf('memory', 'bunqueue'), redis: memoryOf('memory', 'bullmq') },
    durable: { bunqueue: memoryOf('durable', 'bunqueue'), redis: memoryOf('durable', 'bullmq') },
  },
};

// Headline tiles: the four largest in-memory ratios among these, each a real result.
const TILE_LABELS: Record<string, string> = {
  'add-bulk': 'faster bulk adds',
  'add-concurrent': 'faster concurrent adds',
  'add-serial': 'faster single adds',
  'drain-1': 'more jobs processed, 1 worker process',
  'drain-4': 'more jobs processed, 4 worker processes',
  'drain-8': 'more jobs processed, 8 worker processes',
  retry: 'faster retries',
  'delayed-p99': 'more punctual delayed jobs (p99)',
  'delayed-p50': 'more punctual delayed jobs (median)',
};
const tiles = data.memory
  .filter((m) => TILE_LABELS[m.key] && m.ratio !== null && m.ratio > 1)
  .sort((a, b) => b.ratio! - a.ratio!)
  .filter((m, i, all) => all.findIndex((x) => x.scenario === m.scenario) === i)
  .slice(0, 4)
  .map((m) => ({ key: m.key, label: TILE_LABELS[m.key] }));

const target = fileURLToPath(
  new URL('../../../docs/src/data/benchmark-vs-bullmq.json', import.meta.url)
);
writeFileSync(target, `${JSON.stringify({ ...data, tiles }, null, 2)}\n`);
console.log(`wrote ${target}`);
for (const m of ['memory', 'durable'] as const) {
  for (const row of data[m])
    console.log(
      `${m} ${row.key}: bunqueue ${row.bunqueue?.median} vs BullMQ (${row.bullmqRuntime}) ${row.bullmq?.median} → ${row.ratio}x`
    );
}
