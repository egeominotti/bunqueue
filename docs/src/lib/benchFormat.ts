/** Shared formatting and lookup helpers for docs/src/data/benchmark-vs-bullmq.json. */

export interface BenchStat {
  readonly median: number;
  readonly min: number;
  readonly max: number;
  readonly runs?: readonly number[];
}

export interface BenchMetric {
  readonly key: string;
  readonly title: string;
  readonly unit: 'jobs/s' | 'ms';
  readonly higherIsBetter: boolean;
  readonly longPoll?: boolean;
  readonly scenario?: string;
  readonly bunqueue: BenchStat | null;
  readonly bullmq: BenchStat | null;
  readonly bullmqRuntime?: string;
  readonly bullmqNode?: BenchStat | null;
  readonly bullmqBun?: BenchStat | null;
  readonly ratio: number | null;
}

export interface BenchFootprintEntry {
  readonly idleMiB: number;
  readonly backlogMiB: number;
}

export interface BenchDataset {
  readonly date: string;
  readonly reps: number;
  readonly machine: {
    readonly cpu: string;
    readonly memory: string;
    readonly disk: string;
    readonly os: string;
    readonly pinning: string;
    readonly shared: string;
  };
  readonly versions: {
    readonly bunqueue: string;
    readonly bullmq: string;
    readonly ioredis: string;
    readonly redis: string;
    readonly bun: string;
    readonly node: string;
  };
  readonly memory: readonly BenchMetric[];
  readonly durable: readonly BenchMetric[];
  readonly footprint: {
    readonly memory: {
      readonly bunqueue: BenchFootprintEntry | null;
      readonly redis: BenchFootprintEntry | null;
    };
    readonly durable: {
      readonly bunqueue: BenchFootprintEntry | null;
      readonly redis: BenchFootprintEntry | null;
    };
  };
}

export function compactRate(v: number): string {
  if (!Number.isFinite(v)) return '-';
  if (v >= 999_950) return `${(v / 1_000_000).toFixed(1)}M`;
  if (v >= 1000) return `${(v / 1000).toFixed(1)}K`;
  return String(Math.round(v));
}

export function fmtMs(v: number): string {
  if (!Number.isFinite(v)) return '-';
  if (v < 9.995) return v.toFixed(2);
  if (v < 99.95) return v.toFixed(1);
  return Math.round(v).toLocaleString('en-US');
}

export function fmtMetricVal(m: BenchMetric, s: BenchStat): string {
  return m.unit === 'ms' ? `${fmtMs(s.median)} ms` : `${compactRate(s.median)}/s`;
}

export function fmtTimes(r: number): string {
  if (r >= 100) return `${Math.round(r).toLocaleString('en-US')}x`;
  if (r >= 10) return `${r.toFixed(1)}x`;
  return `${r.toFixed(2)}x`;
}

export function fmtTimesShort(r: number): string {
  if (r >= 10) return `${Math.round(r)}x`;
  return `${r.toFixed(1)}x`;
}

export function metricByKey(rows: readonly BenchMetric[], key: string): BenchMetric {
  const found = rows.find((item) => item.key === key);
  if (!found || !found.bunqueue || !found.bullmq) {
    throw new Error(`Missing benchmark metric: ${key}`);
  }
  return found;
}

export function metricLead(m: BenchMetric): { bqLeads: boolean; factor: number } | null {
  if (!m.bunqueue || !m.bullmq) return null;
  const bq = m.bunqueue.median;
  const bull = m.bullmq.median;
  if (!Number.isFinite(bq) || !Number.isFinite(bull) || bq <= 0 || bull <= 0) return null;
  const bqLeads = m.higherIsBetter ? bq >= bull : bq <= bull;
  const factor = bqLeads
    ? m.higherIsBetter
      ? bq / bull
      : bull / bq
    : m.higherIsBetter
      ? bull / bq
      : bq / bull;
  return { bqLeads, factor };
}

export function shortCpuName(cpu: string): string {
  return cpu.split(',')[0].trim();
}

export function shortOsName(os: string): string {
  return os.split(',')[0].trim();
}
