/** Formatting and comparison helpers for bench/vs-bullmq/src/page.ts. */

export type Stat = { median: number; min: number; max: number } | null;

export type Row = {
  key: string;
  title: string;
  unit: string;
  higherIsBetter: boolean;
  bunqueue: Stat;
  bullmq: Stat;
  bullmqNode: Stat;
  bullmqBun: Stat;
  bullmqRuntime?: string;
};

export type FootprintMode = {
  bunqueue?: { idleMiB: number; backlogMiB: number } | null;
  redis?: { idleMiB: number; backlogMiB: number } | null;
};

export type BenchData = {
  date: string;
  reps: number;
  versions: Record<string, string>;
  machine: {
    cpu: string;
    memory: string;
    disk: string;
    os: string;
    pinning: string;
    shared: string;
  };
  memory: Row[];
  durable: Row[];
  footprint: { memory: FootprintMode; durable: FootprintMode };
};

export const ms = (x: number) =>
  x < 10 ? x.toFixed(2) : x < 100 ? x.toFixed(1) : Math.round(x).toLocaleString('en-US');

export const num = (x: number) => Math.round(x).toLocaleString('en-US');

export const advantage = (m: Row): number | null => {
  if (!m.bunqueue || !m.bullmq || m.bunqueue.median <= 0 || m.bullmq.median <= 0) return null;
  return m.higherIsBetter
    ? m.bunqueue.median / m.bullmq.median
    : m.bullmq.median / m.bunqueue.median;
};

export const fmtX = (x: number) =>
  x >= 100 ? Math.round(x).toLocaleString('en-US') : x >= 10 ? x.toFixed(1) : x.toFixed(2);

export const ratio = (m: Row) => {
  const r = advantage(m);
  if (r === null) return '-';
  return r >= 1 ? `${fmtX(r)}x` : `BullMQ ${fmtX(1 / r)}x`;
};

export const byKey = (rows: Row[], key: string): Row => {
  const found = rows.find((r) => r.key === key);
  if (!found || !found.bunqueue || !found.bullmq) throw new Error(`Missing metric ${key}`);
  return found;
};
