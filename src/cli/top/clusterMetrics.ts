/** Pure metric, latency, queue, and entity aggregation helpers for multi-node `bunqueue top`. */

import type { TopNodeEndpoint } from './clusterTypes';
import type {
  CronRow,
  LatencyPercentiles,
  QueueRow,
  TopLatency,
  TopMemory,
  TopOverviewStats,
  TopSnapshot,
  TopStorageStatus,
  TopThroughput,
  WebhookRow,
  WorkerRow,
} from './types';

export type NodePollOutcome =
  | {
      readonly endpoint: TopNodeEndpoint;
      readonly ok: true;
      readonly snapshot: TopSnapshot;
      readonly rttMs: number;
    }
  | {
      readonly endpoint: TopNodeEndpoint;
      readonly ok: false;
      readonly error: string;
      readonly brokerId?: string | null;
    };

export type OnlineOutcome = Extract<NodePollOutcome, { ok: true }>;

function round1(value: number): number {
  return Math.round(value * 10) / 10;
}

function round2(value: number): number {
  return Math.round(value * 100) / 100;
}

export function maxLatencyP99(lat: TopLatency): number {
  return round2(
    Math.max(lat.percentiles.push.p99, lat.percentiles.pull.p99, lat.percentiles.ack.p99)
  );
}

function weightedMean(values: readonly { value: number; weight: number }[]): number {
  let wSum = 0;
  let total = 0;
  for (const item of values) {
    if (item.weight > 0) {
      wSum += item.weight;
      total += item.value * item.weight;
    }
  }
  if (wSum > 0) return round2(total / wSum);
  const nonZero = values.filter((v) => v.value > 0);
  if (nonZero.length === 0) return 0;
  return round2(nonZero.reduce((sum, v) => sum + v.value, 0) / nonZero.length);
}

function mergePercentiles(
  items: readonly { pct: LatencyPercentiles; weight: number }[]
): LatencyPercentiles {
  return {
    p50: weightedMean(items.map((x) => ({ value: x.pct.p50, weight: x.weight }))),
    p95: round2(Math.max(0, ...items.map((x) => x.pct.p95))),
    p99: round2(Math.max(0, ...items.map((x) => x.pct.p99))),
  };
}

export function aggregateClusterLatency(nodes: readonly OnlineOutcome[]): TopLatency {
  return {
    averages: {
      pushMs: weightedMean(
        nodes.map((n) => ({
          value: n.snapshot.latency.averages.pushMs,
          weight: n.snapshot.throughput.pushPerSec,
        }))
      ),
      pullMs: weightedMean(
        nodes.map((n) => ({
          value: n.snapshot.latency.averages.pullMs,
          weight: n.snapshot.throughput.pullPerSec,
        }))
      ),
      ackMs: weightedMean(
        nodes.map((n) => ({
          value: n.snapshot.latency.averages.ackMs,
          weight: n.snapshot.throughput.completePerSec,
        }))
      ),
    },
    percentiles: {
      push: mergePercentiles(
        nodes.map((n) => ({
          pct: n.snapshot.latency.percentiles.push,
          weight: n.snapshot.throughput.pushPerSec,
        }))
      ),
      pull: mergePercentiles(
        nodes.map((n) => ({
          pct: n.snapshot.latency.percentiles.pull,
          weight: n.snapshot.throughput.pullPerSec,
        }))
      ),
      ack: mergePercentiles(
        nodes.map((n) => ({
          pct: n.snapshot.latency.percentiles.ack,
          weight: n.snapshot.throughput.completePerSec,
        }))
      ),
    },
  };
}

export function sumClusterThroughput(nodes: readonly OnlineOutcome[]): TopThroughput {
  return {
    pushPerSec: round1(nodes.reduce((s, n) => s + n.snapshot.throughput.pushPerSec, 0)),
    pullPerSec: round1(nodes.reduce((s, n) => s + n.snapshot.throughput.pullPerSec, 0)),
    completePerSec: round1(nodes.reduce((s, n) => s + n.snapshot.throughput.completePerSec, 0)),
    failPerSec: round1(nodes.reduce((s, n) => s + n.snapshot.throughput.failPerSec, 0)),
  };
}

export function sumClusterMemory(nodes: readonly OnlineOutcome[]): TopMemory {
  return {
    heapUsed: nodes.reduce((s, n) => s + n.snapshot.memory.heapUsed, 0),
    heapTotal: nodes.reduce((s, n) => s + n.snapshot.memory.heapTotal, 0),
    rss: nodes.reduce((s, n) => s + n.snapshot.memory.rss, 0),
  };
}

export function mergeClusterStorage(nodes: readonly OnlineOutcome[]): TopStorageStatus {
  let diskFull = false;
  let error: string | null = null;
  let since: number | null = null;
  for (const n of nodes) {
    const st = n.snapshot.storage;
    if (st.diskFull) diskFull = true;
    if (st.error && error === null) {
      error = nodes.length > 1 ? `${n.endpoint.label}: ${st.error}` : st.error;
    }
    if (st.since !== null && (since === null || st.since < since)) since = st.since;
  }
  return { diskFull, error, since };
}

export function mergeIndependentQueues(nodes: readonly OnlineOutcome[]): readonly QueueRow[] {
  const byName = new Map<
    string,
    {
      waiting: number;
      prioritized: number;
      delayed: number;
      active: number;
      dlq: number;
      paused: boolean;
    }
  >();
  for (const n of nodes) {
    for (const q of n.snapshot.queues) {
      const existing = byName.get(q.name);
      if (!existing) {
        byName.set(q.name, {
          waiting: q.waiting,
          prioritized: q.prioritized,
          delayed: q.delayed,
          active: q.active,
          dlq: q.dlq,
          paused: q.paused,
        });
      } else {
        existing.waiting += q.waiting;
        existing.prioritized += q.prioritized;
        existing.delayed += q.delayed;
        existing.active += q.active;
        existing.dlq += q.dlq;
        existing.paused = existing.paused && q.paused;
      }
    }
  }
  return [...byName.entries()].map(([name, q]) => ({ name, ...q }));
}

export function mergeIndependentStats(nodes: readonly OnlineOutcome[]): TopOverviewStats {
  return {
    waiting: nodes.reduce((s, n) => s + n.snapshot.stats.waiting, 0),
    active: nodes.reduce((s, n) => s + n.snapshot.stats.active, 0),
    delayed: nodes.reduce((s, n) => s + n.snapshot.stats.delayed, 0),
    completed: nodes.reduce((s, n) => s + n.snapshot.stats.completed, 0),
    dlq: nodes.reduce((s, n) => s + n.snapshot.stats.dlq, 0),
    totalPushed: nodes.reduce((s, n) => s + n.snapshot.stats.totalPushed, 0),
    totalPulled: nodes.reduce((s, n) => s + n.snapshot.stats.totalPulled, 0),
    totalCompleted: nodes.reduce((s, n) => s + n.snapshot.stats.totalCompleted, 0),
    totalFailed: nodes.reduce((s, n) => s + n.snapshot.stats.totalFailed, 0),
    uptime: Math.max(0, ...nodes.map((n) => n.snapshot.stats.uptime)),
  };
}

export function mergeClusterWorkers(nodes: readonly OnlineOutcome[]): {
  total: number;
  active: number;
  list: readonly WorkerRow[];
} {
  const seen = new Map<string, WorkerRow>();
  let active = 0;
  for (const n of nodes) {
    for (const w of n.snapshot.workers.list) {
      const key = w.id || `${n.endpoint.id}:${w.name}`;
      if (!seen.has(key)) seen.set(key, w);
    }
    active += n.snapshot.workers.active;
  }
  const list = [...seen.values()];
  return { total: list.length, active: Math.min(list.length, active), list };
}

export function mergeClusterCrons(nodes: readonly OnlineOutcome[]): readonly CronRow[] {
  const seen = new Map<string, CronRow>();
  for (const n of nodes) {
    for (const c of n.snapshot.crons) {
      const key = `${c.queue}:${c.name}`;
      if (!seen.has(key)) seen.set(key, c);
    }
  }
  return [...seen.values()];
}

export function mergeClusterWebhooks(nodes: readonly OnlineOutcome[]): readonly WebhookRow[] {
  const seen = new Map<string, WebhookRow>();
  for (const n of nodes) {
    for (const w of n.snapshot.webhooks) {
      if (!seen.has(w.id)) seen.set(w.id, w);
    }
  }
  return [...seen.values()];
}

export async function runParallelClusterOp<N extends { readonly endpoint: TopNodeEndpoint }, T>(
  targets: readonly N[],
  label: string,
  fn: (node: N) => Promise<T>
): Promise<T[]> {
  const settled = await Promise.allSettled(targets.map(fn));
  const ok: T[] = [];
  const failed: string[] = [];
  settled.forEach((r, i) => {
    if (r.status === 'fulfilled') ok.push(r.value);
    else {
      const reason = r.reason instanceof Error ? r.reason.message : String(r.reason);
      failed.push(`${targets[i].endpoint.label}: ${reason}`);
    }
  });
  if (failed.length > 0) {
    throw new Error(
      `${label} failed on ${failed.length}/${targets.length} nodes (${failed.join('; ')})`
    );
  }
  return ok;
}
