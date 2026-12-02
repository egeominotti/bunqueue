/** Overview, queue, worker, cron, and webhook wire-reply parsers for `bunqueue top`. */

import { scrubTerminalText } from './dlqCluster';
import type {
  CronRow,
  LatencyPercentiles,
  QueueRow,
  TopSnapshot,
  WebhookRow,
  WorkerRow,
} from './types';

export {
  parseDlqEntries,
  parseDlqStatsReply,
  parseJobInspect,
  parseQueueInspect,
} from './parseDetails';

type Rec = Record<string, unknown>;

function rec(value: unknown): Rec {
  return value !== null && typeof value === 'object' ? (value as Rec) : {};
}

function num(value: unknown, fallback = 0): number {
  return typeof value === 'number' && Number.isFinite(value) ? value : fallback;
}

function str(value: unknown, fallback = ''): string {
  return typeof value === 'string' ? value : fallback;
}

function parsePercentiles(value: unknown): LatencyPercentiles {
  const r = rec(value);
  return { p50: num(r.p50), p95: num(r.p95), p99: num(r.p99) };
}

const SENSITIVE_QUERY_RE =
  /^(token|access_token|auth|authorization|api[_-]?key|key|secret|password|passwd|sig|signature)$/i;

function finiteOrNull(value: unknown): number | null {
  return typeof value === 'number' && Number.isFinite(value) ? value : null;
}

function scrubUrl(raw: string): string {
  try {
    const parsed = new URL(raw);
    if (parsed.username || parsed.password) {
      parsed.username = '';
      parsed.password = '';
    }
    for (const key of [...parsed.searchParams.keys()]) {
      if (SENSITIVE_QUERY_RE.test(key)) {
        parsed.searchParams.set(key, 'REDACTED');
      }
    }
    return scrubTerminalText(parsed.toString());
  } catch {
    return scrubTerminalText(raw);
  }
}

export function parseOverviewAndQueues(
  host: string,
  port: number,
  serverVersion: string | null,
  overviewResp: Rec,
  queuesResp: Rec,
  webhooksResp: Rec | null = null
): TopSnapshot {
  const ov = rec(overviewResp.data);
  const stats = rec(ov.stats);
  const tp = rec(ov.throughput);
  const lat = rec(ov.latency);
  const avg = rec(lat.averages);
  const pct = rec(lat.percentiles);
  const mem = rec(ov.memory);
  const storage = rec(ov.storage);
  const workers = rec(ov.workers);
  const rawWorkers = Array.isArray(workers.list) ? workers.list : [];
  const rawCrons = Array.isArray(ov.crons) ? ov.crons : [];
  const rawQueues = Array.isArray(rec(queuesResp.data).queues)
    ? (rec(queuesResp.data).queues as unknown[])
    : [];
  const rawWebhooks =
    webhooksResp?.ok && Array.isArray(rec(webhooksResp.data).webhooks)
      ? (rec(webhooksResp.data).webhooks as unknown[])
      : [];

  const workerList: WorkerRow[] = rawWorkers.map((item) => {
    const w = rec(item);
    return {
      id: str(w.id),
      name: str(w.name, str(w.id, 'worker')),
      queues: Array.isArray(w.queues) ? w.queues.map((q) => str(q)).filter(Boolean) : [],
      lastSeen: num(w.lastSeen),
      activeJobs: num(w.activeJobs),
      processedJobs: num(w.processedJobs),
      failedJobs: num(w.failedJobs),
    };
  });

  const crons: CronRow[] = rawCrons.map((item) => {
    const c = rec(item);
    return {
      name: str(c.name),
      queue: str(c.queue),
      schedule: typeof c.schedule === 'string' ? c.schedule : null,
      repeatEvery: finiteOrNull(c.repeatEvery),
      nextRun: num(c.nextRun),
      executions: num(c.executions),
    };
  });

  const queues: QueueRow[] = rawQueues.map((item) => {
    const q = rec(item);
    return {
      name: str(q.name),
      waiting: num(q.waiting),
      prioritized: num(q.prioritized),
      delayed: num(q.delayed),
      active: num(q.active),
      dlq: num(q.dlq),
      paused: Boolean(q.paused),
    };
  });

  const webhooks: WebhookRow[] = rawWebhooks.map((item) => {
    const w = rec(item);
    return {
      id: str(w.id),
      url: scrubUrl(str(w.url)),
      events: Array.isArray(w.events) ? w.events.map((e) => str(e)).filter(Boolean) : [],
      queue: typeof w.queue === 'string' ? w.queue : null,
      enabled: w.enabled !== false,
      successCount: num(w.successCount),
      failureCount: num(w.failureCount),
      lastTriggered: finiteOrNull(w.lastTriggered),
    };
  });

  return {
    connected: true,
    host,
    port,
    serverVersion,
    timestamp: num(ov.timestamp, Date.now()),
    stats: {
      waiting: num(stats.waiting),
      active: num(stats.active),
      delayed: num(stats.delayed),
      completed: num(stats.completed),
      dlq: num(stats.dlq),
      totalPushed: num(stats.totalPushed),
      totalPulled: num(stats.totalPulled),
      totalCompleted: num(stats.totalCompleted),
      totalFailed: num(stats.totalFailed),
      uptime: num(stats.uptime),
    },
    throughput: {
      pushPerSec: num(tp.pushPerSec),
      pullPerSec: num(tp.pullPerSec),
      completePerSec: num(tp.completePerSec),
      failPerSec: num(tp.failPerSec),
    },
    latency: {
      averages: { pushMs: num(avg.pushMs), pullMs: num(avg.pullMs), ackMs: num(avg.ackMs) },
      percentiles: {
        push: parsePercentiles(pct.push),
        pull: parsePercentiles(pct.pull),
        ack: parsePercentiles(pct.ack),
      },
    },
    memory: { heapUsed: num(mem.heapUsed), heapTotal: num(mem.heapTotal), rss: num(mem.rss) },
    storage: {
      diskFull: Boolean(storage.diskFull),
      error: typeof storage.error === 'string' ? storage.error : null,
      since: finiteOrNull(storage.since),
    },
    queues,
    workers: {
      total: num(workers.total, workerList.length),
      active: num(workers.active),
      list: workerList,
    },
    crons,
    webhooks,
  };
}
