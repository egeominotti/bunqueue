/** Detail and DLQ wire-reply parsers for `bunqueue top` (queue inspect, job+logs, DLQ). */

import { safeLabel, scrubTerminalText } from './dlqCluster';
import type {
  JobInspectData,
  JobLogEntry,
  QueueInspectData,
  QueueJobPreview,
  QueueLimitsPreview,
  RawDlqAttempt,
  RawDlqRecord,
} from './types';

type Rec = Record<string, unknown>;

const SENSITIVE_KEY_RE =
  /(password|passwd|secret|token|api[_-]?key|authorization|cookie|iban|ssn)/i;
const MAX_DATA_PREVIEW_CHARS = 1200;

function rec(value: unknown): Rec {
  return value !== null && typeof value === 'object' ? (value as Rec) : {};
}

function num(value: unknown, fallback = 0): number {
  return typeof value === 'number' && Number.isFinite(value) ? value : fallback;
}

function str(value: unknown, fallback = ''): string {
  return typeof value === 'string' ? value : fallback;
}

function parseJobList(value: unknown): QueueJobPreview[] {
  if (!Array.isArray(value)) return [];
  return value.map((item) => {
    const j = rec(item);
    return {
      id: str(j.id),
      priority: num(j.priority),
      createdAt: num(j.createdAt),
      runAt: num(j.runAt),
      attempts: num(j.attempts),
      progress: num(j.progress),
    };
  });
}

function parseLimits(limitsResp: Rec | null, activeCount: number): QueueLimitsPreview | null {
  if (!limitsResp?.ok) return null;
  const lim = rec(rec(limitsResp.data).limits);
  let rateLimit: number | null = null;
  if (typeof lim.rateLimit === 'number' && Number.isFinite(lim.rateLimit)) {
    rateLimit = lim.rateLimit;
  } else if (lim.rateLimit !== null && typeof lim.rateLimit === 'object') {
    const max = num(rec(lim.rateLimit).max, -1);
    if (max > 0) rateLimit = max;
  }
  const conc =
    typeof lim.concurrencyLimit === 'number' && Number.isFinite(lim.concurrencyLimit)
      ? lim.concurrencyLimit
      : null;
  return { rateLimit, concurrencyLimit: conc, activeCount };
}

export function parseQueueInspect(
  queue: string,
  detailResp: Rec,
  limitsResp: Rec | null
): QueueInspectData {
  const d = rec(detailResp.data);
  const c = rec(d.counts);
  const jobs = rec(d.jobs);
  const dlqRaw = Array.isArray(d.dlqPreview) ? d.dlqPreview : [];
  const active = num(c.active);
  return {
    name: str(d.name, queue),
    paused: Boolean(d.paused),
    counts: {
      waiting: num(c.waiting),
      prioritized: num(c.prioritized),
      delayed: num(c.delayed),
      active,
      completed: num(c.completed),
      failed: num(c.failed),
      paused: num(c.paused),
    },
    limits: parseLimits(limitsResp, active),
    jobs: {
      active: parseJobList(jobs.active),
      waiting: parseJobList(jobs.waiting),
      delayed: parseJobList(jobs.delayed),
      paused: parseJobList(jobs.paused),
    },
    dlqPreview: dlqRaw.map((item) => {
      const j = rec(item);
      return { id: str(j.id), attempts: num(j.attempts), createdAt: num(j.createdAt) };
    }),
    loadedAt: num(d.timestamp, Date.now()),
  };
}

function redactPayload(value: unknown, seen = new Set<object>(), depth = 0): unknown {
  if (depth > 6) return '[MaxDepth]';
  if (typeof value === 'bigint') return `${value}n`;
  if (typeof value === 'string') return scrubTerminalText(value);
  if (value === null || typeof value !== 'object') return value;
  if (value instanceof Date) {
    return Number.isFinite(value.getTime()) ? value.toISOString() : '[Invalid Date]';
  }
  if (ArrayBuffer.isView(value)) return `<Buffer ${value.byteLength} bytes>`;
  if (seen.has(value)) return '[Circular]';
  seen.add(value);
  try {
    if (Array.isArray(value)) {
      return value.slice(0, 20).map((v) => redactPayload(v, seen, depth + 1));
    }
    const out = Object.create(null) as Record<string, unknown>;
    for (const [k, v] of Object.entries(value as Rec).slice(0, 30)) {
      const cleanKey = safeLabel(k);
      out[cleanKey] = SENSITIVE_KEY_RE.test(cleanKey)
        ? '[REDACTED]'
        : redactPayload(v, seen, depth + 1);
    }
    return out;
  } finally {
    seen.delete(value);
  }
}

export function parseJobInspect(jobResp: Rec, logsResp: Rec | null): JobInspectData {
  const j = rec(jobResp.job);
  const rawLogs =
    logsResp?.ok && Array.isArray(rec(logsResp.data).logs)
      ? (rec(logsResp.data).logs as unknown[])
      : [];
  const logs: JobLogEntry[] = rawLogs.slice(-20).map((entry) => {
    const r = rec(entry);
    return {
      timestamp: num(r.timestamp),
      level: str(r.level, 'info'),
      message: scrubTerminalText(str(r.message)),
    };
  });
  let dataPreview = '{}';
  try {
    const serialized = JSON.stringify(redactPayload(j.data), null, 2) ?? 'null';
    dataPreview =
      serialized.length > MAX_DATA_PREVIEW_CHARS
        ? `${serialized.slice(0, MAX_DATA_PREVIEW_CHARS)}…`
        : serialized;
  } catch {
    dataPreview = '[Unserializable payload]';
  }
  return {
    id: str(j.id),
    name: str(j.name, 'default'),
    queue: str(j.queue),
    state: str(j.state, 'unknown'),
    priority: num(j.priority),
    attempts: num(j.attempts),
    maxAttempts: num(j.maxAttempts, 1),
    progress: num(j.progress),
    createdAt: num(j.createdAt),
    startedAt: typeof j.startedAt === 'number' && Number.isFinite(j.startedAt) ? j.startedAt : null,
    dataPreview,
    logs,
    loadedAt: Date.now(),
  };
}

export function parseDlqEntries(resp: Rec): RawDlqRecord[] {
  const entries = Array.isArray(resp.entries) ? resp.entries : [];
  return entries.map((item) => {
    const e = rec(item);
    const job = rec(e.job);
    const rawAttempts = Array.isArray(e.attempts) ? e.attempts : [];
    const attempts: RawDlqAttempt[] = rawAttempts.map((a) => {
      const ar = rec(a);
      return {
        attempt: num(ar.attempt),
        reason: str(ar.reason, 'unknown'),
        error: typeof ar.error === 'string' ? ar.error : null,
        duration: num(ar.duration),
      };
    });
    return {
      jobId: str(job.id),
      reason: str(e.reason, 'unknown'),
      error: typeof e.error === 'string' ? e.error : null,
      enteredAt: num(e.enteredAt),
      retryCount: num(e.retryCount),
      attempts,
    };
  });
}

export function parseDlqStatsReply(resp: Rec): {
  total: number;
  byReason: Record<string, number>;
  oldestEntry: number | null;
  newestEntry: number | null;
} {
  const s = rec(rec(resp.data).stats);
  const byReason = Object.create(null) as Record<string, number>;
  for (const [k, v] of Object.entries(rec(s.byReason))) byReason[k] = num(v);
  return {
    total: num(s.total),
    byReason,
    oldestEntry:
      typeof s.oldestEntry === 'number' && Number.isFinite(s.oldestEntry) ? s.oldestEntry : null,
    newestEntry:
      typeof s.newestEntry === 'number' && Number.isFinite(s.newestEntry) ? s.newestEntry : null,
  };
}
