import type { JobJson, JobJsonRaw, JobOptions } from './types';

function stripProtoReviver(key: string, value: unknown): unknown {
  return key === '__proto__' ? undefined : value;
}

function tryParseJson<V>(value: unknown, fallback: V): V {
  if (typeof value !== 'string') return value === undefined ? fallback : (value as V);
  if (value.length === 0) return fallback;
  try {
    return JSON.parse(value, stripProtoReviver) as V;
  } catch {
    return value as unknown as V;
  }
}

function parseOptionalNumber(value: unknown): number | undefined {
  if (typeof value === 'number' && Number.isFinite(value)) return value;
  if (typeof value === 'string' && value.length > 0) {
    const parsed = Number(value);
    if (Number.isFinite(parsed)) return parsed;
  }
  return undefined;
}

function parseNumber(value: unknown, fallback: number): number {
  return parseOptionalNumber(value) ?? fallback;
}

function parseStacktrace(value: unknown): string[] | null {
  if (value === null || value === undefined) return null;
  if (Array.isArray(value)) return value.map(String);
  if (typeof value === 'string') {
    if (value.length === 0) return null;
    try {
      const parsed = JSON.parse(value);
      return Array.isArray(parsed) ? parsed.map(String) : [value];
    } catch {
      return [value];
    }
  }
  return null;
}

function parseParentFromKey(
  parent: unknown,
  parentKey: string | undefined
): { id: string; queueQualifiedName: string } | undefined {
  if (parent && typeof parent === 'object' && 'id' in parent && 'queueQualifiedName' in parent) {
    const p = parent as { id: unknown; queueQualifiedName: unknown };
    return { id: String(p.id), queueQualifiedName: String(p.queueQualifiedName) };
  }
  if (!parentKey) return undefined;
  const idx = parentKey.lastIndexOf(':');
  if (idx <= 0 || idx === parentKey.length - 1) return undefined;
  return { id: parentKey.slice(idx + 1), queueQualifiedName: parentKey.slice(0, idx) };
}

export interface ParsedJobFields<T, R, N extends string> {
  id: string;
  name: N;
  data: T;
  opts: JobOptions;
  progress: number;
  delay: number;
  timestamp: number;
  attemptsMade: number;
  attemptsStarted: number;
  stalledCounter: number;
  priority: number;
  stacktrace: string[] | null;
  returnvalue?: R;
  failedReason?: string;
  finishedOn?: number;
  processedOn?: number;
  parentKey?: string;
  parent?: { id: string; queueQualifiedName: string };
  processedBy?: string;
  deduplicationId?: string;
  repeatJobKey?: string;
}

export function parseJobJsonFields<T, R, N extends string>(
  raw: JobJsonRaw | JobJson<T, R, N> | Record<string, unknown>,
  overrideId?: string
): ParsedJobFields<T, R, N> {
  if (!raw || typeof raw !== 'object' || Array.isArray(raw)) {
    throw new TypeError('Job.fromJSON requires a non-null plain object');
  }
  const rec = raw as Record<string, unknown>;
  const rawOpts = tryParseJson<unknown>(rec.opts, {});
  const opts: JobOptions =
    rawOpts && typeof rawOpts === 'object' && !Array.isArray(rawOpts)
      ? (rawOpts as JobOptions)
      : {};
  const parentKey = typeof rec.parentKey === 'string' ? rec.parentKey : undefined;
  const attemptsMade = parseNumber(rec.attemptsMade ?? rec.atm, 0);
  const priority = parseNumber(rec.priority ?? opts.priority, 0);
  const progressRaw = tryParseJson<unknown>(rec.progress, 0);
  const progress =
    typeof progressRaw === 'number' && Number.isFinite(progressRaw) ? progressRaw : 0;
  const returnvalue =
    rec.returnvalue === undefined ? undefined : tryParseJson<R>(rec.returnvalue, undefined as R);
  return {
    id: overrideId !== undefined ? String(overrideId) : rec.id !== undefined ? String(rec.id) : '',
    name: (typeof rec.name === 'string' ? rec.name : '') as N,
    data: tryParseJson<T>(rec.data, {} as T),
    opts,
    progress,
    delay: parseNumber(rec.delay ?? opts.delay, 0),
    timestamp: parseNumber(rec.timestamp, Date.now()),
    attemptsMade,
    attemptsStarted: parseNumber(rec.attemptsStarted ?? rec.ats, attemptsMade),
    stalledCounter: parseNumber(rec.stalledCounter ?? rec.stc, 0),
    priority,
    stacktrace: parseStacktrace(rec.stacktrace),
    returnvalue,
    failedReason: typeof rec.failedReason === 'string' ? rec.failedReason : undefined,
    finishedOn: parseOptionalNumber(rec.finishedOn),
    processedOn: parseOptionalNumber(rec.processedOn),
    parentKey,
    parent: parseParentFromKey(rec.parent, parentKey),
    processedBy:
      typeof (rec.processedBy ?? rec.pb) === 'string'
        ? String(rec.processedBy ?? rec.pb)
        : undefined,
    deduplicationId:
      typeof (rec.deduplicationId ?? rec.deid) === 'string'
        ? String(rec.deduplicationId ?? rec.deid)
        : undefined,
    repeatJobKey:
      typeof (rec.repeatJobKey ?? rec.rjk) === 'string'
        ? String(rec.repeatJobKey ?? rec.rjk)
        : undefined,
  };
}

export function buildBaseJobJson<T, R, N extends string>(job: {
  id: string;
  name: N;
  data: T;
  opts: JobOptions;
  progress: number;
  delay: number;
  timestamp: number;
  attemptsMade: number;
  stacktrace: string[] | null;
  returnvalue?: R;
  failedReason?: string;
  finishedOn?: number;
  processedOn?: number;
  queueName: string;
  parentKey?: string;
}): JobJson<T, R, N> {
  return {
    id: job.id,
    name: job.name,
    data: job.data,
    opts: job.opts,
    progress: job.progress,
    delay: job.delay,
    timestamp: job.timestamp,
    attemptsMade: job.attemptsMade,
    stacktrace: job.stacktrace,
    returnvalue: job.returnvalue,
    failedReason: job.failedReason,
    finishedOn: job.finishedOn,
    processedOn: job.processedOn,
    queueQualifiedName: `bull:${job.queueName}`,
    parentKey: job.parentKey,
  };
}

export function buildBaseJobJsonRaw(job: {
  id: string;
  name: string;
  data: unknown;
  opts: JobOptions;
  progress: number;
  delay: number;
  timestamp: number;
  attemptsMade: number;
  stacktrace: string[] | null;
  returnvalue?: unknown;
  failedReason?: string;
  finishedOn?: number;
  processedOn?: number;
  parentKey?: string;
}): JobJsonRaw {
  return {
    id: job.id,
    name: job.name,
    data: JSON.stringify(job.data),
    opts: JSON.stringify(job.opts),
    progress: String(job.progress),
    delay: String(job.delay),
    timestamp: String(job.timestamp),
    attemptsMade: String(job.attemptsMade),
    stacktrace: job.stacktrace ? JSON.stringify(job.stacktrace) : null,
    returnvalue: job.returnvalue === undefined ? undefined : JSON.stringify(job.returnvalue),
    failedReason: job.failedReason,
    finishedOn: job.finishedOn === undefined ? undefined : String(job.finishedOn),
    processedOn: job.processedOn === undefined ? undefined : String(job.processedOn),
    parentKey: job.parentKey,
  };
}
