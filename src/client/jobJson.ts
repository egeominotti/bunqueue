import type { JobJson, JobJsonRaw, JobOptions } from './types';
import { formatQueueQualifiedName, normalizeJobPrefix, resolvePrefixKey } from './jobPrefix';

export { formatQueueQualifiedName, normalizeJobPrefix, resolvePrefixKey };

const SHORT_OPT_ALIASES: ReadonlyArray<readonly [string, keyof JobOptions]> = [
  ['fpof', 'failParentOnFailure'],
  ['rdof', 'removeDependencyOnFailure'],
  ['idof', 'ignoreDependencyOnFailure'],
  ['cpof', 'continueParentOnFailure'],
  ['kl', 'keepLogs'],
  ['sl', 'sizeLimit'],
  ['de', 'deduplication'],
  ['tm', 'telemetry'],
];

/** Safely parse BullMQ raw serialized job options JSON (or plain object) into `JobOptions`. */
export function parseJobOptsFromJson(rawOpts: unknown): JobOptions {
  const parsed = typeof rawOpts === 'string' ? tryParseJson<unknown>(rawOpts, {}) : rawOpts;
  if (!parsed || typeof parsed !== 'object' || Array.isArray(parsed)) return {};
  const src = parsed as Record<string, unknown>;
  const out: Record<string, unknown> = {};
  for (const key of Object.keys(src)) {
    if (key === '__proto__' || key === 'constructor' || key === 'prototype') continue;
    out[key] = src[key];
  }
  for (const [shortKey, fullKey] of SHORT_OPT_ALIASES) {
    if (Object.hasOwn(src, shortKey)) {
      if (!Object.hasOwn(out, fullKey)) out[fullKey] = src[shortKey];
      delete out[shortKey];
    }
  }
  return out as JobOptions;
}

function stripProtoReviver(key: string, value: unknown): unknown {
  return key === '__proto__' ? undefined : value;
}

/** Skip JSON reviver unless literal `__proto__` or `\uXXXX` escape is present (fast path). */
function mayContainProtoKey(value: string): boolean {
  return value.includes('__proto__') || value.includes('\\u');
}

function tryParseJson<V>(value: unknown, fallback: V): V {
  if (typeof value !== 'string') return value === undefined ? fallback : (value as V);
  if (value.length === 0) return fallback;
  try {
    return (
      mayContainProtoKey(value) ? JSON.parse(value, stripProtoReviver) : JSON.parse(value)
    ) as V;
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
      const parsed: unknown = JSON.parse(value);
      if (!Array.isArray(parsed)) return [value];
      for (let i = 0; i < parsed.length; i++) {
        if (typeof parsed[i] !== 'string') parsed[i] = String(parsed[i]);
      }
      return parsed as string[];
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
  gid?: string;
  deferredFailure?: string;
}

export function hydrateJobFromJson<T, R, N extends string>(
  target: ParsedJobFields<T, R, N> & { queueName: string; prefix?: string },
  queueName: string,
  raw: JobJsonRaw | JobJson<T, R, N> | Record<string, unknown>,
  overrideId?: string
): void {
  if (!raw || typeof raw !== 'object' || Array.isArray(raw)) {
    throw new TypeError('Job.fromJSON requires a non-null plain object');
  }
  const rec = raw as Record<string, unknown>;
  const opts = parseJobOptsFromJson(rec.opts);
  const attemptsMade = parseNumber(rec.attemptsMade ?? rec.atm, 0);
  const progressRaw = tryParseJson<unknown>(rec.progress, 0);
  const parentKey = typeof rec.parentKey === 'string' ? rec.parentKey : undefined;
  const rawDedup = rec.deduplicationId ?? rec.deid;
  const rawProcessedBy = rec.processedBy ?? rec.pb;
  const rawRepeatJobKey = rec.repeatJobKey ?? rec.rjk;
  const rawGid =
    rec.gid ?? (typeof rec.groupId === 'string' ? rec.groupId : undefined) ?? opts.group?.id;
  const rawDeferred = rec.deferredFailure ?? rec.df ?? opts.deferredFailure;

  target.id =
    overrideId !== undefined ? String(overrideId) : rec.id !== undefined ? String(rec.id) : '';
  target.name = (typeof rec.name === 'string' ? rec.name : '') as N;
  target.data = tryParseJson<T>(rec.data, {} as T);
  target.queueName = queueName;
  if (typeof rec.prefix === 'string' && rec.prefix.length > 0) {
    target.prefix = normalizeJobPrefix(rec.prefix);
  }
  target.attemptsMade = attemptsMade;
  target.attemptsStarted = parseNumber(rec.attemptsStarted ?? rec.ats, attemptsMade);
  target.timestamp = parseOptionalNumber(rec.timestamp) ?? Date.now();
  target.progress =
    typeof progressRaw === 'number' && Number.isFinite(progressRaw) ? progressRaw : 0;
  target.delay = parseNumber(rec.delay ?? opts.delay, 0);
  target.stacktrace = parseStacktrace(rec.stacktrace);
  target.stalledCounter = parseNumber(rec.stalledCounter ?? rec.stc, 0);
  target.priority = parseNumber(rec.priority ?? opts.priority, 0);
  target.opts = opts;
  target.deduplicationId =
    typeof rawDedup === 'string' ? rawDedup : (opts.jobId ?? opts.deduplication?.id);
  target.returnvalue =
    rec.returnvalue === undefined ? undefined : tryParseJson<R>(rec.returnvalue, undefined as R);
  target.failedReason = typeof rec.failedReason === 'string' ? rec.failedReason : undefined;
  target.finishedOn = parseOptionalNumber(rec.finishedOn);
  target.processedOn = parseOptionalNumber(rec.processedOn);
  target.parentKey = parentKey;
  target.parent = parseParentFromKey(rec.parent, parentKey);
  target.processedBy = typeof rawProcessedBy === 'string' ? rawProcessedBy : undefined;
  target.repeatJobKey = typeof rawRepeatJobKey === 'string' ? rawRepeatJobKey : undefined;
  target.gid =
    typeof rawGid === 'string' && rawGid.length > 0
      ? rawGid
      : typeof rawGid === 'number' && Number.isSafeInteger(rawGid)
        ? String(rawGid)
        : undefined;
  target.deferredFailure =
    typeof rawDeferred === 'string' && rawDeferred.length > 0 ? rawDeferred : undefined;
}

export function parseJobJsonFields<T, R, N extends string>(
  raw: JobJsonRaw | JobJson<T, R, N> | Record<string, unknown>,
  overrideId?: string
): ParsedJobFields<T, R, N> {
  const out = {} as ParsedJobFields<T, R, N> & { queueName: string };
  hydrateJobFromJson(out, '', raw, overrideId);
  return out;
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
  prefix?: string;
  queueQualifiedName?: string;
  parentKey?: string;
  gid?: string;
  deferredFailure?: string;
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
    queueQualifiedName:
      job.queueQualifiedName ?? formatQueueQualifiedName(job.prefix, job.queueName),
    parentKey: job.parentKey,
    ...(job.gid !== undefined ? { gid: job.gid } : {}),
    ...(job.deferredFailure !== undefined ? { deferredFailure: job.deferredFailure } : {}),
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
  gid?: string;
  deferredFailure?: string;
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
    ...(job.gid !== undefined ? { gid: job.gid } : {}),
    ...(job.deferredFailure !== undefined ? { deferredFailure: job.deferredFailure } : {}),
  };
}
