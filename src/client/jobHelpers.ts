/**
 * Job Helper Functions
 * Internal utilities for extracting and building job data
 */

import { normalizeLegacyJobPayload, type Job as InternalJob } from '../domain/types/job';
import { formatQueueQualifiedName } from './jobJson';
import { serializeReturnvalue } from './queue/jobMetadata';
import type { JobJson, JobJsonRaw, RepeatOptions, JobOptions } from './types';

/** Decode a bare pre-name-field payload. Modern conversions use normalizeJobPayload(job). */
export function extractUserData(jobData: unknown): unknown {
  return normalizeLegacyJobPayload({ data: jobData }).data;
}

/** Resolve legacy names while preserving documented engine-owned flow metadata. */
export function resolvePublicJobPayload(job: InternalJob): { name: string; data: unknown } {
  const payload = normalizeLegacyJobPayload(job);
  return { name: payload.name, data: payload.data };
}

/** Extract parent info from job data if present */
export function extractParent(
  jobData: unknown
): { id: string; queueQualifiedName: string } | undefined {
  if (typeof jobData === 'object' && jobData !== null) {
    const data = jobData as Record<string, unknown>;
    const parentId = data.__parentId;
    const parentQueue = data.__parentQueue;
    if (
      parentId !== undefined &&
      parentQueue !== undefined &&
      (typeof parentId === 'string' || typeof parentId === 'number') &&
      (typeof parentQueue === 'string' || typeof parentQueue === 'number')
    ) {
      return {
        id: String(parentId),
        queueQualifiedName: String(parentQueue),
      };
    }
  }
  return undefined;
}

/** Build repeat options from internal job repeat config */
export function buildRepeatOpts(repeat: InternalJob['repeat']): RepeatOptions | undefined {
  if (!repeat) return undefined;
  return {
    every: repeat.every,
    limit: repeat.limit,
    pattern: repeat.pattern,
    count: repeat.count,
    startDate: repeat.startDate,
    endDate: repeat.endDate,
    tz: repeat.tz,
    immediately: repeat.immediately,
    prevMillis: repeat.prevMillis,
    offset: repeat.offset,
    jobId: repeat.jobId,
  };
}

function isStringLike(v: unknown): v is string | number {
  return typeof v === 'string' || typeof v === 'number';
}

/** Build parent reference from job data */
export function buildParentOpts(job: InternalJob): { id: string; queue: string } | undefined {
  const data = job.data as Record<string, unknown> | null;
  const rawParentId = job.parentId ?? data?.__parentId;
  const rawParentQueue = data?.__parentQueue;
  // Only create parent if both values are string-coercible
  if (isStringLike(rawParentId) && isStringLike(rawParentQueue)) {
    return { id: String(rawParentId), queue: String(rawParentQueue) };
  }
  return undefined;
}

/** Snapshot backoff options from an internal job. */
export function buildBackoffOpts(job: InternalJob): JobOptions['backoff'] {
  const config = job.backoffConfig;
  return config
    ? {
        type: config.type,
        delay: config.delay,
        ...(typeof config.maxDelay === 'number' ? { maxDelay: config.maxDelay } : {}),
        ...(typeof config.jitter === 'number' ? { jitter: config.jitter } : {}),
      }
    : job.backoff;
}

/** Promote a lazy `opts` getter on a PublicJob instance to a writable own data property when safe. */
export function setJobOptsProperty(target: object, value: JobOptions): JobOptions {
  if (
    Object.isExtensible(target) &&
    Object.getOwnPropertyDescriptor(target, 'opts')?.configurable
  ) {
    Object.defineProperty(target, 'opts', {
      value,
      writable: true,
      enumerable: true,
      configurable: true,
    });
  }
  return value;
}

/** Build JobOptions from internal job */
export function buildJobOpts(
  job: InternalJob,
  priority = job.priority,
  delay = job.runAt > job.createdAt ? job.runAt - job.createdAt : 0,
  parent = buildParentOpts(job),
  repeat = buildRepeatOpts(job.repeat),
  backoff = buildBackoffOpts(job),
  lifo = job.lifo,
  uniqueKey = job.uniqueKey
): JobOptions {
  return {
    priority,
    delay,
    attempts: job.maxAttempts,
    backoff,
    timeout: job.timeout ?? undefined,
    jobId: job.customId ?? undefined,
    removeOnComplete: job.removeOnComplete,
    removeOnFail: job.removeOnFail,
    stallTimeout: job.stallTimeout ?? undefined,
    repeat,
    parent,
    lifo,
    stackTraceLimit: job.stackTraceLimit,
    keepLogs: job.keepLogs ?? undefined,
    sizeLimit: job.sizeLimit ?? undefined,
    failParentOnFailure: job.failParentOnFailure,
    removeDependencyOnFailure: job.removeDependencyOnFailure,
    continueParentOnFailure: job.continueParentOnFailure,
    ignoreDependencyOnFailure: job.ignoreDependencyOnFailure,
    durable: job.durable ?? false,
    deduplication:
      uniqueKey !== null
        ? {
            id: uniqueKey,
            ttl: job.deduplicationTtl ?? undefined,
            extend: job.deduplicationExtend,
            replace: job.deduplicationReplace,
            ...(job.deduplicationKeepLastIfActive ? { keepLastIfActive: true } : {}),
            ...(job.deduplicationReschedule ? { reschedule: true } : {}),
          }
        : undefined,
    debounce:
      job.debounceId && typeof job.debounceTtl === 'number' && Number.isFinite(job.debounceTtl)
        ? { id: job.debounceId, ttl: job.debounceTtl }
        : undefined,
    group: job.groupId ? { id: job.groupId } : undefined,
    ...(job.weight !== undefined && job.weight > 1 ? { weight: job.weight } : {}),
    ...(job.telemetry !== undefined ? { telemetry: { ...job.telemetry } } : {}),
    ...(job.deferredFailure !== undefined ? { deferredFailure: job.deferredFailure } : {}),
  };
}

/** Build parent key from job */
export function buildParentKey(job: InternalJob): string | undefined {
  if (job.parentId) {
    // Try to get parent queue from job data
    const data = job.data as Record<string, unknown> | null;
    const parentQueue = data?.__parentQueue;
    if (parentQueue && (typeof parentQueue === 'string' || typeof parentQueue === 'number')) {
      return `${String(parentQueue)}:${job.parentId}`;
    }
    return `unknown:${job.parentId}`;
  }
  return undefined;
}

/** Build repeat job key from job */
export function buildRepeatJobKey(job: InternalJob): string | undefined {
  if (job.repeat) {
    const pattern = job.repeat.pattern ?? (job.repeat.every ? `every:${job.repeat.every}` : '');
    return `${job.queue}:${job.id}:${pattern}`;
  }
  return undefined;
}

interface PublicJobJsonSource<T> {
  readonly id: string;
  readonly name: string;
  readonly data: T;
  readonly opts: JobOptions;
  readonly delay: number;
  readonly timestamp: number;
  readonly stacktrace: string[] | null;
  readonly returnvalue?: unknown;
  readonly failedReason?: string;
  readonly parentKey?: string;
  readonly gid?: string;
  readonly prefix?: string;
  readonly queueQualifiedName?: string;
  readonly deferredFailure?: string;
}

/** Serialize a PublicJob + live internal job fields to JobJson. */
export function buildJobJson<T>(pub: PublicJobJsonSource<T>, job: InternalJob): JobJson<T> {
  const gid = pub.gid ?? job.groupId ?? undefined;
  const deferredFailure = pub.deferredFailure ?? job.deferredFailure;
  return {
    id: pub.id,
    name: pub.name,
    data: pub.data,
    opts: pub.opts,
    progress: job.progress,
    delay: pub.delay,
    timestamp: pub.timestamp,
    attemptsMade: job.attempts,
    stacktrace: pub.stacktrace,
    returnvalue: pub.returnvalue,
    failedReason: pub.failedReason,
    finishedOn: job.completedAt ?? undefined,
    processedOn: job.startedAt ?? undefined,
    queueQualifiedName: pub.queueQualifiedName ?? formatQueueQualifiedName(pub.prefix, job.queue),
    parentKey: pub.parentKey,
    ...(gid !== undefined ? { gid } : {}),
    ...(deferredFailure !== undefined ? { deferredFailure } : {}),
  };
}

/** Serialize a PublicJob + live internal job fields to raw stringified JobJsonRaw. */
export function buildJobJsonRaw<T>(pub: PublicJobJsonSource<T>, job: InternalJob): JobJsonRaw {
  const gid = pub.gid ?? job.groupId ?? undefined;
  const deferredFailure = pub.deferredFailure ?? job.deferredFailure;
  return {
    id: pub.id,
    name: pub.name,
    data: JSON.stringify(pub.data),
    opts: JSON.stringify(pub.opts),
    progress: JSON.stringify(job.progress),
    delay: String(pub.delay),
    timestamp: String(pub.timestamp),
    attemptsMade: String(job.attempts),
    stacktrace: pub.stacktrace ? JSON.stringify(pub.stacktrace) : null,
    returnvalue: serializeReturnvalue(pub.returnvalue),
    failedReason: pub.failedReason,
    finishedOn: job.completedAt ? String(job.completedAt) : undefined,
    processedOn: job.startedAt ? String(job.startedAt) : undefined,
    parentKey: pub.parentKey,
    ...(gid !== undefined ? { gid } : {}),
    ...(deferredFailure !== undefined ? { deferredFailure } : {}),
  };
}
