import { jobId } from '../../../../domain/types/job';
import { normalizeKeepJobs } from '../../../../domain/types/jobs/retention';
import { effectiveJobDelay } from '../../../../domain/job/options';
import { clampDuration, coerceNumericString } from '../../../../domain/job/optionBounds';
import type { DeduplicationOptions, JobOptions } from '../../../types';
import type { ExtendedJobOptions } from '../../types/add';
import { normalizeGroupId } from '../../../groupId';
import { resolvePrefixKey } from '../../../jobPrefix';

/** Shared immutable empty options sentinel for zero-allocation fast paths. */
export const EMPTY_JOB_OPTIONS: ExtendedJobOptions = Object.freeze({}) as ExtendedJobOptions;

export function mergeJobOptions(
  defaults: JobOptions | undefined,
  options: JobOptions | undefined
): ExtendedJobOptions {
  if (!defaults) return (options as ExtendedJobOptions | undefined) ?? EMPTY_JOB_OPTIONS;
  if (!options) return defaults as ExtendedJobOptions;
  return { ...defaults, ...options } as ExtendedJobOptions;
}

export function compact<T extends Record<string, unknown>>(object: T): T {
  const output: Record<string, unknown> = {};
  for (const key in object) {
    if (object[key] !== undefined) output[key] = object[key];
  }
  return output as T;
}

export function parseDate(date: Date | string | number | undefined): number | undefined {
  if (date instanceof Date) return date.getTime();
  if (typeof date === 'string') return new Date(date).getTime();
  return date;
}

export function buildRepeatOptions(repeat: NonNullable<JobOptions['repeat']>) {
  return {
    every: repeat.every,
    limit: repeat.limit,
    pattern: repeat.pattern,
    count: repeat.count,
    startDate: parseDate(repeat.startDate),
    endDate: parseDate(repeat.endDate),
    tz: repeat.tz,
    immediately: repeat.immediately,
    prevMillis: repeat.prevMillis,
    offset: repeat.offset,
    jobId: repeat.jobId,
  };
}

export function buildEmbeddedDedup(dedup: DeduplicationOptions | undefined) {
  if (!dedup) return undefined;
  return {
    ttl: dedup.ttl,
    extend: dedup.extend,
    replace: dedup.replace,
    ...(dedup.keepLastIfActive !== undefined && { keepLastIfActive: dedup.keepLastIfActive }),
    ...(dedup.reschedule !== undefined && { reschedule: dedup.reschedule }),
  };
}

export function resolveContextPrefix(ctx: {
  readonly prefixKey?: string;
  readonly opts?: { readonly prefixKey?: string; readonly prefix?: string };
}): string | undefined {
  const raw = ctx.prefixKey || resolvePrefixKey(ctx.opts);
  return raw.length > 0 ? raw : undefined;
}

function applyCommonWireOptions(
  payload: Record<string, unknown>,
  options: ExtendedJobOptions,
  bulk: boolean
): void {
  const priority = options.group?.priority ?? options.priority;
  if (priority !== undefined) payload.priority = priority;
  if (options.delay !== undefined) payload.delay = options.delay;
  if (options.attempts !== undefined) payload.maxAttempts = options.attempts;
  if (options.backoff !== undefined) payload.backoff = options.backoff;
  if (options.ttl !== undefined) payload.ttl = options.ttl;
  if (options.timeout !== undefined) payload.timeout = options.timeout;
  if (options.jobId !== undefined) payload[bulk ? 'customId' : 'jobId'] = options.jobId;
  if (options.deduplication) {
    if (options.deduplication.id !== undefined) payload.uniqueKey = options.deduplication.id;
    payload.dedup = buildEmbeddedDedup(options.deduplication);
  }
  if (options.deferredFailure !== undefined) payload.deferredFailure = options.deferredFailure;
  if (options.dependsOn !== undefined) {
    payload.dependsOn = bulk ? options.dependsOn.map((id) => jobId(id)) : options.dependsOn;
  }
  if (options.tags !== undefined) payload.tags = options.tags;
  const groupId = resolveGroupId(options);
  if (groupId !== undefined) payload.groupId = groupId;
  if (options.group?.maxSize !== undefined) payload.groupMaxSize = options.group.maxSize;
  if (options.lifo !== undefined) payload.lifo = options.lifo;
  if (options.stallTimeout !== undefined) payload.stallTimeout = options.stallTimeout;
  if (options.stackTraceLimit !== undefined) payload.stackTraceLimit = options.stackTraceLimit;
  if (options.keepLogs !== undefined) payload.keepLogs = options.keepLogs;
  if (options.sizeLimit !== undefined) payload.sizeLimit = options.sizeLimit;
  if (options.failParentOnFailure !== undefined) {
    payload.failParentOnFailure = options.failParentOnFailure;
  }
  if (options.removeDependencyOnFailure !== undefined) {
    payload.removeDependencyOnFailure = options.removeDependencyOnFailure;
  }
  if (options.continueParentOnFailure !== undefined) {
    payload.continueParentOnFailure = options.continueParentOnFailure;
  }
  if (options.ignoreDependencyOnFailure !== undefined) {
    payload.ignoreDependencyOnFailure = options.ignoreDependencyOnFailure;
  }
  if (options.debounce) {
    if (options.debounce.id !== undefined) payload.debounceId = options.debounce.id;
    if (options.debounce.ttl !== undefined) payload.debounceTtl = options.debounce.ttl;
  }
  if (options.timestamp !== undefined) payload.timestamp = options.timestamp;
  if (options.weight !== undefined && options.weight !== null && options.weight !== 1) {
    payload.weight = options.weight;
  }
  if (options.telemetry !== undefined) payload.telemetry = options.telemetry;
  if (options.durable !== undefined) payload.durable = options.durable;
  if (options.repeat !== undefined) payload.repeat = compact(buildRepeatOptions(options.repeat));
  if (options.parent !== undefined) {
    payload.parentId = bulk ? jobId(options.parent.id) : options.parent.id;
  }
}

export function buildPushPayload(
  queue: string,
  name: string,
  data: unknown,
  options: ExtendedJobOptions
): Record<string, unknown> {
  if (options === EMPTY_JOB_OPTIONS) return { cmd: 'PUSH', queue, name, data };
  const payload: Record<string, unknown> = { cmd: 'PUSH', queue, name, data };
  applyCommonWireOptions(payload, options, false);
  if (options.removeOnComplete !== undefined) {
    payload.removeOnComplete = normalizeKeepJobs(options.removeOnComplete);
  }
  if (options.removeOnFail !== undefined) {
    payload.removeOnFail = normalizeKeepJobs(options.removeOnFail);
  }
  return payload;
}

export function buildBulkWireJob(
  name: string,
  data: unknown,
  options: ExtendedJobOptions
): Record<string, unknown> {
  if (options === EMPTY_JOB_OPTIONS) {
    return { name, data, removeOnComplete: false, removeOnFail: false };
  }
  const payload: Record<string, unknown> = {
    name,
    data: buildJobData(data, options),
    removeOnComplete:
      options.removeOnComplete !== undefined ? normalizeKeepJobs(options.removeOnComplete) : false,
    removeOnFail:
      options.removeOnFail !== undefined ? normalizeKeepJobs(options.removeOnFail) : false,
  };
  applyCommonWireOptions(payload, options, true);
  return payload;
}

export function resolveGroupId(options: ExtendedJobOptions): string | undefined {
  if (options.group) return normalizeGroupId(options.group.id);
  return options.groupId === undefined ? undefined : normalizeGroupId(options.groupId);
}

export function buildJobData(data: unknown, options: ExtendedJobOptions): unknown {
  if (!options.parent) return data;
  return {
    ...(data as object),
    __parentId: options.parent.id,
    __parentQueue: options.parent.queue,
  };
}

/**
 * The public `delay`/`priority`/`opts` of a job just added, as the broker reports them: a
 * negative delay (a ready job whose run time is in the past) is reported as 0, as a job
 * read back from the broker is; a numeric string is its number, and a delay beyond the
 * honoured range is clamped (see normalizeJobInput).
 */
export function reflectionMeta(
  options: ExtendedJobOptions,
  prefix?: string
): {
  priority?: number;
  delay?: number;
  gid?: string;
  deferredFailure?: string;
  prefix?: string;
  opts: JobOptions;
} {
  if (options === EMPTY_JOB_OPTIONS) {
    return {
      priority: undefined,
      delay: undefined,
      ...(prefix !== undefined ? { prefix } : {}),
      opts: {},
    };
  }
  const delay =
    options.delay === undefined
      ? undefined
      : clampDuration(effectiveJobDelay(coerceNumericString(options.delay)));
  const priority = coerceNumericString(options.group?.priority ?? options.priority) as
    number | undefined;
  const gid = resolveGroupId(options);
  return {
    priority,
    delay,
    ...(gid !== undefined ? { gid } : {}),
    ...(options.deferredFailure !== undefined ? { deferredFailure: options.deferredFailure } : {}),
    ...(prefix !== undefined ? { prefix } : {}),
    opts: delay === options.delay ? { ...options } : { ...options, delay },
  };
}
