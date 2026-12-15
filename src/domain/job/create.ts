import type { Job, JobId, JobInput, RepeatConfig } from '../types/jobs/model';
import { cronSource } from '../types/jobs/model';
import { normalizeKeepJobs, type KeepJobsPolicy } from '../types/jobs/retention';
import { assertJobWeight } from '../types/jobWeight';
import { sanitizeJobTelemetry } from '../types/jobs/telemetry';
import { CompactJob, materializeJob } from './compactJob';
import { JOB_DEFAULTS, MAX_BACKOFF_DELAY } from './constants';
import { jobRunDelay } from './options';
import { normalizeJobInput } from './optionNormalize';
import { validateJobName } from './payload';

const DEFAULT_JOB_NAME = 'default';

/** Keep a caller-supplied retry-delay cap only when it is usable. */
export function parseMaxDelay(value: unknown): number | undefined {
  if (typeof value !== 'number' || !Number.isFinite(value)) return undefined;
  return value >= 0 && value <= MAX_BACKOFF_DELAY ? value : undefined;
}

/** Keep a caller-supplied BullMQ jitter fraction only when finite in [0, 1]. */
export function parseJitter(value: unknown): number | undefined {
  if (typeof value !== 'number' || !Number.isFinite(value)) return undefined;
  if (value < 0 || value > 1) return undefined;
  return value === 0 ? 0 : value;
}

function numberOr(value: unknown, fallback: number): number {
  return typeof value === 'number' && value === value ? value : fallback;
}

function parseRepeatConfig(repeat: JobInput['repeat']): RepeatConfig | null {
  if (!repeat) return null;
  return {
    every: repeat.every,
    limit: repeat.limit,
    pattern: repeat.pattern,
    count: repeat.count ?? 0,
    startDate: repeat.startDate,
    endDate: repeat.endDate,
    tz: repeat.tz,
    immediately: repeat.immediately,
    prevMillis: repeat.prevMillis,
    offset: repeat.offset,
    jobId: repeat.jobId,
  };
}

/** Assign non-default optional properties onto a CompactJob without intermediate allocations. */
function applyNonDefaultOptions(job: CompactJob, input: JobInput): void {
  const rawBackoff = input.backoff;
  if (rawBackoff !== undefined && rawBackoff !== null) {
    if (typeof rawBackoff === 'object') {
      const delay = numberOr(rawBackoff.delay, JOB_DEFAULTS.backoff);
      const maxDelay = parseMaxDelay(rawBackoff.maxDelay);
      const jitter = parseJitter(rawBackoff.jitter);
      if (delay !== JOB_DEFAULTS.backoff) (job as { backoff: number }).backoff = delay;
      (job as { backoffConfig: Job['backoffConfig'] }).backoffConfig = {
        type: rawBackoff.type,
        delay,
        ...(maxDelay !== undefined && { maxDelay }),
        ...(jitter !== undefined && { jitter }),
      };
    } else {
      const b = numberOr(rawBackoff, JOB_DEFAULTS.backoff);
      if (b !== JOB_DEFAULTS.backoff) (job as { backoff: number }).backoff = b;
    }
  }

  const maxAttempts = numberOr(input.maxAttempts, JOB_DEFAULTS.maxAttempts);
  if (maxAttempts !== JOB_DEFAULTS.maxAttempts) {
    (job as { maxAttempts: number }).maxAttempts = maxAttempts;
  }
  if (input.lifo !== undefined && Boolean(input.lifo) !== JOB_DEFAULTS.lifo) {
    (job as { lifo: boolean }).lifo = Boolean(input.lifo);
  }
  if (input.removeOnComplete !== undefined) {
    const normalized = normalizeKeepJobs(input.removeOnComplete);
    if (normalized !== JOB_DEFAULTS.removeOnComplete) {
      (job as { removeOnComplete: KeepJobsPolicy }).removeOnComplete = normalized;
    }
  }
  if (input.removeOnFail !== undefined) {
    const normalized = normalizeKeepJobs(input.removeOnFail);
    if (normalized !== JOB_DEFAULTS.removeOnFail) {
      (job as { removeOnFail: KeepJobsPolicy }).removeOnFail = normalized;
    }
  }
  if (input.ttl !== undefined && input.ttl !== null)
    (job as { ttl: number | null }).ttl = input.ttl;
  if (input.timeout !== undefined && input.timeout !== null) {
    (job as { timeout: number | null }).timeout = input.timeout;
  }
  if (input.uniqueKey !== undefined && input.uniqueKey !== null) {
    (job as { uniqueKey: string | null }).uniqueKey = input.uniqueKey;
  }
  if (input[cronSource] !== undefined) {
    (job as { cronName?: string }).cronName = input[cronSource];
  }
  if (input.customId !== undefined && input.customId !== null) {
    (job as { customId: string | null }).customId = input.customId;
  }
  if (input.dependsOn && input.dependsOn.length > 0) {
    (job as { dependsOn: JobId[] }).dependsOn = input.dependsOn;
  }
  if (input.parentId !== undefined && input.parentId !== null) {
    (job as { parentId: JobId | null }).parentId = input.parentId;
  }
  if (input.childrenIds && input.childrenIds.length > 0) {
    job.childrenIds = input.childrenIds;
  }
  if (input.tags && input.tags.length > 0) (job as { tags: string[] }).tags = input.tags;
  if (input.groupId !== undefined && input.groupId !== null) {
    (job as { groupId: string | null }).groupId = input.groupId;
  }
  if (input.stallTimeout !== undefined && input.stallTimeout !== null) {
    (job as { stallTimeout: number | null }).stallTimeout = input.stallTimeout;
  }
  if (input.repeat)
    (job as { repeat: RepeatConfig | null }).repeat = parseRepeatConfig(input.repeat);
  if (input.durable === true) (job as { durable?: boolean }).durable = true;

  if (
    input.stackTraceLimit !== undefined &&
    input.stackTraceLimit !== null &&
    input.stackTraceLimit !== JOB_DEFAULTS.stackTraceLimit
  ) {
    (job as { stackTraceLimit: number }).stackTraceLimit = input.stackTraceLimit;
  }
  if (input.keepLogs !== undefined && input.keepLogs !== null) {
    (job as { keepLogs: number | null }).keepLogs = input.keepLogs;
  }
  if (input.sizeLimit !== undefined && input.sizeLimit !== null) {
    (job as { sizeLimit: number | null }).sizeLimit = input.sizeLimit;
  }
  if (input.failParentOnFailure === true) {
    (job as { failParentOnFailure: boolean }).failParentOnFailure = true;
  }
  if (input.removeDependencyOnFailure === true) {
    (job as { removeDependencyOnFailure: boolean }).removeDependencyOnFailure = true;
  }
  if (input.continueParentOnFailure === true) {
    (job as { continueParentOnFailure: boolean }).continueParentOnFailure = true;
  }
  if (input.ignoreDependencyOnFailure === true) {
    (job as { ignoreDependencyOnFailure: boolean }).ignoreDependencyOnFailure = true;
  }
  if (input.dedup) {
    if (input.dedup.keepLastIfActive === true) {
      (job as { deduplicationKeepLastIfActive?: boolean }).deduplicationKeepLastIfActive = true;
    } else if (input.dedup.ttl !== undefined && input.dedup.ttl !== null) {
      (job as { deduplicationTtl: number | null }).deduplicationTtl = input.dedup.ttl;
    }
    if (input.dedup.extend === true) {
      (job as { deduplicationExtend: boolean }).deduplicationExtend = true;
    }
    if (input.dedup.replace === true) {
      (job as { deduplicationReplace: boolean }).deduplicationReplace = true;
    }
    if (input.dedup.reschedule === true) {
      (job as { deduplicationReschedule?: boolean }).deduplicationReschedule = true;
    }
  }
  if (typeof input.deferredFailure === 'string' && input.deferredFailure.length > 0) {
    job.deferredFailure = input.deferredFailure;
  }
  if (input.debounceId !== undefined && input.debounceId !== null) {
    (job as { debounceId: string | null }).debounceId = input.debounceId;
  }
  if (input.debounceTtl !== undefined && input.debounceTtl !== null) {
    (job as { debounceTtl: number | null }).debounceTtl = input.debounceTtl;
  }
  if (input.weight !== undefined && input.weight !== null && input.weight > 1) {
    (job as { weight?: number }).weight = input.weight;
  }
  const telemetry = sanitizeJobTelemetry(input.telemetry);
  if (telemetry !== undefined) {
    (job as { telemetry?: typeof telemetry }).telemetry = telemetry;
  }
}

/** Create an internal CompactJob for in-memory queue storage (prototype defaults, lazy timeline). */
export function createCompactJob(
  id: JobId,
  queue: string,
  rawInput: JobInput,
  now: number = Date.now()
): Job {
  const input = normalizeJobInput(rawInput);
  assertJobWeight(input.weight);
  const name = input.name !== undefined ? input.name : DEFAULT_JOB_NAME;
  const nameError = validateJobName(name);
  if (nameError) throw new Error(nameError);

  const createdAt = numberOr(input.timestamp, now);
  const runAt = createdAt + jobRunDelay(input.delay);
  const priority = numberOr(input.priority, JOB_DEFAULTS.priority);
  const job = new CompactJob(id, queue, name, input.data, createdAt, runAt, priority);
  applyNonDefaultOptions(job, input);
  return job as unknown as Job;
}

/** Create a standard plain 47-field Job record safe for object spreads and direct inspection. */
export function createJob(
  id: JobId,
  queue: string,
  rawInput: JobInput,
  now: number = Date.now()
): Job {
  return materializeJob(createCompactJob(id, queue, rawInput, now));
}
