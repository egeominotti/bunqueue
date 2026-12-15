/**
 * Cron job domain types
 */

import { normalizeJobPayload } from '../job/payload';
import { cronSource, type BackoffConfig, type Job, type JobInput } from './jobs/model';
import type { KeepJobsPolicy } from './jobs/retention';

/** Deduplication config for cron-spawned jobs */
export interface CronDedup {
  readonly ttl?: number;
  readonly extend?: boolean;
  readonly replace?: boolean;
}

/**
 * Job options applied to every job spawned by a cron (issue #86).
 * Mirrors the relevant subset of JobInput so retry/cleanup policy can be
 * configured per-scheduler instead of always falling back to JOB_DEFAULTS.
 */
export interface CronJobOptions {
  readonly maxAttempts?: number;
  readonly backoff?: number | BackoffConfig;
  readonly timeout?: number;
  readonly delay?: number;
  readonly stallTimeout?: number;
  readonly removeOnComplete?: KeepJobsPolicy;
  readonly removeOnFail?: KeepJobsPolicy;
}

/** Cron job definition */
export interface CronJob {
  readonly name: string;
  readonly jobName: string;
  readonly queue: string;
  readonly data: unknown;
  readonly schedule: string | null;
  readonly repeatEvery: number | null;
  readonly priority: number;
  /** IANA timezone for cron schedule (e.g., "Europe/Rome", "America/New_York") */
  readonly timezone: string | null;
  nextRun: number;
  executions: number;
  readonly maxLimit: number | null;
  /** Unique key for deduplication of cron-spawned jobs */
  readonly uniqueKey: string | null;
  /** Deduplication options for cron-spawned jobs */
  readonly dedup: CronDedup | null;
  /** Skip missed runs on restart instead of executing them (default: true) */
  readonly skipMissedOnRestart: boolean;
  /** Skip job push if no worker is registered for the queue (default: false) */
  readonly skipIfNoWorker: boolean;
  /** Prevent overlapping cron jobs via automatic dedup (default: true) */
  readonly preventOverlap: boolean;
  /** Job options applied to each spawned job (retry/cleanup policy, etc.) */
  readonly jobOptions: CronJobOptions | null;
  /** Optional earliest epoch ms before which the cron will not fire */
  readonly startDate?: number | null;
  /** Optional latest epoch ms after which the cron is exhausted (`nextRun = 0`) */
  readonly endDate?: number | null;
  /** Optional BullMQ v6 job scheduler key */
  readonly schedulerKey?: string | null;
}

/** Input for creating a cron job */
export interface CronJobInput {
  name: string;
  jobName?: string;
  queue: string;
  data: unknown;
  schedule?: string;
  repeatEvery?: number;
  priority?: number;
  maxLimit?: number;
  /** IANA timezone for cron schedule (e.g., "Europe/Rome", "America/New_York") */
  timezone?: string;
  /** Unique key for deduplication of cron-spawned jobs */
  uniqueKey?: string;
  /** Deduplication options for cron-spawned jobs */
  dedup?: CronDedup;
  /** Skip missed runs on restart instead of executing them (default: true) */
  skipMissedOnRestart?: boolean;
  /** Fire immediately on creation, then continue on schedule */
  immediately?: boolean;
  /** Skip job push if no worker is registered for the queue (default: false) */
  skipIfNoWorker?: boolean;
  /** Prevent overlapping cron jobs via automatic dedup (default: true) */
  preventOverlap?: boolean;
  /** Job options applied to each spawned job (retry/cleanup policy, etc.) */
  jobOptions?: CronJobOptions;
  /** Optional earliest epoch ms before which the cron will not fire */
  startDate?: number | null;
  /** Optional latest epoch ms after which the cron is exhausted (`nextRun = 0`) */
  endDate?: number | null;
  /** Optional BullMQ v6 job scheduler key */
  schedulerKey?: string | null;
}

/** Validate optional cron startDate/endDate bounds. */
export function assertValidCronWindow(input: {
  readonly startDate?: number | null;
  readonly endDate?: number | null;
}): void {
  if (input.startDate !== undefined && input.startDate !== null) {
    if (typeof input.startDate !== 'number' || !Number.isFinite(input.startDate)) {
      throw new Error('Cron startDate must be a finite timestamp');
    }
  }
  if (input.endDate !== undefined && input.endDate !== null) {
    if (typeof input.endDate !== 'number' || !Number.isFinite(input.endDate)) {
      throw new Error('Cron endDate must be a finite timestamp');
    }
  }
}

/** Validate the calendar/interval timing fields before scheduler mutation. */
export function assertValidCronTiming(input: {
  readonly schedule?: string | null;
  readonly repeatEvery?: number | null;
}): void {
  if (input.repeatEvery !== undefined && input.repeatEvery !== null) {
    if (
      typeof input.repeatEvery !== 'number' ||
      !Number.isSafeInteger(input.repeatEvery) ||
      input.repeatEvery < 1
    ) {
      throw new Error('Cron repeatEvery must be a positive safe integer number of milliseconds');
    }
  }
  if (!input.schedule && (input.repeatEvery === undefined || input.repeatEvery === null)) {
    throw new Error('Cron job must have either schedule or repeatEvery');
  }
}

/** Create a new cron job */
export function createCronJob(input: CronJobInput, nextRun: number): CronJob {
  assertValidCronTiming(input);
  assertValidCronWindow(input);

  const payload = normalizeJobPayload({ name: input.jobName, data: input.data });
  const boundedNextRun =
    input.endDate !== undefined && input.endDate !== null && nextRun > input.endDate ? 0 : nextRun;

  return {
    name: input.name,
    jobName: payload.name,
    queue: input.queue,
    data: input.data,
    schedule: input.schedule ?? null,
    repeatEvery: input.repeatEvery ?? null,
    priority: input.priority ?? 0,
    timezone: input.timezone ?? null,
    nextRun: boundedNextRun,
    executions: 0,
    // 0/negative mean "no limit" on every surface (CLI/HTTP/TCP/MCP): storing
    // 0 would make isAtLimit treat the cron as already exhausted (0 >= 0).
    maxLimit: input.maxLimit !== undefined && input.maxLimit > 0 ? input.maxLimit : null,
    uniqueKey: input.uniqueKey ?? null,
    dedup: input.dedup ?? null,
    skipMissedOnRestart: input.skipMissedOnRestart ?? true,
    skipIfNoWorker: input.skipIfNoWorker ?? false,
    preventOverlap: input.preventOverlap ?? true,
    jobOptions: input.jobOptions ?? null,
    ...(input.startDate !== undefined &&
      input.startDate !== null && { startDate: input.startDate }),
    ...(input.endDate !== undefined && input.endDate !== null && { endDate: input.endDate }),
    ...(input.schedulerKey !== undefined &&
      input.schedulerKey !== null && { schedulerKey: input.schedulerKey }),
  };
}

/** Build a scheduler-owned admission for either storage engine. */
export function cronJobInput(cron: CronJob): JobInput {
  const options = cron.jobOptions;
  return {
    [cronSource]: cron.name,
    name: cron.jobName,
    data: cron.data,
    priority: cron.priority,
    uniqueKey: cron.uniqueKey ?? (cron.preventOverlap ? `cron:${cron.name}` : undefined),
    dedup: cron.dedup ?? undefined,
    maxAttempts: options?.maxAttempts,
    backoff: options?.backoff,
    timeout: options?.timeout,
    delay: options?.delay,
    stallTimeout: options?.stallTimeout,
    removeOnComplete: options?.removeOnComplete,
    removeOnFail: options?.removeOnFail,
  };
}

/** Only a scheduler-owned generation with a protected key can be retired. */
export function isProtectedCronJob(job: Job): boolean {
  return job.cronName !== undefined && job.uniqueKey?.startsWith('cron:') === true;
}

/** Check if cron job has reached its execution limit */
export function isAtLimit(cron: CronJob): boolean {
  if (cron.maxLimit === null) return false;
  return cron.executions >= cron.maxLimit;
}

/** Check if cron job is due to run */
export function isDue(cron: CronJob, now: number = Date.now()): boolean {
  if (cron.nextRun <= 0) return false;
  if (cron.startDate != null && now < cron.startDate) return false;
  if (cron.endDate != null && (now > cron.endDate || cron.nextRun > cron.endDate)) return false;
  return cron.nextRun <= now && !isAtLimit(cron);
}

const CRON_META_KEY = '__bqCronMeta';

interface StoredCronMeta {
  readonly startDate?: number;
  readonly endDate?: number;
  readonly schedulerKey?: string;
}

/** Wrap optional v6 cron metadata inside `cron_jobs.job_options` BLOB without DDL changes. */
export function encodeCronJobOptionsBlob(
  cron: Pick<CronJob, 'jobOptions' | 'startDate' | 'endDate' | 'schedulerKey'>
): Record<string, unknown> | null {
  const hasStart = cron.startDate !== undefined && cron.startDate !== null;
  const hasEnd = cron.endDate !== undefined && cron.endDate !== null;
  const hasKey = cron.schedulerKey !== undefined && cron.schedulerKey !== null;
  if (!hasStart && !hasEnd && !hasKey) {
    return cron.jobOptions ? { ...cron.jobOptions } : null;
  }
  const meta: StoredCronMeta = {
    ...(hasStart && { startDate: cron.startDate! }),
    ...(hasEnd && { endDate: cron.endDate! }),
    ...(hasKey && { schedulerKey: cron.schedulerKey! }),
  };
  return { ...(cron.jobOptions ?? {}), [CRON_META_KEY]: meta };
}

/** Unwrap v6 cron metadata from `cron_jobs.job_options` BLOB and strip internal keys cleanly. */
export function decodeCronJobOptionsBlob(raw: unknown): {
  readonly jobOptions: CronJobOptions | null;
  readonly startDate?: number;
  readonly endDate?: number;
  readonly schedulerKey?: string;
} {
  if (typeof raw !== 'object' || raw === null || Array.isArray(raw)) {
    return { jobOptions: null };
  }
  const obj = raw as Record<string, unknown>;
  if (!Object.hasOwn(obj, CRON_META_KEY)) {
    return { jobOptions: obj as CronJobOptions };
  }
  const rawMeta = obj[CRON_META_KEY];
  const meta =
    typeof rawMeta === 'object' && rawMeta !== null && !Array.isArray(rawMeta)
      ? (rawMeta as Record<string, unknown>)
      : null;
  const rest: Record<string, unknown> = {};
  for (const [key, value] of Object.entries(obj)) {
    if (key !== CRON_META_KEY) rest[key] = value;
  }
  const startDate =
    typeof meta?.startDate === 'number' && Number.isFinite(meta.startDate)
      ? meta.startDate
      : undefined;
  const endDate =
    typeof meta?.endDate === 'number' && Number.isFinite(meta.endDate) ? meta.endDate : undefined;
  const schedulerKey = typeof meta?.schedulerKey === 'string' ? meta.schedulerKey : undefined;
  return {
    jobOptions: Object.keys(rest).length > 0 ? (rest as CronJobOptions) : null,
    ...(startDate !== undefined && { startDate }),
    ...(endDate !== undefined && { endDate }),
    ...(schedulerKey !== undefined && { schedulerKey }),
  };
}
