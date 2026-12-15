/**
 * Job Scheduler Mapping & Normalization Helpers
 */

import type { CronJobOptions } from '../../domain/types/cron';
import type { JobOptions } from '../types/options';
import type {
  JobSchedulerTemplateJson,
  RepeatOpts,
  SchedulerContext,
  SchedulerInfo,
} from './schedulerTypes';

export interface WireCronEntry {
  name: string;
  jobName?: string;
  queue?: string;
  data?: unknown;
  nextRun: number;
  executions?: number;
  schedule?: string | null;
  repeatEvery?: number | null;
  maxLimit?: number | null;
  timezone?: string | null;
  priority?: number;
  jobOptions?: CronJobOptions | null;
  startDate?: number | null;
  endDate?: number | null;
  schedulerKey?: string | null;
}

/** Apply the namespace prefix to a user-facing scheduler ID. */
export function toCronName(ctx: Pick<SchedulerContext, 'prefixKey'>, schedulerId: string): string {
  return ctx.prefixKey ? `${ctx.prefixKey}${schedulerId}` : schedulerId;
}

/** Strip the namespace prefix from a stored cron name. */
export function fromCronName(ctx: Pick<SchedulerContext, 'prefixKey'>, cronName: string): string {
  if (ctx.prefixKey && cronName.startsWith(ctx.prefixKey)) {
    return cronName.slice(ctx.prefixKey.length);
  }
  return cronName;
}

/** Normalize optional `startDate` or `endDate` (`Date | string | number`) to finite epoch ms. */
export function normalizeRepeatTimestamp(
  value: Date | string | number | undefined,
  field: 'startDate' | 'endDate'
): number | undefined {
  if (value === undefined) return undefined;
  let ms: number;
  if (value instanceof Date) {
    ms = value.getTime();
  } else if (typeof value === 'number') {
    ms = value;
  } else if (typeof value === 'string') {
    ms = Date.parse(value);
  } else {
    throw new Error(`Repeat option ${field} must be a valid Date, ISO string, or finite timestamp`);
  }
  if (!Number.isFinite(ms)) {
    throw new Error(`Repeat option ${field} must be a valid Date, ISO string, or finite timestamp`);
  }
  return ms;
}

function toTemplateOpts(
  jobOptions: CronJobOptions | null | undefined,
  priority?: number
): JobOptions | undefined {
  const opts: JobOptions = {};
  if (priority !== undefined && priority !== 0) opts.priority = priority;
  if (jobOptions) {
    if (jobOptions.maxAttempts !== undefined) opts.attempts = jobOptions.maxAttempts;
    if (jobOptions.backoff !== undefined) opts.backoff = jobOptions.backoff;
    if (jobOptions.timeout !== undefined) opts.timeout = jobOptions.timeout;
    if (jobOptions.delay !== undefined) opts.delay = jobOptions.delay;
    if (jobOptions.stallTimeout !== undefined) opts.stallTimeout = jobOptions.stallTimeout;
    if (jobOptions.removeOnComplete !== undefined) {
      opts.removeOnComplete = jobOptions.removeOnComplete;
    }
    if (jobOptions.removeOnFail !== undefined) opts.removeOnFail = jobOptions.removeOnFail;
  }
  return Object.keys(opts).length > 0 ? opts : undefined;
}

function buildTemplate<D = unknown>(
  data: unknown,
  jobOptions: CronJobOptions | null | undefined,
  priority?: number
): JobSchedulerTemplateJson<D> | undefined {
  const opts = toTemplateOpts(jobOptions, priority);
  if (data === undefined && opts === undefined) return undefined;
  return {
    ...(data !== undefined && { data: data as D }),
    ...(opts !== undefined && { opts }),
  };
}

/** Map an engine or TCP wire cron record into a BullMQ v6 `SchedulerInfo`/`JobSchedulerJson`. */
export function mapCronToSchedulerInfo<D = unknown>(
  ctx: Pick<SchedulerContext, 'prefixKey'>,
  cron: WireCronEntry
): SchedulerInfo<D> {
  const id = fromCronName(ctx, cron.name);
  const key =
    typeof cron.schedulerKey === 'string' && cron.schedulerKey.length > 0 ? cron.schedulerKey : id;
  const template = buildTemplate<D>(cron.data, cron.jobOptions, cron.priority);
  return {
    id,
    key,
    name: cron.jobName ?? id,
    next: cron.nextRun,
    ...(cron.schedule ? { pattern: cron.schedule } : {}),
    ...(cron.repeatEvery !== undefined && cron.repeatEvery !== null
      ? { every: cron.repeatEvery }
      : {}),
    ...(cron.maxLimit !== undefined && cron.maxLimit !== null ? { limit: cron.maxLimit } : {}),
    ...(typeof cron.executions === 'number' ? { iterationCount: cron.executions } : {}),
    ...(typeof cron.timezone === 'string' && cron.timezone.length > 0 ? { tz: cron.timezone } : {}),
    ...(typeof cron.startDate === 'number' ? { startDate: cron.startDate } : {}),
    ...(typeof cron.endDate === 'number' ? { endDate: cron.endDate } : {}),
    ...(template !== undefined ? { template } : {}),
  };
}

export interface ResolvedRepeatTiming {
  readonly exhausted: boolean;
  readonly schedule?: string;
  readonly repeatEvery?: number;
  readonly timezone?: string;
  readonly startDate?: number;
  readonly endDate?: number;
  readonly immediately?: boolean;
}

/** Resolve repeat timing, normalizing dates/tz and applying any custom `repeatStrategy`. */
export async function resolveRepeatTiming(
  ctx: Pick<SchedulerContext, 'repeatStrategy'>,
  repeatOpts: RepeatOpts,
  jobName?: string
): Promise<ResolvedRepeatTiming> {
  const startDate = normalizeRepeatTimestamp(repeatOpts.startDate, 'startDate');
  const endDate = normalizeRepeatTimestamp(repeatOpts.endDate, 'endDate');
  const timezone = repeatOpts.tz ?? repeatOpts.timezone;

  let schedule = repeatOpts.pattern;
  let repeatEvery = repeatOpts.every;
  let effectiveStartDate = startDate;
  let immediately = repeatOpts.immediately;

  if (ctx.repeatStrategy && repeatEvery === undefined) {
    const now = Date.now();
    const baseMillis =
      repeatOpts.prevMillis ?? (startDate !== undefined && startDate > now ? startDate : now);
    const strategyNext = await ctx.repeatStrategy(
      baseMillis,
      {
        ...repeatOpts,
        ...(timezone !== undefined && { tz: timezone, timezone }),
        ...(startDate !== undefined && { startDate }),
        ...(endDate !== undefined && { endDate }),
      },
      jobName
    );
    if (strategyNext === undefined) {
      return { exhausted: true };
    }
    if (!Number.isFinite(strategyNext)) {
      throw new Error('repeatStrategy must return a finite timestamp or undefined');
    }
    if (endDate !== undefined && strategyNext > endDate) {
      return { exhausted: true };
    }
    repeatEvery = Math.max(1, Math.round(Math.abs(strategyNext - baseMillis)) || 1_000);
    schedule = undefined;
    if (strategyNext > now) {
      effectiveStartDate =
        effectiveStartDate !== undefined
          ? Math.max(effectiveStartDate, strategyNext)
          : strategyNext;
    } else {
      immediately = true;
    }
  }

  return {
    exhausted: false,
    schedule,
    repeatEvery,
    timezone,
    startDate: effectiveStartDate,
    endDate,
    immediately,
  };
}
