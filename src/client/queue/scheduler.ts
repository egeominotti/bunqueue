/**
 * Job Scheduler Operations (BullMQ v5/v6 repeatable jobs)
 */

import { assertTcpOk } from '../flowJobTypes';
import { getSharedManager } from '../manager';
import { paginateSchedulers } from './schedulerPagination';
import {
  mapCronToSchedulerInfo,
  resolveRepeatTiming,
  toCronName,
  type WireCronEntry,
} from './schedulerMapping';
import {
  buildCronData,
  buildCronDedup,
  buildCronJobOptions,
  cronTemplateOptionsError,
  type JobTemplate,
} from './schedulerTemplate';
import type {
  JobSchedulerJson,
  RepeatOpts,
  SchedulerContext,
  SchedulerInfo,
} from './schedulerTypes';

export type { JobTemplate } from './schedulerTemplate';
export type {
  JobSchedulerJson,
  JobSchedulerTemplateJson,
  RepeatOpts,
  RepeatStrategy,
  SchedulerContext,
  SchedulerInfo,
} from './schedulerTypes';

/** Create or update a job scheduler */
export async function upsertJobScheduler<D = unknown, N extends string = string>(
  ctx: SchedulerContext,
  schedulerId: string,
  repeatOpts: RepeatOpts,
  jobTemplate?: JobTemplate<D, N>
): Promise<SchedulerInfo<D> | null> {
  const timing = await resolveRepeatTiming(ctx, repeatOpts, jobTemplate?.name);
  if (timing.exhausted) return null;

  const data = buildCronData(jobTemplate);
  const dedupFields = buildCronDedup(jobTemplate);
  const jobOptions = buildCronJobOptions(ctx.defaultJobOptions, jobTemplate);
  const cronName = toCronName(ctx, schedulerId);
  // Priority of spawned jobs: carried on the top-level Cron field (the handler
  // reads cmd.priority), which buildCronJobOptions does not cover.
  const priority = jobTemplate?.opts?.priority ?? ctx.defaultJobOptions?.priority;
  // A refused schedule is reported as on 2.9.10: embedded mode throws the reason (as
  // addCron does), TCP mode resolves null (boot code written for 2.9.10 checks for it).
  const templateError = cronTemplateOptionsError(ctx.defaultJobOptions, jobTemplate);

  if (ctx.embedded) {
    if (templateError) throw new Error(templateError);
    const manager = getSharedManager(ctx.dataPath);
    const cron = manager.addCron({
      name: cronName,
      jobName: jobTemplate?.name ?? 'default',
      queue: ctx.name,
      data,
      schedule: timing.schedule,
      repeatEvery: timing.repeatEvery,
      priority,
      timezone: timing.timezone,
      // #111: forward the run cap; addCron ignores <=0/undefined (stored NULL).
      maxLimit: repeatOpts.limit,
      skipMissedOnRestart: repeatOpts.skipMissedOnRestart,
      immediately: timing.immediately,
      skipIfNoWorker: repeatOpts.skipIfNoWorker,
      preventOverlap: repeatOpts.preventOverlap,
      jobOptions,
      startDate: timing.startDate,
      endDate: timing.endDate,
      schedulerKey: repeatOpts.key,
      ...dedupFields,
    });
    return mapCronToSchedulerInfo<D>(ctx, cron);
  }

  if (templateError) return null;
  const response = await ctx.tcp!.send({
    cmd: 'Cron',
    name: cronName,
    jobName: jobTemplate?.name ?? 'default',
    queue: ctx.name,
    data,
    schedule: timing.schedule,
    repeatEvery: timing.repeatEvery,
    priority,
    timezone: timing.timezone,
    // #111: forward the run cap on the TCP path too.
    maxLimit: repeatOpts.limit,
    skipMissedOnRestart: repeatOpts.skipMissedOnRestart,
    immediately: timing.immediately,
    skipIfNoWorker: repeatOpts.skipIfNoWorker,
    preventOverlap: repeatOpts.preventOverlap,
    jobOptions,
    ...(timing.startDate !== undefined && { startDate: timing.startDate }),
    ...(timing.endDate !== undefined && { endDate: timing.endDate }),
    ...(repeatOpts.key !== undefined && { schedulerKey: repeatOpts.key }),
    ...dedupFields,
  });
  if (!response.ok) return null;
  const returnedCron = (response as { cron?: WireCronEntry }).cron;
  if (returnedCron && typeof returnedCron.name === 'string') {
    return mapCronToSchedulerInfo<D>(ctx, returnedCron);
  }
  return mapCronToSchedulerInfo<D>(ctx, {
    name: cronName,
    jobName: returnedCron?.jobName ?? jobTemplate?.name ?? 'default',
    data,
    nextRun: returnedCron?.nextRun ?? Date.now(),
    executions: returnedCron?.executions ?? 0,
    schedule: timing.schedule ?? null,
    repeatEvery: timing.repeatEvery ?? null,
    maxLimit: repeatOpts.limit && repeatOpts.limit > 0 ? repeatOpts.limit : null,
    timezone: timing.timezone ?? null,
    priority,
    jobOptions: jobOptions ?? null,
    startDate: timing.startDate ?? null,
    endDate: timing.endDate ?? null,
    schedulerKey: repeatOpts.key ?? null,
  });
}

export async function removeJobScheduler(
  ctx: SchedulerContext,
  schedulerId: string
): Promise<boolean> {
  const cronName = toCronName(ctx, schedulerId);
  if (ctx.embedded) {
    getSharedManager(ctx.dataPath).removeCron(cronName);
    return true;
  }
  const response = await ctx.tcp!.send({ cmd: 'CronDelete', name: cronName });
  if (response.ok === true) return true;
  if (typeof response.error === 'string' && /not found/i.test(response.error)) return false;
  assertTcpOk(response, 'CronDelete');
  return false;
}

/** Get a job scheduler by ID */
export async function getJobScheduler<D = unknown>(
  ctx: SchedulerContext,
  schedulerId: string
): Promise<JobSchedulerJson<D> | null> {
  const cronName = toCronName(ctx, schedulerId);
  if (ctx.embedded) {
    const crons = getSharedManager(ctx.dataPath).listCrons();
    const cron = crons.find((c) => c.name === cronName && c.queue === ctx.name);
    if (!cron) return null;
    return mapCronToSchedulerInfo<D>(ctx, cron);
  }

  const response = await ctx.tcp!.send({ cmd: 'CronList' });
  assertTcpOk(response, 'CronList');

  const crons = (response as { crons?: WireCronEntry[] }).crons;
  const cron = crons?.find(
    (c) => c.name === cronName && (c.queue === undefined || c.queue === ctx.name)
  );
  if (!cron) return null;

  return mapCronToSchedulerInfo<D>(ctx, cron);
}

export async function getJobSchedulers<D = unknown>(
  ctx: SchedulerContext,
  start = 0,
  end = -1,
  asc = false
): Promise<JobSchedulerJson<D>[]> {
  if (ctx.embedded) {
    const schedulers = getSharedManager(ctx.dataPath)
      .listCrons()
      .filter((c) => c.queue === ctx.name)
      .map((c) => mapCronToSchedulerInfo<D>(ctx, c));
    return paginateSchedulers(schedulers, start, end, asc);
  }

  const response = await ctx.tcp!.send({ cmd: 'CronList' });
  assertTcpOk(response, 'CronList');

  const crons = (response as { crons?: WireCronEntry[] }).crons ?? [];
  const schedulers = crons
    .filter((c) => c.queue === ctx.name)
    .map((c) => mapCronToSchedulerInfo<D>(ctx, c));
  return paginateSchedulers(schedulers, start, end, asc);
}

export async function getJobSchedulersCount(ctx: SchedulerContext): Promise<number> {
  return (await getJobSchedulers(ctx)).length;
}
