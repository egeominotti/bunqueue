import type { Job, JobId, JobInput } from '../../domain/types/job';
import type { PostgresAdmissionResult } from '../../infrastructure/persistence/postgres/admissionResult';
import { assertPostgresOperationNotAborted } from '../../infrastructure/persistence/postgres/transactionRetry';
import { buildAdmittedSnapshotRow } from './batchSnapshot';
import type { DirectOpHandle, PostgresDirectEvents } from './directEvents';
import type {
  PostgresDirectProjectionTicket,
  PostgresProjectionRefreshes,
} from './projectionRefreshes';
import type { PostgresQueueSnapshot } from './snapshot';

export interface DirectAdmissionContext {
  readonly projectionRefreshes: PostgresProjectionRefreshes;
  readonly directEvents: PostgresDirectEvents;
  readonly snapshot: PostgresQueueSnapshot;
  readonly invalidateQueueRefreshes: (queue: string, id: JobId) => void;
  readonly refreshJob: (id: JobId, queue: string) => Promise<void>;
  readonly refreshJobs: (ids: readonly JobId[], queue: string) => Promise<void>;
}

interface DirectAdmissionGuard {
  readonly ticket: PostgresDirectProjectionTicket;
  readonly op: DirectOpHandle;
  readonly hadPending: boolean;
}

function beginGuard(ctx: DirectAdmissionContext, id: JobId, queue: string): DirectAdmissionGuard {
  const hadPending = ctx.projectionRefreshes.has(id);
  return {
    ticket: ctx.projectionRefreshes.beginDirect(id, queue),
    op: ctx.directEvents.beginDirectOp(id),
    hadPending,
  };
}

function abortGuard(
  ctx: DirectAdmissionContext,
  id: JobId,
  queue: string,
  guard: DirectAdmissionGuard
): void {
  const delivered = ctx.directEvents.endDirectOp(id, guard.op);
  ctx.projectionRefreshes.cancelDirect(guard.ticket);
  if (guard.hadPending || delivered.length > 0) ctx.projectionRefreshes.request(id, queue);
}

function settleOne(
  ctx: DirectAdmissionContext,
  id: JobId,
  queue: string,
  guard: DirectAdmissionGuard,
  startEpoch: number,
  admitted: PostgresAdmissionResult
): boolean {
  const delivered = ctx.directEvents.endDirectOp(id, guard.op);
  const canApply =
    admitted.inserted &&
    admitted.job.id === id &&
    admitted.job.parentId === null &&
    ctx.directEvents.epoch(queue) === startEpoch &&
    ctx.projectionRefreshes.consumeDirect(guard.ticket, queue);
  if (!canApply) {
    ctx.projectionRefreshes.cancelDirect(guard.ticket);
    if ((guard.hadPending || delivered.length > 0) && admitted.job.id !== id) {
      ctx.projectionRefreshes.request(id, queue);
    }
    return false;
  }
  ctx.invalidateQueueRefreshes(queue, id);
  ctx.snapshot.put(buildAdmittedSnapshotRow(admitted.job, admitted.state));
  return ctx.directEvents.settleDirectWrite(
    id,
    queue,
    admitted.pushedEventId,
    startEpoch,
    delivered,
    false
  );
}

export async function refreshInsertedFlowJobs(
  jobs: readonly Job[],
  refreshJobs: (ids: readonly JobId[], queue?: string) => Promise<void>
): Promise<void> {
  const idsByQueue = new Map<string, JobId[]>();
  const externalParentIds: JobId[] = [];
  const insertedIds = new Set(jobs.map((job) => job.id));
  for (const job of jobs) {
    const list = idsByQueue.get(job.queue);
    if (list) list.push(job.id);
    else idsByQueue.set(job.queue, [job.id]);
    if (job.parentId && !insertedIds.has(job.parentId)) {
      externalParentIds.push(job.parentId);
    }
  }
  await Promise.all([
    ...[...idsByQueue].map(([queue, ids]) => refreshJobs(ids, queue)),
    ...(externalParentIds.length > 0 ? [refreshJobs(externalParentIds)] : []),
  ]);
}

export async function resolvePostgresPushClock(
  store: { now(): Promise<number> },
  inputs: readonly JobInput[],
  signal?: AbortSignal
): Promise<{ now: number; rebaseTimestamps: boolean }> {
  const hasExplicit = (item: JobInput) =>
    typeof item.timestamp === 'number' && Number.isFinite(item.timestamp);
  const anyExplicit = inputs.some(hasExplicit);
  const allExplicit = anyExplicit && inputs.every(hasExplicit);
  if (Object.hasOwn(store, 'now') || (anyExplicit && !allExplicit)) {
    const now = await store.now();
    assertPostgresOperationNotAborted(signal);
    return { now, rebaseTimestamps: false };
  }
  if (allExplicit) return { now: Date.now(), rebaseTimestamps: false };
  return { now: Date.now(), rebaseTimestamps: true };
}

export async function runDirectPush(
  ctx: DirectAdmissionContext,
  id: JobId,
  queue: string,
  execute: () => Promise<PostgresAdmissionResult>
): Promise<Job> {
  const startEpoch = ctx.directEvents.epoch(queue);
  const guard = beginGuard(ctx, id, queue);
  let admitted: PostgresAdmissionResult;
  try {
    admitted = await execute();
  } catch (error) {
    abortGuard(ctx, id, queue, guard);
    throw error;
  }
  if (!settleOne(ctx, id, queue, guard, startEpoch, admitted)) {
    await ctx.refreshJob(admitted.job.id, queue);
  }
  return admitted.job;
}

export async function runDirectPushBatch(
  ctx: DirectAdmissionContext,
  jobs: readonly Job[],
  queue: string,
  execute: () => Promise<{ jobs: Job[]; directAdmissions?: PostgresAdmissionResult[] }>
): Promise<JobId[]> {
  const startEpoch = ctx.directEvents.epoch(queue);
  const guards = new Map<JobId, DirectAdmissionGuard>();
  for (const job of jobs) {
    if (!guards.has(job.id)) guards.set(job.id, beginGuard(ctx, job.id, queue));
  }
  let outcome: { jobs: Job[]; directAdmissions?: PostgresAdmissionResult[] };
  try {
    outcome = await execute();
  } catch (error) {
    for (const [id, guard] of guards) abortGuard(ctx, id, queue, guard);
    throw error;
  }
  if (outcome.directAdmissions && ctx.directEvents.epoch(queue) === startEpoch) {
    const fallbackIds: JobId[] = [];
    const settledIds = new Set<JobId>();
    for (const admitted of outcome.directAdmissions) {
      const guard = !settledIds.has(admitted.job.id) ? guards.get(admitted.job.id) : undefined;
      if (guard) settledIds.add(admitted.job.id);
      if (!guard || !settleOne(ctx, admitted.job.id, queue, guard, startEpoch, admitted)) {
        fallbackIds.push(admitted.job.id);
      }
    }
    for (const [id, guard] of guards) {
      if (!settledIds.has(id)) abortGuard(ctx, id, queue, guard);
    }
    if (fallbackIds.length > 0) await ctx.refreshJobs(fallbackIds, queue);
  } else {
    for (const [id, guard] of guards) abortGuard(ctx, id, queue, guard);
    await ctx.refreshJobs(
      outcome.jobs.map((job) => job.id),
      queue
    );
  }
  return outcome.jobs.map((job) => job.id);
}
