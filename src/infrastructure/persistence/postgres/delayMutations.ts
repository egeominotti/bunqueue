import {
  applyJobFieldsUpdate,
  assertValidFieldsToUpdate,
} from '../../../application/operations/jobFieldsUpdate';
import { clampDuration } from '../../../domain/job/optionBounds';
import { MAX_TIMELINE_ENTRIES, preserveReadyRunAt, type JobId } from '../../../domain/types/job';
import { decodePostgresJob } from './codec';
import type { PostgresContext } from './context';
import {
  lockPostgresJobWithNow,
  readyPostgresState,
  savePostgresJobWithEvent,
} from './mutationCore';
import type { PostgresMutationResult } from './types';

export interface ChangePostgresDelayOptions {
  readonly preserveEarlierRunAt?: boolean;
  readonly onlyActive?: boolean;
  readonly relativeDelayMs?: number;
  readonly fieldsToUpdate?: Record<string, unknown>;
  readonly skipAttempt?: boolean;
}

export async function changePostgresDelayWithResult(
  ctx: PostgresContext,
  id: JobId,
  runAt: number,
  token?: string,
  options?: ChangePostgresDelayOptions
): Promise<PostgresMutationResult | null> {
  assertValidFieldsToUpdate(options?.fieldsToUpdate);
  return await ctx.sql.begin(async (tx) => {
    const locked = await lockPostgresJobWithNow(tx, ctx, id);
    const allowedStates = options?.onlyActive
      ? ['active']
      : ['waiting', 'prioritized', 'delayed', 'active'];
    if (!locked || !allowedStates.includes(locked.row.state)) return null;
    const { row, now } = locked;
    if (
      row.state === 'active' &&
      (row.lease_token !== token || Number(row.lease_until ?? 0) <= now)
    ) {
      return null;
    }
    const stored = decodePostgresJob(row);
    if (row.state === 'active' && options?.skipAttempt === false) {
      stored.job.attempts += 1;
    }
    applyJobFieldsUpdate(stored.job, options?.fieldsToUpdate);
    const targetRunAt =
      options?.relativeDelayMs !== undefined ? now + clampDuration(options.relativeDelayMs) : runAt;
    stored.job.runAt = options?.preserveEarlierRunAt
      ? preserveReadyRunAt(stored.job.runAt, Math.min(targetRunAt, now))
      : targetRunAt;
    stored.job.startedAt = null;
    delete stored.job.manuallyParked;
    const state = readyPostgresState(stored.job, now);
    if (stored.job.timeline.length < MAX_TIMELINE_ENTRIES) {
      stored.job.timeline.push({ state, timestamp: now });
    }
    return await savePostgresJobWithEvent(tx, ctx, {
      job: stored.job,
      state,
      eventType: 'delayed',
      now,
    });
  });
}

export async function changePostgresDelay(
  ctx: PostgresContext,
  id: JobId,
  runAt: number,
  token?: string,
  options?: ChangePostgresDelayOptions
): Promise<boolean> {
  return (await changePostgresDelayWithResult(ctx, id, runAt, token, options)) !== null;
}

export async function promotePostgresJobWithResult(
  ctx: PostgresContext,
  id: JobId
): Promise<PostgresMutationResult | null> {
  return await changePostgresDelayWithResult(ctx, id, 0, undefined, { relativeDelayMs: 0 });
}

export async function promotePostgresJob(ctx: PostgresContext, id: JobId): Promise<boolean> {
  return (await promotePostgresJobWithResult(ctx, id)) !== null;
}
