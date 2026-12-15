import { priorityChange } from '../../../domain/job/mutations';
import {
  MAX_TIMELINE_ENTRIES,
  preserveReadyRunAt,
  type Job,
  type JobId,
} from '../../../domain/types/job';
import { decodePostgresJob, encodePostgresJobStateMeta, encodePostgresValue } from './codec';
import {
  buildPostgresEventPayload,
  finalizePostgresEventAfterInsert,
  type PostgresContext,
} from './context';
import { updatedPostgresJobData } from './jobData';
import {
  lockPostgresJobWithNow,
  readyPostgresState,
  savePostgresJobWithEvent,
  type UpdatedJobEventRow,
} from './mutationCore';
import { postgresPriorityColumn } from './priorityColumn';
import { updatePostgresRepeatSuccessorDataWithResult } from './repeatMutations';
import type { PostgresMutationResult } from './types';

export {
  movePostgresJobToWaitingChildren,
  movePostgresJobToWaitingChildrenOutcome,
} from './waitingChildren';

export async function updatePostgresJobDataWithResult(
  ctx: PostgresContext,
  id: JobId,
  data: unknown
): Promise<PostgresMutationResult | null> {
  return await ctx.sql.begin(async (tx) => {
    const locked = await lockPostgresJobWithNow(tx, ctx, id);
    if (!locked || locked.row.state === 'completed' || locked.row.state === 'failed') {
      return await updatePostgresRepeatSuccessorDataWithResult(tx, ctx, id, data);
    }
    const stored = decodePostgresJob(locked.row);
    const job = { ...stored.job, data: updatedPostgresJobData(stored.job, data) };
    return await savePostgresJobWithEvent(tx, ctx, {
      job,
      state: stored.state,
      eventType: 'updated',
      now: locked.now,
    });
  });
}

export async function updatePostgresJobData(ctx: PostgresContext, id: JobId, data: unknown) {
  return (await updatePostgresJobDataWithResult(ctx, id, data)) !== null;
}

export async function updatePostgresProgressWithResult(
  ctx: PostgresContext,
  id: JobId,
  progress: number,
  message?: string
): Promise<PostgresMutationResult | null> {
  return await ctx.sql.begin(async (tx) => {
    const locked = await lockPostgresJobWithNow(tx, ctx, id);
    if (locked?.row.state !== 'active') return null;
    const { row, now } = locked;
    const stored = decodePostgresJob(row);
    stored.job.progress = Math.max(0, Math.min(100, progress));
    stored.job.progressMessage = message === undefined ? stored.job.progressMessage : message;
    stored.job.lastHeartbeat = now;
    const stateMeta = encodePostgresJobStateMeta(stored.job);
    const eventBlob = buildPostgresEventPayload({
      queue: stored.job.queue,
      type: 'progress',
      jobId: stored.job.id,
      occurredAt: now,
      job: stored.job,
      state: stored.state,
    });
    const ns = ctx.config.namespace;
    const [saved] = await tx<UpdatedJobEventRow[]>`
      WITH updated AS (
        UPDATE bunqueue_jobs
        SET last_heartbeat = ${now}, state_meta = ${stateMeta}, version = version + 1
        WHERE namespace = ${ns} AND id = ${String(id)}
        RETURNING *
      ), ev AS (
        INSERT INTO bunqueue_events
          (namespace, queue, event_type, job_id, occurred_at, payload)
        SELECT ${ns}, ${stored.job.queue}, 'progress', ${String(id)}, ${now}, ${eventBlob}
        WHERE EXISTS (SELECT 1 FROM updated)
        RETURNING id
      )
      SELECT updated.*, (SELECT id FROM ev) AS __event_id FROM updated
    `;
    const eventId = await finalizePostgresEventAfterInsert(
      tx,
      ctx,
      { queue: stored.job.queue, type: 'progress', occurredAt: now, state: stored.state },
      Number(saved.__event_id)
    );
    return { row: decodePostgresJob(saved), eventId };
  });
}

export async function updatePostgresProgress(
  ctx: PostgresContext,
  id: JobId,
  progress: number,
  message?: string
): Promise<boolean> {
  return (await updatePostgresProgressWithResult(ctx, id, progress, message)) !== null;
}

export async function changePostgresPriorityWithResult(
  ctx: PostgresContext,
  id: JobId,
  priority: number,
  lifo?: boolean
): Promise<PostgresMutationResult | null> {
  return await ctx.sql.begin(async (tx) => {
    const locked = await lockPostgresJobWithNow(tx, ctx, id);
    const queued =
      locked !== null && ['waiting', 'prioritized', 'delayed'].includes(locked.row.state);
    // The base engine's rule and order: validate first, then report "not changed".
    const change = priorityChange(priority, lifo);
    if (!queued) return null;
    const { row, now } = locked;
    const stored = decodePostgresJob(row);
    const job: Job = {
      ...stored.job,
      priority: change.priority,
      lifo: change.lifo ?? stored.job.lifo,
    };
    const state = readyPostgresState(job, now);
    const stateMeta = encodePostgresJobStateMeta(job);
    const eventBlob = buildPostgresEventPayload({
      queue: job.queue,
      type: 'priority',
      jobId: job.id,
      occurredAt: now,
      job,
      state,
    });
    const ns = ctx.config.namespace;
    const [saved] = await tx<UpdatedJobEventRow[]>`
      WITH updated AS (
        UPDATE bunqueue_jobs
        SET state = ${state}, priority = ${postgresPriorityColumn(job.priority)},
            lifo = ${job.lifo}, state_meta = ${stateMeta}, version = version + 1
        WHERE namespace = ${ns} AND id = ${String(id)}
        RETURNING *
      ), ev AS (
        INSERT INTO bunqueue_events
          (namespace, queue, event_type, job_id, occurred_at, payload)
        SELECT ${ns}, ${job.queue}, 'priority', ${String(id)}, ${now}, ${eventBlob}
        WHERE EXISTS (SELECT 1 FROM updated)
        RETURNING id
      )
      SELECT updated.*, (SELECT id FROM ev) AS __event_id FROM updated
    `;
    const eventId = await finalizePostgresEventAfterInsert(
      tx,
      ctx,
      { queue: job.queue, type: 'priority', occurredAt: now, state },
      Number(saved.__event_id)
    );
    return { row: decodePostgresJob(saved), eventId };
  });
}

export async function changePostgresPriority(
  ctx: PostgresContext,
  id: JobId,
  priority: number,
  lifo?: boolean
): Promise<boolean> {
  return (await changePostgresPriorityWithResult(ctx, id, priority, lifo)) !== null;
}

export interface ChangePostgresDelayOptions {
  readonly preserveEarlierRunAt?: boolean;
  readonly onlyActive?: boolean;
  readonly relativeDelayMs?: number;
}

export async function changePostgresDelayWithResult(
  ctx: PostgresContext,
  id: JobId,
  runAt: number,
  token?: string,
  options?: ChangePostgresDelayOptions
): Promise<PostgresMutationResult | null> {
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
    const targetRunAt =
      options?.relativeDelayMs !== undefined ? now + options.relativeDelayMs : runAt;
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

export async function clearPostgresJobUniqueKeyWithResult(
  ctx: PostgresContext,
  id: JobId
): Promise<PostgresMutationResult | null> {
  return await ctx.sql.begin(async (tx) => {
    const locked = await lockPostgresJobWithNow(tx, ctx, id);
    if (!locked?.row.unique_key) return null;
    const { row, now } = locked;
    const job = decodePostgresJob(row).job;
    const updated: Job = { ...job, uniqueKey: null };
    delete updated.deduplicationNextJob;
    const eventBlob = buildPostgresEventPayload({
      queue: job.queue,
      type: 'updated',
      jobId: id,
      occurredAt: now,
      job: updated,
      state: row.state,
    });
    const ns = ctx.config.namespace;
    const [saved] = await tx<UpdatedJobEventRow[]>`
      WITH updated_job AS (
        UPDATE bunqueue_jobs
        SET payload = ${encodePostgresValue(updated)}, last_heartbeat = NULL, state_meta = NULL,
            unique_key = NULL, unique_expires_at = NULL, version = version + 1
        WHERE namespace = ${ns} AND id = ${String(id)}
        RETURNING *
      ), ev AS (
        INSERT INTO bunqueue_events
          (namespace, queue, event_type, job_id, occurred_at, payload)
        SELECT ${ns}, ${job.queue}, 'updated', ${String(id)}, ${now}, ${eventBlob}
        WHERE EXISTS (SELECT 1 FROM updated_job)
        RETURNING id
      )
      SELECT updated_job.*, (SELECT id FROM ev) AS __event_id FROM updated_job
    `;
    const eventId = await finalizePostgresEventAfterInsert(
      tx,
      ctx,
      { queue: job.queue, type: 'updated', occurredAt: now, state: row.state },
      Number(saved.__event_id)
    );
    return { row: decodePostgresJob(saved), eventId };
  });
}

export async function clearPostgresJobUniqueKey(ctx: PostgresContext, id: JobId): Promise<boolean> {
  return (await clearPostgresJobUniqueKeyWithResult(ctx, id)) !== null;
}
