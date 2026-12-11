import type { TransactionSQL } from 'bun';
import {
  jobId,
  resolveEffectiveKeepJobs,
  type JobId,
  type KeepJobsPolicy,
  type ResolvedKeepJobs,
} from '../../../domain/types/job';
import { decodePostgresJob } from './codec';
import {
  databaseNow,
  recordPostgresEvent,
  runPostgresPostCommitMaintenance,
  type PostgresContext,
} from './context';
import {
  lockPostgresDestructionCandidates,
  partitionPostgresDestructionCandidates,
} from './dependencyDestruction';
import type { PostgresJobRow } from './types';

function ageCutoffMs(now: number, ageSeconds: number): number | null {
  const delta = Math.round(ageSeconds * 1000);
  if (!Number.isFinite(delta)) return null;
  const cutoff = now - delta;
  return Number.isSafeInteger(cutoff) ? cutoff : null;
}

async function deleteCompletedKeepJobsRows(
  tx: TransactionSQL,
  ctx: PostgresContext,
  rows: readonly PostgresJobRow[],
  occurredAt: number
): Promise<JobId[]> {
  if (rows.length === 0) return [];
  const plannedIds = rows.map((row) => jobId(row.id));
  const { deletableIds } = await partitionPostgresDestructionCandidates(
    tx,
    ctx,
    plannedIds,
    plannedIds
  );
  const deletable = new Set(deletableIds.map(String));
  const targets = rows.filter((row) => deletable.has(row.id));
  if (targets.length === 0) return [];
  const ids = targets.map((row) => row.id);
  const values = tx.array(ids, 'TEXT');
  await tx`
    DELETE FROM bunqueue_job_logs
    WHERE namespace = ${ctx.config.namespace} AND job_id = ANY(${values})
  `;
  await tx`
    DELETE FROM bunqueue_job_streams
    WHERE namespace = ${ctx.config.namespace} AND job_id = ANY(${values})
  `;
  await tx`
    DELETE FROM bunqueue_flow_failures
    WHERE namespace = ${ctx.config.namespace} AND parent_id = ANY(${values})
  `;
  await tx`
    DELETE FROM bunqueue_dependencies
    WHERE namespace = ${ctx.config.namespace} AND job_id = ANY(${values})
  `;
  await tx`
    DELETE FROM bunqueue_completions
    WHERE namespace = ${ctx.config.namespace} AND job_id = ANY(${values})
  `;
  await tx`
    DELETE FROM bunqueue_jobs
    WHERE namespace = ${ctx.config.namespace} AND id = ANY(${values})
  `;
  for (const row of targets) {
    const job = decodePostgresJob(row).job;
    await recordPostgresEvent(tx, ctx, {
      queue: job.queue,
      type: 'removed',
      jobId: job.id,
      occurredAt,
      job,
      state: 'completed',
      removed: true,
    });
  }
  return ids.map(jobId);
}

async function deleteFailedKeepJobsRows(
  tx: TransactionSQL,
  ctx: PostgresContext,
  rows: readonly Pick<PostgresJobRow, 'id' | 'queue'>[],
  occurredAt: number
): Promise<JobId[]> {
  if (rows.length === 0) return [];
  const plannedIds = rows.map((row) => jobId(row.id));
  const { deletableIds } = await partitionPostgresDestructionCandidates(
    tx,
    ctx,
    plannedIds,
    plannedIds
  );
  const deletable = new Set(deletableIds.map(String));
  const targets = rows.filter((row) => deletable.has(row.id));
  if (targets.length === 0) return [];
  const ids = targets.map((row) => row.id);
  const values = tx.array(ids, 'TEXT');
  await tx`
    DELETE FROM bunqueue_job_logs
    WHERE namespace = ${ctx.config.namespace} AND job_id = ANY(${values})
  `;
  await tx`
    DELETE FROM bunqueue_job_streams
    WHERE namespace = ${ctx.config.namespace} AND job_id = ANY(${values})
  `;
  await tx`
    DELETE FROM bunqueue_flow_failures
    WHERE namespace = ${ctx.config.namespace} AND parent_id = ANY(${values})
  `;
  await tx`
    DELETE FROM bunqueue_dependencies
    WHERE namespace = ${ctx.config.namespace} AND job_id = ANY(${values})
  `;
  await tx`
    DELETE FROM bunqueue_jobs
    WHERE namespace = ${ctx.config.namespace} AND id = ANY(${values})
  `;
  const queue = targets[0].queue;
  await recordPostgresEvent(tx, ctx, {
    queue,
    type: 'dlq-pruned',
    jobId: jobId(`__queue__:${queue}`),
    occurredAt,
    prunedJobIds: ids.map(jobId).sort(),
  });
  return ids.map(jobId);
}

/** Enforce BullMQ `removeOnComplete` `{ age, count, limit }` retention on PostgreSQL. */
export async function enforcePostgresCompletedRetention(
  ctx: PostgresContext,
  queue: string,
  retention: ResolvedKeepJobs
): Promise<JobId[]> {
  if (retention.mode !== 'prune') return [];
  return await ctx.sql.begin(async (tx) => {
    const now = await databaseNow(tx);
    const removed: JobId[] = [];
    if (retention.ageSeconds !== undefined) {
      const cutoff = ageCutoffMs(now, retention.ageSeconds);
      if (cutoff !== null) {
        const cands = await tx<{ id: string }[]>`
          SELECT id FROM bunqueue_jobs
          WHERE namespace = ${ctx.config.namespace} AND queue = ${queue} AND state = 'completed'
            AND COALESCE(completed_at, created_at) <= ${cutoff}
          ORDER BY COALESCE(completed_at, created_at) ASC, id ASC
          LIMIT ${retention.limit}
        `;
        const ids = cands.map((r) => jobId(r.id));
        if (ids.length > 0) {
          await lockPostgresDestructionCandidates(tx, ctx, ids);
          const rows = await tx<PostgresJobRow[]>`
            SELECT * FROM bunqueue_jobs
            WHERE namespace = ${ctx.config.namespace} AND queue = ${queue} AND state = 'completed'
              AND COALESCE(completed_at, created_at) <= ${cutoff}
              AND id = ANY(${tx.array(ids.map(String), 'TEXT')})
            ORDER BY id
          `;
          removed.push(...(await deleteCompletedKeepJobsRows(tx, ctx, rows, now)));
        }
      }
    }
    if (retention.count !== undefined && retention.count > 0) {
      const cands = await tx<{ id: string }[]>`
        SELECT id FROM bunqueue_jobs
        WHERE namespace = ${ctx.config.namespace} AND queue = ${queue} AND state = 'completed'
        ORDER BY COALESCE(completed_at, created_at) DESC, id DESC
        OFFSET ${retention.count}
      `;
      const ids = cands.map((r) => jobId(r.id));
      if (ids.length > 0) {
        await lockPostgresDestructionCandidates(tx, ctx, ids);
        const rows = await tx<PostgresJobRow[]>`
          WITH ranked AS (
            SELECT *,
                   ROW_NUMBER() OVER (ORDER BY COALESCE(completed_at, created_at) DESC, id DESC) AS pos
            FROM bunqueue_jobs
            WHERE namespace = ${ctx.config.namespace} AND queue = ${queue} AND state = 'completed'
          )
          SELECT * FROM ranked
          WHERE pos > ${retention.count}
            AND id = ANY(${tx.array(ids.map(String), 'TEXT')})
          ORDER BY id
        `;
        removed.push(...(await deleteCompletedKeepJobsRows(tx, ctx, rows, now)));
      }
    }
    return removed;
  });
}

/** Enforce BullMQ `removeOnFail` `{ age, count, limit }` retention on PostgreSQL. */
export async function enforcePostgresFailedRetention(
  ctx: PostgresContext,
  queue: string,
  retention: ResolvedKeepJobs
): Promise<JobId[]> {
  if (retention.mode !== 'prune') return [];
  return await ctx.sql.begin(async (tx) => {
    const now = await databaseNow(tx);
    const removed: JobId[] = [];
    if (retention.ageSeconds !== undefined) {
      const cutoff = ageCutoffMs(now, retention.ageSeconds);
      if (cutoff !== null) {
        const cands = await tx<{ id: string }[]>`
          SELECT id FROM bunqueue_jobs
          WHERE namespace = ${ctx.config.namespace} AND queue = ${queue} AND state = 'failed'
            AND COALESCE(completed_at, created_at) <= ${cutoff}
          ORDER BY COALESCE(completed_at, created_at) ASC, id ASC
          LIMIT ${retention.limit}
        `;
        const ids = cands.map((r) => jobId(r.id));
        if (ids.length > 0) {
          await lockPostgresDestructionCandidates(tx, ctx, ids);
          const rows = await tx<Pick<PostgresJobRow, 'id' | 'queue'>[]>`
            SELECT id, queue FROM bunqueue_jobs
            WHERE namespace = ${ctx.config.namespace} AND queue = ${queue} AND state = 'failed'
              AND COALESCE(completed_at, created_at) <= ${cutoff}
              AND id = ANY(${tx.array(ids.map(String), 'TEXT')})
            ORDER BY id
          `;
          removed.push(...(await deleteFailedKeepJobsRows(tx, ctx, rows, now)));
        }
      }
    }
    if (retention.count !== undefined && retention.count > 0) {
      const cands = await tx<{ id: string }[]>`
        SELECT id FROM bunqueue_jobs
        WHERE namespace = ${ctx.config.namespace} AND queue = ${queue} AND state = 'failed'
        ORDER BY COALESCE(completed_at, created_at) DESC, id DESC
        OFFSET ${retention.count}
      `;
      const ids = cands.map((r) => jobId(r.id));
      if (ids.length > 0) {
        await lockPostgresDestructionCandidates(tx, ctx, ids);
        const rows = await tx<Pick<PostgresJobRow, 'id' | 'queue'>[]>`
          WITH ranked AS (
            SELECT id, queue,
                   ROW_NUMBER() OVER (ORDER BY COALESCE(completed_at, created_at) DESC, id DESC) AS pos
            FROM bunqueue_jobs
            WHERE namespace = ${ctx.config.namespace} AND queue = ${queue} AND state = 'failed'
          )
          SELECT id, queue FROM ranked
          WHERE pos > ${retention.count}
            AND id = ANY(${tx.array(ids.map(String), 'TEXT')})
          ORDER BY id
        `;
        removed.push(...(await deleteFailedKeepJobsRows(tx, ctx, rows, now)));
      }
    }
    return removed;
  });
}

/** Run deduplicated post-commit completed `KeepJobs` pruning for completion transitions. */
export async function runPostgresCompletionKeepJobs(
  ctx: PostgresContext,
  transitions: ReadonlyArray<{
    readonly applied: boolean;
    readonly removed?: boolean;
    readonly job?: { readonly queue: string; readonly removeOnComplete: KeepJobsPolicy } | null;
  }>,
  workerPolicies: ReadonlyArray<KeepJobsPolicy | undefined>
): Promise<void> {
  const seen = new Set<string>();
  for (let i = 0; i < transitions.length; i++) {
    const t = transitions[i];
    if (!t.applied || t.removed || !t.job) continue;
    const retention = resolveEffectiveKeepJobs(t.job.removeOnComplete, workerPolicies[i]);
    if (retention.mode !== 'prune') continue;
    const key = `${t.job.queue}\0${retention.ageSeconds ?? ''}\0${retention.count ?? ''}\0${retention.limit}`;
    if (seen.has(key)) continue;
    seen.add(key);
    const queue = t.job.queue;
    await runPostgresPostCommitMaintenance(ctx, `complete-keepjobs:${queue}`, () =>
      enforcePostgresCompletedRetention(ctx, queue, retention)
    );
  }
}
