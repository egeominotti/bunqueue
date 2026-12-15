import type { TransactionSQL } from 'bun';
import {
  jobId,
  resolveEffectiveKeepJobs,
  type JobId,
  type KeepJobsPolicy,
  type ResolvedKeepJobs,
} from '../../../domain/types/job';
import { recordPostgresJobEvents } from './batchEvents';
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

const MAX_SAFE_AGE_DELTA_MS = 4_000_000_000_000_000;

function ageCutoffMs(now: number, ageSeconds: number): number | null {
  const delta = Math.round(ageSeconds * 1000);
  if (!Number.isFinite(delta)) return null;
  const cutoff = now - delta;
  return Number.isSafeInteger(cutoff) ? cutoff : null;
}

/** 1-RTT autocommit probe skipping BEGIN/COMMIT when nothing exceeds count or age bounds. */
async function hasKeepJobsOverflow(
  ctx: PostgresContext,
  queue: string,
  state: 'completed' | 'failed',
  retention: Extract<ResolvedKeepJobs, { mode: 'prune' }>
): Promise<boolean> {
  const rawDelta =
    retention.ageSeconds !== undefined ? Math.round(retention.ageSeconds * 1000) : null;
  const checkAge =
    rawDelta !== null &&
    Number.isSafeInteger(rawDelta) &&
    Math.abs(rawDelta) < MAX_SAFE_AGE_DELTA_MS;
  const checkCount = retention.count !== undefined && retention.count > 0;
  if (!checkAge && !checkCount) return false;
  const [probe] = await ctx.sql<{ needs_prune: boolean }[]>`
    WITH clock AS MATERIALIZED (
      SELECT floor(extract(epoch from clock_timestamp()) * 1000)::bigint AS now
    )
    SELECT (
      (${checkAge}::boolean AND EXISTS (
        SELECT 1 FROM bunqueue_jobs, clock
        WHERE namespace = ${ctx.config.namespace} AND queue = ${queue} AND state = ${state}
          AND COALESCE(completed_at, created_at) <= clock.now - ${checkAge ? rawDelta! : 0}::bigint
      ))
      OR
      (${checkCount}::boolean AND EXISTS (
        SELECT 1 FROM bunqueue_jobs
        WHERE namespace = ${ctx.config.namespace} AND queue = ${queue} AND state = ${state}
        ORDER BY COALESCE(completed_at, created_at) DESC, id DESC
        OFFSET ${checkCount ? retention.count! : 0}
        LIMIT 1
      ))
    ) AS needs_prune
  `;
  return Boolean(probe?.needs_prune);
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
  const ns = ctx.config.namespace;
  await tx`
    WITH d_logs AS (
      DELETE FROM bunqueue_job_logs WHERE namespace = ${ns} AND job_id = ANY(${values})
    ), d_streams AS (
      DELETE FROM bunqueue_job_streams WHERE namespace = ${ns} AND job_id = ANY(${values})
    ), d_flow AS (
      DELETE FROM bunqueue_flow_failures WHERE namespace = ${ns} AND parent_id = ANY(${values})
    ), d_deps AS (
      DELETE FROM bunqueue_dependencies WHERE namespace = ${ns} AND job_id = ANY(${values})
    ), d_comp AS (
      DELETE FROM bunqueue_completions WHERE namespace = ${ns} AND job_id = ANY(${values})
    )
    DELETE FROM bunqueue_jobs WHERE namespace = ${ns} AND id = ANY(${values})
  `;
  await recordPostgresJobEvents(
    tx,
    ctx,
    targets.map((row) => ({
      job: decodePostgresJob(row).job,
      type: 'removed',
      state: 'completed' as const,
      removed: true,
    })),
    occurredAt
  );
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
  const ns = ctx.config.namespace;
  await tx`
    WITH d_logs AS (
      DELETE FROM bunqueue_job_logs WHERE namespace = ${ns} AND job_id = ANY(${values})
    ), d_streams AS (
      DELETE FROM bunqueue_job_streams WHERE namespace = ${ns} AND job_id = ANY(${values})
    ), d_flow AS (
      DELETE FROM bunqueue_flow_failures WHERE namespace = ${ns} AND parent_id = ANY(${values})
    ), d_deps AS (
      DELETE FROM bunqueue_dependencies WHERE namespace = ${ns} AND job_id = ANY(${values})
    )
    DELETE FROM bunqueue_jobs WHERE namespace = ${ns} AND id = ANY(${values})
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
  return await enforceKeepJobsRetention(ctx, queue, 'completed', retention);
}

/** Enforce BullMQ `removeOnFail` `{ age, count, limit }` retention on PostgreSQL. */
export async function enforcePostgresFailedRetention(
  ctx: PostgresContext,
  queue: string,
  retention: ResolvedKeepJobs
): Promise<JobId[]> {
  return await enforceKeepJobsRetention(ctx, queue, 'failed', retention);
}

async function enforceKeepJobsRetention(
  ctx: PostgresContext,
  queue: string,
  state: 'completed' | 'failed',
  retention: ResolvedKeepJobs
): Promise<JobId[]> {
  if (retention.mode !== 'prune') return [];
  if (!(await hasKeepJobsOverflow(ctx, queue, state, retention))) return [];
  const deleteRows = (tx: TransactionSQL, rows: readonly PostgresJobRow[], now: number) =>
    state === 'completed'
      ? deleteCompletedKeepJobsRows(tx, ctx, rows, now)
      : deleteFailedKeepJobsRows(tx, ctx, rows, now);
  return await ctx.sql.begin(async (tx) => {
    const now = await databaseNow(tx);
    const removed: JobId[] = [];
    if (retention.ageSeconds !== undefined) {
      const cutoff = ageCutoffMs(now, retention.ageSeconds);
      if (cutoff !== null) {
        const cands = await tx<{ id: string }[]>`
          SELECT id FROM bunqueue_jobs
          WHERE namespace = ${ctx.config.namespace} AND queue = ${queue} AND state = ${state}
            AND COALESCE(completed_at, created_at) <= ${cutoff}
          ORDER BY COALESCE(completed_at, created_at) ASC, id ASC
          LIMIT ${retention.limit}
        `;
        const ids = cands.map((r) => jobId(r.id));
        if (ids.length > 0) {
          await lockPostgresDestructionCandidates(tx, ctx, ids);
          const rows = await tx<PostgresJobRow[]>`
            SELECT * FROM bunqueue_jobs
            WHERE namespace = ${ctx.config.namespace} AND queue = ${queue} AND state = ${state}
              AND COALESCE(completed_at, created_at) <= ${cutoff}
              AND id = ANY(${tx.array(ids.map(String), 'TEXT')})
            ORDER BY id
          `;
          removed.push(...(await deleteRows(tx, rows, now)));
        }
      }
    }
    if (retention.count !== undefined && retention.count > 0) {
      const cands = await tx<{ id: string }[]>`
        SELECT id FROM bunqueue_jobs
        WHERE namespace = ${ctx.config.namespace} AND queue = ${queue} AND state = ${state}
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
            WHERE namespace = ${ctx.config.namespace} AND queue = ${queue} AND state = ${state}
          )
          SELECT * FROM ranked
          WHERE pos > ${retention.count}
            AND id = ANY(${tx.array(ids.map(String), 'TEXT')})
          ORDER BY id
        `;
        removed.push(...(await deleteRows(tx, rows, now)));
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
