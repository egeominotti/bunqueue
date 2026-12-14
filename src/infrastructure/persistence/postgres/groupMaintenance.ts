import { assertGroupId } from '../../../domain/types/group';
import { jobId } from '../../../domain/types/job';
import { recordPostgresJobEvents } from './batchEvents';
import { decodePostgresJob } from './codec';
import { databaseNow, type PostgresContext } from './context';
import {
  lockPostgresDestructionCandidates,
  partitionPostgresDestructionCandidates,
} from './dependencyDestruction';
import { POSTGRES_EVENT_CHANNEL } from './schema';
import type { PostgresJobRow } from './types';

export { repairPostgresMaxedGroup, repairPostgresStalledKey } from './groupRepair';

function queueNotifyPayload(ctx: PostgresContext, queue: string): string {
  return JSON.stringify({ namespace: ctx.config.namespace, queue });
}

function resolveLimit(count?: number, limit?: number): number {
  const raw = limit ?? count ?? 1000;
  if (typeof raw !== 'number' || !Number.isFinite(raw) || raw < 0) {
    throw new Error('limit must be a non-negative finite number');
  }
  return Math.trunc(raw);
}

async function deletePendingPostgresGroupJobs(
  ctx: PostgresContext,
  queue: string,
  targetGroupId: string | null
): Promise<{ deleted: number; clearedGroupIds: string[] }> {
  return await ctx.sql.begin(async (tx) => {
    const candidates =
      targetGroupId !== null
        ? await tx<{ id: string }[]>`
            SELECT id FROM bunqueue_jobs
            WHERE namespace = ${ctx.config.namespace}
              AND queue = ${queue}
              AND group_id = ${targetGroupId}
              AND state IN ('waiting', 'prioritized', 'delayed', 'waiting-children')
            ORDER BY id
          `
        : await tx<{ id: string }[]>`
            SELECT id FROM bunqueue_jobs
            WHERE namespace = ${ctx.config.namespace}
              AND queue = ${queue}
              AND group_id IS NOT NULL
              AND state IN ('waiting', 'prioritized', 'delayed', 'waiting-children')
            ORDER BY id
          `;

    let deleted = 0;
    const candidateIds = candidates.map((row) => jobId(row.id));
    if (candidateIds.length > 0) {
      await lockPostgresDestructionCandidates(tx, ctx, candidateIds);
      const idArray = tx.array(candidateIds.map(String), 'TEXT');
      const rows =
        targetGroupId !== null
          ? await tx<PostgresJobRow[]>`
              SELECT * FROM bunqueue_jobs
              WHERE namespace = ${ctx.config.namespace}
                AND queue = ${queue}
                AND group_id = ${targetGroupId}
                AND state IN ('waiting', 'prioritized', 'delayed', 'waiting-children')
                AND id = ANY(${idArray})
              ORDER BY id
            `
          : await tx<PostgresJobRow[]>`
              SELECT * FROM bunqueue_jobs
              WHERE namespace = ${ctx.config.namespace}
                AND queue = ${queue}
                AND group_id IS NOT NULL
                AND state IN ('waiting', 'prioritized', 'delayed', 'waiting-children')
                AND id = ANY(${idArray})
              ORDER BY id
            `;
      const plannedIds = rows.map((row) => jobId(row.id));
      const { deletableIds } = await partitionPostgresDestructionCandidates(
        tx,
        ctx,
        plannedIds,
        plannedIds
      );
      const ids = deletableIds.map(String);
      if (ids.length > 0) {
        const deletableSet = new Set(ids);
        const deletableRows = rows.filter((row) => deletableSet.has(row.id));
        const values = tx.array(ids, 'TEXT');
        await tx`DELETE FROM bunqueue_job_logs WHERE namespace = ${ctx.config.namespace} AND job_id = ANY(${values})`;
        await tx`DELETE FROM bunqueue_job_streams WHERE namespace = ${ctx.config.namespace} AND job_id = ANY(${values})`;
        await tx`DELETE FROM bunqueue_flow_failures WHERE namespace = ${ctx.config.namespace} AND parent_id = ANY(${values})`;
        await tx`DELETE FROM bunqueue_dependencies WHERE namespace = ${ctx.config.namespace} AND job_id = ANY(${values})`;
        await tx`DELETE FROM bunqueue_jobs WHERE namespace = ${ctx.config.namespace} AND id = ANY(${values})`;
        await recordPostgresJobEvents(
          tx,
          ctx,
          deletableRows.map((row) => ({
            job: decodePostgresJob(row).job,
            type: 'removed',
            state: row.state,
            removed: true,
          })),
          await databaseNow(tx)
        );
        deleted = ids.length;
      }
    }

    const cleared =
      targetGroupId !== null
        ? await tx<{ group_id: string }[]>`
            DELETE FROM bunqueue_group_state AS gs
            WHERE gs.namespace = ${ctx.config.namespace}
              AND gs.queue = ${queue}
              AND gs.group_id = ${targetGroupId}
              AND NOT EXISTS (
                SELECT 1 FROM bunqueue_jobs AS job
                WHERE job.namespace = gs.namespace
                  AND job.queue = gs.queue
                  AND job.group_id = gs.group_id
                  AND job.state IN ('waiting', 'prioritized', 'delayed', 'waiting-children', 'active')
              )
            RETURNING gs.group_id
          `
        : await tx<{ group_id: string }[]>`
            DELETE FROM bunqueue_group_state AS gs
            WHERE gs.namespace = ${ctx.config.namespace}
              AND gs.queue = ${queue}
              AND NOT EXISTS (
                SELECT 1 FROM bunqueue_jobs AS job
                WHERE job.namespace = gs.namespace
                  AND job.queue = gs.queue
                  AND job.group_id = gs.group_id
                  AND job.state IN ('waiting', 'prioritized', 'delayed', 'waiting-children', 'active')
              )
            RETURNING gs.group_id
          `;

    return { deleted, clearedGroupIds: cleared.map((row) => row.group_id) };
  });
}

export async function deletePostgresGroup(
  ctx: PostgresContext,
  queue: string,
  groupId: string
): Promise<{ deleted: number; clearedGroupIds: string[] }> {
  assertGroupId(groupId);
  return await deletePendingPostgresGroupJobs(ctx, queue, groupId);
}

export async function deletePostgresGroups(
  ctx: PostgresContext,
  queue: string
): Promise<{ deleted: number; clearedGroupIds: string[] }> {
  return await deletePendingPostgresGroupJobs(ctx, queue, null);
}

export async function removePostgresGroupMeta(
  ctx: PostgresContext,
  queue: string,
  groupId: string
): Promise<number> {
  assertGroupId(groupId);
  const payload = queueNotifyPayload(ctx, queue);
  const rows = await ctx.sql<{ had_meta: boolean }[]>`
    WITH clock AS MATERIALIZED (
      SELECT FLOOR(EXTRACT(EPOCH FROM clock_timestamp()) * 1000)::BIGINT AS now
    ), prev AS (
      SELECT group_id,
        (
          rate_limit IS NOT NULL
          OR (
            concurrency_limit IS NOT NULL
            AND (concurrency_expires_at IS NULL OR concurrency_expires_at > clock.now)
          )
        ) AS had_meta
      FROM bunqueue_group_state, clock
      WHERE namespace = ${ctx.config.namespace}
        AND queue = ${queue}
        AND group_id = ${groupId}
        AND (rate_limit IS NOT NULL OR concurrency_limit IS NOT NULL)
      FOR UPDATE
    ), updated AS (
      UPDATE bunqueue_group_state AS gs
      SET rate_limit = NULL,
          rate_duration_ms = NULL,
          rate_window_started_at = NULL,
          rate_count = 0,
          rate_effective_max = NULL,
          rate_effective_duration_ms = NULL,
          concurrency_limit = NULL,
          concurrency_expires_at = NULL
      FROM prev
      WHERE gs.namespace = ${ctx.config.namespace}
        AND gs.queue = ${queue}
        AND gs.group_id = prev.group_id
      RETURNING prev.had_meta
    )
    SELECT had_meta,
      CASE WHEN had_meta THEN pg_notify(${POSTGRES_EVENT_CHANNEL}, ${payload}) END
    FROM updated
  `;
  return rows.some((row) => row.had_meta) ? 1 : 0;
}

export async function removePostgresOrphanedJobs(
  ctx: PostgresContext,
  _queue: string,
  count?: number,
  limit?: number
): Promise<number> {
  let remaining = resolveLimit(count, limit);
  if (remaining === 0) return 0;
  let removed = 0;

  const deps = await ctx.sql<{ job_id: string }[]>`
    WITH targets AS (
      SELECT d.namespace, d.job_id, d.dependency_id
      FROM bunqueue_dependencies AS d
      WHERE d.namespace = ${ctx.config.namespace}
        AND NOT EXISTS (
          SELECT 1 FROM bunqueue_jobs AS j
          WHERE j.namespace = d.namespace AND j.id = d.job_id
        )
      LIMIT ${remaining}
    )
    DELETE FROM bunqueue_dependencies AS d
    USING targets
    WHERE d.namespace = targets.namespace
      AND d.job_id = targets.job_id
      AND d.dependency_id = targets.dependency_id
    RETURNING d.job_id
  `;
  removed += deps.length;
  remaining -= deps.length;
  if (remaining <= 0) return removed;

  const repeats = await ctx.sql<{ original_id: string }[]>`
    WITH targets AS (
      SELECT r.namespace, r.original_id
      FROM bunqueue_repeat_links AS r
      WHERE r.namespace = ${ctx.config.namespace}
        AND NOT EXISTS (
          SELECT 1 FROM bunqueue_jobs AS j
          WHERE j.namespace = r.namespace AND j.id = r.original_id
        )
        AND NOT EXISTS (
          SELECT 1 FROM bunqueue_jobs AS j
          WHERE j.namespace = r.namespace AND j.id = r.successor_id
        )
      LIMIT ${remaining}
    )
    DELETE FROM bunqueue_repeat_links AS r
    USING targets
    WHERE r.namespace = targets.namespace AND r.original_id = targets.original_id
    RETURNING r.original_id
  `;
  removed += repeats.length;
  remaining -= repeats.length;
  if (remaining <= 0) return removed;

  const logs = await ctx.sql<{ id: number }[]>`
    WITH targets AS (
      SELECT l.id
      FROM bunqueue_job_logs AS l
      WHERE l.namespace = ${ctx.config.namespace}
        AND NOT EXISTS (
          SELECT 1 FROM bunqueue_jobs AS j
          WHERE j.namespace = l.namespace AND j.id = l.job_id
        )
      LIMIT ${remaining}
    )
    DELETE FROM bunqueue_job_logs AS l
    USING targets
    WHERE l.id = targets.id
    RETURNING l.id
  `;
  return removed + logs.length;
}
