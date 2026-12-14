import {
  assertGroupId,
  resolveInclusiveRange,
  validatePrioritiesList,
  type GroupMetaOptions,
} from '../../../domain/types/group';
import type { Job } from '../../../domain/types/job';
import { decodePostgresJob } from './codec';
import type { PostgresContext } from './context';
import { getPostgresGroupJobsCount } from './groups';
import type { PostgresJobRow } from './types';

export async function getPostgresGroupJobs(
  ctx: PostgresContext,
  queue: string,
  groupId: string,
  start = 0,
  end = -1
): Promise<Job[]> {
  assertGroupId(groupId);
  if (!Number.isFinite(start) || !Number.isFinite(end)) return [];
  const s = Math.trunc(start);
  const e = Math.trunc(end);
  let rows: PostgresJobRow[];
  if (s >= 0 && e === -1) {
    rows = await ctx.sql<PostgresJobRow[]>`
      SELECT * FROM bunqueue_jobs
      WHERE namespace = ${ctx.config.namespace}
        AND queue = ${queue}
        AND group_id = ${groupId}
        AND state IN ('waiting', 'prioritized', 'delayed')
      ORDER BY priority ASC, run_at ASC, group_order ASC, id ASC
      OFFSET ${s}
    `;
  } else if (s >= 0 && e >= 0) {
    if (s > e) return [];
    rows = await ctx.sql<PostgresJobRow[]>`
      SELECT * FROM bunqueue_jobs
      WHERE namespace = ${ctx.config.namespace}
        AND queue = ${queue}
        AND group_id = ${groupId}
        AND state IN ('waiting', 'prioritized', 'delayed')
      ORDER BY priority ASC, run_at ASC, group_order ASC, id ASC
      LIMIT ${e - s + 1} OFFSET ${s}
    `;
  } else {
    const total = await getPostgresGroupJobsCount(ctx, queue, groupId);
    const range = resolveInclusiveRange(total, s, e);
    if (!range) return [];
    rows = await ctx.sql<PostgresJobRow[]>`
      SELECT * FROM bunqueue_jobs
      WHERE namespace = ${ctx.config.namespace}
        AND queue = ${queue}
        AND group_id = ${groupId}
        AND state IN ('waiting', 'prioritized', 'delayed')
      ORDER BY priority ASC, run_at ASC, group_order ASC, id ASC
      LIMIT ${range.limit} OFFSET ${range.offset}
    `;
  }
  return rows.map((row) => decodePostgresJob(row).job);
}

export async function getPostgresCountsPerPriorityForGroup(
  ctx: PostgresContext,
  queue: string,
  groupId: string,
  priorities?: readonly number[]
): Promise<Record<string, number>> {
  assertGroupId(groupId);
  const priorityError = validatePrioritiesList(priorities);
  if (priorityError) throw new Error(priorityError);
  const rows = await ctx.sql<{ priority: number; count: number | string | bigint }[]>`
    SELECT priority, COUNT(*)::bigint AS count
    FROM bunqueue_jobs
    WHERE namespace = ${ctx.config.namespace}
      AND queue = ${queue}
      AND group_id = ${groupId}
      AND state IN ('waiting', 'prioritized', 'delayed')
    GROUP BY priority
    ORDER BY priority ASC
  `;
  const byPriority = new Map(rows.map((row) => [Number(row.priority), Number(row.count)]));
  const result: Record<string, number> = {};
  if (priorities !== undefined) {
    for (const p of priorities) result[String(p)] = byPriority.get(p) ?? 0;
    return result;
  }
  for (const [p, count] of byPriority) result[String(p)] = count;
  return result;
}

export async function getPostgresGroupMeta(
  ctx: PostgresContext,
  queue: string,
  groupId: string
): Promise<GroupMetaOptions> {
  assertGroupId(groupId);
  const rows = await ctx.sql<
    {
      concurrency_limit: number | string | bigint | null;
      rate_limit: number | string | bigint | null;
      rate_duration_ms: number | string | bigint | null;
    }[]
  >`
    SELECT
      CASE
        WHEN concurrency_expires_at IS NOT NULL
         AND concurrency_expires_at <= FLOOR(EXTRACT(EPOCH FROM clock_timestamp()) * 1000)::BIGINT
        THEN NULL
        ELSE concurrency_limit
      END AS concurrency_limit,
      rate_limit,
      rate_duration_ms
    FROM bunqueue_group_state
    WHERE namespace = ${ctx.config.namespace} AND queue = ${queue} AND group_id = ${groupId}
  `;
  const row = rows[0];
  if (!row) return {};
  const meta: GroupMetaOptions = {};
  if (row.concurrency_limit !== null) meta.concurrency = Number(row.concurrency_limit);
  if (row.rate_limit !== null && row.rate_duration_ms !== null) {
    meta.limit = { max: Number(row.rate_limit), duration: Number(row.rate_duration_ms) };
  }
  return meta;
}
