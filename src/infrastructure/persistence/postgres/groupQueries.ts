import {
  assertGroupId,
  assertGroupStatus,
  GroupStatus,
  sliceInclusiveRange,
  type GroupsCountByStatus,
  type GroupStatusCountEntry,
  type GroupStatusEntry,
} from '../../../domain/types/group';
import type { PostgresContext } from './context';

export {
  getPostgresCountsPerPriorityForGroup,
  getPostgresGroupJobs,
  getPostgresGroupMeta,
} from './groupJobQueries';

interface ClassifiedGroupRow {
  group_id: string;
  pending_count: number | string | bigint;
  status: GroupStatus;
}

interface SingleGroupStatusRow {
  pending_count: number | string | bigint;
  active_count: number | string | bigint;
  paused: boolean | null;
  manual_rate_limit_until: number | string | bigint | null;
  rate_limit: number | string | bigint | null;
  rate_window_started_at: number | string | bigint | null;
  rate_count: number | string | bigint | null;
  rate_effective_max: number | string | bigint | null;
  rate_effective_duration_ms: number | string | bigint | null;
  concurrency_limit: number | string | bigint | null;
  concurrency_expires_at: number | string | bigint | null;
  last_worker_concurrency: number | string | bigint | null;
  now: number | string | bigint;
}

async function listClassifiedPendingGroups(
  ctx: PostgresContext,
  queue: string
): Promise<ClassifiedGroupRow[]> {
  return await ctx.sql<ClassifiedGroupRow[]>`
    WITH clock AS MATERIALIZED (
      SELECT FLOOR(EXTRACT(EPOCH FROM clock_timestamp()) * 1000)::BIGINT AS now
    ), pending AS (
      SELECT group_id, COUNT(*)::bigint AS pending_count
      FROM bunqueue_jobs
      WHERE namespace = ${ctx.config.namespace}
        AND queue = ${queue}
        AND group_id IS NOT NULL
        AND state IN ('waiting', 'prioritized', 'delayed')
      GROUP BY group_id
    ), active AS (
      SELECT group_id, COUNT(*)::bigint AS active_count
      FROM bunqueue_jobs
      WHERE namespace = ${ctx.config.namespace}
        AND queue = ${queue}
        AND group_id IS NOT NULL
        AND state = 'active'
      GROUP BY group_id
    )
    SELECT
      p.group_id,
      p.pending_count,
      CASE
        WHEN COALESCE(gs.paused, FALSE) THEN 'paused'
        WHEN (gs.manual_rate_limit_until IS NOT NULL AND gs.manual_rate_limit_until > clock.now)
          OR (
            gs.rate_window_started_at IS NOT NULL
            AND gs.rate_effective_max IS NOT NULL
            AND gs.rate_effective_duration_ms IS NOT NULL
            AND gs.rate_window_started_at + gs.rate_effective_duration_ms > clock.now
            AND gs.rate_count >= gs.rate_effective_max
          ) THEN 'limited'
        WHEN COALESCE(
          CASE
            WHEN gs.concurrency_expires_at IS NOT NULL AND gs.concurrency_expires_at <= clock.now
            THEN NULL
            ELSE gs.concurrency_limit
          END,
          gs.last_worker_concurrency
        ) IS NOT NULL
          AND COALESCE(a.active_count, 0) >= COALESCE(
            CASE
              WHEN gs.concurrency_expires_at IS NOT NULL AND gs.concurrency_expires_at <= clock.now
              THEN NULL
              ELSE gs.concurrency_limit
            END,
            gs.last_worker_concurrency
          ) THEN 'maxed'
        ELSE 'waiting'
      END AS status
    FROM pending AS p
    CROSS JOIN clock
    LEFT JOIN active AS a ON a.group_id = p.group_id
    LEFT JOIN bunqueue_group_state AS gs
      ON gs.namespace = ${ctx.config.namespace}
     AND gs.queue = ${queue}
     AND gs.group_id = p.group_id
    ORDER BY p.group_id COLLATE "C" ASC
  `;
}

export async function getPostgresGroups(
  ctx: PostgresContext,
  queue: string,
  start = 0,
  end = -1
): Promise<GroupStatusEntry[]> {
  const rows = await listClassifiedPendingGroups(ctx, queue);
  return sliceInclusiveRange(rows, start, end).map((row) => ({
    id: row.group_id,
    status: row.status,
  }));
}

export async function getPostgresGroupsByStatus(
  ctx: PostgresContext,
  queue: string,
  status: GroupStatus,
  start = 0,
  end = -1
): Promise<GroupStatusCountEntry[]> {
  assertGroupStatus(status);
  const rows = await listClassifiedPendingGroups(ctx, queue);
  const matched = rows.filter((row) => row.status === status);
  return sliceInclusiveRange(matched, start, end).map((row) => ({
    id: row.group_id,
    count: Number(row.pending_count),
  }));
}

export async function getPostgresGroupsCount(ctx: PostgresContext, queue: string): Promise<number> {
  const [row] = await ctx.sql<{ count: number | string | bigint }[]>`
    SELECT COUNT(DISTINCT group_id)::bigint AS count
    FROM bunqueue_jobs
    WHERE namespace = ${ctx.config.namespace}
      AND queue = ${queue}
      AND group_id IS NOT NULL
      AND state IN ('waiting', 'prioritized', 'delayed')
  `;
  return Number(row.count);
}

export async function getPostgresGroupsCountByStatus(
  ctx: PostgresContext,
  queue: string
): Promise<GroupsCountByStatus> {
  const rows = await listClassifiedPendingGroups(ctx, queue);
  const counts: GroupsCountByStatus = { limited: 0, maxed: 0, paused: 0, waiting: 0 };
  for (const row of rows) counts[row.status]++;
  return counts;
}

export async function getPostgresGroupStatus(
  ctx: PostgresContext,
  queue: string,
  groupId: string
): Promise<GroupStatus | null> {
  assertGroupId(groupId);
  const [row] = await ctx.sql<SingleGroupStatusRow[]>`
    WITH clock AS MATERIALIZED (
      SELECT FLOOR(EXTRACT(EPOCH FROM clock_timestamp()) * 1000)::BIGINT AS now
    )
    SELECT
      (
        SELECT COUNT(*)::bigint FROM bunqueue_jobs
        WHERE namespace = ${ctx.config.namespace} AND queue = ${queue}
          AND group_id = ${groupId} AND state IN ('waiting', 'prioritized', 'delayed')
      ) AS pending_count,
      (
        SELECT COUNT(*)::bigint FROM bunqueue_jobs
        WHERE namespace = ${ctx.config.namespace} AND queue = ${queue}
          AND group_id = ${groupId} AND state = 'active'
      ) AS active_count,
      gs.paused,
      gs.manual_rate_limit_until,
      gs.rate_limit,
      gs.rate_window_started_at,
      gs.rate_count,
      gs.rate_effective_max,
      gs.rate_effective_duration_ms,
      gs.concurrency_limit,
      gs.concurrency_expires_at,
      gs.last_worker_concurrency,
      clock.now
    FROM clock
    LEFT JOIN bunqueue_group_state AS gs
      ON gs.namespace = ${ctx.config.namespace}
     AND gs.queue = ${queue}
     AND gs.group_id = ${groupId}
  `;
  if (!row) return null;
  const now = Number(row.now);
  const pending = Number(row.pending_count);
  const active = Number(row.active_count);
  const paused = row.paused === true;
  const manualUntil =
    row.manual_rate_limit_until === null ? null : Number(row.manual_rate_limit_until);
  const manualActive = manualUntil !== null && manualUntil > now;
  const winStart = row.rate_window_started_at === null ? null : Number(row.rate_window_started_at);
  const winDur =
    row.rate_effective_duration_ms === null ? null : Number(row.rate_effective_duration_ms);
  const winActive = winStart !== null && winDur !== null && winStart + winDur > now;
  const winExhausted =
    winActive &&
    row.rate_effective_max !== null &&
    Number(row.rate_count ?? 0) >= Number(row.rate_effective_max);
  const concExpires =
    row.concurrency_expires_at === null ? null : Number(row.concurrency_expires_at);
  const activeConcOverride =
    row.concurrency_limit !== null && (concExpires === null || concExpires > now)
      ? Number(row.concurrency_limit)
      : null;
  const hasState =
    paused || manualActive || winActive || row.rate_limit !== null || activeConcOverride !== null;
  if (pending === 0 && active === 0 && !hasState) return null;
  if (paused) return GroupStatus.Paused;
  if (manualActive || winExhausted) return GroupStatus.Limited;
  const effectiveConc =
    activeConcOverride ??
    (row.last_worker_concurrency === null ? null : Number(row.last_worker_concurrency));
  if (effectiveConc !== null && active >= effectiveConc) return GroupStatus.Maxed;
  return GroupStatus.Waiting;
}
