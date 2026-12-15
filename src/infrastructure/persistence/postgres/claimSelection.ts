import type { TransactionSQL } from 'bun';
import type { GroupPullOptions } from '../../../domain/types/group';
import type { PostgresContext } from './context';
import type { PostgresJobRow } from './types';
import {
  selectTaggedGroupedCandidates,
  selectTaggedUngroupedCandidates,
} from './claimSelectionTags';
import { selectGroupedBatchCandidates } from './claimSelectionGroupBatch';

async function selectUngroupedCandidates(
  tx: TransactionSQL,
  ctx: PostgresContext,
  queue: string,
  now: number,
  eligibleBefore: number,
  capacity: number,
  knownHasLifo?: boolean
): Promise<PostgresJobRow[]> {
  // Fast index-ordered FIFO path when the queue has no ready LIFO jobs (avoids full-queue sort).
  let hasLifo = knownHasLifo;
  if (hasLifo === undefined) {
    const [lifoProbe] = await tx<{ exists: boolean }[]>`
      SELECT EXISTS (
        SELECT 1 FROM bunqueue_jobs AS job
        WHERE job.namespace = ${ctx.config.namespace} AND job.queue = ${queue}
          AND job.group_id IS NULL AND job.lifo
          AND job.state IN ('waiting', 'prioritized', 'delayed')
          AND job.run_at <= ${eligibleBefore}
      ) AS exists
    `;
    hasLifo = lifoProbe.exists;
  }
  if (!hasLifo) {
    return await tx<PostgresJobRow[]>`
      SELECT job.*
      FROM bunqueue_jobs AS job
      WHERE job.namespace = ${ctx.config.namespace} AND job.queue = ${queue}
        AND job.group_id IS NULL AND NOT job.lifo
        AND job.state IN ('waiting', 'prioritized', 'delayed')
        AND job.run_at <= ${eligibleBefore}
        AND (job.ttl IS NULL OR job.created_at + job.ttl >= ${now})
        AND NOT EXISTS (
          SELECT 1 FROM bunqueue_dependencies AS dependency
          WHERE dependency.namespace = job.namespace AND dependency.job_id = job.id
            AND NOT EXISTS (
              SELECT 1 FROM bunqueue_completions AS completion
              WHERE completion.namespace = dependency.namespace
                AND completion.job_id = dependency.dependency_id
            )
        )
      ORDER BY job.priority DESC, job.run_at ASC, job.id ASC
      LIMIT ${capacity}
      FOR UPDATE OF job SKIP LOCKED
    `;
  }
  return await tx<PostgresJobRow[]>`
    SELECT job.*
    FROM bunqueue_jobs AS job
    WHERE job.namespace = ${ctx.config.namespace} AND job.queue = ${queue}
      AND job.group_id IS NULL
      AND job.state IN ('waiting', 'prioritized', 'delayed')
      AND job.run_at <= ${eligibleBefore}
      AND (job.ttl IS NULL OR job.created_at + job.ttl >= ${now})
      AND NOT EXISTS (
        SELECT 1 FROM bunqueue_dependencies AS dependency
        WHERE dependency.namespace = job.namespace AND dependency.job_id = job.id
          AND NOT EXISTS (
            SELECT 1 FROM bunqueue_completions AS completion
            WHERE completion.namespace = dependency.namespace
              AND completion.job_id = dependency.dependency_id
          )
      )
    ORDER BY job.priority DESC,
      CASE WHEN job.lifo THEN 0 ELSE 1 END,
      CASE WHEN job.lifo THEN job.id END DESC,
      CASE WHEN NOT job.lifo THEN job.run_at END,
      job.id
    LIMIT ${capacity}
    FOR UPDATE OF job SKIP LOCKED
  `;
}

async function selectGroupedCandidates(
  tx: TransactionSQL,
  ctx: PostgresContext,
  input: {
    queue: string;
    now: number;
    eligibleBefore: number;
    capacity: number;
    options?: GroupPullOptions;
  }
): Promise<PostgresJobRow[]> {
  const { queue, now, eligibleBefore, capacity, options } = input;
  if (options?.batch && options.affinity === undefined) {
    return await selectGroupedBatchCandidates(tx, ctx, {
      queue,
      now,
      eligibleBefore,
      capacity,
      options,
    });
  }
  const concurrency = options?.concurrency ?? null;
  const rateMax = options?.limit?.max ?? null;
  const affinity = options?.affinity ?? null;
  return await tx<PostgresJobRow[]>`
    WITH active AS (
      SELECT group_id, COUNT(*)::integer AS count
      FROM bunqueue_jobs
      WHERE namespace = ${ctx.config.namespace} AND queue = ${queue}
        AND group_id IS NOT NULL AND state = 'active'
      GROUP BY group_id
    ), capacities AS MATERIALIZED (
      SELECT * FROM (
        SELECT groups.group_id, groups.last_served, groups.rate_count AS group_rate_count,
          CASE WHEN CAST(${rateMax} AS BIGINT) IS NULL THEN NULL
            ELSE COALESCE(groups.rate_limit, CAST(${rateMax} AS BIGINT))
          END AS rate_limit_eff,
          CASE WHEN CAST(${rateMax} AS BIGINT) IS NULL THEN NULL
            ELSE GREATEST(
              0,
              COALESCE(groups.rate_limit, CAST(${rateMax} AS BIGINT)) - groups.rate_count
            )
          END AS rate_available,
          LEAST(
            ${capacity},
            CASE WHEN CAST(${concurrency} AS BIGINT) IS NULL THEN ${capacity}
              ELSE GREATEST(
                0,
                COALESCE(
                  CASE
                    WHEN groups.concurrency_expires_at IS NOT NULL
                     AND groups.concurrency_expires_at <= ${now}
                    THEN NULL
                    ELSE groups.concurrency_limit
                  END,
                  CAST(${concurrency} AS BIGINT)
                ) - COALESCE(active.count, 0)
              )
            END
          ) AS slot_available
        FROM bunqueue_group_state AS groups
        LEFT JOIN active ON active.group_id = groups.group_id
        WHERE groups.namespace = ${ctx.config.namespace} AND groups.queue = ${queue}
          AND (CAST(${affinity} AS TEXT) IS NULL OR groups.group_id = CAST(${affinity} AS TEXT))
          AND groups.paused = FALSE
          AND (groups.manual_rate_limit_until IS NULL OR groups.manual_rate_limit_until <= ${now})
      ) AS cap
      WHERE cap.slot_available > 0
    ), ready AS (
      SELECT cap.group_id, cap.last_served, cap.group_rate_count, cap.rate_limit_eff,
        cap.rate_available, top_jobs.id, top_jobs.run_at, top_jobs.weight,
        row_number() OVER (
          PARTITION BY cap.group_id
          ORDER BY top_jobs.priority, top_jobs.run_at, top_jobs.group_order, top_jobs.id
        ) AS group_position
      FROM capacities AS cap
      CROSS JOIN LATERAL (
        SELECT job.id, job.priority, job.run_at, job.group_order,
          COALESCE(job.weight, 1) AS weight
        FROM bunqueue_jobs AS job
        WHERE job.namespace = ${ctx.config.namespace} AND job.queue = ${queue}
          AND job.group_id IS NOT NULL
          AND job.group_id = cap.group_id
          AND job.state IN ('waiting', 'prioritized', 'delayed')
          AND job.run_at <= ${now}
          AND (job.ttl IS NULL OR job.created_at + job.ttl >= ${now})
          AND NOT EXISTS (
            SELECT 1 FROM bunqueue_dependencies AS dependency
            WHERE dependency.namespace = job.namespace AND dependency.job_id = job.id
              AND NOT EXISTS (
                SELECT 1 FROM bunqueue_completions AS completion
                WHERE completion.namespace = dependency.namespace
                  AND completion.job_id = dependency.dependency_id
              )
          )
        ORDER BY job.priority ASC, job.run_at ASC, job.group_order ASC, job.id ASC
        LIMIT cap.slot_available
      ) AS top_jobs
    ), ordered_ready AS (
      SELECT ready.id, ready.group_id, ready.group_position, ready.last_served,
        ready.weight, ready.group_rate_count, ready.rate_limit_eff, ready.rate_available,
        MAX(ready.run_at) OVER (
          PARTITION BY ready.group_id
          ORDER BY ready.group_position
          ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
        ) AS prefix_max_run_at,
        SUM(ready.weight) OVER (
          PARTITION BY ready.group_id
          ORDER BY ready.group_position
          ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
        ) AS prefix_weight
      FROM ready
    ), selected AS MATERIALIZED (
      SELECT id, group_id, group_position, last_served
      FROM ordered_ready
      WHERE prefix_max_run_at <= ${eligibleBefore}
        AND (
          rate_available IS NULL
          OR prefix_weight <= rate_available
          OR (
            group_position = 1
            AND group_rate_count = 0
            AND rate_limit_eff > 0
            AND weight > rate_limit_eff
          )
        )
      ORDER BY group_position, last_served NULLS FIRST, group_id
    )
    SELECT locked.*
    FROM selected
    CROSS JOIN LATERAL (
      SELECT job.*
      FROM bunqueue_jobs AS job
      WHERE job.namespace = ${ctx.config.namespace}
        AND job.id = selected.id
        AND job.state IN ('waiting', 'prioritized', 'delayed')
        AND job.run_at <= ${eligibleBefore}
      FOR UPDATE OF job SKIP LOCKED
    ) AS locked
    LIMIT ${capacity}
  `;
}

export async function selectPostgresClaimCandidates(
  tx: TransactionSQL,
  ctx: PostgresContext,
  input: {
    queue: string;
    now: number;
    eligibleBefore?: number;
    capacity: number;
    options?: GroupPullOptions;
    includeGroups?: boolean;
    hasLifo?: boolean;
    tags?: readonly string[];
  }
): Promise<PostgresJobRow[]> {
  const {
    queue,
    now,
    eligibleBefore = now,
    capacity,
    options,
    includeGroups,
    hasLifo,
    tags,
  } = input;
  const activeTags = tags && tags.length > 0 ? tags : undefined;
  const affinity = options && 'affinity' in options ? options.affinity : undefined;
  const batchMode = options?.batch !== undefined && affinity === undefined;
  const ungrouped =
    typeof affinity === 'string'
      ? []
      : activeTags
        ? await selectTaggedUngroupedCandidates(
            tx,
            ctx,
            queue,
            now,
            eligibleBefore,
            capacity,
            activeTags
          )
        : await selectUngroupedCandidates(tx, ctx, queue, now, eligibleBefore, capacity, hasLifo);
  if (ungrouped.length >= capacity) return ungrouped;
  if (batchMode && ungrouped.length > 0) return ungrouped;
  if (includeGroups === false || affinity === null) return ungrouped;
  const grouped = activeTags
    ? await selectTaggedGroupedCandidates(tx, ctx, {
        queue,
        now,
        eligibleBefore,
        capacity: capacity - ungrouped.length,
        options,
        tags: activeTags,
      })
    : await selectGroupedCandidates(tx, ctx, {
        queue,
        now,
        eligibleBefore,
        capacity: capacity - ungrouped.length,
        options,
      });
  return [...ungrouped, ...grouped];
}
