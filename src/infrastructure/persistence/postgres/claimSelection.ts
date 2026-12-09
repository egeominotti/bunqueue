import type { TransactionSQL } from 'bun';
import type { GroupPullOptions } from '../../../domain/types/group';
import type { PostgresContext } from './context';
import type { PostgresJobRow } from './types';

export async function hasClaimablePostgresGroup(
  tx: TransactionSQL,
  ctx: PostgresContext,
  queue: string,
  now: number,
  eligibleBefore = now
): Promise<boolean> {
  const [row] = await tx<{ exists: boolean }[]>`
    SELECT EXISTS (
      SELECT 1 FROM bunqueue_jobs AS job
      LEFT JOIN bunqueue_group_state AS groups
        ON groups.namespace = job.namespace AND groups.queue = job.queue
       AND groups.group_id = job.group_id
      WHERE job.namespace = ${ctx.config.namespace} AND job.queue = ${queue}
        AND job.group_id IS NOT NULL
        AND job.state IN ('waiting', 'prioritized', 'delayed')
        AND job.run_at <= ${eligibleBefore}
        AND COALESCE(groups.paused, FALSE) = FALSE
        AND (groups.manual_rate_limit_until IS NULL OR groups.manual_rate_limit_until <= ${now})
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
    ) AS exists
  `;
  return row.exists;
}

async function selectUngroupedCandidates(
  tx: TransactionSQL,
  ctx: PostgresContext,
  queue: string,
  now: number,
  eligibleBefore: number,
  capacity: number
): Promise<PostgresJobRow[]> {
  // Fast index-ordered FIFO path when the queue has no ready LIFO jobs (avoids full-queue sort).
  const [lifoProbe] = await tx<{ exists: boolean }[]>`
    SELECT EXISTS (
      SELECT 1 FROM bunqueue_jobs AS job
      WHERE job.namespace = ${ctx.config.namespace} AND job.queue = ${queue}
        AND job.group_id IS NULL AND job.lifo
        AND job.state IN ('waiting', 'prioritized', 'delayed')
        AND job.run_at <= ${eligibleBefore}
    ) AS exists
  `;
  if (!lifoProbe.exists) {
    return await tx<PostgresJobRow[]>`
      WITH selected AS (
        SELECT job.id, job.priority, job.run_at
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
      )
      SELECT job.* FROM bunqueue_jobs AS job
      JOIN selected ON selected.id = job.id
      WHERE job.namespace = ${ctx.config.namespace}
      ORDER BY selected.priority DESC, selected.run_at ASC, selected.id ASC
    `;
  }
  return await tx<PostgresJobRow[]>`
    WITH selected AS (
      SELECT job.id, job.priority, job.lifo, job.run_at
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
    )
    SELECT job.* FROM bunqueue_jobs AS job
    JOIN selected ON selected.id = job.id
    WHERE job.namespace = ${ctx.config.namespace}
    ORDER BY selected.priority DESC,
      CASE WHEN selected.lifo THEN 0 ELSE 1 END,
      CASE WHEN selected.lifo THEN selected.id END DESC,
      CASE WHEN NOT selected.lifo THEN selected.run_at END,
      selected.id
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
  const concurrency = options?.concurrency ?? null;
  const rateMax = options?.limit?.max ?? null;
  const affinity = options?.affinity ?? null;
  return await tx<PostgresJobRow[]>`
    WITH ready AS (
      SELECT job.id, job.group_id, job.run_at, COALESCE(job.weight, 1) AS weight,
        row_number() OVER (
          PARTITION BY job.group_id
          ORDER BY job.priority, job.run_at, job.group_order, job.id
        ) AS group_position
      FROM bunqueue_jobs AS job
      WHERE job.namespace = ${ctx.config.namespace} AND job.queue = ${queue}
        AND job.group_id IS NOT NULL
        AND (CAST(${affinity} AS TEXT) IS NULL OR job.group_id = CAST(${affinity} AS TEXT))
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
    ), ordered_ready AS (
      SELECT ready.id, ready.group_id, ready.group_position, ready.weight,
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
    ), active AS (
      SELECT group_id, COUNT(*)::integer AS count
      FROM bunqueue_jobs
      WHERE namespace = ${ctx.config.namespace} AND queue = ${queue}
        AND group_id IS NOT NULL AND state = 'active'
      GROUP BY group_id
    ), capacities AS (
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
              COALESCE(groups.concurrency_limit, CAST(${concurrency} AS BIGINT))
                - COALESCE(active.count, 0)
            )
          END
        ) AS slot_available
      FROM bunqueue_group_state AS groups
      LEFT JOIN active ON active.group_id = groups.group_id
      WHERE groups.namespace = ${ctx.config.namespace} AND groups.queue = ${queue}
        AND groups.paused = FALSE
        AND (groups.manual_rate_limit_until IS NULL OR groups.manual_rate_limit_until <= ${now})
    ), selected AS (
      SELECT ordered_ready.id, ordered_ready.group_id, ordered_ready.group_position,
        capacities.last_served
      FROM ordered_ready JOIN capacities ON capacities.group_id = ordered_ready.group_id
      WHERE ordered_ready.group_position <= capacities.slot_available
        AND ordered_ready.prefix_max_run_at <= ${eligibleBefore}
        AND (
          capacities.rate_available IS NULL
          OR ordered_ready.prefix_weight <= capacities.rate_available
          OR (
            ordered_ready.group_position = 1
            AND capacities.group_rate_count = 0
            AND capacities.rate_limit_eff > 0
            AND ordered_ready.weight > capacities.rate_limit_eff
          )
        )
    )
    SELECT job.* FROM bunqueue_jobs AS job
    JOIN selected ON selected.id = job.id
    WHERE job.namespace = ${ctx.config.namespace}
      AND job.state IN ('waiting', 'prioritized', 'delayed')
      AND job.run_at <= ${eligibleBefore}
    ORDER BY selected.group_position, selected.last_served NULLS FIRST, selected.group_id
    FOR UPDATE OF job SKIP LOCKED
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
  }
): Promise<PostgresJobRow[]> {
  const { queue, now, eligibleBefore = now, capacity, options, includeGroups } = input;
  const affinity = options && 'affinity' in options ? options.affinity : undefined;
  const ungrouped =
    typeof affinity === 'string'
      ? []
      : await selectUngroupedCandidates(tx, ctx, queue, now, eligibleBefore, capacity);
  if (ungrouped.length >= capacity) return ungrouped;
  if (includeGroups === false || affinity === null) return ungrouped;
  const grouped = await selectGroupedCandidates(tx, ctx, {
    queue,
    now,
    eligibleBefore,
    capacity: capacity - ungrouped.length,
    options,
  });
  return [...ungrouped, ...grouped];
}
