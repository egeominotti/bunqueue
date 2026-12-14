import type { TransactionSQL } from 'bun';
import type { GroupPullOptions } from '../../../domain/types/group';
import type { PostgresContext } from './context';
import type { PostgresJobRow } from './types';

export interface GroupedBatchSelectInput {
  queue: string;
  now: number;
  eligibleBefore: number;
  capacity: number;
  options: GroupPullOptions;
}

/**
 * Select a single-group batch when `options.batch` is active (`affinity === undefined`).
 * Evaluates every eligible group's FIFO prefix against `minSize` / `timeoutMs`, skips
 * below-threshold groups without head-of-line blocking, picks one winning group in
 * round-robin order (`last_served NULLS FIRST, group_id`), and locks up to `capacity`
 * jobs exclusively from that group.
 */
export async function selectGroupedBatchCandidates(
  tx: TransactionSQL,
  ctx: PostgresContext,
  input: GroupedBatchSelectInput
): Promise<PostgresJobRow[]> {
  const { queue, now, eligibleBefore, capacity, options } = input;
  const batch = options.batch!;
  const concurrency = options.concurrency ?? null;
  const rateMax = options.limit?.max ?? null;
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
          AND groups.paused = FALSE
          AND (groups.manual_rate_limit_until IS NULL OR groups.manual_rate_limit_until <= ${now})
      ) AS cap
      WHERE cap.slot_available > 0
    ), ready AS (
      SELECT cap.group_id, cap.last_served, cap.group_rate_count, cap.rate_limit_eff,
        cap.rate_available, cap.slot_available, top_jobs.id, top_jobs.run_at, top_jobs.weight,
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
        LIMIT GREATEST(cap.slot_available, ${batch.minSize})
      ) AS top_jobs
    ), ordered_ready AS (
      SELECT ready.id, ready.group_id, ready.group_position, ready.last_served,
        ready.run_at, ready.weight, ready.group_rate_count, ready.rate_limit_eff,
        ready.rate_available, ready.slot_available,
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
    ), eligible_prefix AS (
      SELECT id, group_id, group_position, last_served, run_at, weight,
        group_rate_count, rate_limit_eff, rate_available, slot_available, prefix_weight
      FROM ordered_ready
      WHERE prefix_max_run_at <= ${eligibleBefore}
    ), group_stats AS (
      SELECT group_id, last_served,
        COUNT(*)::integer AS ready_count,
        MIN(run_at) AS min_run_at,
        BOOL_OR(
          group_position <= slot_available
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
        ) AS has_claimable
      FROM eligible_prefix
      GROUP BY group_id, last_served
    ), winning_group AS (
      SELECT group_id
      FROM group_stats
      WHERE has_claimable
        AND (
          ready_count >= ${batch.minSize}
          OR (
            CAST(${batch.timeoutMs} AS BIGINT) > 0
            AND CAST(${now} AS BIGINT) - min_run_at >= CAST(${batch.timeoutMs} AS BIGINT)
          )
        )
      ORDER BY last_served NULLS FIRST, group_id
      LIMIT 1
    ), selected AS MATERIALIZED (
      SELECT ep.id, ep.group_position
      FROM eligible_prefix AS ep
      INNER JOIN winning_group AS wg ON wg.group_id = ep.group_id
      WHERE ep.group_position <= ep.slot_available
        AND (
          ep.rate_available IS NULL
          OR ep.prefix_weight <= ep.rate_available
          OR (
            ep.group_position = 1
            AND ep.group_rate_count = 0
            AND ep.rate_limit_eff > 0
            AND ep.weight > ep.rate_limit_eff
          )
        )
      ORDER BY ep.group_position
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
    ORDER BY selected.group_position
    LIMIT ${capacity}
  `;
}
