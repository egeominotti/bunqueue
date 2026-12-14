import type { TransactionSQL } from 'bun';
import type { GroupPullOptions } from '../../../domain/types/group';
import type { PostgresContext } from './context';

function minWakeMs(a: number | null, b: number | null): number | null {
  if (a === null) return b;
  if (b === null) return a;
  return Math.min(a, b);
}

/**
 * Earliest remaining ms (on PostgreSQL's `now` clock) until a below-`minSize` group's
 * batch timeout elapses OR a delayed/`minWaitMs` grouped job matures.
 * Only inspects claimable groups with `min_run_at + timeoutMs > now` so blocked groups
 * never trigger a 1 ms busy spin.
 */
export async function nextPostgresGroupBatchWakeMs(
  tx: TransactionSQL,
  ctx: PostgresContext,
  input: {
    queue: string;
    now: number;
    eligibleBefore: number;
    minWaitMs: number;
    hasGroups: boolean;
    groupOptions: GroupPullOptions;
    tags?: readonly string[];
  }
): Promise<number | null> {
  const { queue, now, eligibleBefore, minWaitMs, hasGroups, groupOptions, tags } = input;
  const batch = groupOptions.batch;
  if (!batch || groupOptions.affinity !== undefined) return null;

  const activeTags = tags && tags.length > 0 ? [...tags] : null;
  let readyTimeoutMs: number | null = null;

  if (hasGroups && batch.minSize > 1 && batch.timeoutMs > 0) {
    const concurrency = groupOptions.concurrency ?? null;
    const rateMax = groupOptions.limit?.max ?? null;
    const [row] = await tx<{ remaining_ms: number | string | bigint | null }[]>`
      WITH active AS (
        SELECT group_id, COUNT(*)::integer AS count
        FROM bunqueue_jobs
        WHERE namespace = ${ctx.config.namespace} AND queue = ${queue}
          AND group_id IS NOT NULL AND state = 'active'
        GROUP BY group_id
      ), capacities AS (
        SELECT groups.group_id, groups.rate_count AS group_rate_count,
          CASE WHEN CAST(${rateMax} AS BIGINT) IS NULL THEN NULL
            ELSE COALESCE(groups.rate_limit, CAST(${rateMax} AS BIGINT))
          END AS rate_limit_eff,
          CASE WHEN CAST(${rateMax} AS BIGINT) IS NULL THEN NULL
            ELSE GREATEST(
              0,
              COALESCE(groups.rate_limit, CAST(${rateMax} AS BIGINT)) - groups.rate_count
            )
          END AS rate_available,
          CASE WHEN CAST(${concurrency} AS BIGINT) IS NULL THEN 1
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
          END AS slot_available
        FROM bunqueue_group_state AS groups
        LEFT JOIN active ON active.group_id = groups.group_id
        WHERE groups.namespace = ${ctx.config.namespace} AND groups.queue = ${queue}
          AND groups.paused = FALSE
          AND (groups.manual_rate_limit_until IS NULL OR groups.manual_rate_limit_until <= ${now})
      ), ready AS (
        SELECT cap.group_id, cap.group_rate_count, cap.rate_limit_eff, cap.rate_available,
          top_jobs.run_at, top_jobs.weight, top_jobs.tags_match,
          row_number() OVER (
            PARTITION BY cap.group_id
            ORDER BY top_jobs.priority, top_jobs.run_at, top_jobs.group_order, top_jobs.id
          ) AS group_position
        FROM capacities AS cap
        CROSS JOIN LATERAL (
          SELECT job.id, job.priority, job.run_at, job.group_order,
            COALESCE(job.weight, 1) AS weight,
            CASE WHEN ${activeTags === null} THEN TRUE
              ELSE (job.tags @> ${tx.array(activeTags ?? [], 'TEXT')})
            END AS tags_match
          FROM bunqueue_jobs AS job
          WHERE job.namespace = ${ctx.config.namespace} AND job.queue = ${queue}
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
          LIMIT ${batch.minSize}
        ) AS top_jobs
        WHERE cap.slot_available > 0
      ), ordered_ready AS (
        SELECT group_id, group_position, run_at, weight, group_rate_count,
          rate_limit_eff, rate_available,
          MAX(run_at) OVER (
            PARTITION BY group_id ORDER BY group_position
            ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
          ) AS prefix_max_run_at,
          BOOL_AND(tags_match) OVER (
            PARTITION BY group_id ORDER BY group_position
            ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
          ) AS prefix_tags_match
        FROM ready
      ), group_stats AS (
        SELECT group_id,
          COUNT(*)::integer AS ready_count,
          MIN(run_at) AS min_run_at,
          BOOL_OR(
            group_position = 1
            AND (
              rate_available IS NULL
              OR weight <= rate_available
              OR (group_rate_count = 0 AND rate_limit_eff > 0 AND weight > rate_limit_eff)
            )
          ) AS head_claimable
        FROM ordered_ready
        WHERE prefix_max_run_at <= ${eligibleBefore} AND prefix_tags_match
        GROUP BY group_id
      )
      SELECT MIN(min_run_at + CAST(${batch.timeoutMs} AS BIGINT) - CAST(${now} AS BIGINT)) AS remaining_ms
      FROM group_stats
      WHERE head_claimable
        AND ready_count < ${batch.minSize}
        AND min_run_at + CAST(${batch.timeoutMs} AS BIGINT) > CAST(${now} AS BIGINT)
    `;
    const value = row?.remaining_ms;
    if (value !== null && value !== undefined) {
      readyTimeoutMs = Math.max(1, Number(value));
    }
  }

  const [delayedRow] = await tx<{ remaining_ms: number | string | bigint | null }[]>`
    SELECT MIN(job.run_at + CAST(${minWaitMs} AS BIGINT) - CAST(${now} AS BIGINT)) AS remaining_ms
    FROM bunqueue_jobs AS job
    LEFT JOIN bunqueue_group_state AS groups
      ON groups.namespace = job.namespace AND groups.queue = job.queue
     AND groups.group_id = job.group_id
    WHERE job.namespace = ${ctx.config.namespace}
      AND job.queue = ${queue}
      AND job.group_id IS NOT NULL
      AND job.state IN ('waiting', 'prioritized', 'delayed')
      AND job.run_at > ${eligibleBefore}
      AND COALESCE(groups.paused, FALSE) = FALSE
      AND (groups.manual_rate_limit_until IS NULL OR groups.manual_rate_limit_until <= ${now})
      AND (job.ttl IS NULL OR job.created_at + job.ttl >= ${now})
      AND (${activeTags === null} OR job.tags @> ${tx.array(activeTags ?? [], 'TEXT')})
  `;
  const delayedVal = delayedRow?.remaining_ms;
  const delayedMs =
    delayedVal === null || delayedVal === undefined ? null : Math.max(1, Number(delayedVal));
  return minWakeMs(readyTimeoutMs, delayedMs);
}
