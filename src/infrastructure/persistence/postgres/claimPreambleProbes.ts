import type { TransactionSQL } from 'bun';
import type { PostgresContext } from './context';

export interface QueueLockRow {
  readonly broker_ok: boolean;
  readonly now: number | string | bigint;
  readonly queue: string | null;
  readonly paused: boolean | null;
  readonly rate_limit: number | string | bigint | null;
  readonly rate_duration_ms: number | string | bigint | null;
  readonly rate_window_started_at: number | string | bigint | null;
  readonly rate_expires_at: number | string | bigint | null;
  readonly rate_count: number | string | bigint | null;
  readonly concurrency_limit: number | null;
  readonly concurrency_expires_at: number | string | bigint | null;
  readonly stall_config: Uint8Array | null;
  readonly dlq_config: Uint8Array | null;
  readonly group_sequence: number | string | bigint | null;
}

export interface ClaimProbesRow {
  readonly has_expired_ttl: boolean;
  readonly has_waiting_children: boolean;
  readonly has_claimable_group: boolean;
  readonly has_lifo: boolean;
  readonly active_count: number | string | bigint;
}

/**
 * Runs under a fresh READ COMMITTED snapshot strictly AFTER `bunqueue_queue_state FOR SHARE|UPDATE`
 * is acquired, so job probes and `active_count` always reflect prior committed transactions.
 */
export async function queryPostLockClaimProbes(
  tx: TransactionSQL,
  ctx: PostgresContext,
  input: {
    queue: string;
    now: number;
    minWaitMs: number;
    tags?: readonly string[];
    paused: boolean;
    countActive: boolean;
  }
): Promise<ClaimProbesRow> {
  const { queue, now, minWaitMs, tags, paused, countActive } = input;
  const ns = ctx.config.namespace;
  const hasTags = Boolean(tags && tags.length > 0);
  const tagsArr = tx.array(hasTags ? [...tags!] : [], 'TEXT');
  const [probes] = await tx<ClaimProbesRow[]>`
    SELECT
      EXISTS (
        SELECT 1 FROM bunqueue_jobs AS job
        WHERE job.namespace = ${ns} AND job.queue = ${queue}
          AND job.state IN ('waiting', 'prioritized', 'delayed')
          AND job.ttl IS NOT NULL AND job.created_at + job.ttl < ${now}::bigint
      ) AS has_expired_ttl,
      (
        NOT ${paused}
        AND EXISTS (
          SELECT 1 FROM bunqueue_jobs AS job
          WHERE job.namespace = ${ns} AND job.queue = ${queue}
            AND job.state = 'waiting-children'
        )
      ) AS has_waiting_children,
      (
        NOT ${paused}
        AND EXISTS (
          SELECT 1 FROM bunqueue_jobs AS job
          LEFT JOIN bunqueue_group_state AS groups
            ON groups.namespace = job.namespace AND groups.queue = job.queue
           AND groups.group_id = job.group_id
          WHERE job.namespace = ${ns} AND job.queue = ${queue}
            AND job.group_id IS NOT NULL
            AND job.state IN ('waiting', 'prioritized', 'delayed')
            AND job.run_at <= ${now}::bigint - ${minWaitMs}::bigint
            AND (NOT ${hasTags} OR job.tags @> ${tagsArr})
            AND COALESCE(groups.paused, FALSE) = FALSE
            AND (groups.manual_rate_limit_until IS NULL OR groups.manual_rate_limit_until <= ${now}::bigint)
            AND (job.ttl IS NULL OR job.created_at + job.ttl >= ${now}::bigint)
            AND NOT EXISTS (
              SELECT 1 FROM bunqueue_dependencies AS dependency
              WHERE dependency.namespace = job.namespace AND dependency.job_id = job.id
                AND NOT EXISTS (
                  SELECT 1 FROM bunqueue_completions AS completion
                  WHERE completion.namespace = dependency.namespace
                    AND completion.job_id = dependency.dependency_id
                )
            )
        )
      ) AS has_claimable_group,
      (
        NOT ${paused}
        AND EXISTS (
          SELECT 1 FROM bunqueue_jobs AS job
          WHERE job.namespace = ${ns} AND job.queue = ${queue}
            AND job.group_id IS NULL AND job.lifo
            AND job.state IN ('waiting', 'prioritized', 'delayed')
            AND job.run_at <= ${now}::bigint - ${minWaitMs}::bigint
        )
      ) AS has_lifo,
      CASE
        WHEN NOT ${countActive} THEN 0::bigint
        ELSE (
          SELECT COUNT(*)::bigint FROM bunqueue_jobs AS job
          WHERE job.namespace = ${ns} AND job.queue = ${queue} AND job.state = 'active'
        )
      END AS active_count
  `;
  return probes;
}
