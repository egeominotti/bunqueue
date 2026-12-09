import type { TransactionSQL } from 'bun';
import type { PostgresContext } from './context';

export async function hasMinReadyPostgresJobs(
  tx: TransactionSQL,
  ctx: PostgresContext,
  queue: string,
  now: number,
  minWaiting: number,
  tags?: readonly string[]
): Promise<boolean> {
  const [row] =
    tags && tags.length > 0
      ? await tx<{ count: number | string | bigint }[]>`
          SELECT COUNT(*)::bigint AS count
          FROM (
            SELECT 1
            FROM bunqueue_jobs AS job
            WHERE job.namespace = ${ctx.config.namespace}
              AND job.queue = ${queue}
              AND job.state IN ('waiting', 'prioritized', 'delayed')
              AND job.run_at <= ${now}
              AND job.tags @> ${tx.array([...tags], 'TEXT')}
              AND (job.ttl IS NULL OR job.created_at + job.ttl >= ${now})
              AND NOT EXISTS (
                SELECT 1 FROM bunqueue_dependencies AS dependency
                WHERE dependency.namespace = job.namespace
                  AND dependency.job_id = job.id
                  AND NOT EXISTS (
                    SELECT 1 FROM bunqueue_completions AS completion
                    WHERE completion.namespace = dependency.namespace
                      AND completion.job_id = dependency.dependency_id
                  )
              )
            LIMIT ${minWaiting}
          ) AS ready_sample
        `
      : await tx<{ count: number | string | bigint }[]>`
          SELECT COUNT(*)::bigint AS count
          FROM (
            SELECT 1
            FROM bunqueue_jobs AS job
            WHERE job.namespace = ${ctx.config.namespace}
              AND job.queue = ${queue}
              AND job.state IN ('waiting', 'prioritized', 'delayed')
              AND job.run_at <= ${now}
              AND (job.ttl IS NULL OR job.created_at + job.ttl >= ${now})
              AND NOT EXISTS (
                SELECT 1 FROM bunqueue_dependencies AS dependency
                WHERE dependency.namespace = job.namespace
                  AND dependency.job_id = job.id
                  AND NOT EXISTS (
                    SELECT 1 FROM bunqueue_completions AS completion
                    WHERE completion.namespace = dependency.namespace
                      AND completion.job_id = dependency.dependency_id
                  )
              )
            LIMIT ${minWaiting}
          ) AS ready_sample
        `;
  return Number(row.count) >= minWaiting;
}

export async function hasClaimablePostgresGroup(
  tx: TransactionSQL,
  ctx: PostgresContext,
  queue: string,
  now: number,
  eligibleBefore = now,
  tags?: readonly string[]
): Promise<boolean> {
  const [row] =
    tags && tags.length > 0
      ? await tx<{ exists: boolean }[]>`
          SELECT EXISTS (
            SELECT 1 FROM bunqueue_jobs AS job
            LEFT JOIN bunqueue_group_state AS groups
              ON groups.namespace = job.namespace AND groups.queue = job.queue
             AND groups.group_id = job.group_id
            WHERE job.namespace = ${ctx.config.namespace} AND job.queue = ${queue}
              AND job.group_id IS NOT NULL
              AND job.state IN ('waiting', 'prioritized', 'delayed')
              AND job.run_at <= ${eligibleBefore}
              AND job.tags @> ${tx.array([...tags], 'TEXT')}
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
        `
      : await tx<{ exists: boolean }[]>`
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
