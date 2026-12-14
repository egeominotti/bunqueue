import type { TransactionSQL } from 'bun';
import type { PostgresContext } from './context';

interface InactiveGroup {
  queue: string;
  group_id: string;
  deletable: boolean;
  cutoff_now: number | string | bigint;
}

interface PruneBatchResult {
  deleted: number;
  selected: number;
}

async function pruneBatch(
  tx: TransactionSQL,
  ctx: PostgresContext,
  batchSize: number
): Promise<PruneBatchResult> {
  const rows = await tx<InactiveGroup[]>`
    WITH clock AS MATERIALIZED (
      SELECT FLOOR(EXTRACT(EPOCH FROM clock_timestamp()) * 1000)::BIGINT AS now
    )
    SELECT
      groups.queue,
      groups.group_id,
      (
        groups.rate_limit IS NULL
        AND groups.rate_duration_ms IS NULL
        AND (
          groups.concurrency_limit IS NULL
          OR (groups.concurrency_expires_at IS NOT NULL AND groups.concurrency_expires_at <= clock.now)
        )
        AND groups.paused = FALSE
        AND (groups.manual_rate_limit_until IS NULL OR groups.manual_rate_limit_until <= clock.now)
        AND (
          groups.rate_window_started_at IS NULL
          OR (
            groups.rate_effective_duration_ms IS NOT NULL
            AND groups.rate_window_started_at + groups.rate_effective_duration_ms <= clock.now
          )
        )
      ) AS deletable,
      clock.now AS cutoff_now
    FROM bunqueue_group_state AS groups
    CROSS JOIN clock
    WHERE groups.namespace = ${ctx.config.namespace}
      AND NOT EXISTS (
        SELECT 1 FROM bunqueue_jobs AS job
        WHERE job.namespace = groups.namespace
          AND job.queue = groups.queue
          AND job.group_id = groups.group_id
          AND job.state IN (
            'waiting', 'prioritized', 'delayed', 'waiting-children', 'active'
          )
      )
      AND (
        groups.last_served IS NOT NULL
        OR (
          groups.rate_limit IS NULL
          AND groups.rate_duration_ms IS NULL
          AND (
            groups.concurrency_limit IS NULL
            OR (groups.concurrency_expires_at IS NOT NULL AND groups.concurrency_expires_at <= clock.now)
          )
          AND groups.paused = FALSE
          AND (groups.manual_rate_limit_until IS NULL OR groups.manual_rate_limit_until <= clock.now)
          AND (
            groups.rate_window_started_at IS NULL
            OR (
              groups.rate_effective_duration_ms IS NOT NULL
              AND groups.rate_window_started_at + groups.rate_effective_duration_ms <= clock.now
            )
          )
        )
      )
    ORDER BY groups.queue, groups.group_id
    LIMIT ${batchSize}
    FOR UPDATE OF groups SKIP LOCKED
  `;
  if (rows.length === 0) return { deleted: 0, selected: 0 };

  const now = Number(rows[0].cutoff_now);
  const resetQueues: string[] = [];
  const resetGroupIds: string[] = [];
  const deleteQueues: string[] = [];
  const deleteGroupIds: string[] = [];
  for (const row of rows) {
    if (row.deletable) {
      deleteQueues.push(row.queue);
      deleteGroupIds.push(row.group_id);
    } else {
      resetQueues.push(row.queue);
      resetGroupIds.push(row.group_id);
    }
  }

  if (resetQueues.length > 0) {
    await tx`
      UPDATE bunqueue_group_state AS groups
      SET last_served = NULL
      FROM unnest(
        ${tx.array(resetQueues, 'TEXT')},
        ${tx.array(resetGroupIds, 'TEXT')}
      ) AS target(queue, group_id)
      WHERE groups.namespace = ${ctx.config.namespace}
        AND groups.queue = target.queue
        AND groups.group_id = target.group_id
        AND NOT EXISTS (
          SELECT 1 FROM bunqueue_jobs AS job
          WHERE job.namespace = groups.namespace
            AND job.queue = groups.queue
            AND job.group_id = groups.group_id
            AND job.state IN (
              'waiting', 'prioritized', 'delayed', 'waiting-children', 'active'
            )
        )
    `;
  }

  let deletedCount = 0;
  if (deleteQueues.length > 0) {
    const deleted = await tx<{ group_id: string }[]>`
      DELETE FROM bunqueue_group_state AS groups
      USING unnest(
        ${tx.array(deleteQueues, 'TEXT')},
        ${tx.array(deleteGroupIds, 'TEXT')}
      ) AS target(queue, group_id)
      WHERE groups.namespace = ${ctx.config.namespace}
        AND groups.queue = target.queue
        AND groups.group_id = target.group_id
        AND groups.rate_limit IS NULL
        AND groups.rate_duration_ms IS NULL
        AND (
          groups.concurrency_limit IS NULL
          OR (groups.concurrency_expires_at IS NOT NULL AND groups.concurrency_expires_at <= ${now})
        )
        AND groups.paused = FALSE
        AND (groups.manual_rate_limit_until IS NULL OR groups.manual_rate_limit_until <= ${now})
        AND (
          groups.rate_window_started_at IS NULL
          OR (
            groups.rate_effective_duration_ms IS NOT NULL
            AND groups.rate_window_started_at + groups.rate_effective_duration_ms <= ${now}
          )
        )
        AND NOT EXISTS (
          SELECT 1 FROM bunqueue_jobs AS job
          WHERE job.namespace = groups.namespace
            AND job.queue = groups.queue
            AND job.group_id = groups.group_id
            AND job.state IN (
              'waiting', 'prioritized', 'delayed', 'waiting-children', 'active'
            )
        )
      RETURNING groups.group_id
    `;
    deletedCount = deleted.length;
  }
  return { deleted: deletedCount, selected: rows.length };
}

/** Reclaim bounded batches of inactive policyless group scheduler state. */
export async function prunePostgresGroupStates(
  ctx: PostgresContext,
  batchSize = 1000,
  maxBatches = 10
): Promise<number> {
  let deleted = 0;
  for (let batch = 0; batch < maxBatches; batch++) {
    const result = await ctx.sql.begin((tx) => pruneBatch(tx, ctx, batchSize));
    deleted += result.deleted;
    if (result.selected < batchSize) break;
  }
  return deleted;
}
