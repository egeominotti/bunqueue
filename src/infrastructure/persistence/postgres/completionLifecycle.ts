import type { TransactionSQL } from 'bun';
import { jobId, type JobId } from '../../../domain/types/job';
import { postgresAdvisoryLockName } from './advisoryLocks';
import { recordPostgresEvent, type PostgresContext } from './context';
import { lockPostgresDependencyCompletions } from './dependencyPromotion';

const LIVE_CONSUMER_STATES = [
  'waiting',
  'prioritized',
  'delayed',
  'waiting-children',
  'active',
] as const;
const COMPLETION_PRUNE_BATCH_SIZE = 1000;

function uniqueIds(ids: readonly JobId[]): string[] {
  return [...new Set(ids.map(String))].sort();
}

/** Reject retirement while any non-terminal consumer still owns the old generation. */
export async function assertNoLivePostgresCompletionConsumers(
  tx: TransactionSQL,
  ctx: PostgresContext,
  ids: readonly JobId[],
  deletingConsumerIds: readonly JobId[] = []
): Promise<void> {
  const candidates = uniqueIds(ids);
  if (candidates.length === 0) return;
  const deleting = uniqueIds(deletingConsumerIds);
  const rows = await tx<{ dependency_id: string }[]>`
    SELECT dependency.dependency_id
    FROM bunqueue_dependencies AS dependency
    JOIN bunqueue_jobs AS consumer
      ON consumer.namespace = dependency.namespace AND consumer.id = dependency.job_id
    WHERE dependency.namespace = ${ctx.config.namespace}
      AND dependency.dependency_id = ANY(${tx.array(candidates, 'TEXT')})
      AND consumer.state = ANY(${tx.array([...LIVE_CONSUMER_STATES], 'TEXT')})
      AND (
        ${deleting.length} = 0
        OR consumer.id <> ALL(${tx.array(deleting, 'TEXT')})
      )
    ORDER BY dependency.dependency_id, consumer.id
    LIMIT 1
  `;
  if (rows[0]) {
    throw new Error(`Custom ID ${rows[0].dependency_id} still has unresolved dependency consumers`);
  }
}

/** Remove completion evidence for IDs that are about to start a new generation. */
export async function retirePostgresCompletionGenerations(
  tx: TransactionSQL,
  ctx: PostgresContext,
  ids: readonly JobId[],
  deletingConsumerIds: readonly JobId[] = []
): Promise<string[]> {
  const candidates = uniqueIds(ids);
  if (candidates.length === 0) return [];
  const existing = await tx<{ job_id: string }[]>`
    SELECT job_id FROM bunqueue_completions
    WHERE namespace = ${ctx.config.namespace}
      AND job_id = ANY(${tx.array(candidates, 'TEXT')})
    ORDER BY job_id
  `;
  if (existing.length === 0) return [];
  await assertNoLivePostgresCompletionConsumers(
    tx,
    ctx,
    existing.map((row) => jobId(row.job_id)),
    deletingConsumerIds
  );
  const rows = await tx<{ job_id: string }[]>`
    DELETE FROM bunqueue_completions
    WHERE namespace = ${ctx.config.namespace}
      AND job_id = ANY(${tx.array(
        existing.map((row) => row.job_id),
        'TEXT'
      )})
    RETURNING job_id
  `;
  return rows.map((row) => row.job_id);
}

interface CompletionPruneBatch {
  readonly selected: number;
  readonly removed: number;
}

async function prunePostgresCompletionTombstoneBatch(
  ctx: PostgresContext
): Promise<CompletionPruneBatch> {
  const lockName = postgresAdvisoryLockName('completion-retention', ctx.config.namespace);
  return await ctx.sql.begin(async (tx) => {
    await tx`
      SELECT pg_advisory_xact_lock(hashtextextended(${lockName}, 0))
    `;
    // A namespace the statistics do not cover yet (new, or grown since the last ANALYZE) is
    // estimated at about one row, and a nested-loop plan then rescans the namespace once per
    // completion and per dependency while the retention lock is held (cubic work). This scan
    // reads the whole namespace anyway, so only this statement is planned without nested
    // loops: hash or merge anti-joins stay linear, and match the plan chosen with good statistics.
    await tx`SET LOCAL enable_nestloop = off`;
    const candidates = await tx<{ job_id: string }[]>`
      SELECT completion.job_id
      FROM bunqueue_completions AS completion
      WHERE completion.namespace = ${ctx.config.namespace}
        AND NOT EXISTS (
          SELECT 1 FROM bunqueue_jobs AS retained
          WHERE retained.namespace = completion.namespace
            AND retained.id = completion.job_id
        )
        AND NOT EXISTS (
          SELECT 1
          FROM bunqueue_dependencies AS dependency
          JOIN bunqueue_jobs AS consumer
            ON consumer.namespace = dependency.namespace AND consumer.id = dependency.job_id
          WHERE dependency.namespace = completion.namespace
            AND dependency.dependency_id = completion.job_id
            AND consumer.state = ANY(${tx.array([...LIVE_CONSUMER_STATES], 'TEXT')})
      )
      ORDER BY completion.completed_at DESC, completion.job_id DESC
      OFFSET ${ctx.config.maxCompletedJobs}
      LIMIT ${COMPLETION_PRUNE_BATCH_SIZE}
    `;
    const ids = candidates.map((row) => jobId(row.job_id));
    if (ids.length === 0) return { selected: 0, removed: 0 };
    await tx`SET LOCAL enable_nestloop TO DEFAULT`;
    await lockPostgresDependencyCompletions(tx, ctx, ids);
    // The same conditions, re-checked for at most one batch of IDs. Written as joins they can
    // get the same cubic plan; OFFSET 0 keeps each check a per-row subplan instead, so every
    // probe uses its whole key (primary key or dependency index) whatever the estimate.
    const removed = await tx<{ job_id: string; queue: string; now: number | string | bigint }[]>`
      DELETE FROM bunqueue_completions AS completion
      WHERE completion.namespace = ${ctx.config.namespace}
        AND completion.job_id = ANY(${tx.array(ids.map(String), 'TEXT')})
        AND NOT EXISTS (
          SELECT 1 FROM bunqueue_jobs AS retained
          WHERE retained.namespace = completion.namespace
            AND retained.id = completion.job_id
          OFFSET 0
        )
        AND NOT EXISTS (
          SELECT 1
          FROM bunqueue_dependencies AS dependency
          WHERE dependency.namespace = completion.namespace
            AND dependency.dependency_id = completion.job_id
            AND EXISTS (
              SELECT 1 FROM bunqueue_jobs AS consumer
              WHERE consumer.namespace = dependency.namespace
                AND consumer.id = dependency.job_id
                AND consumer.state = ANY(${tx.array([...LIVE_CONSUMER_STATES], 'TEXT')})
              OFFSET 0
            )
          OFFSET 0
        )
      RETURNING
        completion.job_id,
        completion.queue,
        floor(extract(epoch from statement_timestamp()) * 1000)::bigint AS now
    `;
    if (removed.length === 0) return { selected: ids.length, removed: 0 };
    const now = Number(removed[0].now);
    const removedByQueue = new Map<string, JobId[]>();
    for (const row of removed) {
      const list = removedByQueue.get(row.queue);
      if (list) list.push(jobId(row.job_id));
      else removedByQueue.set(row.queue, [jobId(row.job_id)]);
    }
    for (const queue of [...removedByQueue.keys()].sort()) {
      const prunedJobIds = removedByQueue.get(queue)!.sort();
      await recordPostgresEvent(tx, ctx, {
        queue,
        type: 'completions-pruned',
        jobId: jobId(`__queue__:${queue}`),
        occurredAt: now,
        prunedJobIds,
      });
    }
    return { selected: ids.length, removed: removed.length };
  });
}

async function hasCompletionRetentionOverflow(ctx: PostgresContext): Promise<boolean> {
  const rows = await ctx.sql<{ present: number }[]>`
    SELECT 1 AS present
    FROM bunqueue_completions
    WHERE namespace = ${ctx.config.namespace}
    ORDER BY completed_at DESC, job_id DESC
    OFFSET ${ctx.config.maxCompletedJobs}
    LIMIT 1
  `;
  return rows.length > 0;
}

/** Bound unreferenced removeOnComplete tombstones without pruning live dependency evidence. */
export async function prunePostgresCompletionTombstones(ctx: PostgresContext): Promise<number> {
  if (!(await hasCompletionRetentionOverflow(ctx))) return 0;
  let removed = 0;
  while (true) {
    const batch = await prunePostgresCompletionTombstoneBatch(ctx);
    removed += batch.removed;
    if (batch.selected < COMPLETION_PRUNE_BATCH_SIZE || batch.removed === 0) return removed;
  }
}
