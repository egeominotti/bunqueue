import type { TransactionSQL } from 'bun';
import type { QueueMetricType } from '../../../domain/types/metrics';
import type { PostgresContext } from './context';

export interface PostgresMetricAddition {
  readonly queue: string;
  readonly count: number;
}

function normalizeAdditions(inputs: readonly PostgresMetricAddition[]): PostgresMetricAddition[] {
  const counts = new Map<string, number>();
  for (const input of inputs) {
    if (input.count <= 0) continue;
    counts.set(input.queue, (counts.get(input.queue) ?? 0) + input.count);
  }
  return [...counts]
    .map(([queue, count]) => ({ queue, count }))
    .sort((left, right) => left.queue.localeCompare(right.queue));
}

async function pruneMetricBuckets(
  tx: TransactionSQL,
  ctx: PostgresContext,
  queues: readonly string[],
  type: QueueMetricType,
  minute: number
): Promise<void> {
  const metricLimit = ctx.config.maxMetricDataPoints;
  await tx`
    DELETE FROM bunqueue_metric_buckets
    WHERE namespace = ${ctx.config.namespace}
      AND queue = ANY(${tx.array([...queues], 'TEXT')})
      AND metric_type = ${type}
      ${metricLimit === 0 ? tx`` : tx`AND minute < ${minute - metricLimit + 1}`}
  `;
}

async function updateTotalsWithoutBuckets(
  tx: TransactionSQL,
  ctx: PostgresContext,
  type: QueueMetricType,
  additions: readonly PostgresMetricAddition[],
  now: number
): Promise<void> {
  await tx`
    INSERT INTO bunqueue_metric_totals
      (namespace, queue, metric_type, total_count, prev_ts, prev_count)
    SELECT ${ctx.config.namespace}, batch.queue, ${type}, batch.addition, ${now},
           batch.addition
    FROM unnest(
      ${tx.array(
        additions.map(({ queue }) => queue),
        'TEXT'
      )},
      ${tx.array(
        additions.map(({ count }) => count),
        'INTEGER'
      )}
    ) AS batch(queue, addition)
    ORDER BY batch.queue
    ON CONFLICT (namespace, queue, metric_type) DO UPDATE SET
      total_count = bunqueue_metric_totals.total_count + excluded.total_count,
      prev_ts = GREATEST(bunqueue_metric_totals.prev_ts, excluded.prev_ts),
      prev_count = CASE
        WHEN excluded.prev_ts / 60000 > bunqueue_metric_totals.prev_ts / 60000
          THEN excluded.prev_count
        WHEN excluded.prev_ts / 60000 = bunqueue_metric_totals.prev_ts / 60000
          THEN bunqueue_metric_totals.prev_count + excluded.prev_count
        ELSE bunqueue_metric_totals.prev_count
      END
  `;
}

async function updateBucketsAndTotals(
  tx: TransactionSQL,
  ctx: PostgresContext,
  type: QueueMetricType,
  additions: readonly PostgresMetricAddition[],
  now: number
): Promise<void> {
  const minute = Math.floor(now / 60_000);
  await tx`
    WITH incoming AS MATERIALIZED (
      SELECT batch.queue, batch.addition
      FROM unnest(
        ${tx.array(
          additions.map(({ queue }) => queue),
          'TEXT'
        )},
        ${tx.array(
          additions.map(({ count }) => count),
          'INTEGER'
        )}
      ) AS batch(queue, addition)
      ORDER BY batch.queue
    ), buckets AS (
      INSERT INTO bunqueue_metric_buckets
        (namespace, queue, metric_type, minute, count)
      SELECT ${ctx.config.namespace}, incoming.queue, ${type}, ${minute}, incoming.addition
      FROM incoming
      ORDER BY incoming.queue
      ON CONFLICT (namespace, queue, metric_type, minute)
      DO UPDATE SET count = bunqueue_metric_buckets.count + excluded.count
      RETURNING queue, count
    )
    INSERT INTO bunqueue_metric_totals
      (namespace, queue, metric_type, total_count, prev_ts, prev_count)
    SELECT ${ctx.config.namespace}, incoming.queue, ${type}, incoming.addition, ${now},
           buckets.count
    FROM incoming
    JOIN buckets USING (queue)
    ORDER BY incoming.queue
    ON CONFLICT (namespace, queue, metric_type) DO UPDATE SET
      total_count = bunqueue_metric_totals.total_count + excluded.total_count,
      prev_ts = GREATEST(bunqueue_metric_totals.prev_ts, excluded.prev_ts),
      prev_count = CASE
        WHEN excluded.prev_ts / 60000 >= bunqueue_metric_totals.prev_ts / 60000
          THEN excluded.prev_count
        ELSE bunqueue_metric_totals.prev_count
      END
  `;
}

const MAX_PRUNE_CACHE_ENTRIES = 10_000;
const pruneCacheByContext = new WeakMap<PostgresContext, Map<string, number>>();
const pendingPrunesByTx = new WeakMap<TransactionSQL, Array<{ key: string; minute: number }>>();

function contextPruneCache(ctx: PostgresContext): Map<string, number> {
  let cache = pruneCacheByContext.get(ctx);
  if (!cache) {
    cache = new Map<string, number>();
    pruneCacheByContext.set(ctx, cache);
  }
  return cache;
}

/** Track metric prune cache marks on `tx` so they apply only after PostgreSQL commits. */
export function beginMetricPruneTracking(tx: TransactionSQL): void {
  pendingPrunesByTx.set(tx, []);
}

/** Flush metric prune cache marks for a committed transaction. */
export function commitMetricPruneTracking(ctx: PostgresContext, tx: TransactionSQL): void {
  const pending = pendingPrunesByTx.get(tx);
  pendingPrunesByTx.delete(tx);
  if (!pending || pending.length === 0) return;
  const cache = contextPruneCache(ctx);
  if (cache.size + pending.length > MAX_PRUNE_CACHE_ENTRIES) cache.clear();
  for (const entry of pending) cache.set(entry.key, entry.minute);
}

/** Discard uncommitted metric prune marks after transaction rollback. */
export function discardMetricPruneTracking(tx: TransactionSQL): void {
  pendingPrunesByTx.delete(tx);
}

function bucketPruneKey(
  namespace: string,
  queue: string,
  type: QueueMetricType,
  limit: number
): string {
  return `${namespace}\0${queue}\0${type}\0${limit}`;
}

function queuesNeedingBucketPrune(
  ctx: PostgresContext,
  queues: readonly string[],
  type: QueueMetricType,
  limit: number,
  minute: number
): string[] {
  if (limit === 0) return [...queues];
  const cache = contextPruneCache(ctx);
  return queues.filter((queue) => {
    const key = bucketPruneKey(ctx.config.namespace, queue, type, limit);
    return cache.get(key) !== minute;
  });
}

function recordBucketsPruned(
  tx: TransactionSQL,
  ctx: PostgresContext,
  queues: readonly string[],
  type: QueueMetricType,
  limit: number,
  minute: number
): void {
  if (limit === 0 || queues.length === 0) return;
  const pending = pendingPrunesByTx.get(tx);
  if (pending) {
    for (const queue of queues) {
      pending.push({ key: bucketPruneKey(ctx.config.namespace, queue, type, limit), minute });
    }
    return;
  }
  const cache = contextPruneCache(ctx);
  if (cache.size + queues.length > MAX_PRUNE_CACHE_ENTRIES) cache.clear();
  for (const queue of queues) {
    cache.set(bucketPruneKey(ctx.config.namespace, queue, type, limit), minute);
  }
}

/** Update exact durable metrics while minimizing time spent holding shared hot rows. */
export async function recordPostgresMetricAdditions(
  tx: TransactionSQL,
  ctx: PostgresContext,
  type: QueueMetricType,
  inputs: readonly PostgresMetricAddition[],
  now: number
): Promise<void> {
  const additions = normalizeAdditions(inputs);
  if (additions.length === 0) return;
  const minute = Math.floor(now / 60_000);
  const limit = ctx.config.maxMetricDataPoints;
  const queuesToPrune = queuesNeedingBucketPrune(
    ctx,
    additions.map(({ queue }) => queue),
    type,
    limit,
    minute
  );
  if (queuesToPrune.length > 0) {
    await pruneMetricBuckets(tx, ctx, queuesToPrune, type, minute);
  }
  if (limit === 0) {
    await updateTotalsWithoutBuckets(tx, ctx, type, additions, now);
    return;
  }
  await updateBucketsAndTotals(tx, ctx, type, additions, now);
  recordBucketsPruned(tx, ctx, queuesToPrune, type, limit, minute);
}
