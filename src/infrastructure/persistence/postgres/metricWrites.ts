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
    if (!Number.isFinite(input.count)) continue;
    const count = Math.floor(input.count);
    if (count <= 0) continue;
    counts.set(input.queue, (counts.get(input.queue) ?? 0) + count);
  }
  return [...counts]
    .map(([queue, count]) => ({ queue, count }))
    .sort((left, right) => left.queue.localeCompare(right.queue));
}

async function stageMetricAdditions(
  tx: TransactionSQL,
  ctx: PostgresContext,
  type: QueueMetricType,
  additions: readonly PostgresMetricAddition[],
  now: number,
  minute: number,
  withBuckets: boolean,
  pruneBefore: ReadonlyMap<string, number | null>
): Promise<void> {
  await tx`
    INSERT INTO bunqueue_metric_pending
      (namespace, queue, metric_type, minute, occurred_at, delta_count, with_buckets, prune_before)
    SELECT ${ctx.config.namespace}, batch.queue, ${type}, ${minute}, ${now},
           batch.addition, ${withBuckets}, batch.prune_before
    FROM unnest(
      ${tx.array(
        additions.map(({ queue }) => queue),
        'TEXT'
      )},
      ${tx.array(
        additions.map(({ count }) => count),
        'INTEGER'
      )},
      ${tx.array(
        additions.map(({ queue }) => pruneBefore.get(queue) ?? null),
        'BIGINT'
      )}
    ) AS batch(queue, addition, prune_before)
    ORDER BY batch.queue
    ON CONFLICT (namespace, transaction_id, queue, metric_type, minute) DO UPDATE SET
      delta_count = bunqueue_metric_pending.delta_count + excluded.delta_count,
      occurred_at = GREATEST(bunqueue_metric_pending.occurred_at, excluded.occurred_at),
      with_buckets = bunqueue_metric_pending.with_buckets OR excluded.with_buckets,
      prune_before = GREATEST(bunqueue_metric_pending.prune_before, excluded.prune_before)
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
  if (limit === 0) return [];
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

export interface PreparedPostgresMetricAdditions {
  readonly type: QueueMetricType;
  readonly additions: readonly PostgresMetricAddition[];
  readonly now: number;
  readonly minute: number;
  readonly limit: number;
  readonly withBuckets: boolean;
  readonly queuesToPrune: readonly string[];
  readonly pruneBefore: ReadonlyMap<string, number | null>;
}

/** Prepare normalized metric additions and bucket prune cutoffs without executing SQL yet. */
export function preparePostgresMetricAdditions(
  ctx: PostgresContext,
  type: QueueMetricType,
  inputs: readonly PostgresMetricAddition[],
  now: number
): PreparedPostgresMetricAdditions | null {
  const additions = normalizeAdditions(inputs);
  if (additions.length === 0) return null;
  const minute = Math.floor(now / 60_000);
  const limit = ctx.config.maxMetricDataPoints;
  const queuesToPrune = queuesNeedingBucketPrune(
    ctx,
    additions.map(({ queue }) => queue),
    type,
    limit,
    minute
  );
  const pruneBefore = new Map<string, number | null>();
  if (limit > 0 && queuesToPrune.length > 0) {
    const cutoff = minute - limit + 1;
    for (const queue of queuesToPrune) pruneBefore.set(queue, cutoff);
  }
  return {
    type,
    additions,
    now,
    minute,
    limit,
    withBuckets: limit > 0,
    queuesToPrune,
    pruneBefore,
  };
}

/** Record bucket-prune cache marks after staging metric additions in `tx`. */
export function markPostgresMetricBucketsPruned(
  tx: TransactionSQL,
  ctx: PostgresContext,
  prepared: PreparedPostgresMetricAdditions
): void {
  recordBucketsPruned(
    tx,
    ctx,
    prepared.queuesToPrune,
    prepared.type,
    prepared.limit,
    prepared.minute
  );
}

/** Stage exact durable metrics and deferred expired-bucket pruning for COMMIT application. */
export async function recordPostgresMetricAdditions(
  tx: TransactionSQL,
  ctx: PostgresContext,
  type: QueueMetricType,
  inputs: readonly PostgresMetricAddition[],
  now: number
): Promise<void> {
  const prepared = preparePostgresMetricAdditions(ctx, type, inputs, now);
  if (!prepared) return;
  await stageMetricAdditions(
    tx,
    ctx,
    prepared.type,
    prepared.additions,
    prepared.now,
    prepared.minute,
    prepared.withBuckets,
    prepared.pruneBefore
  );
  markPostgresMetricBucketsPruned(tx, ctx, prepared);
}
