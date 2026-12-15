import type { TransactionSQL } from 'bun';
import type { Job } from '../../../domain/types/job';
import { postgresAdvisoryLockName } from './advisoryLocks';
import { finalizePostgresJobEventsAfterInsert, recordPostgresJobEvents } from './batchEvents';
import { numeric } from './codec';
import type { PostgresContext } from './context';
import {
  recordPostgresEventPruneWatermarks,
  summarizePostgresPrunedEvents,
} from './eventPruneWatermarks';
import { pruneExcessPostgresQueueEventsLocked } from './eventRetention';
import {
  markPostgresMetricBucketsPruned,
  preparePostgresMetricAdditions,
  recordPostgresMetricAdditions,
} from './metricWrites';
import { POSTGRES_EVENT_CHANNEL } from './schema';

export interface CompletionEventInput {
  readonly job: Job;
  readonly result: unknown;
  readonly removed: boolean;
}

export async function recordPostgresCompletionMetrics(
  tx: TransactionSQL,
  ctx: PostgresContext,
  inputs: readonly CompletionEventInput[],
  now: number
): Promise<void> {
  const counts = new Map<string, number>();
  for (const input of inputs) counts.set(input.job.queue, (counts.get(input.job.queue) ?? 0) + 1);
  await recordPostgresMetricAdditions(
    tx,
    ctx,
    'completed',
    [...counts].map(([queue, count]) => ({ queue, count })),
    now
  );
}

/**
 * Statement 3 of completion (strictly AFTER `INSERT INTO bunqueue_events` has completed):
 * combines inline event retention + folded `pg_notify` + `bunqueue_metric_pending` staging
 * into 1 SQL round-trip while preserving COMMIT-time trigger order (`event-commit` before
 * `metric_totals`/`metric_buckets`).
 */
export async function finalizePostgresCompletionEventsAndMetrics(
  tx: TransactionSQL,
  ctx: PostgresContext,
  inputs: readonly CompletionEventInput[],
  eventIds: number[],
  now: number,
  singleEventIdField = false
): Promise<void> {
  if (inputs.length === 0 || eventIds.length === 0) return;
  const counts = new Map<string, number>();
  for (const input of inputs) counts.set(input.job.queue, (counts.get(input.job.queue) ?? 0) + 1);
  const queues = [...counts.keys()];
  if (queues.length > 1) {
    await finalizePostgresJobEventsAfterInsert(tx, ctx, queues, eventIds);
    await recordPostgresCompletionMetrics(tx, ctx, inputs, now);
    return;
  }

  const queue = queues[0];
  let startId = eventIds[0];
  let endId = startId;
  for (let i = 1; i < eventIds.length; i++) {
    if (eventIds[i] < startId) startId = eventIds[i];
    if (eventIds[i] > endId) endId = eventIds[i];
  }
  const basePayload = {
    namespace: ctx.config.namespace,
    queue,
    brokerId: ctx.config.brokerId,
    ...(singleEventIdField && { eventId: endId }),
    eventStartId: startId,
    eventEndId: endId,
    ...(singleEventIdField && { invalidateQueue: false }),
  };
  const payloadBelowCap = JSON.stringify(basePayload);
  const payloadContended = JSON.stringify({ ...basePayload, retentionRequested: true });
  const prepared = preparePostgresMetricAdditions(
    ctx,
    'completed',
    [{ queue, count: counts.get(queue)! }],
    now
  );
  const lockName = postgresAdvisoryLockName('event-retention', ctx.config.namespace, queue);
  const maxLength = ctx.config.maxQueueEvents;
  const additions = prepared?.additions ?? [];
  const metricMinute = prepared?.minute ?? 0;
  const metricWithBuckets = prepared?.withBuckets ?? false;

  const [status] = await tx<
    Array<{
      acquired: boolean;
      retained_count: number | string | bigint | null;
      notified: boolean;
    }>
  >`
    WITH staged_metrics AS (
      INSERT INTO bunqueue_metric_pending
        (namespace, queue, metric_type, minute, occurred_at, delta_count, with_buckets, prune_before)
      SELECT ${ctx.config.namespace}, batch.queue, 'completed', ${metricMinute}, ${now},
             batch.addition, ${metricWithBuckets}, batch.prune_before
      FROM unnest(
        ${tx.array(
          additions.map(({ queue: q }) => q),
          'TEXT'
        )},
        ${tx.array(
          additions.map(({ count }) => count),
          'INTEGER'
        )},
        ${tx.array(
          additions.map(({ queue: q }) => prepared?.pruneBefore.get(q) ?? null),
          'BIGINT'
        )}
      ) AS batch(queue, addition, prune_before)
      ORDER BY batch.queue
      ON CONFLICT (namespace, transaction_id, queue, metric_type, minute) DO UPDATE SET
        delta_count = bunqueue_metric_pending.delta_count + excluded.delta_count,
        occurred_at = GREATEST(bunqueue_metric_pending.occurred_at, excluded.occurred_at),
        with_buckets = bunqueue_metric_pending.with_buckets OR excluded.with_buckets,
        prune_before = GREATEST(bunqueue_metric_pending.prune_before, excluded.prune_before)
    ), lock_attempt AS MATERIALIZED (
      SELECT pg_try_advisory_xact_lock(hashtextextended(${lockName}, 0)) AS acquired
    ), candidates AS MATERIALIZED (
      SELECT delta.transaction_id
      FROM bunqueue_event_retention_deltas AS delta
      JOIN lock_attempt ON lock_attempt.acquired
      WHERE delta.namespace = ${ctx.config.namespace} AND delta.queue = ${queue}
      ORDER BY delta.transaction_id
      FOR UPDATE OF delta SKIP LOCKED
    ), consumed AS (
      DELETE FROM bunqueue_event_retention_deltas AS delta
      USING candidates
      WHERE delta.namespace = ${ctx.config.namespace} AND delta.queue = ${queue}
        AND delta.transaction_id = candidates.transaction_id
      RETURNING delta.delta_count, delta.last_event_id
    ), aggregate AS (
      SELECT
        COALESCE(SUM(delta_count), 0)::BIGINT AS delta_count,
        COALESCE(MAX(last_event_id), 0)::BIGINT AS last_event_id
      FROM consumed
    ), upserted AS (
      INSERT INTO bunqueue_event_retention_state
        (namespace, queue, retained_count, last_event_id)
      SELECT
        ${ctx.config.namespace},
        ${queue},
        GREATEST(0, aggregate.delta_count),
        aggregate.last_event_id
      FROM lock_attempt
      CROSS JOIN aggregate
      WHERE lock_attempt.acquired
      ON CONFLICT (namespace, queue) DO UPDATE SET
        retained_count = GREATEST(
          0,
          bunqueue_event_retention_state.retained_count + (SELECT delta_count FROM aggregate)
        ),
        last_event_id = GREATEST(
          bunqueue_event_retention_state.last_event_id,
          EXCLUDED.last_event_id
        )
      RETURNING retained_count
    ), maybe_notify AS MATERIALIZED (
      SELECT pg_notify(
        ${POSTGRES_EVENT_CHANNEL},
        CASE
          WHEN NOT lock_attempt.acquired THEN ${payloadContended}
          ELSE ${payloadBelowCap}
        END
      )
      FROM lock_attempt
      LEFT JOIN upserted ON TRUE
      WHERE NOT lock_attempt.acquired OR COALESCE(upserted.retained_count, 0) <= ${maxLength}
    )
    SELECT
      lock_attempt.acquired,
      upserted.retained_count,
      EXISTS (SELECT 1 FROM maybe_notify) AS notified
    FROM lock_attempt
    LEFT JOIN upserted ON TRUE
  `;
  if (prepared) markPostgresMetricBucketsPruned(tx, ctx, prepared);
  if (status?.notified) return;

  const excess = status?.acquired
    ? Math.max(0, (numeric(status.retained_count ?? null) ?? 0) - maxLength)
    : 0;
  const pruned =
    status?.acquired && excess > 0
      ? await pruneExcessPostgresQueueEventsLocked(tx, ctx, queue, excess)
      : [];
  const prune = summarizePostgresPrunedEvents(pruned);
  const hasWatermark = Boolean(status?.acquired) && prune.prunedThrough > 0;
  if (hasWatermark) {
    await recordPostgresEventPruneWatermarks(tx, ctx, [{ queue, sourceEventId: endId, ...prune }]);
  }
  await tx.notify(
    POSTGRES_EVENT_CHANNEL,
    JSON.stringify({
      ...basePayload,
      ...(hasWatermark && {
        prunedThrough: prune.prunedThrough,
        ...(!singleEventIdField && { scanPruneWatermarks: true }),
      }),
      ...(!status?.acquired && { retentionRequested: true }),
    })
  );
}

/** Persist one completion event per job while amortizing queue-level bookkeeping. */
export async function recordPostgresCompletionEvents(
  tx: TransactionSQL,
  ctx: PostgresContext,
  inputs: readonly CompletionEventInput[],
  now: number,
  deferMetrics = false
): Promise<number[]> {
  if (inputs.length === 0) return [];
  const eventIds = await recordPostgresJobEvents(
    tx,
    ctx,
    inputs.map((input) => ({
      job: input.job,
      type: 'completed',
      state: 'completed',
      result: input.result,
      removed: input.removed,
    })),
    now
  );
  if (!deferMetrics) await recordPostgresCompletionMetrics(tx, ctx, inputs, now);
  return eventIds;
}
