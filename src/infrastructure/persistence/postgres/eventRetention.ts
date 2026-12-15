import type { TransactionSQL } from 'bun';
import { postgresAdvisoryLockName } from './advisoryLocks';
import { numeric } from './codec';
import type { PostgresContext } from './context';

export interface PostgresPrunedEventRow {
  readonly id: number | string | bigint;
  readonly commit_seq: number | string | bigint | null;
}

export interface PostgresInlineEventNotify {
  readonly channel: string;
  readonly payloadIfBelowCap: string;
  readonly payloadIfContended: string;
}

async function synchronizedRetainedEventCount(
  tx: TransactionSQL,
  ctx: PostgresContext,
  queue: string,
  onProgress?: () => void
): Promise<number> {
  const [row] = await tx<Array<{ retained_count: number | string | bigint }>>`
    WITH candidates AS MATERIALIZED (
      SELECT delta.transaction_id
      FROM bunqueue_event_retention_deltas AS delta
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
    )
    INSERT INTO bunqueue_event_retention_state
      (namespace, queue, retained_count, last_event_id)
    SELECT
      ${ctx.config.namespace},
      ${queue},
      GREATEST(0, aggregate.delta_count),
      aggregate.last_event_id
    FROM aggregate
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
  `;
  onProgress?.();
  return numeric(row?.retained_count ?? null) ?? 0;
}

/**
 * Single-round-trip inline retention attempt: acquires the non-blocking retention
 * lock and reconciles retained_count in one SQL statement, only deleting when over cap.
 */
export async function tryPrunePostgresQueueEventsInline(
  tx: TransactionSQL,
  ctx: PostgresContext,
  queue: string,
  maxLength: number,
  inlineNotify?: PostgresInlineEventNotify
): Promise<{ acquired: boolean; pruned: PostgresPrunedEventRow[]; notified: boolean }> {
  const lockName = postgresAdvisoryLockName('event-retention', ctx.config.namespace, queue);
  const wantNotify = Boolean(inlineNotify);
  const channel = inlineNotify?.channel ?? '';
  const payloadBelowCap = inlineNotify?.payloadIfBelowCap ?? '';
  const payloadContended = inlineNotify?.payloadIfContended ?? '';
  const [status] = await tx<
    Array<{
      acquired: boolean;
      retained_count: number | string | bigint | null;
      notified: boolean;
    }>
  >`
    WITH lock_attempt AS MATERIALIZED (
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
        ${channel},
        CASE
          WHEN NOT lock_attempt.acquired THEN ${payloadContended}
          ELSE ${payloadBelowCap}
        END
      )
      FROM lock_attempt
      LEFT JOIN upserted ON TRUE
      WHERE ${wantNotify}
        AND (NOT lock_attempt.acquired OR COALESCE(upserted.retained_count, 0) <= ${maxLength})
    )
    SELECT
      lock_attempt.acquired,
      upserted.retained_count,
      EXISTS (SELECT 1 FROM maybe_notify) AS notified
    FROM lock_attempt
    LEFT JOIN upserted ON TRUE
  `;
  if (!status?.acquired)
    return { acquired: false, pruned: [], notified: Boolean(status?.notified) };
  const excess = Math.max(0, (numeric(status.retained_count ?? null) ?? 0) - maxLength);
  if (excess === 0) return { acquired: true, pruned: [], notified: Boolean(status?.notified) };
  const removed = await deleteExcessQueueEvents(tx, ctx, queue, excess);
  await synchronizedRetainedEventCount(tx, ctx, queue);
  return { acquired: true, pruned: removed, notified: false };
}

/** Delete excess queue events and resynchronize retained count under held retention lock. */
export async function pruneExcessPostgresQueueEventsLocked(
  tx: TransactionSQL,
  ctx: PostgresContext,
  queue: string,
  excess: number
): Promise<PostgresPrunedEventRow[]> {
  if (excess <= 0) return [];
  const removed = await deleteExcessQueueEvents(tx, ctx, queue, excess);
  await synchronizedRetainedEventCount(tx, ctx, queue);
  return removed;
}

async function deleteExcessQueueEvents(
  tx: TransactionSQL,
  ctx: PostgresContext,
  queue: string,
  excess: number
): Promise<PostgresPrunedEventRow[]> {
  return await tx<PostgresPrunedEventRow[]>`
    WITH candidates AS MATERIALIZED (
      SELECT event.id
      FROM bunqueue_events AS event
      WHERE event.namespace = ${ctx.config.namespace} AND event.queue = ${queue}
      ORDER BY event.id
      LIMIT ${excess}
      FOR UPDATE OF event
    ), removed AS (
      DELETE FROM bunqueue_events AS event
      USING candidates
      WHERE event.id = candidates.id
      RETURNING event.id, event.namespace, event.transaction_id
    )
    SELECT removed.id, journal.commit_seq
    FROM removed
    LEFT JOIN bunqueue_event_commits AS journal
      ON journal.namespace = removed.namespace
     AND journal.transaction_id = removed.transaction_id
    ORDER BY removed.id
  `;
}

/** Serialize one autonomous queue-retention sweep without joining job lock domains. */
export async function lockPostgresEventRetention(
  tx: TransactionSQL,
  ctx: PostgresContext,
  queue: string
): Promise<void> {
  const lockName = postgresAdvisoryLockName('event-retention', ctx.config.namespace, queue);
  await tx`
    SELECT pg_advisory_xact_lock(hashtextextended(${lockName}, 0))
  `;
}

/** Never wait for a late inline retention lock after job locks are already held. */
export async function tryLockPostgresEventRetention(
  tx: TransactionSQL,
  ctx: PostgresContext,
  queue: string
): Promise<boolean> {
  const lockName = postgresAdvisoryLockName('event-retention', ctx.config.namespace, queue);
  const [row] = await tx<{ acquired: boolean }[]>`
    SELECT pg_try_advisory_xact_lock(hashtextextended(${lockName}, 0)) AS acquired
  `;
  return row.acquired;
}

/**
 * Retain the newest queue events while locking overlapping prune candidates in
 * one deterministic order. The materialized lock step prevents concurrent
 * brokers from deleting the same physical tuples in conflicting scan orders.
 */
export async function prunePostgresQueueEvents(
  tx: TransactionSQL,
  ctx: PostgresContext,
  queue: string,
  maxLength: number,
  onProgress?: () => void
): Promise<PostgresPrunedEventRow[]> {
  const retainedCount = await synchronizedRetainedEventCount(tx, ctx, queue, onProgress);
  const excess = Math.max(0, retainedCount - maxLength);
  if (excess === 0) return [];
  const removed = await deleteExcessQueueEvents(tx, ctx, queue, excess);
  onProgress?.();
  await synchronizedRetainedEventCount(tx, ctx, queue, onProgress);
  return removed;
}

/** Remove a queue's old outbox history in the same tuple order used by retention. */
export async function deletePostgresQueueEventHistory(
  tx: TransactionSQL,
  ctx: PostgresContext,
  queue: string
): Promise<number> {
  const removed = await tx<{ id: number | string | bigint }[]>`
    WITH candidates AS MATERIALIZED (
      SELECT event.id
      FROM bunqueue_events AS event
      WHERE event.namespace = ${ctx.config.namespace}
        AND (
          event.queue = ${queue}
          OR (
            event.event_type = 'queue-batch-overflow'
            AND event.job_id = ${`__queue__:${queue}`}
          )
        )
      ORDER BY event.id
      FOR UPDATE OF event
    )
    DELETE FROM bunqueue_events AS event
    USING candidates
    WHERE event.id = candidates.id
    RETURNING event.id
  `;
  await tx`
    DELETE FROM bunqueue_event_retention_state
    WHERE namespace = ${ctx.config.namespace} AND queue = ${queue}
  `;
  await tx`
    DELETE FROM bunqueue_event_retention_deltas
    WHERE namespace = ${ctx.config.namespace} AND queue = ${queue}
  `;
  return removed.length;
}
