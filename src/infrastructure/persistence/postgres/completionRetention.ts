import type { TransactionSQL } from 'bun';
import { postgresAdvisoryLockName } from './advisoryLocks';
import { numeric } from './codec';
import type { PostgresContext } from './context';

export interface CompletionRetentionProbe {
  readonly overflow: boolean;
  readonly hasDeltas: boolean;
}

/**
 * Lockless O(1) completion retention check reading state + per-tx deltas.
 * Never scans `bunqueue_completions` with OFFSET.
 */
export async function probePostgresCompletionRetention(
  ctx: PostgresContext
): Promise<CompletionRetentionProbe> {
  const [row] = await ctx.sql<
    Array<{
      overflow: boolean;
      has_deltas: boolean;
    }>
  >`
    SELECT
      (
        COALESCE(
          (
            SELECT total_count
            FROM bunqueue_completion_retention_state
            WHERE namespace = ${ctx.config.namespace}
          ),
          0
        )
        + COALESCE(
          (
            SELECT SUM(delta_count)
            FROM bunqueue_completion_retention_deltas
            WHERE namespace = ${ctx.config.namespace}
          ),
          0
        )
      ) > ${ctx.config.maxCompletedJobs} AS overflow,
      EXISTS (
        SELECT 1
        FROM bunqueue_completion_retention_deltas
        WHERE namespace = ${ctx.config.namespace}
      ) AS has_deltas
  `;
  return {
    overflow: Boolean(row?.overflow),
    hasDeltas: Boolean(row?.has_deltas),
  };
}

/**
 * Drain committed per-transaction deltas into `bunqueue_completion_retention_state`
 * while the caller holds the namespace `completion-retention` advisory lock.
 */
export async function drainPostgresCompletionRetentionDeltas(
  tx: TransactionSQL,
  ctx: PostgresContext
): Promise<number> {
  const [row] = await tx<Array<{ total_count: number | string | bigint }>>`
    WITH candidates AS MATERIALIZED (
      SELECT delta.transaction_id
      FROM bunqueue_completion_retention_deltas AS delta
      WHERE delta.namespace = ${ctx.config.namespace}
      ORDER BY delta.transaction_id
      FOR UPDATE OF delta SKIP LOCKED
    ), consumed AS (
      DELETE FROM bunqueue_completion_retention_deltas AS delta
      USING candidates
      WHERE delta.namespace = ${ctx.config.namespace}
        AND delta.transaction_id = candidates.transaction_id
      RETURNING delta.delta_count
    ), aggregate AS (
      SELECT COALESCE(SUM(delta_count), 0)::BIGINT AS delta_count
      FROM consumed
    )
    INSERT INTO bunqueue_completion_retention_state (namespace, total_count)
    SELECT ${ctx.config.namespace}, GREATEST(0, aggregate.delta_count)
    FROM aggregate
    ON CONFLICT (namespace) DO UPDATE SET
      total_count = GREATEST(
        0,
        bunqueue_completion_retention_state.total_count + (SELECT delta_count FROM aggregate)
      )
    RETURNING total_count
  `;
  return numeric(row?.total_count ?? null) ?? 0;
}

/**
 * Single-RTT non-blocking autocommit compaction of completion retention deltas
 * when total completions are under cap so deltas never accumulate unboundedly.
 */
export async function tryCompactPostgresCompletionRetentionDeltas(
  ctx: PostgresContext
): Promise<boolean> {
  const lockName = postgresAdvisoryLockName('completion-retention', ctx.config.namespace);
  const [row] = await ctx.sql<Array<{ acquired: boolean }>>`
    WITH lock_attempt AS MATERIALIZED (
      SELECT pg_try_advisory_xact_lock(hashtextextended(${lockName}, 0)) AS acquired
    ), candidates AS MATERIALIZED (
      SELECT delta.transaction_id
      FROM bunqueue_completion_retention_deltas AS delta
      JOIN lock_attempt ON lock_attempt.acquired
      WHERE delta.namespace = ${ctx.config.namespace}
      ORDER BY delta.transaction_id
      FOR UPDATE OF delta SKIP LOCKED
    ), consumed AS (
      DELETE FROM bunqueue_completion_retention_deltas AS delta
      USING candidates
      WHERE delta.namespace = ${ctx.config.namespace}
        AND delta.transaction_id = candidates.transaction_id
      RETURNING delta.delta_count
    ), aggregate AS (
      SELECT COALESCE(SUM(delta_count), 0)::BIGINT AS delta_count
      FROM consumed
    ), upserted AS (
      INSERT INTO bunqueue_completion_retention_state (namespace, total_count)
      SELECT ${ctx.config.namespace}, GREATEST(0, aggregate.delta_count)
      FROM lock_attempt
      CROSS JOIN aggregate
      WHERE lock_attempt.acquired
      ON CONFLICT (namespace) DO UPDATE SET
        total_count = GREATEST(
          0,
          bunqueue_completion_retention_state.total_count + (SELECT delta_count FROM aggregate)
        )
      RETURNING total_count
    )
    SELECT lock_attempt.acquired
    FROM lock_attempt
    LEFT JOIN upserted ON TRUE
  `;
  return Boolean(row?.acquired);
}
