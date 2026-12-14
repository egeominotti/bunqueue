import type { TransactionSQL } from 'bun';
import { assertGroupId, assertPositiveSafeInteger } from '../../../domain/types/group';
import type { PostgresContext } from './context';
import { POSTGRES_EVENT_CHANNEL } from './schema';
import type { PostgresQueueState } from './types';

function queueNotifyPayload(ctx: PostgresContext, queue: string): string {
  return JSON.stringify({ namespace: ctx.config.namespace, queue });
}

export async function setPostgresGroupConcurrency(
  ctx: PostgresContext,
  queue: string,
  groupId: string,
  concurrency: number,
  ttlMs?: number | null
): Promise<void> {
  assertGroupId(groupId);
  assertPositiveSafeInteger(concurrency, 'concurrency');
  if (
    ttlMs !== undefined &&
    ttlMs !== null &&
    (typeof ttlMs !== 'number' || !Number.isFinite(ttlMs) || ttlMs <= 0)
  ) {
    throw new Error('ttlSeconds must be a positive finite number');
  }
  const normalizedTtl = ttlMs !== undefined && ttlMs !== null ? Math.ceil(ttlMs) : null;
  const payload = queueNotifyPayload(ctx, queue);
  await ctx.sql`
    WITH upserted AS (
      INSERT INTO bunqueue_group_state (
        namespace, queue, group_id, concurrency_limit, concurrency_expires_at
      ) VALUES (
        ${ctx.config.namespace}, ${queue}, ${groupId}, ${concurrency},
        CASE WHEN CAST(${normalizedTtl} AS BIGINT) IS NULL THEN NULL
          ELSE FLOOR(EXTRACT(EPOCH FROM clock_timestamp()) * 1000)::BIGINT
            + CAST(${normalizedTtl} AS BIGINT)
        END
      )
      ON CONFLICT (namespace, queue, group_id) DO UPDATE
      SET concurrency_limit = EXCLUDED.concurrency_limit,
          concurrency_expires_at = EXCLUDED.concurrency_expires_at
    )
    SELECT pg_notify(${POSTGRES_EVENT_CHANNEL}, ${payload})
  `;
}

export async function getPostgresGroupConcurrency(
  ctx: PostgresContext,
  queue: string,
  groupId: string
): Promise<number | null> {
  assertGroupId(groupId);
  const rows = await ctx.sql<{ concurrency_limit: number | string | bigint | null }[]>`
    SELECT
      CASE
        WHEN concurrency_expires_at IS NOT NULL
         AND concurrency_expires_at <= FLOOR(EXTRACT(EPOCH FROM clock_timestamp()) * 1000)::BIGINT
        THEN NULL
        ELSE concurrency_limit
      END AS concurrency_limit
    FROM bunqueue_group_state
    WHERE namespace = ${ctx.config.namespace} AND queue = ${queue} AND group_id = ${groupId}
  `;
  const value = rows[0]?.concurrency_limit;
  return value === undefined || value === null ? null : Number(value);
}

export async function removePostgresGroupConcurrency(
  ctx: PostgresContext,
  queue: string,
  groupId: string
): Promise<number> {
  assertGroupId(groupId);
  const payload = queueNotifyPayload(ctx, queue);
  const rows = await ctx.sql<{ was_active: boolean }[]>`
    WITH clock AS MATERIALIZED (
      SELECT FLOOR(EXTRACT(EPOCH FROM clock_timestamp()) * 1000)::BIGINT AS now
    ), prev AS (
      SELECT group_id,
        (concurrency_expires_at IS NULL OR concurrency_expires_at > clock.now) AS was_active
      FROM bunqueue_group_state, clock
      WHERE namespace = ${ctx.config.namespace} AND queue = ${queue} AND group_id = ${groupId}
        AND concurrency_limit IS NOT NULL
      FOR UPDATE
    ), updated AS (
      UPDATE bunqueue_group_state AS groups
      SET concurrency_limit = NULL, concurrency_expires_at = NULL
      FROM prev
      WHERE groups.namespace = ${ctx.config.namespace} AND groups.queue = ${queue}
        AND groups.group_id = prev.group_id
      RETURNING prev.was_active
    )
    SELECT was_active,
      CASE WHEN was_active THEN pg_notify(${POSTGRES_EVENT_CHANNEL}, ${payload}) END
    FROM updated
  `;
  return rows.filter((row) => row.was_active).length;
}

/** Reset an expired queue rate-limit policy or roll over an elapsed rate window. */
export async function refreshPostgresRateWindow<T extends PostgresQueueState>(
  tx: TransactionSQL,
  ctx: PostgresContext,
  state: T,
  now: number
): Promise<T> {
  if (state.rateLimit === null) return state;
  if (state.rateExpiresAt !== null && state.rateExpiresAt <= now) {
    await tx`
      UPDATE bunqueue_queue_state
      SET rate_limit = NULL, rate_duration_ms = NULL, rate_window_started_at = NULL,
          rate_expires_at = NULL, rate_count = 0
      WHERE namespace = ${ctx.config.namespace} AND queue = ${state.queue}
    `;
    return {
      ...state,
      rateLimit: null,
      rateDurationMs: null,
      rateWindowStartedAt: null,
      rateExpiresAt: null,
      rateCount: 0,
    };
  }
  const duration = state.rateDurationMs ?? 1000;
  if (state.rateWindowStartedAt !== null && now < state.rateWindowStartedAt + duration) {
    return state;
  }
  await tx`
    UPDATE bunqueue_queue_state
    SET rate_window_started_at = ${now}, rate_count = 0
    WHERE namespace = ${ctx.config.namespace} AND queue = ${state.queue}
  `;
  return { ...state, rateWindowStartedAt: now, rateCount: 0 };
}

/** Count currently active jobs for `queue` inside the claim transaction. */
export async function countPostgresActiveJobs(
  tx: TransactionSQL,
  ctx: PostgresContext,
  queue: string
): Promise<number> {
  const [row] = await tx<{ count: number | string | bigint }[]>`
    SELECT COUNT(*)::bigint AS count
    FROM bunqueue_jobs
    WHERE namespace = ${ctx.config.namespace}
      AND queue = ${queue}
      AND state = 'active'
  `;
  return Number(row.count);
}

/** Clear an expired queue-level concurrency cap under the queue row lock. */
export async function refreshPostgresConcurrencyLimit<T extends PostgresQueueState>(
  tx: TransactionSQL,
  ctx: PostgresContext,
  state: T,
  now: number
): Promise<T> {
  if (
    state.concurrencyLimit === null ||
    state.concurrencyExpiresAt === null ||
    state.concurrencyExpiresAt > now
  ) {
    return state;
  }
  await tx`
    UPDATE bunqueue_queue_state
    SET concurrency_limit = NULL, concurrency_expires_at = NULL
    WHERE namespace = ${ctx.config.namespace} AND queue = ${state.queue}
  `;
  return { ...state, concurrencyLimit: null, concurrencyExpiresAt: null };
}

/**
 * Earliest remaining ms (on PostgreSQL's own `now` clock) until a group concurrency
 * override tighter than `defaultConcurrency` expires for a group with ready jobs.
 */
export async function nextPostgresGroupConcurrencyExpiryMs(
  tx: TransactionSQL,
  ctx: PostgresContext,
  queue: string,
  now: number,
  defaultConcurrency: number,
  affinity?: string | null
): Promise<number | null> {
  if (affinity === null) return null;
  const affinityFilter = typeof affinity === 'string' ? affinity : null;
  const [row] = await tx<{ remaining_ms: number | string | bigint | null }[]>`
    SELECT MIN(groups.concurrency_expires_at - ${now}) AS remaining_ms
    FROM bunqueue_group_state AS groups
    WHERE groups.namespace = ${ctx.config.namespace}
      AND groups.queue = ${queue}
      AND (CAST(${affinityFilter} AS TEXT) IS NULL OR groups.group_id = CAST(${affinityFilter} AS TEXT))
      AND groups.paused = FALSE
      AND (groups.manual_rate_limit_until IS NULL OR groups.manual_rate_limit_until <= ${now})
      AND groups.concurrency_limit IS NOT NULL
      AND groups.concurrency_limit < ${defaultConcurrency}
      AND groups.concurrency_expires_at IS NOT NULL
      AND groups.concurrency_expires_at > ${now}
      AND EXISTS (
        SELECT 1 FROM bunqueue_jobs AS job
        WHERE job.namespace = groups.namespace
          AND job.queue = groups.queue
          AND job.group_id = groups.group_id
          AND job.state IN ('waiting', 'prioritized', 'delayed')
          AND job.run_at <= ${now}
      )
  `;
  const value = row?.remaining_ms;
  return value === null || value === undefined ? null : Math.max(1, Number(value));
}
