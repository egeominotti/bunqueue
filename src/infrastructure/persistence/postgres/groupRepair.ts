import { assertGroupId, assertPositiveSafeInteger } from '../../../domain/types/group';
import type { PostgresContext } from './context';
import { recoverExpiredPostgresLeases } from './recovery';
import { POSTGRES_EVENT_CHANNEL } from './schema';

function queueNotifyPayload(ctx: PostgresContext, queue: string): string {
  return JSON.stringify({ namespace: ctx.config.namespace, queue });
}

export async function repairPostgresMaxedGroup(
  ctx: PostgresContext,
  queue: string,
  groupId: string,
  concurrency?: number
): Promise<void> {
  assertGroupId(groupId);
  if (concurrency !== undefined) assertPositiveSafeInteger(concurrency, 'concurrency');
  const payload = queueNotifyPayload(ctx, queue);
  if (concurrency !== undefined) {
    await ctx.sql`
      WITH clock AS MATERIALIZED (
        SELECT FLOOR(EXTRACT(EPOCH FROM clock_timestamp()) * 1000)::BIGINT AS now
      ), upserted AS (
        INSERT INTO bunqueue_group_state (
          namespace, queue, group_id, concurrency_limit, concurrency_expires_at
        ) VALUES (${ctx.config.namespace}, ${queue}, ${groupId}, ${concurrency}, NULL)
        ON CONFLICT (namespace, queue, group_id) DO UPDATE
        SET concurrency_limit = EXCLUDED.concurrency_limit,
            concurrency_expires_at = NULL,
            manual_rate_limit_until = CASE
              WHEN bunqueue_group_state.manual_rate_limit_until IS NOT NULL
               AND bunqueue_group_state.manual_rate_limit_until <= (SELECT now FROM clock)
              THEN NULL ELSE bunqueue_group_state.manual_rate_limit_until
            END,
            rate_window_started_at = CASE
              WHEN bunqueue_group_state.rate_window_started_at IS NOT NULL
               AND bunqueue_group_state.rate_effective_duration_ms IS NOT NULL
               AND bunqueue_group_state.rate_window_started_at + bunqueue_group_state.rate_effective_duration_ms <= (SELECT now FROM clock)
              THEN NULL ELSE bunqueue_group_state.rate_window_started_at
            END,
            rate_count = CASE
              WHEN bunqueue_group_state.rate_window_started_at IS NOT NULL
               AND bunqueue_group_state.rate_effective_duration_ms IS NOT NULL
               AND bunqueue_group_state.rate_window_started_at + bunqueue_group_state.rate_effective_duration_ms <= (SELECT now FROM clock)
              THEN 0 ELSE bunqueue_group_state.rate_count
            END,
            rate_effective_max = CASE
              WHEN bunqueue_group_state.rate_window_started_at IS NOT NULL
               AND bunqueue_group_state.rate_effective_duration_ms IS NOT NULL
               AND bunqueue_group_state.rate_window_started_at + bunqueue_group_state.rate_effective_duration_ms <= (SELECT now FROM clock)
              THEN NULL ELSE bunqueue_group_state.rate_effective_max
            END,
            rate_effective_duration_ms = CASE
              WHEN bunqueue_group_state.rate_window_started_at IS NOT NULL
               AND bunqueue_group_state.rate_effective_duration_ms IS NOT NULL
               AND bunqueue_group_state.rate_window_started_at + bunqueue_group_state.rate_effective_duration_ms <= (SELECT now FROM clock)
              THEN NULL ELSE bunqueue_group_state.rate_effective_duration_ms
            END
      )
      SELECT pg_notify(${POSTGRES_EVENT_CHANNEL}, ${payload})
    `;
    return;
  }
  await ctx.sql`
    WITH clock AS MATERIALIZED (
      SELECT FLOOR(EXTRACT(EPOCH FROM clock_timestamp()) * 1000)::BIGINT AS now
    ), repaired AS (
      UPDATE bunqueue_group_state AS gs
      SET concurrency_limit = CASE
            WHEN gs.concurrency_expires_at IS NOT NULL AND gs.concurrency_expires_at <= clock.now
            THEN NULL ELSE gs.concurrency_limit
          END,
          concurrency_expires_at = CASE
            WHEN gs.concurrency_expires_at IS NOT NULL AND gs.concurrency_expires_at <= clock.now
            THEN NULL ELSE gs.concurrency_expires_at
          END,
          manual_rate_limit_until = CASE
            WHEN gs.manual_rate_limit_until IS NOT NULL AND gs.manual_rate_limit_until <= clock.now
            THEN NULL ELSE gs.manual_rate_limit_until
          END,
          rate_window_started_at = CASE
            WHEN gs.rate_window_started_at IS NOT NULL
             AND gs.rate_effective_duration_ms IS NOT NULL
             AND gs.rate_window_started_at + gs.rate_effective_duration_ms <= clock.now
            THEN NULL ELSE gs.rate_window_started_at
          END,
          rate_count = CASE
            WHEN gs.rate_window_started_at IS NOT NULL
             AND gs.rate_effective_duration_ms IS NOT NULL
             AND gs.rate_window_started_at + gs.rate_effective_duration_ms <= clock.now
            THEN 0 ELSE gs.rate_count
          END,
          rate_effective_max = CASE
            WHEN gs.rate_window_started_at IS NOT NULL
             AND gs.rate_effective_duration_ms IS NOT NULL
             AND gs.rate_window_started_at + gs.rate_effective_duration_ms <= clock.now
            THEN NULL ELSE gs.rate_effective_max
          END,
          rate_effective_duration_ms = CASE
            WHEN gs.rate_window_started_at IS NOT NULL
             AND gs.rate_effective_duration_ms IS NOT NULL
             AND gs.rate_window_started_at + gs.rate_effective_duration_ms <= clock.now
            THEN NULL ELSE gs.rate_effective_duration_ms
          END
      FROM clock
      WHERE gs.namespace = ${ctx.config.namespace}
        AND gs.queue = ${queue}
        AND gs.group_id = ${groupId}
    )
    SELECT pg_notify(${POSTGRES_EVENT_CHANNEL}, ${payload})
  `;
}

export async function repairPostgresStalledKey(
  ctx: PostgresContext,
  queue: string
): Promise<number> {
  let recovered = 0;
  for (let pass = 0; pass < 10; pass++) {
    const batch = await recoverExpiredPostgresLeases(ctx, 1000, queue);
    recovered += batch;
    if (batch < 1000) break;
  }
  await ctx.sql`
    UPDATE bunqueue_jobs
    SET lease_owner = NULL,
        lease_token = NULL,
        lease_broker_id = NULL,
        lease_broker_session_id = NULL,
        lease_until = NULL,
        lease_duration_ms = NULL
    WHERE namespace = ${ctx.config.namespace}
      AND queue = ${queue}
      AND state <> 'active'
      AND (lease_token IS NOT NULL OR lease_owner IS NOT NULL OR lease_until IS NOT NULL)
  `;
  if (recovered > 0) {
    await ctx.sql`SELECT pg_notify(${POSTGRES_EVENT_CHANNEL}, ${queueNotifyPayload(ctx, queue)})`;
  }
  return recovered;
}
