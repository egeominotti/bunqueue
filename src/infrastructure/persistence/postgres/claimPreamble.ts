import type { TransactionSQL } from 'bun';
import { DEFAULT_DLQ_CONFIG } from '../../../domain/types/dlq';
import { DEFAULT_STALL_CONFIG } from '../../../domain/types/stall';
import { PostgresBrokerSessionFencedError } from './brokerSessions';
import { queryPostLockClaimProbes, type QueueLockRow } from './claimPreambleProbes';
import { decodePostgresValue } from './codec';
import type { PostgresContext } from './context';
import type { PostgresQueueState } from './types';

export interface ClaimQueueState extends PostgresQueueState {
  readonly groupSequence: number;
}

export interface ClaimPreambleResult {
  readonly now: number;
  readonly state: ClaimQueueState;
  readonly hasExpiredTtl: boolean;
  readonly hasWaitingChildren: boolean;
  readonly hasClaimableGroup: boolean;
  readonly hasLifo: boolean;
  readonly activeCount: number;
}

function toQueueState(row: QueueLockRow): ClaimQueueState {
  return {
    queue: row.queue!,
    paused: Boolean(row.paused),
    rateLimit: row.rate_limit === null ? null : Number(row.rate_limit),
    rateDurationMs: row.rate_duration_ms === null ? null : Number(row.rate_duration_ms),
    rateWindowStartedAt:
      row.rate_window_started_at === null ? null : Number(row.rate_window_started_at),
    rateExpiresAt: row.rate_expires_at === null ? null : Number(row.rate_expires_at),
    rateCount: Number(row.rate_count ?? 0),
    concurrencyLimit: row.concurrency_limit,
    concurrencyExpiresAt:
      row.concurrency_expires_at === null ? null : Number(row.concurrency_expires_at),
    stallConfig: decodePostgresValue(row.stall_config, DEFAULT_STALL_CONFIG, 'stallConfig'),
    dlqConfig: decodePostgresValue(row.dlq_config, DEFAULT_DLQ_CONFIG, 'dlqConfig'),
    groupSequence: Number(row.group_sequence ?? 0),
  };
}

async function queryQueueLock(
  tx: TransactionSQL,
  ctx: PostgresContext,
  queue: string,
  exclusive: boolean
): Promise<QueueLockRow> {
  const ns = ctx.config.namespace;
  const [row] = exclusive
    ? await tx<QueueLockRow[]>`
        WITH broker_lock AS MATERIALIZED (
          SELECT broker_id
          FROM bunqueue_brokers
          WHERE namespace = ${ns}
            AND broker_id = ${ctx.config.brokerId}
            AND session_id = ${ctx.config.brokerSessionId}
          FOR KEY SHARE
        ), queue_lock AS MATERIALIZED (
          SELECT qs.queue, qs.paused, qs.rate_limit, qs.rate_duration_ms,
                 qs.rate_window_started_at, qs.rate_expires_at, qs.rate_count,
                 qs.concurrency_limit, qs.concurrency_expires_at,
                 qs.stall_config, qs.dlq_config, qs.group_sequence
          FROM bunqueue_queue_state AS qs
          WHERE (SELECT COUNT(*) FROM broker_lock) > 0
            AND qs.namespace = ${ns} AND qs.queue = ${queue}
          FOR UPDATE
        ), stamp AS MATERIALIZED (
          SELECT floor(extract(epoch from clock_timestamp()) * 1000)::bigint AS now
          WHERE (SELECT COUNT(*) FROM queue_lock) >= 0
        )
        SELECT
          EXISTS (SELECT 1 FROM broker_lock) AS broker_ok,
          stamp.now AS now,
          ql.queue, ql.paused, ql.rate_limit, ql.rate_duration_ms,
          ql.rate_window_started_at, ql.rate_expires_at, ql.rate_count,
          ql.concurrency_limit, ql.concurrency_expires_at,
          ql.stall_config, ql.dlq_config, ql.group_sequence
        FROM stamp
        LEFT JOIN queue_lock AS ql ON TRUE
      `
    : await tx<QueueLockRow[]>`
        WITH broker_lock AS MATERIALIZED (
          SELECT broker_id
          FROM bunqueue_brokers
          WHERE namespace = ${ns}
            AND broker_id = ${ctx.config.brokerId}
            AND session_id = ${ctx.config.brokerSessionId}
          FOR KEY SHARE
        ), queue_lock AS MATERIALIZED (
          SELECT qs.queue, qs.paused, qs.rate_limit, qs.rate_duration_ms,
                 qs.rate_window_started_at, qs.rate_expires_at, qs.rate_count,
                 qs.concurrency_limit, qs.concurrency_expires_at,
                 qs.stall_config, qs.dlq_config, qs.group_sequence
          FROM bunqueue_queue_state AS qs
          WHERE (SELECT COUNT(*) FROM broker_lock) > 0
            AND qs.namespace = ${ns} AND qs.queue = ${queue}
          FOR SHARE
        ), stamp AS MATERIALIZED (
          SELECT floor(extract(epoch from clock_timestamp()) * 1000)::bigint AS now
          WHERE (SELECT COUNT(*) FROM queue_lock) >= 0
        )
        SELECT
          EXISTS (SELECT 1 FROM broker_lock) AS broker_ok,
          stamp.now AS now,
          ql.queue, ql.paused, ql.rate_limit, ql.rate_duration_ms,
          ql.rate_window_started_at, ql.rate_expires_at, ql.rate_count,
          ql.concurrency_limit, ql.concurrency_expires_at,
          ql.stall_config, ql.dlq_config, ql.group_sequence
        FROM stamp
        LEFT JOIN queue_lock AS ql ON TRUE
      `;
  return row;
}

/**
 * Unified Claim Preamble preserving exact lock hierarchy:
 * `bunqueue_brokers FOR KEY SHARE` -> `bunqueue_queue_state FOR SHARE|UPDATE` -> `clock_timestamp()`.
 * Runs `queryPostLockClaimProbes` in a second statement strictly after the queue-state row lock is
 * held so every probe reads a fresh post-lock READ COMMITTED snapshot (never a stale EvalPlanQual
 * pre-wait snapshot) and checks expired TTL consistently on both paused and unpaused queues.
 */
export async function executeClaimPreamble(
  tx: TransactionSQL,
  ctx: PostgresContext,
  input: {
    queue: string;
    exclusive: boolean;
    minWaitMs: number;
    tags?: readonly string[];
  }
): Promise<ClaimPreambleResult> {
  let lockRow = await queryQueueLock(tx, ctx, input.queue, input.exclusive);
  if (!lockRow?.broker_ok) throw new PostgresBrokerSessionFencedError(ctx.config.brokerId);
  if (lockRow.queue === null) {
    await tx`
      INSERT INTO bunqueue_queue_state (namespace, queue)
      VALUES (${ctx.config.namespace}, ${input.queue})
      ON CONFLICT DO NOTHING
    `;
    lockRow = await queryQueueLock(tx, ctx, input.queue, input.exclusive);
    if (!lockRow?.broker_ok) throw new PostgresBrokerSessionFencedError(ctx.config.brokerId);
    if (lockRow.queue === null) {
      throw new Error(`Missing PostgreSQL queue state for ${input.queue}`);
    }
  }
  const now = Number(lockRow.now);
  const state = toQueueState(lockRow);
  const probes = await queryPostLockClaimProbes(tx, ctx, {
    queue: input.queue,
    now,
    minWaitMs: input.minWaitMs,
    tags: input.tags,
    paused: state.paused,
    countActive: input.exclusive && !state.paused && state.concurrencyLimit !== null,
  });
  return {
    now,
    state,
    hasExpiredTtl: Boolean(probes.has_expired_ttl),
    hasWaitingChildren: Boolean(probes.has_waiting_children),
    hasClaimableGroup: Boolean(probes.has_claimable_group),
    hasLifo: Boolean(probes.has_lifo),
    activeCount: Number(probes.active_count ?? 0),
  };
}
