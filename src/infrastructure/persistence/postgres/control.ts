import type { TransactionSQL } from 'bun';
import { DEFAULT_DLQ_CONFIG, type DlqConfig } from '../../../domain/types/dlq';
import { jobId } from '../../../domain/types/job';
import { DEFAULT_STALL_CONFIG, type StallConfig } from '../../../domain/types/stall';
import { decodePostgresValue, encodePostgresValue } from './codec';
import { enforcePostgresDlqLimit } from './dlqLifecycle';
import {
  databaseNow,
  recordPostgresEvent,
  type PostgresContext,
  type PostgresReadSql,
} from './context';
import { normalizePostgresRateLimit } from './rateLimit';
import type { PostgresQueueState } from './types';

export interface PostgresQueueStateRow {
  queue: string;
  paused: boolean;
  rate_limit: number | string | bigint | null;
  rate_duration_ms: number | string | bigint | null;
  rate_window_started_at: number | string | bigint | null;
  rate_expires_at: number | string | bigint | null;
  rate_count: number | string | bigint;
  concurrency_limit: number | null;
  concurrency_expires_at: number | string | bigint | null;
  db_now?: number | string | bigint | null;
  stall_config: Uint8Array | null;
  dlq_config: Uint8Array | null;
}

function optionalNumber(value: number | string | bigint | null | undefined): number | null {
  return value === null || value === undefined ? null : Number(value);
}

export function decodePostgresQueueState(
  queue: string,
  row?: PostgresQueueStateRow
): PostgresQueueState {
  const concurrencyExpiresAt = optionalNumber(row?.concurrency_expires_at);
  const dbNow = optionalNumber(row?.db_now);
  const concurrencyExpired =
    concurrencyExpiresAt !== null && dbNow !== null && concurrencyExpiresAt <= dbNow;
  const concurrencyTtlMs =
    !concurrencyExpired && concurrencyExpiresAt !== null && dbNow !== null
      ? Math.max(1, concurrencyExpiresAt - dbNow)
      : null;
  return {
    queue,
    paused: row?.paused ?? false,
    rateLimit: optionalNumber(row?.rate_limit),
    rateDurationMs: optionalNumber(row?.rate_duration_ms),
    rateWindowStartedAt: optionalNumber(row?.rate_window_started_at),
    rateExpiresAt: optionalNumber(row?.rate_expires_at),
    rateCount: row ? Number(row.rate_count) : 0,
    concurrencyLimit: concurrencyExpired ? null : (row?.concurrency_limit ?? null),
    concurrencyExpiresAt: concurrencyExpired ? null : concurrencyExpiresAt,
    concurrencyTtlMs,
    stallConfig: decodePostgresValue(
      row?.stall_config ?? null,
      DEFAULT_STALL_CONFIG,
      'stallConfig'
    ),
    dlqConfig: decodePostgresValue(row?.dlq_config ?? null, DEFAULT_DLQ_CONFIG, 'dlqConfig'),
  };
}

async function recordQueueInvalidation(
  tx: TransactionSQL,
  ctx: PostgresContext,
  queue: string,
  type: string,
  occurredAt?: number
): Promise<void> {
  await recordPostgresEvent(tx, ctx, {
    queue,
    type,
    jobId: jobId(`__queue__:${queue}`),
    occurredAt: occurredAt ?? (await databaseNow(tx)),
  });
}

export async function getPostgresQueueState(
  ctx: PostgresContext,
  queue: string,
  sql: PostgresReadSql = ctx.sql
): Promise<PostgresQueueState> {
  const rows = await sql<PostgresQueueStateRow[]>`
    SELECT queue, paused, rate_limit, rate_duration_ms, rate_window_started_at, rate_expires_at,
           rate_count, concurrency_limit, concurrency_expires_at,
           FLOOR(EXTRACT(EPOCH FROM clock_timestamp()) * 1000)::BIGINT AS db_now,
           stall_config, dlq_config
    FROM bunqueue_queue_state
    WHERE namespace = ${ctx.config.namespace} AND queue = ${queue}
  `;
  return decodePostgresQueueState(queue, rows[0]);
}

export async function setPostgresPaused(
  ctx: PostgresContext,
  queue: string,
  paused: boolean
): Promise<void> {
  await ctx.sql.begin(async (tx) => {
    await tx`
      INSERT INTO bunqueue_queue_state (namespace, queue, paused)
      VALUES (${ctx.config.namespace}, ${queue}, ${paused})
      ON CONFLICT (namespace, queue) DO UPDATE SET paused = excluded.paused
    `;
    await recordQueueInvalidation(tx, ctx, queue, paused ? 'queue-paused' : 'queue-resumed');
  });
}

export async function setPostgresRateLimit(
  ctx: PostgresContext,
  queue: string,
  limit: number | null,
  durationMs: number | null,
  ttlMs?: number | null
): Promise<void> {
  const normalized = normalizePostgresRateLimit(durationMs, ttlMs);
  await ctx.sql.begin(async (tx) => {
    const now = await databaseNow(tx);
    const rateExpiresAt =
      limit !== null && normalized.ttlMs !== null ? now + normalized.ttlMs : null;
    await tx`
      INSERT INTO bunqueue_queue_state
        (namespace, queue, rate_limit, rate_duration_ms, rate_window_started_at,
         rate_expires_at, rate_count)
      VALUES
        (${ctx.config.namespace}, ${queue}, ${limit}, ${normalized.durationMs}, ${now},
         ${rateExpiresAt}, 0)
      ON CONFLICT (namespace, queue) DO UPDATE SET
        rate_limit = excluded.rate_limit,
        rate_duration_ms = excluded.rate_duration_ms,
        rate_window_started_at = excluded.rate_window_started_at,
        rate_expires_at = excluded.rate_expires_at,
        rate_count = 0
    `;
    await recordQueueInvalidation(tx, ctx, queue, 'queue-rate-limit-changed', now);
  });
}

export async function setPostgresConcurrency(
  ctx: PostgresContext,
  queue: string,
  limit: number | null,
  ttlMs?: number | null
): Promise<void> {
  if (
    limit !== null &&
    ttlMs !== undefined &&
    ttlMs !== null &&
    (typeof ttlMs !== 'number' || !Number.isFinite(ttlMs) || ttlMs <= 0)
  ) {
    throw new Error('ttlSeconds must be a positive finite number');
  }
  const normalizedTtl =
    limit !== null && ttlMs !== undefined && ttlMs !== null ? Math.ceil(ttlMs) : null;
  await ctx.sql.begin(async (tx) => {
    const now = await databaseNow(tx);
    const expiresAt = normalizedTtl === null ? null : now + normalizedTtl;
    await tx`
      INSERT INTO bunqueue_queue_state
        (namespace, queue, concurrency_limit, concurrency_expires_at)
      VALUES (${ctx.config.namespace}, ${queue}, ${limit}, ${expiresAt})
      ON CONFLICT (namespace, queue) DO UPDATE SET
        concurrency_limit = excluded.concurrency_limit,
        concurrency_expires_at = excluded.concurrency_expires_at
    `;
    await recordQueueInvalidation(tx, ctx, queue, 'queue-concurrency-changed', now);
  });
}

export async function setPostgresStallConfig(
  ctx: PostgresContext,
  queue: string,
  config: StallConfig
): Promise<void> {
  await ctx.sql.begin(async (tx) => {
    await tx`
      INSERT INTO bunqueue_queue_state (namespace, queue, stall_config)
      VALUES (${ctx.config.namespace}, ${queue}, ${encodePostgresValue(config)})
      ON CONFLICT (namespace, queue) DO UPDATE SET stall_config = excluded.stall_config
    `;
    await recordQueueInvalidation(tx, ctx, queue, 'queue-stall-config-changed');
  });
}

export async function setPostgresDlqConfig(
  ctx: PostgresContext,
  queue: string,
  config: DlqConfig
): Promise<void> {
  await ctx.sql.begin(async (tx) => {
    const now = await databaseNow(tx);
    await tx`
      INSERT INTO bunqueue_queue_state (namespace, queue, dlq_config)
      VALUES (${ctx.config.namespace}, ${queue}, ${encodePostgresValue(config)})
      ON CONFLICT (namespace, queue) DO UPDATE SET dlq_config = excluded.dlq_config
    `;
    await recordQueueInvalidation(tx, ctx, queue, 'queue-dlq-config-changed', now);
  });
  await enforcePostgresDlqLimit(ctx, queue, config.maxEntries);
}

/** Record a custom QueueEventsProducer event so all HA brokers fan it out. */
export async function publishPostgresCustomEvent(
  ctx: PostgresContext,
  queue: string,
  payload: { eventName: string; [key: string]: unknown }
): Promise<void> {
  await ctx.sql.begin(async (tx) => {
    const now = await databaseNow(tx);
    const rawJobId =
      typeof payload.jobId === 'string' && payload.jobId.length > 0
        ? payload.jobId
        : `__custom__:${queue}`;
    await recordPostgresEvent(tx, ctx, {
      queue,
      type: 'custom',
      jobId: jobId(rawJobId),
      occurredAt: now,
      result: payload,
    });
  });
}
