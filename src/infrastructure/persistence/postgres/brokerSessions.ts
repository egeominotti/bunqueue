import type { TransactionSQL } from 'bun';
import { workerTimeoutMs } from '../../../shared/workerTimeouts';
import { databaseNow, type PostgresContext } from './context';
import { postgresBrokerHeartbeatMs } from './maintenanceSchedule';
import {
  POSTGRES_STARTUP_TRANSACTION_ATTEMPTS,
  runPostgresTransactionWithRetry,
} from './transactionRetry';

export interface PostgresClusterBrokerNode {
  readonly brokerId: string;
  readonly startedAt: number;
  readonly heartbeatAt: number;
  readonly uptimeMs: number;
  readonly heartbeatAgeMs: number;
  readonly status: 'online' | 'stale';
  readonly activeLeases: number;
  readonly workers: number;
  readonly isSelf: boolean;
}

export interface PostgresClusterStatus {
  readonly mode: 'postgres';
  readonly namespace: string;
  readonly brokerId: string;
  readonly staleThresholdMs: number;
  readonly nodes: readonly PostgresClusterBrokerNode[];
}

interface ClusterBrokerRow {
  readonly broker_id: string;
  readonly started_at: number | string | bigint;
  readonly heartbeat_at: number | string | bigint;
  readonly now_ms: number | string | bigint;
  readonly active_leases: number | string | bigint;
  readonly workers: number | string | bigint;
}

interface BrokerRow {
  readonly broker_id: string;
  readonly session_id: string | null;
  readonly heartbeat_at: number | string | bigint;
}

export class PostgresBrokerIdentityInUseError extends Error {
  constructor(brokerId: string) {
    super(`PostgreSQL brokerId "${brokerId}" is already active`);
    this.name = 'PostgresBrokerIdentityInUseError';
  }
}

export class PostgresBrokerSessionFencedError extends Error {
  constructor(brokerId: string) {
    super(`PostgreSQL broker session for "${brokerId}" has been fenced`);
    this.name = 'PostgresBrokerSessionFencedError';
  }
}

export function postgresBrokerStaleMs(ctx: PostgresContext): number {
  return Math.max(ctx.config.leaseDurationMs, postgresBrokerHeartbeatMs(ctx.config) * 3);
}

export async function registerPostgresBroker(ctx: PostgresContext): Promise<void> {
  const now = await databaseNow(ctx.sql);
  const staleBefore = now - postgresBrokerStaleMs(ctx);
  const [existing] = await ctx.sql<BrokerRow[]>`
    SELECT broker_id, session_id, heartbeat_at FROM bunqueue_brokers
    WHERE namespace = ${ctx.config.namespace} AND broker_id = ${ctx.config.brokerId}
  `;
  if (
    existing &&
    existing.session_id !== ctx.config.brokerSessionId &&
    Number(existing.heartbeat_at) > staleBefore
  ) {
    throw new PostgresBrokerIdentityInUseError(ctx.config.brokerId);
  }

  const rows = await runPostgresTransactionWithRetry(
    ctx,
    async (tx) => {
      const transactionNow = await databaseNow(tx);
      await tx<{ broker_id: string }[]>`
        SELECT broker_id FROM bunqueue_brokers
        WHERE namespace = ${ctx.config.namespace} AND broker_id = ${ctx.config.brokerId}
        FOR UPDATE
      `;
      return await tx<{ broker_id: string }[]>`
        INSERT INTO bunqueue_brokers AS broker
          (namespace, broker_id, session_id, started_at, heartbeat_at)
        VALUES
          (${ctx.config.namespace}, ${ctx.config.brokerId}, ${ctx.config.brokerSessionId},
           ${transactionNow}, ${transactionNow})
        ON CONFLICT (namespace, broker_id) DO UPDATE SET
          session_id = excluded.session_id,
          started_at = excluded.started_at,
          heartbeat_at = excluded.heartbeat_at
        WHERE broker.session_id IS NOT DISTINCT FROM excluded.session_id
           OR broker.heartbeat_at <= ${transactionNow - postgresBrokerStaleMs(ctx)}
        RETURNING broker_id
      `;
    },
    {
      maxAttempts: POSTGRES_STARTUP_TRANSACTION_ATTEMPTS,
      maxElapsedMs: ctx.config.statementTimeoutMs,
    }
  );
  if (rows.length === 0) throw new PostgresBrokerIdentityInUseError(ctx.config.brokerId);
}

export async function lockPostgresBrokerSession(
  tx: TransactionSQL,
  ctx: PostgresContext
): Promise<void> {
  const rows = await tx<{ broker_id: string }[]>`
    SELECT broker_id FROM bunqueue_brokers
    WHERE namespace = ${ctx.config.namespace}
      AND broker_id = ${ctx.config.brokerId}
      AND session_id = ${ctx.config.brokerSessionId}
    FOR KEY SHARE
  `;
  if (rows.length === 0) throw new PostgresBrokerSessionFencedError(ctx.config.brokerId);
}

export async function heartbeatPostgresBroker(ctx: PostgresContext): Promise<void> {
  const now = await databaseNow(ctx.sql);
  const rows = await ctx.sql<{ broker_id: string }[]>`
    UPDATE bunqueue_brokers SET heartbeat_at = ${now}
    WHERE namespace = ${ctx.config.namespace}
      AND broker_id = ${ctx.config.brokerId}
      AND session_id = ${ctx.config.brokerSessionId}
    RETURNING broker_id
  `;
  if (rows.length === 0) throw new PostgresBrokerSessionFencedError(ctx.config.brokerId);
}

export async function unregisterPostgresBroker(ctx: PostgresContext): Promise<void> {
  await ctx.sql`
    DELETE FROM bunqueue_brokers
    WHERE namespace = ${ctx.config.namespace}
      AND broker_id = ${ctx.config.brokerId}
      AND session_id = ${ctx.config.brokerSessionId}
  `;
}

export async function purgeStalePostgresBrokers(ctx: PostgresContext): Promise<number> {
  const now = await databaseNow(ctx.sql);
  const rows = await ctx.sql<{ broker_id: string }[]>`
    DELETE FROM bunqueue_brokers
    WHERE namespace = ${ctx.config.namespace}
      AND heartbeat_at <= ${now - postgresBrokerStaleMs(ctx)}
      AND NOT (
        broker_id = ${ctx.config.brokerId}
        AND session_id IS NOT DISTINCT FROM ${ctx.config.brokerSessionId}
      )
    RETURNING broker_id
  `;
  return rows.length;
}

/** Read-only cluster broker inventory with per-broker active lease and worker counts. */
export async function listPostgresClusterBrokers(
  ctx: PostgresContext
): Promise<PostgresClusterStatus> {
  const staleThresholdMs = postgresBrokerStaleMs(ctx);
  const activeWorkerWindowMs = workerTimeoutMs();
  const rows = await ctx.sql<ClusterBrokerRow[]>`
    WITH db_now AS (
      SELECT floor(extract(epoch FROM clock_timestamp()) * 1000)::bigint AS now_ms
    ),
    lease_counts AS (
      SELECT lease_broker_id AS broker_id, COUNT(*)::int AS active_leases
      FROM bunqueue_jobs
      WHERE namespace = ${ctx.config.namespace}
        AND state = 'active'
        AND lease_broker_id IS NOT NULL
      GROUP BY lease_broker_id
    ),
    worker_counts AS (
      SELECT broker_id, COUNT(*)::int AS workers
      FROM bunqueue_workers
      WHERE namespace = ${ctx.config.namespace}
        AND last_seen >= (SELECT now_ms FROM db_now) - ${activeWorkerWindowMs}
      GROUP BY broker_id
    )
    SELECT
      b.broker_id,
      b.started_at,
      b.heartbeat_at,
      (SELECT now_ms FROM db_now) AS now_ms,
      COALESCE(l.active_leases, 0)::int AS active_leases,
      COALESCE(w.workers, 0)::int AS workers
    FROM bunqueue_brokers b
    LEFT JOIN lease_counts l ON l.broker_id = b.broker_id
    LEFT JOIN worker_counts w ON w.broker_id = b.broker_id
    WHERE b.namespace = ${ctx.config.namespace}
    ORDER BY b.broker_id ASC
  `;
  const nodes: PostgresClusterBrokerNode[] = rows.map((row) => {
    const nowMs = Number(row.now_ms);
    const startedAt = Number(row.started_at);
    const heartbeatAt = Number(row.heartbeat_at);
    const heartbeatAgeMs = Math.max(0, nowMs - heartbeatAt);
    return {
      brokerId: row.broker_id,
      startedAt,
      heartbeatAt,
      uptimeMs: Math.max(0, nowMs - startedAt),
      heartbeatAgeMs,
      status: heartbeatAgeMs > staleThresholdMs ? 'stale' : 'online',
      activeLeases: Number(row.active_leases),
      workers: Number(row.workers),
      isSelf: row.broker_id === ctx.config.brokerId,
    };
  });
  return {
    mode: 'postgres',
    namespace: ctx.config.namespace,
    brokerId: ctx.config.brokerId,
    staleThresholdMs,
    nodes,
  };
}
