import { workerTimeoutMs } from '../../../shared/workerTimeouts';
import { postgresBrokerStaleMs } from './brokerSessions';
import type { PostgresContext } from './context';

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
