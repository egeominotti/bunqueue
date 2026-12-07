import type { SQL, TransactionSQL } from 'bun';
import { databaseNow, postgresBrokerOwnedSessionIds, type PostgresContext } from './context';
import { postgresBrokerHeartbeatMs } from './maintenanceSchedule';
import {
  POSTGRES_STARTUP_TRANSACTION_ATTEMPTS,
  runPostgresTransactionWithRetry,
} from './transactionRetry';

export {
  listPostgresClusterBrokers,
  type PostgresClusterBrokerNode,
  type PostgresClusterStatus,
} from './brokerClusterInventory';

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

export async function heartbeatPostgresBroker(
  ctx: PostgresContext,
  sql: SQL = ctx.sql
): Promise<void> {
  const rows = await sql<{ broker_id: string }[]>`
    UPDATE bunqueue_brokers
    SET heartbeat_at = floor(extract(epoch FROM clock_timestamp()) * 1000)::bigint
    WHERE namespace = ${ctx.config.namespace}
      AND broker_id = ${ctx.config.brokerId}
      AND session_id = ${ctx.config.brokerSessionId}
    RETURNING broker_id
  `;
  if (rows.length === 0) throw new PostgresBrokerSessionFencedError(ctx.config.brokerId);
}

export interface ReclaimPurgedBrokerOptions {
  readonly sql?: SQL;
  readonly canReclaim?: () => boolean;
  readonly signal?: AbortSignal;
  readonly nextSessionId?: string;
}

async function applyTransactionLocalTimeouts(
  tx: TransactionSQL,
  ctx: PostgresContext
): Promise<void> {
  if (typeof tx.unsafe !== 'function') return;
  const lockMs = Number.isFinite(ctx.config.lockTimeoutMs)
    ? Math.max(1, Math.floor(ctx.config.lockTimeoutMs))
    : null;
  const stmtMs = Number.isFinite(ctx.config.statementTimeoutMs)
    ? Math.max(1, Math.floor(ctx.config.statementTimeoutMs))
    : null;
  if (lockMs !== null) await tx.unsafe(`SET LOCAL lock_timeout = '${lockMs}ms'`);
  if (stmtMs !== null) await tx.unsafe(`SET LOCAL statement_timeout = '${stmtMs}ms'`);
}

async function cleanupRotatedBrokerWorkers(
  tx: TransactionSQL,
  ctx: PostgresContext,
  previousSessionId: string,
  activeSessionId: string
): Promise<void> {
  if (activeSessionId === previousSessionId) return;
  await tx`
    DELETE FROM bunqueue_workers
    WHERE namespace = ${ctx.config.namespace}
      AND broker_id = ${ctx.config.brokerId}
      AND broker_session_id = ${previousSessionId}
  `;
}

/**
 * Atomically reclaim a partition-purged broker row with a fresh `brokerSessionId`.
 * Rejects with `PostgresBrokerSessionFencedError` if another broker took over or caller is draining.
 */
export async function reclaimPurgedPostgresBrokerSession(
  ctx: PostgresContext,
  options: ReclaimPurgedBrokerOptions = {}
): Promise<string> {
  const { sql = ctx.sql, canReclaim, signal } = options;
  const assertEligible = (): void => {
    if (canReclaim && !canReclaim())
      throw new PostgresBrokerSessionFencedError(ctx.config.brokerId);
  };
  assertEligible();
  const previousSessionId = ctx.config.brokerSessionId;
  const nextSessionId = options.nextSessionId ?? Bun.randomUUIDv7();
  const txCtx = sql === ctx.sql ? ctx : { ...ctx, sql };
  const rows = await runPostgresTransactionWithRetry(
    txCtx,
    async (tx) => {
      assertEligible();
      await applyTransactionLocalTimeouts(tx, ctx);
      const transactionNow = await databaseNow(tx);
      const existing = await tx<{ session_id: string | null }[]>`
        SELECT session_id FROM bunqueue_brokers
        WHERE namespace = ${ctx.config.namespace} AND broker_id = ${ctx.config.brokerId}
        FOR UPDATE
      `;
      if (existing.length > 0) {
        const ownedSessionId = existing[0].session_id;
        if (ownedSessionId === previousSessionId || ownedSessionId === nextSessionId) {
          assertEligible();
          await tx`
            UPDATE bunqueue_brokers SET heartbeat_at = ${transactionNow}
            WHERE namespace = ${ctx.config.namespace}
              AND broker_id = ${ctx.config.brokerId}
              AND session_id = ${ownedSessionId}
          `;
          await cleanupRotatedBrokerWorkers(tx, ctx, previousSessionId, ownedSessionId);
          assertEligible();
          return [{ session_id: ownedSessionId }];
        }
        throw new PostgresBrokerSessionFencedError(ctx.config.brokerId);
      }
      assertEligible();
      const inserted = await tx<{ session_id: string }[]>`
        INSERT INTO bunqueue_brokers
          (namespace, broker_id, session_id, started_at, heartbeat_at)
        VALUES
          (${ctx.config.namespace}, ${ctx.config.brokerId}, ${nextSessionId},
           ${transactionNow}, ${transactionNow})
        ON CONFLICT (namespace, broker_id) DO NOTHING
        RETURNING session_id
      `;
      if (inserted.length > 0) {
        await cleanupRotatedBrokerWorkers(tx, ctx, previousSessionId, inserted[0].session_id);
      }
      assertEligible();
      return inserted;
    },
    { maxAttempts: 2, signal }
  );
  if (rows.length === 0) throw new PostgresBrokerSessionFencedError(ctx.config.brokerId);
  const activeSessionId = rows[0].session_id;
  if (signal?.aborted || (canReclaim && !canReclaim())) return activeSessionId;
  if (activeSessionId !== previousSessionId && ctx.config.brokerSessionId === previousSessionId) {
    ctx.retiredBrokerSessionIds ??= new Set();
    ctx.retiredBrokerSessionIds.add(previousSessionId);
    ctx.config.brokerSessionId = activeSessionId;
  }
  return activeSessionId;
}

export async function unregisterPostgresBroker(
  ctx: PostgresContext,
  extraSessionIds: readonly string[] = []
): Promise<void> {
  const sessionIds = postgresBrokerOwnedSessionIds(ctx, extraSessionIds);
  if (sessionIds.length === 1) {
    await ctx.sql`
      DELETE FROM bunqueue_brokers
      WHERE namespace = ${ctx.config.namespace}
        AND broker_id = ${ctx.config.brokerId}
        AND session_id = ${sessionIds[0]}
    `;
    return;
  }
  await ctx.sql`
    DELETE FROM bunqueue_brokers
    WHERE namespace = ${ctx.config.namespace}
      AND broker_id = ${ctx.config.brokerId}
      AND session_id = ANY(${ctx.sql.array(sessionIds, 'TEXT')})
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
