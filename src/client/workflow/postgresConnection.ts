/**
 * PostgreSQL connection creation and PgBouncer / managed-pooler startup fallback
 * for `PostgresWorkflowStore`.
 */

import { SQL } from 'bun';
import type { ResolvedWorkflowPostgresOptions } from './postgresConfig';
import { PostgresLeaseCoordinator } from './postgresLeases';
import { PostgresSignalCoordinator } from './postgresSignals';

const UNSUPPORTED_STARTUP_RE = /unsupported startup parameter/i;

/** True when PgBouncer or a managed PG proxy rejects session timeout startup parameters. */
export function isUnsupportedWorkflowPgStartupParam(error: unknown, depth = 0): boolean {
  if (depth > 4 || typeof error !== 'object' || error === null) return false;
  const record = error as Record<string, unknown>;
  if (typeof record.message === 'string' && UNSUPPORTED_STARTUP_RE.test(record.message)) {
    return true;
  }
  return record.cause !== undefined && isUnsupportedWorkflowPgStartupParam(record.cause, depth + 1);
}

/** Build the Bun.SQL pool for PostgresWorkflowStore (with optional pooler-safe startup params). */
export function createWorkflowPostgresSql(
  config: ResolvedWorkflowPostgresOptions,
  includeSessionTimeouts = true
): SQL {
  const connection: Record<string, string | number> = {
    application_name: `bunqueue:${config.ownerId}`.slice(0, 63),
  };
  if (includeSessionTimeouts) {
    connection.statement_timeout = config.statementTimeoutMs;
    connection.lock_timeout = config.lockTimeoutMs;
    connection.idle_in_transaction_session_timeout = config.idleTransactionTimeoutMs;
  }
  return new SQL(config.url, {
    max: config.poolSize,
    connectionTimeout: 5,
    idleTimeout: 30,
    maxLifetime: 3600,
    connection,
  });
}

/** Apply session timeouts best-effort after connecting through a PgBouncer/pooler fallback. */
export async function applyWorkflowPgSessionTimeoutsBestEffort(
  sql: SQL,
  config: ResolvedWorkflowPostgresOptions
): Promise<void> {
  try {
    await sql.unsafe(
      `SET statement_timeout = ${Math.floor(config.statementTimeoutMs)}; ` +
        `SET lock_timeout = ${Math.floor(config.lockTimeoutMs)}; ` +
        `SET idle_in_transaction_session_timeout = ${Math.floor(config.idleTransactionTimeoutMs)};`
    );
  } catch {
    // Some transaction poolers disallow session-level SET; schema/transactions still work.
  }
}

/**
 * Owns the active `Bun.SQL` pool and coordinators for `PostgresWorkflowStore`,
 * serializing cold schema init and guaranteeing leak-free PgBouncer `08P01`
 * pooler fallback even under concurrent `ping()`, failover retry (`57P03`), or `close()`.
 */
export class WorkflowPgPoolManager {
  sql: SQL;
  signals: PostgresSignalCoordinator;
  leases: PostgresLeaseCoordinator;
  closed = false;

  private poolerFallbackUsed = false;
  private fallbackPromise: Promise<void> | null = null;

  constructor(private readonly config: ResolvedWorkflowPostgresOptions) {
    this.sql = createWorkflowPostgresSql(config, true);
    this.signals = new PostgresSignalCoordinator(this.sql, config.namespace);
    this.leases = new PostgresLeaseCoordinator(this.sql, config);
  }

  private swapPool(next: SQL): void {
    this.poolerFallbackUsed = true;
    this.leases.stopAll();
    this.sql = next;
    this.signals = new PostgresSignalCoordinator(next, this.config.namespace);
    this.leases = new PostgresLeaseCoordinator(next, this.config);
  }

  async ensureSchema(initSchema: (pool: SQL) => Promise<void>): Promise<void> {
    if (this.closed) throw new Error('PostgresWorkflowStore is closed');
    if (this.fallbackPromise) await this.fallbackPromise;
    if (this.closed) throw new Error('PostgresWorkflowStore is closed');
    const startedOnFallback = this.poolerFallbackUsed;
    try {
      await initSchema(this.sql);
      if (this.poolerFallbackUsed && !this.closed) {
        await applyWorkflowPgSessionTimeoutsBestEffort(this.sql, this.config);
      }
      return;
    } catch (error) {
      if (startedOnFallback || this.closed) {
        throw error;
      }
      // Either this caller hit 08P01 directly, or a concurrent sibling already swapped
      // pools and closed `prev` out from under it (e.g. ERR_POSTGRES_CONNECTION_CLOSED).
      if (!this.poolerFallbackUsed && !isUnsupportedWorkflowPgStartupParam(error)) {
        throw error;
      }
      if (!this.poolerFallbackUsed && !this.fallbackPromise) {
        const prev = this.sql;
        const next = createWorkflowPostgresSql(this.config, false);
        this.swapPool(next);
        const closing = prev.close({ timeout: 1 }).catch(() => undefined);
        const pending = closing.finally(() => {
          if (this.fallbackPromise === pending) this.fallbackPromise = null;
        });
        this.fallbackPromise = pending;
      }
      if (this.fallbackPromise) await this.fallbackPromise;
      if (this.closed) throw new Error('PostgresWorkflowStore is closed');
      await initSchema(this.sql);
      if (!this.closed) {
        await applyWorkflowPgSessionTimeoutsBestEffort(this.sql, this.config);
      }
    }
  }

  async close(): Promise<void> {
    if (this.closed) return;
    this.closed = true;
    this.leases.stopAll();
    const pendingFallback = this.fallbackPromise;
    await Promise.all([this.sql.close({ timeout: 5 }), pendingFallback?.catch(() => undefined)]);
  }
}
