import { SQL } from 'bun';
import type { PostgresContext } from './context';
import type { ResolvedPostgresStorageConfig } from './types';

export interface PostgresConnectionOptions {
  readonly includeSessionTimeouts?: boolean;
  readonly max?: number;
  readonly connectionTimeout?: number;
}

const UNSUPPORTED_STARTUP_RE = /unsupported startup parameter/i;

/**
 * True when PgBouncer, AWS RDS Proxy, or another PostgreSQL pooler rejects
 * session timeout options inside the startup packet (`08P01`).
 */
export function isUnsupportedStartupParameterError(error: unknown, depth = 0): boolean {
  if (depth > 4 || typeof error !== 'object' || error === null) return false;
  const record = error as Record<string, unknown>;
  if (typeof record.message === 'string' && UNSUPPORTED_STARTUP_RE.test(record.message)) {
    return true;
  }
  return record.cause !== undefined && isUnsupportedStartupParameterError(record.cause, depth + 1);
}

function resolvePositiveInt(value: number | undefined, fallback: number): number {
  return value !== undefined && Number.isFinite(value) && value >= 1
    ? Math.floor(value)
    : Math.max(1, Math.floor(fallback));
}

function resolvePositiveSeconds(value: number | undefined, fallback: number): number {
  return value !== undefined && Number.isFinite(value) && value >= 1 ? value : fallback;
}

export function createPostgresConnection(
  config: ResolvedPostgresStorageConfig,
  options: PostgresConnectionOptions = {}
): SQL {
  const includeSessionTimeouts = options.includeSessionTimeouts !== false;
  const connection: Record<string, string | number> = {
    application_name: `bunqueue:${config.brokerId}`.slice(0, 63),
  };
  if (includeSessionTimeouts) {
    connection.statement_timeout = config.statementTimeoutMs;
    connection.lock_timeout = config.lockTimeoutMs;
    connection.idle_in_transaction_session_timeout = config.idleTransactionTimeoutMs;
  }
  return new SQL(config.url, {
    max: resolvePositiveInt(options.max, config.poolSize),
    connectionTimeout: resolvePositiveSeconds(options.connectionTimeout, 5),
    idleTimeout: 30,
    maxLifetime: 3600,
    connection,
  });
}

/** Apply session timeouts best-effort after connecting through a pooler. */
export async function applyPostgresSessionTimeoutsBestEffort(
  sql: SQL,
  timeouts: Pick<
    ResolvedPostgresStorageConfig,
    'statementTimeoutMs' | 'lockTimeoutMs' | 'idleTransactionTimeoutMs'
  >
): Promise<void> {
  try {
    await sql.unsafe(
      `SET statement_timeout = ${Math.floor(timeouts.statementTimeoutMs)}; ` +
        `SET lock_timeout = ${Math.floor(timeouts.lockTimeoutMs)}; ` +
        `SET idle_in_transaction_session_timeout = ${Math.floor(timeouts.idleTransactionTimeoutMs)};`
    );
  } catch {
    // Some transaction poolers disallow session-level SET; schema/transactions still work.
  }
}

/**
 * Connect the store's PostgreSQL pool, automatically falling back to pooler-safe
 * startup parameters when PgBouncer or a managed proxy rejects startup timeout GUC params.
 */
export async function connectPostgresWithPoolerFallback(ctx: PostgresContext): Promise<void> {
  try {
    await ctx.sql.connect();
    if (ctx.poolerFallback) {
      await applyPostgresSessionTimeoutsBestEffort(ctx.sql, ctx.config);
    }
  } catch (error) {
    if (ctx.poolerFallback || !isUnsupportedStartupParameterError(error)) throw error;
    const rejected = ctx.sql;
    ctx.poolerFallback = true;
    ctx.sql = createPostgresConnection(ctx.config, { includeSessionTimeouts: false });
    await rejected.close({ timeout: 1 }).catch(() => undefined);
    await ctx.sql.connect();
    await applyPostgresSessionTimeoutsBestEffort(ctx.sql, ctx.config);
  }
}
