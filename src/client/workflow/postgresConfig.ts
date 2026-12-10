/**
 * Configuration validation and rollback-certain transaction retry for the
 * PostgreSQL workflow store.
 */

import type { SQL, TransactionSQL } from 'bun';
import type { WorkflowPostgresOptions } from './eventTypes';

export type { WorkflowPostgresOptions } from './eventTypes';

export interface ResolvedWorkflowPostgresOptions {
  readonly url: string;
  readonly namespace: string;
  readonly ownerId: string;
  readonly poolSize: number;
  readonly statementTimeoutMs: number;
  readonly lockTimeoutMs: number;
  readonly idleTransactionTimeoutMs: number;
  readonly leaseDurationMs: number;
  readonly waitSweepIntervalMs: number;
  readonly recoverySweepIntervalMs: number;
  readonly orphanGraceMs: number;
}

const DEFAULT_NAMESPACE = 'default';
const DEFAULT_POOL_SIZE = 10;
const DEFAULT_STATEMENT_TIMEOUT_MS = 30_000;
const DEFAULT_LOCK_TIMEOUT_MS = 10_000;
const DEFAULT_IDLE_TX_TIMEOUT_MS = 30_000;
const DEFAULT_LEASE_DURATION_MS = 30_000;
const DEFAULT_WAIT_SWEEP_INTERVAL_MS = 1_000;
const DEFAULT_RECOVERY_SWEEP_INTERVAL_MS = 5_000;

const MAX_TX_ATTEMPTS = 3;
const MAX_FAILOVER_ATTEMPTS = 4;
const FAILOVER_BACKOFF_MS = [200, 500, 1000] as const;
const RETRYABLE_SQL_STATES = new Set(['40001', '40P01', '55P03']);
const FAILOVER_SQL_STATES = new Set(['08001', '08004', '25006', '57P03']);
const FAILOVER_ERROR_CODES = new Set([
  'ERR_POSTGRES_CONNECTION_TIMEOUT',
  'ERR_POSTGRES_CONNECTION_REFUSED',
  'ERR_POSTGRES_CONNECTION_FAILED',
]);
const TRANSIENT_SQL_STATES = new Set([
  '08000',
  '08001',
  '08003',
  '08004',
  '08006',
  '25006',
  '40001',
  '40P01',
  '55P03',
  '57P01',
  '57P02',
  '57P03',
]);
const TRANSIENT_ERROR_CODES = new Set([
  'ERR_POSTGRES_CONNECTION_CLOSED',
  'ERR_POSTGRES_CONNECTION_TIMEOUT',
  'ERR_POSTGRES_CONNECTION_REFUSED',
  'ERR_POSTGRES_CONNECTION_FAILED',
  'ERR_POSTGRES_IDLE_TIMEOUT',
  'ERR_POSTGRES_LIFETIME_TIMEOUT',
  'ECONNREFUSED',
  'ECONNRESET',
  'ETIMEDOUT',
  'EPIPE',
]);

function positiveInt(
  value: number | undefined,
  fallback: number,
  name: string,
  min: number,
  max: number
): number {
  const resolved = value ?? fallback;
  if (!Number.isSafeInteger(resolved) || resolved < min || resolved > max) {
    throw new RangeError(
      `Workflow PostgreSQL "${name}" must be an integer between ${min} and ${max}`
    );
  }
  return resolved;
}

function validateUrl(raw: unknown): string {
  if (typeof raw !== 'string') {
    throw new Error('Workflow PostgreSQL "url" must be a non-empty connection string');
  }
  const url = raw.trim();
  if (!url) throw new Error('Workflow PostgreSQL "url" must be a non-empty connection string');
  let parsed: URL;
  try {
    parsed = new URL(url);
  } catch {
    throw new Error('Workflow PostgreSQL "url" is not a valid URL');
  }
  if (parsed.protocol !== 'postgres:' && parsed.protocol !== 'postgresql:') {
    throw new Error('Workflow PostgreSQL "url" must use the postgres:// or postgresql:// scheme');
  }
  return url;
}

function validateNamespace(raw: unknown): string {
  if (raw !== undefined && typeof raw !== 'string') {
    throw new RangeError('Workflow PostgreSQL "namespace" must be 1 to 128 non-whitespace chars');
  }
  const namespace = (raw ?? DEFAULT_NAMESPACE).trim();
  if (!namespace || namespace.length > 128) {
    throw new RangeError('Workflow PostgreSQL "namespace" must be 1 to 128 non-whitespace chars');
  }
  return namespace;
}

export function resolveWorkflowPostgresOptions(
  input: string | WorkflowPostgresOptions
): ResolvedWorkflowPostgresOptions {
  if (typeof input !== 'string' && (input === null || typeof input !== 'object')) {
    throw new Error(
      'Workflow PostgreSQL options must be a connection string or configuration object'
    );
  }
  const opts: WorkflowPostgresOptions = typeof input === 'string' ? { url: input } : input;
  const leaseDurationMs = positiveInt(
    opts.leaseDurationMs,
    DEFAULT_LEASE_DURATION_MS,
    'leaseDurationMs',
    250,
    600_000
  );
  return {
    url: validateUrl(opts.url),
    namespace: validateNamespace(opts.namespace),
    ownerId: `wf:${process.pid}:${crypto.randomUUID()}`,
    poolSize: positiveInt(opts.poolSize, DEFAULT_POOL_SIZE, 'poolSize', 1, 100),
    statementTimeoutMs: positiveInt(
      opts.statementTimeoutMs,
      DEFAULT_STATEMENT_TIMEOUT_MS,
      'statementTimeoutMs',
      100,
      300_000
    ),
    lockTimeoutMs: positiveInt(
      opts.lockTimeoutMs,
      DEFAULT_LOCK_TIMEOUT_MS,
      'lockTimeoutMs',
      100,
      300_000
    ),
    idleTransactionTimeoutMs: positiveInt(
      opts.idleTransactionTimeoutMs,
      DEFAULT_IDLE_TX_TIMEOUT_MS,
      'idleTransactionTimeoutMs',
      100,
      600_000
    ),
    leaseDurationMs,
    waitSweepIntervalMs: positiveInt(
      opts.waitSweepIntervalMs,
      DEFAULT_WAIT_SWEEP_INTERVAL_MS,
      'waitSweepIntervalMs',
      0,
      600_000
    ),
    recoverySweepIntervalMs: positiveInt(
      opts.recoverySweepIntervalMs,
      DEFAULT_RECOVERY_SWEEP_INTERVAL_MS,
      'recoverySweepIntervalMs',
      0,
      600_000
    ),
    orphanGraceMs: positiveInt(
      opts.orphanGraceMs,
      Math.min(leaseDurationMs, 5_000),
      'orphanGraceMs',
      250,
      600_000
    ),
  };
}

function extractSqlState(error: unknown): string | null {
  if (typeof error !== 'object' || error === null) return null;
  const record = error as Record<string, unknown>;
  for (const field of ['errno', 'sqlState', 'code']) {
    const value = record[field];
    if (typeof value === 'string' && /^[0-9A-Z]{5}$/.test(value)) return value;
  }
  return null;
}

function matchesWorkflowPgError(
  error: unknown,
  errorCodes: ReadonlySet<string>,
  sqlStates: ReadonlySet<string>,
  depth = 0
): boolean {
  if (typeof error !== 'object' || error === null) return false;
  const record = error as Record<string, unknown>;
  if (typeof record.code === 'string' && errorCodes.has(record.code)) return true;
  if (typeof record.errno === 'string' && errorCodes.has(record.errno)) return true;
  const state = extractSqlState(error);
  if (state !== null && sqlStates.has(state)) return true;
  if (depth < 4 && record.cause !== undefined && record.cause !== error) {
    return matchesWorkflowPgError(record.cause, errorCodes, sqlStates, depth + 1);
  }
  return false;
}

/**
 * True only for pre-commit connection-establishment or read-only standby failover
 * errors that guarantee zero mutation occurred on PostgreSQL.
 */
export function isRetryableWorkflowPgFailoverError(error: unknown): boolean {
  return matchesWorkflowPgError(error, FAILOVER_ERROR_CODES, FAILOVER_SQL_STATES);
}

/**
 * True for transient PostgreSQL connection, shutdown, failover, or lock/serialization
 * errors on internal store operations (not rollback-certain; do not use for tx replay).
 */
export function isTransientWorkflowPgError(error: unknown, depth = 0): boolean {
  return matchesWorkflowPgError(error, TRANSIENT_ERROR_CODES, TRANSIENT_SQL_STATES, depth);
}

/** Retry rollback-certain failover/startup errors during live primary promotion. */
export async function runWorkflowPgFailoverRetry<T>(
  operation: () => Promise<T>,
  isClosed: () => boolean = () => false,
  sleepFn: (ms: number) => Promise<void> = (ms) => Bun.sleep(ms)
): Promise<T> {
  for (let attempt = 1; ; attempt++) {
    try {
      return await operation();
    } catch (error) {
      if (
        attempt >= MAX_FAILOVER_ATTEMPTS ||
        isClosed() ||
        !isRetryableWorkflowPgFailoverError(error)
      ) {
        throw error;
      }
      const baseMs = FAILOVER_BACKOFF_MS[attempt - 1] ?? 1000;
      const jitterMs = Math.floor(Math.random() * 150);
      await sleepFn(baseMs + jitterMs);
      if (isClosed()) throw error;
    }
  }
}

export interface WorkflowPgTxOptions {
  readonly retryFailover?: boolean;
  readonly isClosed?: () => boolean;
  readonly sleepFn?: (ms: number) => Promise<void>;
}

/** Replay an auto-commit SQL statement on PostgreSQL errors that guarantee rollback. */
export async function runWorkflowPgStatement<T>(
  operation: () => Promise<T>,
  options?: WorkflowPgTxOptions
): Promise<T> {
  const execOp = async (): Promise<T> => {
    for (let attempt = 1; ; attempt++) {
      try {
        return await operation();
      } catch (error) {
        const state = extractSqlState(error);
        if (attempt >= MAX_TX_ATTEMPTS || !state || !RETRYABLE_SQL_STATES.has(state)) {
          throw error;
        }
        const delay = 10 * 2 ** (attempt - 1) + Math.floor(Math.random() * 10);
        await (options?.sleepFn ?? Bun.sleep)(delay);
      }
    }
  };
  if (options?.retryFailover) {
    return await runWorkflowPgFailoverRetry(execOp, options.isClosed, options.sleepFn);
  }
  return await execOp();
}

/** Replay a transaction only on PostgreSQL errors that guarantee rollback. */
export async function runWorkflowPgTx<T>(
  sql: SQL,
  operation: (tx: TransactionSQL) => Promise<T>,
  options?: WorkflowPgTxOptions
): Promise<T> {
  return await runWorkflowPgStatement(() => sql.begin(operation), options);
}
