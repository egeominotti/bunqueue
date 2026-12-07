import { storageLog } from '../../../shared/logger';
import {
  PostgresBrokerIdentityInUseError,
  PostgresBrokerSessionFencedError,
} from './brokerSessions';
import type { PostgresContext } from './context';
import {
  POSTGRES_OPERATION_ABORTED_ERROR,
  assertPostgresOperationNotAborted,
  postgresErrorSqlState,
  sleepBeforeRetry,
} from './transactionRetry';
import type { ResolvedPostgresStorageConfig } from './types';

export const POSTGRES_STARTUP_CONNECTION_ATTEMPTS = 8;
export const POSTGRES_STARTUP_RETRY_MAX_ELAPSED_MS = 15_000;

const STARTUP_RETRY_BACKOFF_MS = [200, 400, 800, 1_500, 2_000, 2_000, 2_000] as const;

const STARTUP_RETRYABLE_ERROR_CODES = new Set([
  'ERR_POSTGRES_CONNECTION_CLOSED',
  'ERR_POSTGRES_CONNECTION_REFUSED',
  'ERR_POSTGRES_CONNECTION_FAILED',
  'ERR_POSTGRES_CONNECTION_TIMEOUT',
  'ERR_POSTGRES_IDLE_TIMEOUT',
  'ERR_POSTGRES_LIFETIME_TIMEOUT',
  'ECONNREFUSED',
  'ECONNRESET',
  'ETIMEDOUT',
  'EPIPE',
]);

/** Disjoint from `transactionRetry.ts` (`40001`/`40P01`/`55P03`) to prevent nested retry loops. */
const STARTUP_RETRYABLE_SQL_STATES = new Set(
  '08000 08001 08003 08004 08006 25006 57P01 57P02 57P03'.split(' ')
);

const PGBOUNCER_TRANSIENT_08P01_RE =
  /pgbouncer cannot connect to server|server conn crashed|server closed the connection unexpectedly/i;

export interface PostgresStartupRetryOptions {
  readonly maxAttempts?: number;
  readonly maxElapsedMs?: number;
  readonly startedAt?: number;
  readonly signal?: AbortSignal;
  readonly abortFirstAttempt?: boolean;
  readonly sleepFn?: (delayMs: number, signal?: AbortSignal) => Promise<void>;
}

function findRetryableStartupMeta(
  error: unknown,
  depth = 0
): { code: string | null; sqlState: string | null } | null {
  if (depth > 4 || typeof error !== 'object' || error === null) return null;
  if (
    error instanceof PostgresBrokerIdentityInUseError ||
    error instanceof PostgresBrokerSessionFencedError
  ) {
    return null;
  }
  const record = error as Record<string, unknown>;
  const code = typeof record.code === 'string' ? record.code : null;
  const errno = typeof record.errno === 'string' ? record.errno : null;
  const rawSqlState = postgresErrorSqlState(error);
  const sqlState =
    rawSqlState !== null && !STARTUP_RETRYABLE_ERROR_CODES.has(rawSqlState) ? rawSqlState : null;
  const matched =
    (code !== null && STARTUP_RETRYABLE_ERROR_CODES.has(code)) ||
    (errno !== null && STARTUP_RETRYABLE_ERROR_CODES.has(errno)) ||
    (sqlState !== null && STARTUP_RETRYABLE_SQL_STATES.has(sqlState)) ||
    (sqlState === '08P01' &&
      typeof record.message === 'string' &&
      PGBOUNCER_TRANSIENT_08P01_RE.test(record.message));
  if (matched) return { code: code ?? errno, sqlState };
  if (depth < 4 && record.cause !== undefined && record.cause !== error) {
    return findRetryableStartupMeta(record.cause, depth + 1);
  }
  return null;
}

/** True for transient connection/failover errors safe to retry during idempotent startup steps. */
export function isRetryablePostgresStartupConnectionError(error: unknown): boolean {
  return findRetryableStartupMeta(error, 0) !== null;
}

/** True when startup was aborted via `abortStartup()` / `close()` / `shutdownPostgres()`. */
export function isPostgresStartupAbortedError(error: unknown): boolean {
  return error instanceof Error && error.message === POSTGRES_OPERATION_ABORTED_ERROR;
}

export function postgresErrorLogMeta(error: unknown): {
  code: string | null;
  sqlState: string | null;
} {
  const meta = findRetryableStartupMeta(error, 0);
  if (meta) return meta;
  const rawSqlState = postgresErrorSqlState(error);
  const sqlState =
    rawSqlState !== null && !STARTUP_RETRYABLE_ERROR_CODES.has(rawSqlState) ? rawSqlState : null;
  if (typeof error !== 'object' || error === null) return { code: null, sqlState };
  const record = error as Record<string, unknown>;
  const code =
    typeof record.code === 'string'
      ? record.code
      : typeof record.errno === 'string'
        ? record.errno
        : null;
  return { code, sqlState };
}

export function resolvePostgresStartupRetryBudgetMs(
  config: Pick<ResolvedPostgresStorageConfig, 'statementTimeoutMs'>
): number {
  if (!Number.isFinite(config.statementTimeoutMs)) return POSTGRES_STARTUP_RETRY_MAX_ELAPSED_MS;
  return Math.min(Math.max(0, config.statementTimeoutMs), POSTGRES_STARTUP_RETRY_MAX_ELAPSED_MS);
}

function startupRetryDelayMs(failedAttempt: number): number {
  const index = Math.min(Math.max(0, failedAttempt - 1), STARTUP_RETRY_BACKOFF_MS.length - 1);
  const base = STARTUP_RETRY_BACKOFF_MS[index];
  return base + Math.floor(Math.random() * Math.floor(base * 0.25 + 1));
}

/** Retry an idempotent startup step across transient PostgreSQL failover/disconnects. */
export async function runPostgresStartupWithRetry<T>(
  ctx: PostgresContext,
  step: string,
  operation: () => Promise<T>,
  options?: PostgresStartupRetryOptions
): Promise<T> {
  const maxAttempts =
    options?.maxAttempts !== undefined && Number.isFinite(options.maxAttempts)
      ? Math.max(1, Math.floor(options.maxAttempts))
      : POSTGRES_STARTUP_CONNECTION_ATTEMPTS;
  const maxElapsedMs =
    options?.maxElapsedMs !== undefined && Number.isFinite(options.maxElapsedMs)
      ? Math.max(0, options.maxElapsedMs)
      : resolvePostgresStartupRetryBudgetMs(ctx.config);
  const startedAt =
    options?.startedAt !== undefined && Number.isFinite(options.startedAt)
      ? options.startedAt
      : performance.now();
  const signal = options?.signal;
  const abortFirstAttempt = options?.abortFirstAttempt !== false;
  const sleep = options?.sleepFn ?? sleepBeforeRetry;

  for (let attempt = 1; ; attempt++) {
    if (attempt > 1 || abortFirstAttempt) assertPostgresOperationNotAborted(signal);
    try {
      return await operation();
    } catch (error) {
      const elapsedMs = performance.now() - startedAt;
      const retryMeta = findRetryableStartupMeta(error);
      if (retryMeta !== null) assertPostgresOperationNotAborted(signal);
      if (attempt >= maxAttempts || retryMeta === null || elapsedMs >= maxElapsedMs) {
        throw error;
      }
      const delayMs = startupRetryDelayMs(attempt);
      if (elapsedMs + delayMs >= maxElapsedMs) throw error;
      storageLog.warn('Retrying PostgreSQL startup step after transient connection failure', {
        namespace: ctx.config.namespace,
        brokerId: ctx.config.brokerId,
        step,
        failedAttempt: attempt,
        maxAttempts,
        code: retryMeta.code,
        sqlState: retryMeta.sqlState,
        delayMs,
        error: error instanceof Error ? error.message : String(error),
      });
      await sleep(delayMs, signal);
    }
  }
}
