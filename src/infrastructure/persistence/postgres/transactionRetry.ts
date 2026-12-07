import type { TransactionSQL } from 'bun';
import { storageLog } from '../../../shared/logger';
import type { PostgresContext } from './context';
import {
  beginMetricPruneTracking,
  commitMetricPruneTracking,
  discardMetricPruneTracking,
} from './metricWrites';

const MAX_TRANSACTION_ATTEMPTS = 2;
export const POSTGRES_STARTUP_TRANSACTION_ATTEMPTS = 5;
export const POSTGRES_OPERATION_ABORTED_ERROR = 'PostgreSQL operation aborted';
const MAX_RETRY_DELAY_MS = 1_000;
const RETRYABLE_SQL_STATES = new Set(['40001', '40P01', '55P03']);

export interface PostgresTransactionRetryOptions {
  readonly maxAttempts?: number;
  readonly maxElapsedMs?: number;
  readonly signal?: AbortSignal;
}

export function assertPostgresOperationNotAborted(signal?: AbortSignal): void {
  if (signal?.aborted) throw new Error(POSTGRES_OPERATION_ABORTED_ERROR);
}

export function postgresErrorSqlState(error: unknown): string | null {
  if (typeof error !== 'object' || error === null) return null;
  const record = error as Record<string, unknown>;
  for (const field of ['errno', 'sqlState', 'code']) {
    const value = record[field];
    if (typeof value === 'string' && /^[0-9A-Z]{5}$/.test(value)) return value;
  }
  return null;
}

/** Retry only PostgreSQL failures that guarantee the current transaction was aborted. */
export function isRetryablePostgresTransactionError(error: unknown): boolean {
  const state = postgresErrorSqlState(error);
  return state !== null && RETRYABLE_SQL_STATES.has(state);
}

function resolveMaxAttempts(value: number | undefined): number {
  if (value === undefined || !Number.isFinite(value)) return MAX_TRANSACTION_ATTEMPTS;
  return Math.max(1, Math.floor(value));
}

function resolveMaxElapsedMs(value: number | undefined): number | null {
  if (value === undefined || !Number.isFinite(value)) return null;
  return Math.max(0, value);
}

function retryDelayMs(failedAttempt: number): number {
  const base = Math.min(MAX_RETRY_DELAY_MS, 10 * 2 ** (failedAttempt - 1));
  return base + Math.floor(Math.random() * base);
}

export function sleepBeforeRetry(delayMs: number, signal?: AbortSignal): Promise<void> {
  if (!signal) return Bun.sleep(delayMs);
  if (signal.aborted) return Promise.reject(new Error(POSTGRES_OPERATION_ABORTED_ERROR));
  return new Promise<void>((resolve, reject) => {
    const onAbort = (): void => {
      clearTimeout(timer);
      reject(new Error(POSTGRES_OPERATION_ABORTED_ERROR));
    };
    const timer = setTimeout(() => {
      signal.removeEventListener('abort', onAbort);
      resolve();
    }, delayMs);
    signal.addEventListener('abort', onAbort, { once: true });
  });
}

/** Replay the complete callback after rollback-certain contention, never after ambiguous I/O. */
export async function runPostgresTransactionWithRetry<T>(
  ctx: PostgresContext,
  operation: (tx: TransactionSQL) => Promise<T>,
  options?: PostgresTransactionRetryOptions
): Promise<T> {
  const maxAttempts = resolveMaxAttempts(options?.maxAttempts);
  const maxElapsedMs = resolveMaxElapsedMs(options?.maxElapsedMs);
  const signal = options?.signal;
  const startedAt = maxElapsedMs !== null ? performance.now() : 0;

  for (let attempt = 1; ; attempt++) {
    assertPostgresOperationNotAborted(signal);
    let trackedTx: TransactionSQL | null = null;
    try {
      const result = await ctx.sql.begin(async (tx) => {
        trackedTx = tx;
        beginMetricPruneTracking(tx);
        assertPostgresOperationNotAborted(signal);
        const value = await operation(tx);
        assertPostgresOperationNotAborted(signal);
        return value;
      });
      if (trackedTx) commitMetricPruneTracking(ctx, trackedTx);
      return result;
    } catch (error) {
      if (trackedTx) discardMetricPruneTracking(trackedTx);
      const elapsedMs = maxElapsedMs !== null ? performance.now() - startedAt : 0;
      if (
        attempt >= maxAttempts ||
        !isRetryablePostgresTransactionError(error) ||
        (maxElapsedMs !== null && elapsedMs >= maxElapsedMs)
      ) {
        throw error;
      }
      assertPostgresOperationNotAborted(signal);
      const delayMs = retryDelayMs(attempt);
      if (maxElapsedMs !== null && elapsedMs + delayMs >= maxElapsedMs) {
        throw error;
      }
      storageLog.warn('Retrying PostgreSQL transaction after rollback', {
        failedAttempt: attempt,
        maxAttempts,
        sqlState: postgresErrorSqlState(error),
      });
      await sleepBeforeRetry(delayMs, signal);
    }
  }
}
