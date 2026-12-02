/**
 * Timing primitives used while running a workflow step.
 *
 * Kept separate from runner.ts so the runner stays focused on state transitions.
 */

import { clampTimerDelay } from '../../shared/timers';
import { clock, type TimerHandle } from './clock';
import { describeError } from './identity';
import type { RetryBackoffOptions } from './types';

const DEFAULT_BACKOFF_BASE_MS = 500;
const DEFAULT_BACKOFF_MAX_MS = 30_000;

/** Exponential retry backoff with optional custom base/max/jitter. */
export function retryBackoffDelay(
  attempt: number,
  backoffOrBaseMs?: number | RetryBackoffOptions,
  legacyMaxMs?: number
): number {
  let baseMs = DEFAULT_BACKOFF_BASE_MS;
  let maxMs = legacyMaxMs ?? DEFAULT_BACKOFF_MAX_MS;
  let jitter = true;

  if (typeof backoffOrBaseMs === 'number') {
    baseMs = backoffOrBaseMs;
    if (legacyMaxMs === undefined) maxMs = Math.max(DEFAULT_BACKOFF_MAX_MS, backoffOrBaseMs);
  } else if (backoffOrBaseMs !== undefined) {
    baseMs = backoffOrBaseMs.baseMs ?? DEFAULT_BACKOFF_BASE_MS;
    maxMs = backoffOrBaseMs.maxMs ?? Math.max(DEFAULT_BACKOFF_MAX_MS, baseMs);
    jitter = backoffOrBaseMs.jitter ?? true;
  }

  const delay = Math.min(baseMs * 2 ** (attempt - 1), maxMs);
  return jitter ? delay + delay * 0.5 * clock().random() : delay;
}

/** Sleep for `ms` milliseconds, resolving early if `signal` aborts. */
export function sleepAbortable(ms: number, signal?: AbortSignal): Promise<void> {
  if (signal?.aborted) return Promise.resolve();
  if (!(ms > 0) || !Number.isFinite(ms)) return Promise.resolve();
  return new Promise<void>((resolve) => {
    let done = false;
    const finish = (): void => {
      if (done) return;
      done = true;
      signal?.removeEventListener('abort', onAbort);
      clock().clearTimeout(timer);
      resolve();
    };
    const onAbort = (): void => finish();
    const timer = clock().setTimeout(finish, clampTimerDelay(ms));
    signal?.addEventListener('abort', onAbort, { once: true });
  });
}

/**
 * Bound a value or PromiseLike without passing an overflowing delay to the runtime.
 *
 * Long deadlines are re-armed in platform-sized chunks. Promise.resolve is
 * intentional: it assimilates userland thenables as well as native promises.
 */
export function runWithTimeout<T>(
  value: PromiseLike<T> | T,
  timeoutMs: number,
  controller?: AbortController
): Promise<T> {
  const operation = Promise.resolve(value);
  if (!(timeoutMs > 0) || !Number.isFinite(timeoutMs)) return operation;

  const scheduler = clock();
  const deadline = scheduler.now() + timeoutMs;
  if (!Number.isFinite(deadline)) return operation;

  return new Promise<T>((resolve, reject) => {
    let timer: TimerHandle | undefined;
    let settled = false;

    const clearTimer = () => {
      if (timer) scheduler.clearTimeout(timer);
      timer = undefined;
    };
    const onTimeout = () => {
      if (settled) return;
      const remaining = deadline - scheduler.now();
      if (remaining > 0) {
        timer = scheduler.setTimeout(onTimeout, clampTimerDelay(remaining));
        return;
      }
      settled = true;
      timer = undefined;
      const error = new Error(`Step timed out after ${timeoutMs}ms`);
      controller?.abort(error);
      reject(error);
    };

    timer = scheduler.setTimeout(onTimeout, clampTimerDelay(timeoutMs));
    operation.then(
      (result) => {
        if (settled) return;
        settled = true;
        clearTimer();
        resolve(result);
      },
      (reason: unknown) => {
        if (settled) return;
        settled = true;
        clearTimer();
        reject(reason instanceof Error ? reason : new Error(describeError(reason)));
      }
    );
  });
}
