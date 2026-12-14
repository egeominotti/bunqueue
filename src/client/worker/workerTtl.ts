import { MAX_JOB_DURATION_MS } from '../../domain/job/optionBounds';
import type { Job as InternalJob } from '../../domain/types/job';
import { describeValue } from '../../shared/durations';
import { safeTimeout, type SafeTimer } from '../../shared/timers';
import type { JobTtlMap } from '../types/worker';
import type { AbortHandleLike } from './lazyAbort';

function assertPositiveTtlValue(value: unknown, label: string): asserts value is number {
  if (typeof value !== 'number') {
    throw new TypeError(
      `${label} must be a positive finite number <= ${MAX_JOB_DURATION_MS} (got ${describeValue(value)})`
    );
  }
  if (!Number.isFinite(value) || value <= 0 || value > MAX_JOB_DURATION_MS) {
    throw new RangeError(
      `${label} must be a positive finite number <= ${MAX_JOB_DURATION_MS} (got ${describeValue(value)})`
    );
  }
}

/**
 * Validate and defensively clone `WorkerOptions.ttl` / `SandboxedWorkerOptions.ttl`.
 *
 * Accepts `undefined`, a positive finite number `<= MAX_JOB_DURATION_MS`, or a plain
 * object mapping job names to positive finite numbers `<= MAX_JOB_DURATION_MS`.
 * Clones maps into a frozen null-prototype object so caller mutations or inherited
 * prototype keys (`toString`, `constructor`, etc.) never affect running workers.
 */
export function validateWorkerTtl(ttl: unknown, owner = 'Worker'): number | JobTtlMap | undefined {
  if (ttl === undefined) return undefined;
  if (typeof ttl === 'number') {
    assertPositiveTtlValue(ttl, `${owner}: ttl`);
    return ttl;
  }
  if (typeof ttl !== 'object' || ttl === null || Array.isArray(ttl)) {
    throw new TypeError(
      `${owner}: ttl must be a positive finite number or a Record<string, number> (got ${describeValue(ttl)})`
    );
  }
  const proto: unknown = Object.getPrototypeOf(ttl);
  if (proto !== Object.prototype && proto !== null) {
    throw new TypeError(
      `${owner}: ttl must be a positive finite number or a plain Record<string, number> (got ${describeValue(ttl)})`
    );
  }
  const cloned = Object.create(null) as JobTtlMap;
  for (const [key, value] of Object.entries(ttl)) {
    assertPositiveTtlValue(value, `${owner}: ttl[${JSON.stringify(key)}]`);
    cloned[key] = value;
  }
  return Object.freeze(cloned);
}

/** Resolve the worker-side execution TTL (in ms) for `jobName`, or `null` if none applies. */
export function resolveWorkerTtl(
  ttl: number | JobTtlMap | undefined,
  jobName: string
): number | null {
  if (ttl === undefined) return null;
  if (typeof ttl === 'number') return ttl;
  if (Object.prototype.hasOwnProperty.call(ttl, jobName)) {
    const value = ttl[jobName];
    if (typeof value === 'number' && Number.isFinite(value) && value > 0) return value;
  }
  return null;
}

/** Construct the worker-side TTL expiration error for a job delivery. */
export function formatWorkerTtlError(jobId: string, ttlMs: number): Error {
  return new Error(`Job ${jobId} exceeded worker TTL of ${ttlMs}ms`);
}

export interface DeliveryTimers {
  readonly isTimedOut: () => boolean;
  readonly getTtlError: () => Error | null;
  readonly clearTtl: () => void;
  readonly clear: () => void;
}

/**
 * Arm both broker-enforced `job.timeout` and worker-side `WorkerOptions.ttl` timers.
 *
 * - `job.timeout` sets `timedOut = true` so the worker abandons its outcome (broker owns it).
 * - `WorkerOptions.ttl` is worker-only: armed only when strictly shorter than `job.timeout`
 *   (or when no `job.timeout` applies), records `ttlError`, and aborts `controller` WITHOUT
 *   marking `timedOut` so the worker calls broker `FAIL` (and Observable checkpoints flush!).
 */
export function armDeliveryTimers(params: {
  job: Pick<InternalJob, 'id' | 'name' | 'timeout'>;
  timeoutMs: number | null;
  workerTtl: number | JobTtlMap | undefined;
  controller: AbortHandleLike;
}): DeliveryTimers {
  const { job, timeoutMs, workerTtl, controller } = params;
  const jobId = String(job.id);
  let timedOut = false;
  let ttlError: Error | null = null;
  const timeoutTimer: SafeTimer | null =
    timeoutMs !== null
      ? safeTimeout(() => {
          timedOut = true;
          controller.abort(new Error(`Job ${jobId} timed out after ${job.timeout}ms`));
        }, timeoutMs)
      : null;
  const workerTtlMs = resolveWorkerTtl(workerTtl, job.name);
  let ttlTimer: SafeTimer | null =
    workerTtlMs !== null && (timeoutMs === null || workerTtlMs < timeoutMs)
      ? safeTimeout(() => {
          ttlTimer = null;
          if (timedOut) return;
          ttlError = formatWorkerTtlError(jobId, workerTtlMs);
          controller.abort(ttlError);
        }, workerTtlMs)
      : null;
  return {
    isTimedOut: () => timedOut,
    getTtlError: () => ttlError,
    clearTtl: () => {
      ttlTimer?.clear();
      ttlTimer = null;
    },
    clear: () => {
      timeoutTimer?.clear();
      ttlTimer?.clear();
      ttlTimer = null;
    },
  };
}
