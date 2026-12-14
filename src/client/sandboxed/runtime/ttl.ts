import { processingTimeoutDelay } from '../../../domain/job/timeoutRule';
import type { Job as DomainJob } from '../../../domain/types/job';
import { safeTimeout } from '../../../shared/timers';
import type { JobTtlMap } from '../../types';
import { formatWorkerTtlError, resolveWorkerTtl } from '../../worker/workerTtl';
import type { WorkerProcess } from '../types';

export interface SandboxTimerOptions {
  readonly timeout: number;
  readonly ttl: number | JobTtlMap | undefined;
  readonly killGraceMs: number;
}

/** Resolve effective timeout as the min of worker timeout and broker per-job timeout. */
export function resolveEffectiveTimeout(
  workerTimeoutOption: number,
  job: DomainJob
): number | null {
  const workerTimeout = workerTimeoutOption > 0 ? workerTimeoutOption : null;
  const jobTimeout = processingTimeoutDelay(job);
  if (jobTimeout === null) return workerTimeout;
  const clamped = Math.max(0, jobTimeout);
  return workerTimeout === null ? clamped : Math.min(workerTimeout, clamped);
}

/** Bounded grace window for cooperative abort + Observable checkpoint drain before hard kill. */
export function resolveSandboxTtlGraceMs(killGraceMs: number): number {
  return Math.min(Math.max(killGraceMs, 250), 2_000);
}

/** Clear and null out all active per-job timers on a sandbox worker slot. */
export function clearWorkerTimer(worker: WorkerProcess): void {
  if (worker.timeoutId) {
    worker.timeoutId.clear();
    worker.timeoutId = null;
  }
  if (worker.ttlTimer) {
    worker.ttlTimer.clear();
    worker.ttlTimer = null;
  }
  if (worker.ttlGraceTimer) {
    worker.ttlGraceTimer.clear();
    worker.ttlGraceTimer = null;
  }
}

/**
 * Arm per-job timeout and worker-side TTL timers on a sandbox slot.
 *
 * When `workerTtlMs` is strictly shorter than `effectiveTimeout` (or no timeout applies),
 * expiration first posts a cooperative `{ type: 'abort' }` so Observable processors
 * unsubscribe and flush checkpoints over IPC without killing healthy threads, then arms a
 * bounded grace timer that falls back to `onTimeout` for wedged CPU loops.
 */
export function armSandboxJobTimers(
  worker: WorkerProcess,
  job: DomainJob,
  deliveryId: number,
  options: SandboxTimerOptions,
  onTimeout: (worker: WorkerProcess, job: DomainJob, ms: number, customError?: string) => void
): void {
  const effectiveTimeout = resolveEffectiveTimeout(options.timeout, job);
  if (effectiveTimeout !== null) {
    worker.timeoutId = safeTimeout(() => {
      onTimeout(worker, job, effectiveTimeout, worker.ttlError);
    }, effectiveTimeout);
  }
  const workerTtlMs = resolveWorkerTtl(options.ttl, job.name);
  if (workerTtlMs === null) return;
  if (effectiveTimeout !== null && effectiveTimeout <= workerTtlMs) return;

  const jobIdStr = String(job.id);
  const ttlMessage = formatWorkerTtlError(jobIdStr, workerTtlMs).message;
  const graceMs = resolveSandboxTtlGraceMs(options.killGraceMs);
  worker.ttlTimer = safeTimeout(() => {
    worker.ttlTimer = null;
    if (worker.currentJob !== job || worker.settling || worker.terminated) return;
    worker.ttlError = ttlMessage;
    if (worker.dispatched) {
      try {
        worker.worker.postMessage({
          type: 'abort',
          jobId: jobIdStr,
          deliveryId,
          reason: ttlMessage,
        });
      } catch {
        // Thread exited before abort could be delivered; grace fallback or crash handler settles.
      }
    }
    worker.ttlGraceTimer = safeTimeout(() => {
      worker.ttlGraceTimer = null;
      if (worker.currentJob !== job || worker.settling || worker.terminated) return;
      onTimeout(worker, job, workerTtlMs, ttlMessage);
    }, graceMs);
  }, workerTtlMs);
}
