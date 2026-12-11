import type { EventEmitter } from 'node:events';
import type { Job as InternalJob } from '../../domain/types/job';
import type { BackoffStrategy, FlowJobData, Job } from '../types';
import { safeEmitWorkerError } from './safeEmit';

export interface CustomBackoffOutcome {
  readonly unrecoverable: boolean;
  readonly retryDelay?: number;
}

/**
 * Evaluate BullMQ `WorkerOptions.settings.backoffStrategy(attemptsMade, type, err, job)`
 * for retryable failures whose `backoffConfig.type` is custom (not `'fixed'`/`'exponential'`).
 * Returning `-1` marks the failure unrecoverable; finite `>= 0` returns exact `retryDelay` ms;
 * throws or invalid return values emit a worker `'error'` and safely fall back to broker backoff.
 */
export async function resolveCustomBackoff<T extends FlowJobData>(
  internalJob: InternalJob,
  error: Error,
  job: Job<T>,
  strategy: BackoffStrategy | undefined,
  emitter: EventEmitter
): Promise<CustomBackoffOutcome> {
  if (!strategy) return { unrecoverable: false };
  const config = internalJob.backoffConfig;
  if (
    !config ||
    typeof config.type !== 'string' ||
    config.type.trim().length === 0 ||
    config.type === 'fixed' ||
    config.type === 'exponential'
  ) {
    return { unrecoverable: false };
  }
  const attemptsMade = internalJob.attempts + 1;
  if (attemptsMade >= internalJob.maxAttempts) return { unrecoverable: false };

  let delay: number;
  try {
    delay = await strategy(attemptsMade, config.type, error, job as unknown as Job);
  } catch (strategyErr) {
    const wrapped = strategyErr instanceof Error ? strategyErr : new Error(String(strategyErr));
    let withCtx: Error;
    try {
      withCtx = Object.assign(wrapped, {
        context: 'backoff-strategy',
        jobId: String(internalJob.id),
      });
    } catch {
      withCtx = Object.assign(new Error(wrapped.message, { cause: wrapped }), {
        name: wrapped.name,
        stack: wrapped.stack,
        context: 'backoff-strategy',
        jobId: String(internalJob.id),
      });
    }
    safeEmitWorkerError(emitter, withCtx);
    return { unrecoverable: false };
  }

  if (delay === -1) return { unrecoverable: true };
  if (typeof delay === 'number' && Number.isFinite(delay) && delay >= 0) {
    return { unrecoverable: false, retryDelay: delay === 0 ? 0 : Math.round(delay) };
  }
  safeEmitWorkerError(
    emitter,
    Object.assign(
      new RangeError(
        `backoffStrategy must return a non-negative finite number or -1 (got ${String(delay)})`
      ),
      { context: 'backoff-strategy', jobId: String(internalJob.id) }
    )
  );
  return { unrecoverable: false };
}
