/**
 * BullMQ `WorkerOptions.settings.backoffStrategy(attemptsMade, type, err, job)`
 * evaluation for legacy `Worker` (`bunqueue-client/legacy`).
 */

import type { Job } from './job.js';
import type { KeepJobsPolicy } from './keep-jobs.js';
import {
  type BackoffStrategy,
  buildFailCommand,
  isUnrecoverableError,
  normalizeProcessorError,
} from './worker-types.js';

export interface CustomBackoffOutcome {
  readonly forceUnrecoverable: boolean;
  readonly retryDelay?: number;
}

function attachBackoffContext(err: Error, jobId: string): Error {
  try {
    return Object.assign(err, { context: 'backoff-strategy', jobId });
  } catch {
    return Object.assign(new Error(err.message, { cause: err }), {
      name: err.name,
      stack: err.stack,
      context: 'backoff-strategy',
      jobId,
    });
  }
}

function readCustomBackoffType(raw: Record<string, unknown>): string | undefined {
  const cfg = raw.backoffConfig;
  if (!cfg || typeof cfg !== 'object' || Array.isArray(cfg)) return undefined;
  const type = (cfg as Record<string, unknown>).type;
  if (
    typeof type !== 'string' ||
    type.trim().length === 0 ||
    type === 'fixed' ||
    type === 'exponential'
  ) {
    return undefined;
  }
  return type;
}

/**
 * Evaluate a custom `backoffStrategy` for retryable failures whose `raw.backoffConfig.type`
 * is custom (non-empty and neither `'fixed'` nor `'exponential'`).
 * Returning `-1` marks the failure unrecoverable; finite `>= 0` returns exact `retryDelay` ms;
 * throws or invalid return values emit a worker `'error'` and safely fall back to broker backoff.
 */
export async function resolveCustomBackoff<T>(
  job: Job<T>,
  processorError: unknown,
  strategy: BackoffStrategy | undefined,
  emitError: (err: Error) => void
): Promise<CustomBackoffOutcome> {
  if (!strategy || isUnrecoverableError(processorError)) {
    return { forceUnrecoverable: false };
  }
  const type = readCustomBackoffType(job.raw);
  if (!type) return { forceUnrecoverable: false };

  const attemptsMade = job.attempts + 1;
  const maxAttempts = job.raw.maxAttempts !== undefined ? job.maxAttempts : 3;
  if (attemptsMade >= maxAttempts) return { forceUnrecoverable: false };

  const error = normalizeProcessorError(processorError);
  let delay: number;
  try {
    delay = await strategy(attemptsMade, type, error, job as unknown as Job);
  } catch (strategyErr) {
    const wrapped = strategyErr instanceof Error ? strategyErr : new Error(String(strategyErr));
    emitError(attachBackoffContext(wrapped, job.id));
    return { forceUnrecoverable: false };
  }

  if (delay === -1) return { forceUnrecoverable: true };
  if (typeof delay === 'number' && Number.isFinite(delay) && delay >= 0) {
    return { forceUnrecoverable: false, retryDelay: delay === 0 ? 0 : Math.round(delay) };
  }

  emitError(
    attachBackoffContext(
      new RangeError(
        `backoffStrategy must return a non-negative finite number or -1 (got ${String(delay)})`
      ),
      job.id
    )
  );
  return { forceUnrecoverable: false };
}

/** Resolve custom backoff strategy (when applicable) and build the wire FAIL command. */
export async function buildWorkerFailCommand<T>(
  job: Job<T>,
  token: string,
  processorError: unknown,
  opts: {
    readonly removeOnFail?: KeepJobsPolicy;
    readonly backoffStrategy?: BackoffStrategy;
    readonly onError: (err: Error) => void;
  }
): Promise<{ error: Error; command: Record<string, unknown> & { cmd: string } }> {
  const custom = await resolveCustomBackoff(
    job,
    processorError,
    opts.backoffStrategy,
    opts.onError
  );
  return buildFailCommand(
    job.id,
    token,
    processorError,
    opts.removeOnFail,
    custom.retryDelay,
    custom.forceUnrecoverable
  );
}
