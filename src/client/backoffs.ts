import type { BackoffOptions } from './types/options';
import type { BackoffStrategy } from './types/worker';
import type { Job } from './job';

type BuiltinBackoffStrategy = (
  attemptsMade: number,
  type?: string,
  err?: Error,
  job?: Job
) => number;

type BuiltinBackoffFactory = (delay: number, jitter?: number) => BuiltinBackoffStrategy;

function normalizeJitter(jitter: number): number {
  if (!Number.isFinite(jitter) || jitter < 0 || jitter > 1) {
    throw new RangeError('backoff jitter must be a finite number between 0 and 1');
  }
  return jitter;
}

function applyJitter(delay: number, jitter: number): number {
  const safeJitter = normalizeJitter(jitter);
  if (safeJitter > 0) {
    const minDelay = delay * (1 - safeJitter);
    return Math.floor(Math.random() * delay * safeJitter + minDelay);
  }
  return delay;
}

/**
 * BullMQ v5 compatible Backoffs utility class for normalizing and calculating
 * fixed, exponential (with optional jitter), and custom retry backoff delays.
 */
export class Backoffs {
  static readonly builtinStrategies: Record<'fixed' | 'exponential', BuiltinBackoffFactory> = {
    fixed(delay: number, jitter = 0): BuiltinBackoffStrategy {
      const safeJitter = normalizeJitter(jitter);
      return () => applyJitter(delay, safeJitter);
    },
    exponential(delay: number, jitter = 0): BuiltinBackoffStrategy {
      const safeJitter = normalizeJitter(jitter);
      return (attemptsMade: number) => {
        const safeAttempts = Number.isFinite(attemptsMade)
          ? Math.max(1, Math.floor(attemptsMade))
          : 1;
        const baseDelay = Math.round(Math.pow(2, safeAttempts - 1) * delay);
        return applyJitter(baseDelay, safeJitter);
      };
    },
  };

  static normalize(backoff?: number | BackoffOptions): BackoffOptions | undefined {
    if (typeof backoff === 'number' && Number.isFinite(backoff)) {
      return { type: 'fixed', delay: backoff };
    }
    if (backoff && typeof backoff === 'object') {
      return backoff;
    }
    return undefined;
  }

  static calculate(
    backoff: BackoffOptions | undefined,
    attemptsMade: number,
    err: Error,
    job?: Job,
    customStrategy?: BackoffStrategy
  ): Promise<number> | number | undefined {
    if (!backoff) return undefined;
    if (backoff.type === 'fixed' || backoff.type === 'exponential') {
      const factory =
        backoff.type === 'fixed'
          ? Backoffs.builtinStrategies.fixed
          : Backoffs.builtinStrategies.exponential;
      const strategy = factory(backoff.delay ?? 0, backoff.jitter ?? 0);
      return strategy(attemptsMade, backoff.type, err, job);
    }
    if (customStrategy) {
      return customStrategy(attemptsMade, backoff.type, err, job);
    }
    throw new Error(
      `Unknown backoff strategy ${backoff.type}. If a custom backoff strategy is used, specify it when the queue is created.`
    );
  }
}
