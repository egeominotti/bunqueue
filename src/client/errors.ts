/**
 * BullMQ-compatible error classes
 *
 * UnrecoverableError - Skip all retries, go directly to failed/DLQ
 * DelayedError - Move job back to delayed state instead of failing
 */

/**
 * Throw this error in a processor to skip all retries.
 * The job will go directly to failed/DLQ regardless of the attempts setting.
 */
const UNRECOVERABLE_BRAND = Symbol.for('bunqueue.unrecoverable');

export class UnrecoverableError extends Error {
  readonly [UNRECOVERABLE_BRAND] = true;

  constructor(message?: string) {
    super(message);
    this.name = 'UnrecoverableError';
  }
}

/**
 * Throw this error in a processor to move the job back to delayed state.
 * The job will not count as failed — it will be re-delayed for later processing.
 */
export class DelayedError extends Error {
  constructor(message?: string) {
    super(message);
    this.name = 'DelayedError';
  }
}

/** Marker thrown after a processor rate-limits and wants the job moved back to wait. */
export class RateLimitError extends Error {
  constructor(message = 'Group rate limited') {
    super(message);
    this.name = 'RateLimitError';
  }
}

/**
 * Throw this error in a processor to move an active job back to waiting state
 * without counting it as a failed attempt.
 */
export class WaitingError extends Error {
  constructor(message = 'bunqueue:movedToWait') {
    super(message);
    this.name = 'WaitingError';
  }
}

/**
 * Throw this error in a processor after moving an active job to waiting-children
 * (or to keep it parked on pending children) without failing the job.
 */
export class WaitingChildrenError extends Error {
  constructor(message = 'bunqueue:movedToWaitingChildren') {
    super(message);
    this.name = 'WaitingChildrenError';
  }
}

/** Check whether a thrown value (including cross-realm errors) is an UnrecoverableError. */
export function isUnrecoverableError(error: unknown): boolean {
  if (error instanceof UnrecoverableError) return true;
  if (typeof error !== 'object' || error === null) return false;
  if ((error as Record<symbol, unknown>)[UNRECOVERABLE_BRAND] === true) return true;
  return (error as { name?: unknown }).name === 'UnrecoverableError';
}

/** Normalize any thrown value into an Error while preserving cross-realm Error name/message/stack. */
export function normalizeThrownError(error: unknown): Error {
  if (error instanceof Error) return error;
  if (
    typeof error === 'object' &&
    error !== null &&
    (Object.prototype.toString.call(error) === '[object Error]' ||
      typeof (error as { name?: unknown }).name === 'string')
  ) {
    const rec = error as { name?: unknown; message?: unknown; stack?: unknown };
    const wrapped = new Error(typeof rec.message === 'string' ? rec.message : String(error));
    if (typeof rec.name === 'string' && rec.name.length > 0) wrapped.name = rec.name;
    if (typeof rec.stack === 'string') wrapped.stack = rec.stack;
    return wrapped;
  }
  return new Error(String(error));
}
