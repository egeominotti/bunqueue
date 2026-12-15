/**
 * Error hierarchy for bunqueue clients (canonical & cross-runtime SDK).
 *
 * Explicit string literal `.name` assignments guarantee stable error names
 * across Bun's splitting bundler and consumer re-bundlers.
 */

import {
  BunqueueError,
  ErrorCode,
  GROUP_MAX_SIZE_ERROR_BRAND,
  GroupMaxSizeExceededError,
  type BunqueueErrorOptions,
} from '../domain/types/errors.js';

export {
  BunqueueError,
  ErrorCode,
  GROUP_MAX_SIZE_ERROR_BRAND,
  GroupMaxSizeExceededError,
  type BunqueueErrorOptions,
};

/** Shared cross-entry / cross-realm brand for UnrecoverableError detection. */
export const UNRECOVERABLE_ERROR_BRAND = Symbol.for('bunqueue.unrecoverable');
const LEGACY_UNRECOVERABLE_ERROR_BRAND = Symbol.for('bunqueue.UnrecoverableError');
const GROUP_MAX_SIZE_MESSAGE = /^Group [\s\S]+ has reached its maximum size of \d+$/;

/** The TCP connection is closed or was lost mid-command. */
export class ConnectionClosedError extends BunqueueError {
  constructor(message: string, options?: BunqueueErrorOptions) {
    super(message, options);
    this.name = 'ConnectionClosedError';
  }
}

/** No response received for a command within the timeout. */
export class CommandTimeoutError extends BunqueueError {
  constructor(message: string, options?: BunqueueErrorOptions) {
    super(message, options);
    this.name = 'CommandTimeoutError';
  }
}

/** The server answered ok=false; message carries the server error. */
export class CommandError extends BunqueueError {
  constructor(message: string, options?: BunqueueErrorOptions) {
    super(message, options);
    this.name = 'CommandError';
  }
}

/** A command cannot be encoded within the protocol's wire constraints. */
export class SerializationError extends BunqueueError {
  constructor(message: string, options?: BunqueueErrorOptions) {
    super(message, options);
    this.name = 'SerializationError';
  }
}

/** Authentication with the server failed. */
export class AuthError extends BunqueueError {
  constructor(message: string, options?: BunqueueErrorOptions) {
    super(message, options);
    this.name = 'AuthError';
  }
}

/**
 * Throw this error in a processor to skip all retries.
 * The job will go directly to failed/DLQ regardless of the attempts setting.
 */
export class UnrecoverableError extends BunqueueError {
  readonly [UNRECOVERABLE_ERROR_BRAND] = true;

  constructor(message?: string, options?: BunqueueErrorOptions) {
    super(message, options);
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

/**
 * Recognize an UnrecoverableError across both the default (`bunqueue-client`)
 * and legacy (`bunqueue-client/legacy`) entries as well as cross-realm errors.
 */
export function isUnrecoverableError(error: unknown): error is Error {
  if (error instanceof UnrecoverableError) return true;
  if (typeof error !== 'object' || error === null) return false;
  const branded = (error as Record<symbol, unknown>)[UNRECOVERABLE_ERROR_BRAND];
  if (branded !== undefined) return branded === true;
  const legacyBranded = (error as Record<symbol, unknown>)[LEGACY_UNRECOVERABLE_ERROR_BRAND];
  if (legacyBranded !== undefined) return legacyBranded === true;
  const isErrorLike =
    error instanceof Error || Object.prototype.toString.call(error) === '[object Error]';
  return isErrorLike && (error as { name?: unknown }).name === 'UnrecoverableError';
}

/** Recognize a GroupMaxSizeExceededError across bundles and realms. */
export function isGroupMaxSizeExceededError(error: unknown): error is GroupMaxSizeExceededError {
  if (error instanceof GroupMaxSizeExceededError) return true;
  if (typeof error !== 'object' || error === null) return false;
  const branded = (error as Record<symbol, unknown>)[GROUP_MAX_SIZE_ERROR_BRAND];
  if (branded !== undefined) return branded === true;
  const isErrorLike =
    error instanceof Error || Object.prototype.toString.call(error) === '[object Error]';
  return isErrorLike && (error as { name?: unknown }).name === 'GroupMaxSizeExceededError';
}

/** Rehydrate a TCP push/flow error response into a typed client error when applicable. */
export function toPushError(message: string): Error {
  return GROUP_MAX_SIZE_MESSAGE.test(message)
    ? new GroupMaxSizeExceededError(message)
    : new Error(message);
}

/** Rehydrate an embedded manager push error across bundle boundaries. */
export function rehydrateEmbeddedPushError(error: unknown): unknown {
  if (error instanceof GroupMaxSizeExceededError) return error;
  if (isGroupMaxSizeExceededError(error)) {
    return new GroupMaxSizeExceededError(error.message);
  }
  return error;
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
