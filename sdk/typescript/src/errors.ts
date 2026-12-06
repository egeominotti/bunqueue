/** Exception hierarchy for the bunqueue cross-runtime SDK. */

/** Shared cross-entry / cross-realm brand for UnrecoverableError detection. */
export const UNRECOVERABLE_ERROR_BRAND = Symbol.for('bunqueue.unrecoverable');
const LEGACY_UNRECOVERABLE_ERROR_BRAND = Symbol.for('bunqueue.UnrecoverableError');

export class BunqueueError extends Error {
  constructor(message: string, options?: ErrorOptions) {
    super(message, options);
    this.name = new.target.name;
  }
}

/** The TCP connection is closed or was lost mid-command. */
export class ConnectionClosedError extends BunqueueError {}

/** No response received for a command within the timeout. */
export class CommandTimeoutError extends BunqueueError {}

/** The server answered ok=false; message carries the server error. */
export class CommandError extends BunqueueError {}

/** A command cannot be encoded within the protocol's wire constraints. */
export class SerializationError extends BunqueueError {}

/** Authentication with the server failed. */
export class AuthError extends BunqueueError {}

/**
 * Throw inside a Worker processor to fail the job terminally: skips all
 * remaining retry attempts and sends the job straight to the DLQ.
 */
export class UnrecoverableError extends BunqueueError {
  readonly [UNRECOVERABLE_ERROR_BRAND] = true;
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
