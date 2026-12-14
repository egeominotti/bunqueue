/**
 * Shared domain/client base errors (zero-import leaf module).
 *
 * Explicit string literal `.name` assignments guarantee stable error names
 * across Bun's splitting bundler and consumer re-bundlers.
 */

/** Shared cross-entry / cross-realm brand for GroupMaxSizeExceededError detection. */
export const GROUP_MAX_SIZE_ERROR_BRAND = Symbol.for('bunqueue.groupMaxSizeExceeded');

/** Base error class for bunqueue domain, client, and transport errors. */
export class BunqueueError extends Error {
  constructor(message?: string, options?: ErrorOptions) {
    super(message, options);
    this.name = 'BunqueueError';
  }
}

/** Thrown when adding a job would exceed the group's configured `maxSize`. */
export class GroupMaxSizeExceededError extends BunqueueError {
  readonly [GROUP_MAX_SIZE_ERROR_BRAND] = true;

  constructor(message = 'Group has reached its maximum size', options?: ErrorOptions) {
    super(message, options);
    this.name = 'GroupMaxSizeExceededError';
  }
}
