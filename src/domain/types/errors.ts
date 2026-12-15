/**
 * Shared domain/client base errors (zero-import leaf module).
 *
 * Explicit string literal `.name` assignments guarantee stable error names
 * across Bun's splitting bundler and consumer re-bundlers.
 */

/** Shared cross-entry / cross-realm brand for GroupMaxSizeExceededError detection. */
export const GROUP_MAX_SIZE_ERROR_BRAND = Symbol.for('bunqueue.groupMaxSizeExceeded');

/** Numeric error codes matching BullMQ v6 error semantics. */
export enum ErrorCode {
  JobNotExist = -1,
  JobLockNotExist = -2,
  JobNotInState = -3,
  JobPendingChildren = -4,
  ParentJobNotExist = -5,
  JobLockMismatch = -6,
  ParentJobCannotBeReplaced = -7,
  JobBelongsToJobScheduler = -8,
  JobHasFailedChildren = -9,
  SchedulerJobIdCollision = -10,
  SchedulerJobSlotsBusy = -11,
}

/** Options accepted by `BunqueueError` and its subclasses. */
export interface BunqueueErrorOptions extends ErrorOptions {
  code?: ErrorCode;
}

/** Base error class for bunqueue domain, client, and transport errors. */
export class BunqueueError extends Error {
  readonly code?: ErrorCode;

  constructor(message?: string, options?: BunqueueErrorOptions, code?: ErrorCode) {
    super(message, options);
    this.name = 'BunqueueError';
    const resolvedCode = code ?? options?.code;
    if (resolvedCode !== undefined) {
      this.code = resolvedCode;
    }
  }
}

/** Thrown when adding a job would exceed the group's configured `maxSize`. */
export class GroupMaxSizeExceededError extends BunqueueError {
  readonly [GROUP_MAX_SIZE_ERROR_BRAND] = true;

  constructor(
    message = 'Group has reached its maximum size',
    options?: BunqueueErrorOptions,
    code?: ErrorCode
  ) {
    super(message, options, code);
    this.name = 'GroupMaxSizeExceededError';
  }
}
