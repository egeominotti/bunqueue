import { validateUpdatedJobData } from '../../../domain/job/mutations';
import type {
  MoveToDelayedEngineOpts,
  RetryJobEngineOpts,
} from '../../../application/operations/jobFieldsUpdate';

const MAX_DEFERRED_FAILURE_LENGTH = 65_536;
const FORBIDDEN_UPDATE_KEYS = new Set(['__proto__', 'constructor', 'prototype']);

function isPlainRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}

function hasForbiddenObjectKeys(record: Record<string, unknown>): boolean {
  for (const key of Object.getOwnPropertyNames(record)) {
    if (FORBIDDEN_UPDATE_KEYS.has(key)) return true;
  }
  return false;
}

export function validateDeferredFailure(value: unknown, prefix = ''): string | null {
  if (value === undefined) return null;
  if (typeof value !== 'string') return `${prefix}deferredFailure must be a string`;
  if (value.length > MAX_DEFERRED_FAILURE_LENGTH) {
    return `${prefix}deferredFailure exceeds maximum length of ${MAX_DEFERRED_FAILURE_LENGTH}`;
  }
  return null;
}

export function validateDedupReschedule(dedup: unknown, prefix = ''): string | null {
  if (!isPlainRecord(dedup)) return null;
  if (dedup.reschedule !== undefined && typeof dedup.reschedule !== 'boolean') {
    return `${prefix}dedup.reschedule must be a boolean`;
  }
  return null;
}

export function validatePushV6Fields(
  input: { readonly deferredFailure?: unknown; readonly dedup?: unknown },
  prefix = ''
): string | null {
  return (
    validateDeferredFailure(input.deferredFailure, prefix) ??
    validateDedupReschedule(input.dedup, prefix)
  );
}

export function validatePushBatchV6Fields(
  jobs: ReadonlyArray<{ readonly deferredFailure?: unknown; readonly dedup?: unknown }>
): string | null {
  for (let i = 0; i < jobs.length; i++) {
    const err = validatePushV6Fields(jobs[i], `jobs[${i}]: `);
    if (err) return err;
  }
  return null;
}

export function validateFieldsToUpdate(fields: unknown): string | null {
  if (fields === undefined) return null;
  if (!isPlainRecord(fields)) return 'fieldsToUpdate must be a plain object';
  if (hasForbiddenObjectKeys(fields)) return 'fieldsToUpdate contains forbidden key';
  if (Object.hasOwn(fields, 'data')) {
    const dataError = validateUpdatedJobData(fields.data);
    if (dataError) return dataError;
  }
  if (
    Object.hasOwn(fields, 'progress') &&
    typeof fields.progress === 'number' &&
    !Number.isFinite(fields.progress)
  ) {
    return 'fieldsToUpdate.progress must be a finite number';
  }
  if (
    Object.hasOwn(fields, 'deferredFailure') &&
    fields.deferredFailure !== null &&
    fields.deferredFailure !== undefined
  ) {
    const dfError = validateDeferredFailure(fields.deferredFailure, 'fieldsToUpdate.');
    if (dfError) return dfError;
  }
  if (Object.hasOwn(fields, 'opts') && fields.opts !== undefined) {
    if (!isPlainRecord(fields.opts)) return 'fieldsToUpdate.opts must be a plain object';
    if (hasForbiddenObjectKeys(fields.opts)) return 'fieldsToUpdate.opts contains forbidden key';
  }
  return null;
}

export function validateMoveToDelayedOpts(command: {
  readonly fieldsToUpdate?: unknown;
  readonly skipAttempt?: unknown;
}): { error?: string; opts?: MoveToDelayedEngineOpts } {
  const fieldsError = validateFieldsToUpdate(command.fieldsToUpdate);
  if (fieldsError) return { error: fieldsError };
  if (command.skipAttempt !== undefined && typeof command.skipAttempt !== 'boolean') {
    return { error: 'skipAttempt must be a boolean' };
  }
  if (command.fieldsToUpdate === undefined && command.skipAttempt === undefined) return {};
  return {
    opts: {
      ...(command.fieldsToUpdate !== undefined && {
        fieldsToUpdate: command.fieldsToUpdate as Record<string, unknown>,
      }),
      ...(command.skipAttempt !== undefined && { skipAttempt: command.skipAttempt }),
    },
  };
}

export function validateMoveToWaitOpts(command: {
  readonly state?: unknown;
  readonly fieldsToUpdate?: unknown;
  readonly resetAttemptsMade?: unknown;
  readonly resetAttemptsStarted?: unknown;
}): { error?: string; opts?: RetryJobEngineOpts } {
  if (command.state !== undefined && command.state !== 'completed' && command.state !== 'failed') {
    return { error: "state must be 'completed' or 'failed'" };
  }
  const fieldsError = validateFieldsToUpdate(command.fieldsToUpdate);
  if (fieldsError) return { error: fieldsError };
  if (command.resetAttemptsMade !== undefined && typeof command.resetAttemptsMade !== 'boolean') {
    return { error: 'resetAttemptsMade must be a boolean' };
  }
  if (
    command.resetAttemptsStarted !== undefined &&
    typeof command.resetAttemptsStarted !== 'boolean'
  ) {
    return { error: 'resetAttemptsStarted must be a boolean' };
  }
  if (
    command.fieldsToUpdate === undefined &&
    command.resetAttemptsMade === undefined &&
    command.resetAttemptsStarted === undefined
  ) {
    return {};
  }
  return {
    opts: {
      ...(command.fieldsToUpdate !== undefined && {
        fieldsToUpdate: command.fieldsToUpdate as Record<string, unknown>,
      }),
      ...(command.resetAttemptsMade !== undefined && {
        resetAttemptsMade: command.resetAttemptsMade,
      }),
      ...(command.resetAttemptsStarted !== undefined && {
        resetAttemptsStarted: command.resetAttemptsStarted,
      }),
    },
  };
}

export function validateQueueName(name: string): string | null {
  if (name === undefined || name === null || name === '') return 'Queue name is required';
  if (typeof name !== 'string') return 'Queue name must be a string';
  if (name.length > 256) return 'Queue name too long (max 256 characters)';
  if (!/^[a-zA-Z0-9_\-.:]+$/.test(name)) return 'Queue name contains invalid characters';
  return null;
}

export { validateGroupId } from '../../../domain/types/group';

// Job option bounds live in the domain so TCP, HTTP, flows, embedded adds and cron
// templates share one validator and one set of messages (src/domain/job/options.ts).
export {
  validateBackoffField,
  validateDelayArgument,
  validateJobOptions,
  validateLockDuration,
  validateNumericField,
  validatePullTimeout,
} from '../../../domain/job/options';

// Job data and setter arguments share the engine's rules (src/domain/job/mutations.ts).
export {
  validateJobData,
  validateKeepLogs,
  validatePriorityChange,
  validateUpdatedJobData,
} from '../../../domain/job/mutations';
