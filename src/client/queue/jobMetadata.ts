import { lastFailedReason } from '../../domain/job/terminal';
import type { Job as InternalJob } from '../../domain/types/job';
import type { MoveToDelayedOpts, RetryJobOpts } from '../types/job';
import type { JobReflectionMeta } from './types/job';
import { buildJobOpts } from '../jobHelpers';

export interface TerminalJobView extends InternalJob {
  returnvalue?: unknown;
  failedReason?: string;
}

/** Build one public metadata shape for embedded and TCP queue reads. */
export function metadataFromJob(
  job: TerminalJobView,
  embeddedResult?: unknown,
  prefix?: string
): JobReflectionMeta {
  const opts = buildJobOpts(job);
  return {
    attemptsMade: job.attempts,
    attemptsStarted: job.attemptsStarted ?? job.attempts,
    progress: job.progress,
    stalledCounter: job.stallCount,
    priority: job.priority ?? 0,
    delay: opts.delay ?? 0,
    processedOn: job.startedAt ?? undefined,
    finishedOn: job.completedAt ?? undefined,
    processedBy:
      typeof job.processedBy === 'string' && job.processedBy.length > 0
        ? job.processedBy
        : undefined,
    opts,
    stacktrace: job.stacktrace ?? null,
    returnvalue:
      Object.hasOwn(job, 'returnvalue') && job.returnvalue !== undefined
        ? job.returnvalue
        : embeddedResult !== undefined
          ? embeddedResult
          : job.checkpointResult,
    failedReason: job.failedReason ?? lastFailedReason(job),
    gid: job.groupId ?? undefined,
    deferredFailure: job.deferredFailure,
    ...(prefix !== undefined ? { prefix } : {}),
  };
}

/** Encode terminal values for BullMQ-compatible raw JSON output. */
export function serializeReturnvalue(value: unknown): string | undefined {
  return value === undefined ? undefined : JSON.stringify(value);
}

/** Extract engine/wire options from `MoveToDelayedOpts`. */
export function buildMoveToDelayedWireOpts(
  opts?: MoveToDelayedOpts
): { fieldsToUpdate?: Record<string, unknown>; skipAttempt?: boolean } | undefined {
  if (!opts || (opts.fieldsToUpdate === undefined && opts.skipAttempt === undefined)) {
    return undefined;
  }
  return {
    ...(opts.fieldsToUpdate !== undefined && { fieldsToUpdate: opts.fieldsToUpdate }),
    ...(opts.skipAttempt !== undefined && { skipAttempt: opts.skipAttempt }),
  };
}

/** Extract engine/wire options from `RetryJobOpts`. */
export function buildRetryWireOpts(opts?: RetryJobOpts):
  | {
      fieldsToUpdate?: Record<string, unknown>;
      resetAttemptsMade?: boolean;
      resetAttemptsStarted?: boolean;
    }
  | undefined {
  if (
    !opts ||
    (opts.fieldsToUpdate === undefined &&
      opts.resetAttemptsMade === undefined &&
      opts.resetAttemptsStarted === undefined)
  ) {
    return undefined;
  }
  return {
    ...(opts.fieldsToUpdate !== undefined && { fieldsToUpdate: opts.fieldsToUpdate }),
    ...(opts.resetAttemptsMade !== undefined && { resetAttemptsMade: opts.resetAttemptsMade }),
    ...(opts.resetAttemptsStarted !== undefined && {
      resetAttemptsStarted: opts.resetAttemptsStarted,
    }),
  };
}
