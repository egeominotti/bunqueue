import type { EventEmitter } from 'node:events';
import { calculateDelayedErrorDelay } from '../../domain/job/state';
import type { Job as InternalJob } from '../../domain/types/job';
import { hasActiveKeepJobs } from '../../domain/types/jobs/retention';
import {
  DelayedError,
  isUnrecoverableError,
  normalizeThrownError,
  RateLimitError,
  WaitingChildrenError,
  WaitingError,
} from '../errors';
import { getSharedManager } from '../manager';
import type { FlowJobData, Job } from '../types';
import { computeStackLines } from './processorHandlers';
import type { FailureContext, ProcessorConfig } from './types';
import { outcomeWasApplied } from './ackOutcome';
import { resolveCustomBackoff } from './backoffStrategy';
import { isJobNotFoundError, sendTcpOutcomeWithRetry } from './outcomeRetry';
import { safeEmitWorkerError, safeEmitWorkerEvent } from './safeEmit';
import type { ManualMove } from './types';

export { isJobNotFoundError };

/** Settle an explicit processor-owned outcome or nonterminal transition. */
export async function handleManualMove<
  T extends FlowJobData,
  R = unknown,
  N extends string = string,
>(
  manualMove: ManualMove,
  job: Job<T, R, N>,
  config: {
    onOutcome?: (succeeded: boolean) => void;
    emitter: EventEmitter;
    shouldAbandonOutcome?: () => boolean;
  },
  internalJob: InternalJob
): Promise<boolean> {
  const result = manualMove.result;
  if (result?.type === 'pending-transition') {
    const settlement = await result.pending;
    manualMove.result = { type: 'transitioned' };
    if (settlement.status === 'failed' && !config.shouldAbandonOutcome?.()) {
      safeEmitWorkerError(
        config.emitter,
        Object.assign(settlement.error, {
          context: result.context,
          jobId: String(internalJob.id),
        })
      );
    }
    return true;
  }
  if (result?.type === 'ignored' || result?.type === 'transitioned') {
    return true;
  }
  if (result?.type === 'failed') {
    const err = result.error ?? new Error('Job manually moved to failed');
    (job as { failedReason?: string }).failedReason = err.message;
    if (err.stack) {
      const { stackLines } = computeStackLines(err);
      (job as { stacktrace: string[] | null }).stacktrace = stackLines.slice(
        0,
        internalJob.stackTraceLimit
      );
    }
    config.onOutcome?.(false);
    safeEmitWorkerEvent(
      config.emitter,
      'failed',
      'failed-listener',
      String(internalJob.id),
      job,
      err
    );
    return true;
  }
  if (result?.type === 'completed') {
    (job as { returnvalue?: unknown }).returnvalue = result.value;
    config.onOutcome?.(true);
    safeEmitWorkerEvent(
      config.emitter,
      'completed',
      'completed-listener',
      String(internalJob.id),
      job,
      result.value
    );
    return true;
  }
  return false;
}

async function handleDelayedError<T, R, N extends string = string>(
  internalJob: InternalJob,
  config: ProcessorConfig<T, R, N>,
  context: { jobIdStr: string; token?: string | null }
): Promise<void> {
  const { embedded, tcp, emitter } = config;
  if (config.shouldAbandonOutcome?.()) return;
  try {
    const delay = calculateDelayedErrorDelay(internalJob);
    if (embedded) {
      await getSharedManager().moveToDelayed(internalJob.id, delay, context.token ?? undefined);
    } else if (tcp) {
      const result = await sendTcpOutcomeWithRetry(
        tcp,
        {
          cmd: 'MoveToDelayed',
          id: internalJob.id,
          delay,
          ...(context.token ? { token: context.token } : {}),
        },
        'MoveToDelayed failed',
        config
      );
      if (result.abandoned) return;
    }
  } catch (delayError) {
    if (config.shouldAbandonOutcome?.()) return;
    const wrappedError = delayError instanceof Error ? delayError : new Error(String(delayError));
    if (!isJobNotFoundError(wrappedError)) {
      safeEmitWorkerError(
        emitter,
        Object.assign(wrappedError, { context: 'delay', jobId: context.jobIdStr })
      );
    }
  }
}

async function handleSimpleActiveMove<T, R, N extends string = string>(
  internalJob: InternalJob,
  config: ProcessorConfig<T, R, N>,
  context: { jobIdStr: string; token?: string | null },
  op: {
    cmd: 'MoveToWait' | 'MoveToWaitingChildren';
    errorContext: 'move-to-wait' | 'move-to-waiting-children';
    runEmbedded: (id: InternalJob['id'], token?: string) => Promise<unknown>;
  }
): Promise<void> {
  const { embedded, tcp, emitter } = config;
  if (config.shouldAbandonOutcome?.()) return;
  try {
    if (embedded) {
      await op.runEmbedded(internalJob.id, context.token ?? undefined);
    } else if (tcp) {
      const result = await sendTcpOutcomeWithRetry(
        tcp,
        {
          cmd: op.cmd,
          id: internalJob.id,
          ...(context.token ? { token: context.token } : {}),
        },
        `${op.cmd} failed`,
        config
      );
      if (result.abandoned) return;
    }
  } catch (moveError) {
    if (config.shouldAbandonOutcome?.()) return;
    const wrappedError = moveError instanceof Error ? moveError : new Error(String(moveError));
    if (!isJobNotFoundError(wrappedError)) {
      safeEmitWorkerError(
        emitter,
        Object.assign(wrappedError, { context: op.errorContext, jobId: context.jobIdStr })
      );
    }
  }
}

function isControlFlowError(
  err: Error,
  ctor: new (...args: never[]) => Error,
  name: string
): boolean {
  return err.name === name || err instanceof ctor;
}

export async function handleJobFailure<T, R, N extends string = string>(
  internalJob: InternalJob,
  error: unknown,
  config: ProcessorConfig<T, R, N>,
  context: FailureContext<T & FlowJobData, R, N>
): Promise<void> {
  const { embedded, tcp, emitter } = config;
  const { job, jobIdStr, token } = context;
  const err = normalizeThrownError(error);
  if (config.shouldAbandonOutcome?.()) return;

  if (isControlFlowError(err, DelayedError, 'DelayedError')) {
    await handleDelayedError(internalJob, config, { jobIdStr, token });
    return;
  }
  if (
    isControlFlowError(err, RateLimitError, 'RateLimitError') ||
    isControlFlowError(err, WaitingError, 'WaitingError')
  ) {
    await handleSimpleActiveMove(
      internalJob,
      config,
      { jobIdStr, token },
      {
        cmd: 'MoveToWait',
        errorContext: 'move-to-wait',
        runEmbedded: (id, lockToken) => getSharedManager().moveActiveToWait(id, lockToken),
      }
    );
    return;
  }
  if (isControlFlowError(err, WaitingChildrenError, 'WaitingChildrenError')) {
    await handleSimpleActiveMove(
      internalJob,
      config,
      { jobIdStr, token },
      {
        cmd: 'MoveToWaitingChildren',
        errorContext: 'move-to-waiting-children',
        runEmbedded: (id, lockToken) => getSharedManager().moveToWaitingChildren(id, lockToken),
      }
    );
    return;
  }
  let unrecoverable = isUnrecoverableError(error) || isUnrecoverableError(err);
  let retryDelay: number | undefined;
  if (!unrecoverable && config.backoffStrategy) {
    const custom = await resolveCustomBackoff(
      internalJob,
      err,
      job,
      config.backoffStrategy,
      emitter
    );
    if (config.shouldAbandonOutcome?.()) return;
    if (custom.unrecoverable) unrecoverable = true;
    else retryDelay = custom.retryDelay;
  }
  const { stackLines, wireStack } = computeStackLines(err);
  try {
    let applied = true;
    if (embedded) {
      const outcome = await getSharedManager().fail(
        internalJob.id,
        err.message,
        token ?? undefined,
        unrecoverable,
        wireStack,
        config.removeOnFail,
        retryDelay
      );
      applied = outcome?.applied !== false;
    } else if (tcp) {
      const result = await sendTcpOutcomeWithRetry(
        tcp,
        {
          cmd: 'FAIL',
          id: internalJob.id,
          error: err.message,
          ...(wireStack ? { stack: wireStack } : {}),
          ...(token ? { token } : {}),
          ...(unrecoverable ? { unrecoverable: true } : {}),
          ...(hasActiveKeepJobs(config.removeOnFail) ? { removeOnFail: config.removeOnFail } : {}),
          ...(!unrecoverable && retryDelay !== undefined ? { retryDelay } : {}),
        },
        'FAIL failed',
        config
      );
      if (result.abandoned) return;
      applied = outcomeWasApplied(result.response.data);
    }
    if (!applied) return;
  } catch (failError) {
    if (config.shouldAbandonOutcome?.()) return;
    const wrappedError = failError instanceof Error ? failError : new Error(String(failError));
    if (!isJobNotFoundError(wrappedError)) {
      safeEmitWorkerError(
        emitter,
        Object.assign(wrappedError, { context: 'fail', jobId: jobIdStr })
      );
    }
    return;
  }

  (job as { failedReason?: string }).failedReason = err.message;
  if (err.stack) {
    (job as { stacktrace: string[] | null }).stacktrace = stackLines.slice(
      0,
      internalJob.stackTraceLimit
    );
  }
  config.onOutcome?.(false);
  safeEmitWorkerEvent(emitter, 'failed', 'failed-listener', jobIdStr, job, err);
}
