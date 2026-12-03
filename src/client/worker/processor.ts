/**
 * Job Processor
 * Handles job execution and result reporting
 */

import type { EventEmitter } from 'node:events';
import type { Job, FlowJobData } from '../types';
import { createPublicJob } from '../types';
import type { Job as InternalJob } from '../../domain/types/job';
import { getSharedManager } from '../manager';
import type { ProcessorConfig } from './types';
import {
  createProgressHandler,
  createLogHandler,
  createGetStateHandler,
  createGetChildrenValuesHandler,
  createGetFailedChildrenValuesHandler,
  createGetIgnoredChildrenFailuresHandler,
  createRemoveChildDependencyHandler,
  createRemoveUnprocessedChildrenHandler,
  createMoveToFailedHandler,
  createMoveToCompletedHandler,
  createRemoveHandler,
  createRetryHandler,
  createUpdateDataHandler,
  createPromoteHandler,
  createChangeDelayHandler,
  createChangePriorityHandler,
  createExtendLockHandler,
  createClearLogsHandler,
  createMoveToWaitHandler,
  createMoveToDelayedHandler,
  createMoveToWaitingChildrenHandler,
  createWaitUntilFinishedHandler,
  createDiscardHandler,
  createGetDependenciesHandler,
  createGetDependenciesCountHandler,
  createRemoveDeduplicationKeyHandler,
} from './processorHandlers';
import { handleJobFailure, handleManualMove, isJobNotFoundError } from './processorOutcome';
import type { ManualMove, TcpConnection } from './types';
import { resolveProcessorResult } from './processorResult';

export type { ProcessorConfig } from './types';

function buildStatelessHandlers(embedded: boolean, tcp: TcpConnection | null) {
  return {
    getState: createGetStateHandler(embedded, tcp),
    getChildrenValues: createGetChildrenValuesHandler(embedded, tcp),
    getFailedChildrenValues: createGetFailedChildrenValuesHandler(embedded, tcp),
    getIgnoredChildrenFailures: createGetIgnoredChildrenFailuresHandler(embedded, tcp),
    removeChildDependency: createRemoveChildDependencyHandler(embedded, tcp),
    removeUnprocessedChildren: createRemoveUnprocessedChildrenHandler(embedded, tcp),
    remove: createRemoveHandler(embedded, tcp),
    updateData: createUpdateDataHandler(embedded, tcp),
    promote: createPromoteHandler(embedded, tcp),
    changePriority: createChangePriorityHandler(embedded, tcp),
    extendLock: createExtendLockHandler(embedded, tcp),
    clearLogs: createClearLogsHandler(embedded, tcp),
    waitUntilFinished: createWaitUntilFinishedHandler(embedded, tcp),
    removeDeduplicationKey: createRemoveDeduplicationKeyHandler(embedded, tcp),
  };
}

type StatelessHandlers = ReturnType<typeof buildStatelessHandlers>;
const embeddedStatelessHandlers = buildStatelessHandlers(true, null);
const nullTcpStatelessHandlers = buildStatelessHandlers(false, null);
const tcpStatelessHandlersCache = new WeakMap<TcpConnection, StatelessHandlers>();

function getStatelessHandlers(embedded: boolean, tcp: TcpConnection | null): StatelessHandlers {
  if (embedded) return embeddedStatelessHandlers;
  if (!tcp) return nullTcpStatelessHandlers;
  let cached = tcpStatelessHandlersCache.get(tcp);
  if (!cached) {
    cached = buildStatelessHandlers(false, tcp);
    tcpStatelessHandlersCache.set(tcp, cached);
  }
  return cached;
}

function withErrorContext(
  errorValue: unknown,
  context: string,
  jobId: string
): Error & { context: string; jobId: string } {
  const base = errorValue instanceof Error ? errorValue : new Error(String(errorValue));
  const contextual = Object.assign(new Error(base.message, { cause: base }), {
    name: base.name,
    context,
    jobId,
  });
  if (base.stack) contextual.stack = base.stack;
  return contextual;
}

function safeEmitProcessorError(emitter: EventEmitter, error: Error): void {
  if (emitter.listenerCount('error') === 0) {
    console.error('[Worker] Processor error:', error.message);
    return;
  }
  try {
    emitter.emit('error', error);
  } catch (listenerError) {
    console.error('[Worker] Error listener threw:', listenerError);
  }
}

/**
 * Process a single job
 */
export async function processJob<T, R>(
  internalJob: InternalJob,
  config: ProcessorConfig<T, R>
): Promise<void> {
  const { processor, embedded, tcp, ackBatcher, emitter, token } = config;
  const jobName = internalJob.name;
  const jobIdStr = String(internalJob.id);

  // Use a holder to break the circular reference between job and progress handler
  type JobData = T & FlowJobData;
  const jobHolder: { current: Job<JobData> | null } = { current: null };

  // Track whether the processor explicitly consumed this delivery generation.
  // Use a mutable holder so TS does not narrow through callback mutation.
  const manualMove: ManualMove = { result: null };
  const onTransitionApplied = () => {
    config.onAckUnavailable?.();
    manualMove.result = { type: 'transitioned' };
  };

  const moveToFailedHandler = createMoveToFailedHandler({
    embedded,
    tcp,
    internalJob,
    token,
    removeOnFail: config.removeOnFail,
    onCalled: (error: Error) => {
      config.onAckUnavailable?.();
      manualMove.result = { type: 'failed', error };
    },
    onIgnored: () => {
      config.onAckUnavailable?.();
      manualMove.result = { type: 'ignored' };
    },
  });

  const moveToCompletedHandler = createMoveToCompletedHandler({
    embedded,
    ackBatcher,
    internalJob,
    token,
    removeOnComplete: config.removeOnComplete,
    onAckQueued: config.onAckQueued,
    onCalled: (value: unknown) => {
      manualMove.result = { type: 'completed', value };
    },
    onIgnored: () => {
      config.onAckUnavailable?.();
      manualMove.result = { type: 'ignored' };
    },
  });

  const stateless = getStatelessHandlers(embedded, tcp);
  const job = createPublicJob<JobData>({
    job: internalJob,
    name: jobName,
    updateProgress: createProgressHandler(embedded, tcp, emitter, jobHolder),
    log: createLogHandler(embedded, tcp, emitter, jobHolder),
    getState: stateless.getState,
    getChildrenValues: stateless.getChildrenValues,
    getFailedChildrenValues: stateless.getFailedChildrenValues,
    getIgnoredChildrenFailures: stateless.getIgnoredChildrenFailures,
    removeChildDependency: stateless.removeChildDependency,
    removeUnprocessedChildren: stateless.removeUnprocessedChildren,
    moveToFailed: moveToFailedHandler,
    moveToCompleted: moveToCompletedHandler,
    remove: stateless.remove,
    retry: createRetryHandler(embedded, tcp, {
      internalJob,
      token: token ?? undefined,
      onTransitionApplied,
    }),
    updateData: stateless.updateData,
    promote: stateless.promote,
    changeDelay: createChangeDelayHandler(embedded, tcp, token ?? undefined, onTransitionApplied),
    changePriority: stateless.changePriority,
    extendLock: stateless.extendLock,
    clearLogs: stateless.clearLogs,
    moveToWait: createMoveToWaitHandler(embedded, tcp, onTransitionApplied),
    moveToDelayed: createMoveToDelayedHandler(embedded, tcp, onTransitionApplied),
    moveToWaitingChildren: createMoveToWaitingChildrenHandler(embedded, tcp, onTransitionApplied),
    waitUntilFinished: stateless.waitUntilFinished,
    discard: createDiscardHandler(embedded, tcp, {
      token: token ?? undefined,
      onPending: (pending) => {
        if (manualMove.result !== null) return;
        config.onAckUnavailable?.();
        manualMove.result = { type: 'pending-transition', context: 'discard', pending };
      },
    }),
    getDependencies: createGetDependenciesHandler(embedded, tcp, internalJob),
    getDependenciesCount: createGetDependenciesCountHandler(embedded, tcp, internalJob),
    removeDeduplicationKey: stateless.removeDeduplicationKey,
    token: token ?? undefined,
  });

  jobHolder.current = job;

  emitter.emit('active', job);

  let result: R;
  try {
    const abortController = config.abortController ?? new AbortController();
    result = await resolveProcessorResult(
      processor(job, { signal: abortController.signal }),
      abortController.signal
    );
  } catch (error) {
    config.onAckUnavailable?.();
    if (config.shouldAbandonOutcome?.()) return;
    // An explicit broker disposition also suppresses catch-path auto-FAIL.
    if (await handleManualMove(manualMove, job, config, internalJob)) return;
    await handleJobFailure(internalJob, error, config, { job, jobIdStr, token });
    return;
  }

  if (config.shouldAbandonOutcome?.()) {
    config.onAckUnavailable?.();
    return;
  }

  // An explicit broker disposition owns the generation, so skip auto-ACK.
  if (await handleManualMove(manualMove, job, config, internalJob)) return;

  // Normal path: auto-ACK (isolated from processor failure handling so an ACK error
  // never invokes handleJobFailure / FAIL for a job whose processor succeeded).
  try {
    let applied = true;
    if (embedded) {
      const manager = getSharedManager();
      // Pass token for lock verification
      const outcome = await manager.ack(internalJob.id, result, token ?? undefined, {
        removeOnComplete: config.removeOnComplete,
      });
      applied = outcome?.applied !== false;
    } else {
      // Queue with token for batch ACK
      applied = await ackBatcher.queue(
        jobIdStr,
        result,
        token ?? undefined,
        config.removeOnComplete,
        config.onAckQueued
      );
    }
    if (!applied) return;
  } catch (ackErr) {
    config.onAckUnavailable?.();
    if (config.shouldAbandonOutcome?.()) return;
    // If stall detection already removed the job from processing,
    // the ACK will fail with "Job not found". This is expected
    // behavior (Issue #33) - emit error event without failing the job.
    const ackError = ackErr instanceof Error ? ackErr : new Error(String(ackErr));
    const context = isJobNotFoundError(ackError) ? 'ack-stale' : 'ack';
    safeEmitProcessorError(emitter, withErrorContext(ackError, context, jobIdStr));
    return;
  }

  (job as { returnvalue?: unknown }).returnvalue = result;
  config.onOutcome?.(true);
  try {
    emitter.emit('completed', job, result);
  } catch (listenerErr) {
    safeEmitProcessorError(emitter, withErrorContext(listenerErr, 'completed-listener', jobIdStr));
  }
}
