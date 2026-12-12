/**
 * Job Processor
 * Handles job execution and result reporting
 */

import type { EventEmitter } from 'node:events';
import type { FlowJobData, Job } from '../types';
import { createPublicJob } from '../types';
import type { Job as InternalJob } from '../../domain/types/job';
import { getSharedManager } from '../manager';
import type { ManualMove, ProcessorConfig } from './types';
import { LazyAbortHandle } from './lazyAbort';
import { handleJobFailure, handleManualMove, isJobNotFoundError } from './processorOutcome';
import { resolveProcessorResult } from './processorResult';
import { safeEmitWorkerError, safeEmitWorkerEvent } from './safeEmit';
import { getStatelessHandlers, WorkerJobContext } from './workerJobContext';

export type { ProcessorConfig } from './types';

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
  safeEmitWorkerError(emitter, error);
}

/**
 * Process a single job
 */
export async function processJob<T, R, N extends string = string>(
  internalJob: InternalJob,
  config: ProcessorConfig<T, R, N>
): Promise<void> {
  const { processor, embedded, tcp, ackBatcher, emitter, token } = config;
  const jobIdStr = String(internalJob.id);

  // Track whether the processor explicitly consumed this delivery generation.
  // Use a mutable holder so TS does not narrow through callback mutation.
  const manualMove: ManualMove = { result: null };
  const jobCtx = new WorkerJobContext(
    internalJob,
    getStatelessHandlers(embedded, tcp),
    config as unknown as ProcessorConfig<unknown, unknown>,
    manualMove
  );
  const job = createPublicJob<T & FlowJobData, unknown, N>(jobCtx);
  jobCtx.jobHolder.current = job as unknown as Job<FlowJobData>;

  if (emitter.listenerCount('active') > 0) {
    safeEmitWorkerEvent(emitter, 'active', 'active-listener', jobIdStr, job);
  }

  let result: R;
  try {
    const abortController = config.abortController ?? new LazyAbortHandle();
    const processorCtx = {
      get signal(): AbortSignal {
        return abortController.signal;
      },
    };
    const abortSource =
      abortController instanceof LazyAbortHandle ? abortController : abortController.signal;
    result = await resolveProcessorResult(processor(job, processorCtx), abortSource);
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
  if (emitter.listenerCount('completed') > 0) {
    try {
      emitter.emit('completed', job, result);
    } catch (listenerErr) {
      safeEmitProcessorError(
        emitter,
        withErrorContext(listenerErr, 'completed-listener', jobIdStr)
      );
    }
  }
}
