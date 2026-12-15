/**
 * Job Processor
 * Handles job execution and result reporting
 */

import type { EventEmitter } from 'node:events';
import { UnrecoverableError } from '../errors';
import type { FlowJobData, Job } from '../types';
import { createPublicJob } from '../types';
import type { Job as InternalJob } from '../../domain/types/job';
import { getSharedManager } from '../manager';
import type { ManualMove, ProcessorConfig } from './types';
import { LazyAbortHandle } from './lazyAbort';
import { registerJobCheckpoint } from './checkpointHook';
import { handleJobFailure, handleManualMove, isJobNotFoundError } from './processorOutcome';
import { resolveProcessorResult } from './processorResult';
import { safeEmitWorkerError, safeEmitWorkerEvent } from './safeEmit';
import { isControlFlowException } from '../telemetryCore';
import { traceConsumerProcess, type ConsumerOutcome } from '../telemetryHelpers';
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

function resolveWorkerTelemetryOutcome<T, R, N extends string>(
  manualMove: ManualMove,
  config: ProcessorConfig<T, R, N>,
  thrown: { readonly hasError: boolean; readonly error?: unknown }
): ConsumerOutcome {
  if (config.shouldAbandonOutcome?.()) return { status: 'aborted' };
  const manual = manualMove.result;
  if (manual) {
    if (manual.type === 'completed') return { status: 'completed' };
    if (manual.type === 'failed') {
      return {
        status: 'failed',
        error: manual.error ?? new Error('Job manually moved to failed'),
      };
    }
    return { status: 'aborted' };
  }
  if (thrown.hasError) {
    return isControlFlowException(thrown.error)
      ? { status: 'aborted' }
      : { status: 'failed', error: thrown.error };
  }
  const ttlError = config.getTtlError?.();
  if (ttlError) return { status: 'failed', error: ttlError };
  return { status: 'completed' };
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
  const persistCheckpoint = async (val: unknown): Promise<void> => {
    if (config.shouldAbandonOutcome?.()) return;
    try {
      if (embedded) {
        await getSharedManager().checkpointResult(internalJob.id, val, token ?? undefined);
      } else if (tcp) {
        await tcp.send({
          cmd: 'UpdateResult',
          id: jobIdStr,
          result: val,
          ...(token ? { token } : {}),
        });
      }
    } catch {
      // Incremental checkpointing is best-effort; terminal ACK/FAIL remains authoritative.
    }
  };
  registerJobCheckpoint(job, persistCheckpoint);

  if (emitter.listenerCount('active') > 0) {
    safeEmitWorkerEvent(emitter, 'active', 'active-listener', jobIdStr, job);
  }

  const startedAttempts = internalJob.attemptsStarted ?? internalJob.attempts;
  if (config.maxStartedAttempts !== undefined && startedAttempts > config.maxStartedAttempts) {
    config.onAckUnavailable?.();
    const maxErr = new UnrecoverableError(
      `Job has been started more than the maximum allowed attempts (${config.maxStartedAttempts})`
    );
    await handleJobFailure(internalJob, maxErr, config, { job, jobIdStr, token });
    return;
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
    result = await traceConsumerProcess(
      config.telemetry,
      config.name,
      {
        id: jobIdStr,
        name: internalJob.name,
        attemptsMade: internalJob.attempts,
        telemetryMetadata: internalJob.telemetry?.metadata,
      },
      async () => {
        try {
          return await resolveProcessorResult(processor(job, processorCtx), abortSource, {
            onEmit: (val) => {
              (job as { returnvalue?: unknown }).returnvalue = val;
            },
            onNext: persistCheckpoint,
          });
        } finally {
          config.onProcessorSettled?.();
        }
      },
      {
        resolveOutcome: (thrown) => resolveWorkerTelemetryOutcome(manualMove, config, thrown),
      }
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

  const ttlError = config.getTtlError?.();
  if (ttlError) {
    config.onAckUnavailable?.();
    await handleJobFailure(internalJob, ttlError, config, { job, jobIdStr, token });
    return;
  }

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
