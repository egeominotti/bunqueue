/**
 * Consumer-side OpenTelemetry helpers for Worker, BatchExecution, and SandboxedWorker.
 */

import type { Job as DomainJob } from '../domain/types/job';
import { SpanKind, type Attributes, type Telemetry } from './telemetry';
import {
  isControlFlowException,
  runInContext,
  safeActive,
  safeEndSpan,
  safeFromMetadata,
  safeRecordException,
  safeRecordMetrics,
  safeSetSpanOnContext,
  safeStartSpan,
} from './telemetryCore';

export interface ConsumerJobMeta {
  readonly id: string;
  readonly name: string;
  readonly attemptsMade: number;
  readonly telemetryMetadata?: string;
}

export interface ActiveConsumerSpan {
  finish(outcome: 'completed' | 'failed' | 'aborted', error?: unknown): void;
}

export type ConsumerOutcome =
  | { readonly status: 'completed' }
  | { readonly status: 'failed'; readonly error?: unknown }
  | { readonly status: 'aborted' };

export interface ConsumerTraceOptions {
  readonly extraAttrs?: Attributes;
  readonly resolveOutcome?: (thrown: {
    readonly hasError: boolean;
    readonly error?: unknown;
  }) => ConsumerOutcome;
}

/** Wrap Worker / BatchExecution job processing in a CONSUMER span and record meter metrics. */
export function traceConsumerProcess<R>(
  telemetry: Telemetry | undefined,
  queueName: string,
  job: ConsumerJobMeta,
  fn: () => Promise<R>,
  options?: ConsumerTraceOptions
): Promise<R> {
  if (!telemetry) return fn();
  const parent = safeFromMetadata(telemetry, safeActive(telemetry), job.telemetryMetadata);
  const span = safeStartSpan(
    telemetry,
    `process ${queueName}`,
    {
      kind: SpanKind.CONSUMER,
      attributes: {
        'bunqueue.queue.name': queueName,
        'bunqueue.job.id': job.id,
        'bunqueue.job.name': job.name,
        'bunqueue.job.attempts_made': job.attemptsMade,
        ...options?.extraAttrs,
      },
    },
    parent
  );
  const startMs = performance.now();
  return (async () => {
    const finish = (thrown: { hasError: boolean; error?: unknown }): void => {
      const outcome: ConsumerOutcome = options?.resolveOutcome
        ? options.resolveOutcome(thrown)
        : !thrown.hasError
          ? { status: 'completed' }
          : isControlFlowException(thrown.error)
            ? { status: 'aborted' }
            : { status: 'failed', error: thrown.error };
      const durationMs = performance.now() - startMs;
      if (outcome.status === 'failed') {
        if (outcome.error !== undefined) safeRecordException(span, outcome.error);
        safeRecordMetrics(telemetry, queueName, job.name, 'failed', durationMs);
      } else if (outcome.status === 'completed') {
        safeRecordMetrics(telemetry, queueName, job.name, 'completed', durationMs);
      }
    };
    try {
      const spanCtx = safeSetSpanOnContext(span, parent);
      const result = await runInContext(telemetry, spanCtx, fn);
      finish({ hasError: false });
      return result;
    } catch (err) {
      finish({ hasError: true, error: err });
      throw err;
    } finally {
      safeEndSpan(span);
    }
  })();
}

/** Start an idempotent CONSUMER span handle for SandboxedWorker job dispatch. */
export function startSandboxedSpan(
  telemetry: Telemetry | undefined,
  queueName: string,
  job: DomainJob
): ActiveConsumerSpan | null {
  if (!telemetry) return null;
  const parent = safeFromMetadata(telemetry, safeActive(telemetry), job.telemetry?.metadata);
  const span = safeStartSpan(
    telemetry,
    `process ${queueName}`,
    {
      kind: SpanKind.CONSUMER,
      attributes: {
        'bunqueue.queue.name': queueName,
        'bunqueue.job.id': String(job.id),
        'bunqueue.job.name': job.name,
        'bunqueue.job.attempts_made': job.attempts,
        'bunqueue.worker.sandboxed': true,
      },
    },
    parent
  );
  const startMs = performance.now();
  let ended = false;
  return {
    finish(outcome, error) {
      if (ended) return;
      ended = true;
      const durationMs = performance.now() - startMs;
      if (outcome === 'failed') {
        if (error !== undefined) safeRecordException(span, error);
        safeRecordMetrics(telemetry, queueName, job.name, 'failed', durationMs);
      } else if (outcome === 'completed') {
        safeRecordMetrics(telemetry, queueName, job.name, 'completed', durationMs);
      } else if (error !== undefined) {
        safeRecordException(span, error);
      }
      safeEndSpan(span);
    },
  };
}
