import type { FlowJobData, Job, Processor } from '../types';
import type { Telemetry } from '../telemetry';
import { traceConsumerProcess } from '../telemetryHelpers';
import { persistJobCheckpoint } from './checkpointHook';
import { resolveProcessorResult } from './processorResult';

/** ES2022 deferred helper (avoids Node 22+ Promise.withResolvers). */
function createDeferred<T>(): {
  promise: Promise<T>;
  resolve: (value: T | PromiseLike<T>) => void;
} {
  let resolve!: (value: T | PromiseLike<T>) => void;
  const promise = new Promise<T>((res) => {
    resolve = res;
  });
  return { promise, resolve };
}

/** Combine AbortSignals with a safe fallback when AbortSignal.any is absent (Node 20.0-20.2). */
function combineAbortSignals(signals: AbortSignal[]): {
  signal: AbortSignal;
  cleanup: () => void;
} {
  if (typeof AbortSignal.any === 'function') {
    return { signal: AbortSignal.any(signals), cleanup: () => {} };
  }
  const controller = new AbortController();
  for (const sig of signals) {
    if (sig.aborted) {
      controller.abort(sig.reason);
      return { signal: controller.signal, cleanup: () => {} };
    }
  }
  const listeners: Array<{ sig: AbortSignal; handler: () => void }> = [];
  const cleanup = () => {
    for (const { sig, handler } of listeners) {
      sig.removeEventListener('abort', handler);
    }
    listeners.length = 0;
  };
  for (const sig of signals) {
    const handler = () => {
      cleanup();
      controller.abort(sig.reason);
    };
    listeners.push({ sig, handler });
    sig.addEventListener('abort', handler, { once: true });
  }
  return { signal: controller.signal, cleanup };
}

/** Coordinates one processor invocation across independently acknowledged jobs. */
export class BatchExecution<T, R, N extends string = string> {
  private readonly jobs: Array<Job<T & FlowJobData, unknown, N> | undefined>;
  private readonly failures: Array<Error | undefined>;
  private readonly signals: AbortSignal[];
  private readonly ready = createDeferred<undefined>();
  private registered = 0;
  private outcome: Promise<R> | null = null;

  constructor(
    private readonly processor: Processor<T, R, N>,
    private readonly size: number,
    private readonly queueName?: string,
    private readonly telemetry?: Telemetry
  ) {
    this.jobs = new Array(size);
    this.failures = new Array(size);
    this.signals = new Array(size);
  }

  handler(index: number): Processor<T, R, N> {
    return async (job, context) => {
      this.jobs[index] = job;
      job.setAsFailed = (error: Error) => {
        this.failures[index] = error;
      };
      this.signals[index] = context?.signal ?? new AbortController().signal;
      if (++this.registered === this.size) {
        const members = this.jobs.filter(
          (member): member is Job<T & FlowJobData, unknown, N> => member !== undefined
        );
        for (const member of members) member.setBatch(members);
        this.ready.resolve(undefined);
      }
      await this.ready.promise;

      if (!this.outcome) {
        const leader = this.jobs[0] as Job<T & FlowJobData, unknown, N>;
        const members = this.jobs.filter(
          (member): member is Job<T & FlowJobData, unknown, N> => member !== undefined
        );
        const signals = this.signals.slice();
        this.signals.length = 0;
        this.outcome = Promise.resolve().then(async () => {
          const { signal, cleanup } = combineAbortSignals(signals);
          try {
            return await traceConsumerProcess(
              this.telemetry,
              this.queueName ?? leader.queueName,
              {
                id: leader.id,
                name: leader.name,
                attemptsMade: leader.attemptsMade,
                telemetryMetadata: leader.opts?.telemetry?.metadata,
              },
              () =>
                resolveProcessorResult(this.processor(leader, { signal }), signal, {
                  onEmit: (val) => {
                    for (const member of members) {
                      (member as { returnvalue?: unknown }).returnvalue = val;
                    }
                  },
                  onNext: async (val) => {
                    await Promise.allSettled(
                      members.map((member) => persistJobCheckpoint(member, val))
                    );
                  },
                }),
              { extraAttrs: { 'bunqueue.batch.size': members.length } }
            );
          } finally {
            cleanup();
          }
        });
      }
      const result = await this.outcome;
      const failure = this.failures[index];
      if (failure) throw failure;
      return result;
    };
  }
}
