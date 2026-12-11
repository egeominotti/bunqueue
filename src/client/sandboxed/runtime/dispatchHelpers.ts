import { processingTimeoutDelay } from '../../../domain/job/timeoutRule';
import type { Job as DomainJob } from '../../../domain/types/job';
import type { IPCRequest, WorkerProcess } from '../types';

export interface FailDetails {
  readonly errorName?: string;
  readonly stack?: string;
  readonly unrecoverable?: boolean;
}

/** Build the IPC job payload sent to a sandbox worker thread. */
export function buildIpcJobRequest(job: DomainJob): IPCRequest {
  const jobData = job.data as Record<string, unknown> | null;
  const parentId = jobData?.__flowParentId as string | undefined;
  return {
    type: 'job',
    job: {
      id: String(job.id),
      name: job.name,
      data: job.data,
      queue: job.queue,
      attempts: job.attempts,
      ...(parentId ? { parentId } : {}),
      ...(job.processedBy ? { processedBy: job.processedBy } : {}),
    },
  };
}

/** Resolve effective timeout as the min of worker timeout and broker per-job timeout. */
export function resolveEffectiveTimeout(
  workerTimeoutOption: number,
  job: DomainJob
): number | null {
  const workerTimeout = workerTimeoutOption > 0 ? workerTimeoutOption : null;
  const jobTimeout = processingTimeoutDelay(job);
  if (jobTimeout === null) return workerTimeout;
  const clamped = Math.max(0, jobTimeout);
  return workerTimeout === null ? clamped : Math.min(workerTimeout, clamped);
}

/** Clear and null out a worker's active job timer. */
export function clearWorkerTimer(worker: WorkerProcess): void {
  if (!worker.timeoutId) return;
  worker.timeoutId.clear();
  worker.timeoutId = null;
}

/** Construct a failure Error with preserved errorName and stack when provided. */
export function buildFailureError(error: string, details?: FailDetails): Error {
  const failErr = new Error(error);
  if (details?.errorName) failErr.name = details.errorName;
  if (details?.stack) failErr.stack = details.stack;
  return failErr;
}
