import { processingTimeoutDelay } from '../../../domain/job/timeoutRule';
import type { Job as DomainJob } from '../../../domain/types/job';
import { UnrecoverableError } from '../../errors';
import { toPublicJob } from '../../jobConversion';
import type { KeepJobs } from '../../types';
import type { QueueOps } from '../queueOps';
import type { IPCRequest, SandboxControlFlowKind, WorkerProcess } from '../types';
import { log } from './log';

export interface FailDetails {
  readonly errorName?: string;
  readonly stack?: string;
  readonly unrecoverable?: boolean;
  readonly controlFlow?: SandboxControlFlowKind;
}

/** Build the full BullMQ-compatible IPC job payload sent to a sandbox worker thread. */
export function buildIpcJobRequest(
  job: DomainJob,
  token: string | null,
  deliveryId?: number,
  abortedReason?: string
): IPCRequest {
  const pub = toPublicJob({ job, name: job.name });
  const jobData = job.data as Record<string, unknown> | null;
  const parentId = jobData?.__flowParentId as string | undefined;
  const plainOpts = clonePlainOpts(pub.opts as Record<string, unknown>);
  return {
    type: 'job',
    ...(deliveryId !== undefined ? { deliveryId } : {}),
    ...(abortedReason !== undefined ? { abortedReason } : {}),
    job: {
      id: pub.id,
      name: pub.name,
      data: job.data,
      queue: job.queue,
      queueName: pub.queueName,
      attempts: job.attempts,
      attemptsMade: pub.attemptsMade,
      attemptsStarted: pub.attemptsStarted ?? job.attempts,
      opts: plainOpts,
      ...(token ? { token } : {}),
      timestamp: pub.timestamp,
      delay: pub.delay,
      priority: pub.priority,
      ...(pub.parent ? { parent: pub.parent } : {}),
      ...(pub.parentKey ? { parentKey: pub.parentKey } : {}),
      ...(parentId ? { parentId } : {}),
      ...(pub.processedBy ? { processedBy: pub.processedBy } : {}),
      stalledCounter: pub.stalledCounter,
      ...(pub.processedOn !== undefined ? { processedOn: pub.processedOn } : {}),
      ...(pub.deduplicationId ? { deduplicationId: pub.deduplicationId } : {}),
      ...(pub.repeatJobKey ? { repeatJobKey: pub.repeatJobKey } : {}),
      stacktrace: pub.stacktrace,
      returnvalue: undefined,
      ...(pub.failedReason ? { failedReason: pub.failedReason } : {}),
    },
  };
}

function clonePlainOpts(opts: Record<string, unknown>): Record<string, unknown> {
  const out: Record<string, unknown> = {};
  for (const [k, v] of Object.entries(opts)) {
    if (v !== undefined && typeof v !== 'function') out[k] = v;
  }
  return out;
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

/** Reset per-job runtime fields on a worker slot when settlement or teardown finishes. */
export function clearWorkerJobFields(worker: WorkerProcess): void {
  clearWorkerTimer(worker);
  worker.busy = false;
  worker.settling = false;
  worker.outcomeInFlight = false;
  worker.dispatched = false;
  worker.deliveryId = undefined;
  worker.manualTransitionInFlight = 0;
  worker.ipcCancelled = false;
  worker.manualOutcome = undefined;
  worker.currentJob = null;
  worker.currentToken = null;
  worker.lockLost = false;
  worker.pendingIpc = undefined;
  worker.pendingRpc = undefined;
  worker.lastIdleAt = Date.now();
}

/** Initialize per-job runtime fields when dispatching a job onto a sandbox worker slot. */
export function initWorkerJobFields(
  worker: WorkerProcess,
  job: DomainJob,
  token: string | null,
  deliveryId: number
): void {
  worker.busy = true;
  worker.settling = false;
  worker.outcomeInFlight = false;
  worker.dispatched = false;
  worker.deliveryId = deliveryId;
  worker.manualTransitionInFlight = 0;
  worker.ipcCancelled = false;
  worker.manualOutcome = undefined;
  worker.currentJob = job;
  worker.currentToken = token;
  worker.lockLost = false;
  worker.pendingIpc = undefined;
  worker.pendingRpc = undefined;
}

/** Drain in-flight ordered IPC messages and concurrent RPCs before sending final outcome. */
export function drainWorkerIpc(worker: WorkerProcess, drain: boolean): Promise<void> | null {
  const pendingIpc = worker.pendingIpc;
  worker.pendingIpc = undefined;
  const pendingRpc = worker.pendingRpc;
  worker.pendingRpc = undefined;
  if (!drain || (!pendingIpc && (!pendingRpc || pendingRpc.size === 0))) return null;
  return (async () => {
    if (pendingIpc) await pendingIpc;
    if (pendingRpc && pendingRpc.size > 0) await Promise.allSettled(pendingRpc);
  })();
}

/** Trim any slots beyond `target` concurrency (e.g. if scaled down mid-startPool). */
export function trimExcessSlots(workers: WorkerProcess[], target: number): void {
  if (workers.length <= target) return;
  for (const w of workers.splice(target)) {
    w.terminated = true;
    w.retired = true;
    w.excess = true;
    w.worker.terminate();
  }
}

/** Terminate and reset all active and settling worker slots during teardown. */
export function terminateAllWorkerSlots(
  workers: WorkerProcess[],
  settlingWorkers: Set<WorkerProcess>,
  resetWorkerState: (worker: WorkerProcess) => void,
  force = false
): Promise<unknown>[] {
  const pending: Promise<unknown>[] = [];
  const terminateOne = (worker: WorkerProcess): void => {
    worker.terminated = true;
    try {
      const res = worker.worker.terminate(force);
      if (res && typeof (res as Promise<unknown>).then === 'function') {
        pending.push(res as Promise<unknown>);
      }
    } catch {
      // Slot may already be fully terminated.
    }
  };
  for (const worker of [...workers]) {
    terminateOne(worker);
    resetWorkerState(worker);
  }
  for (const worker of [...settlingWorkers]) {
    terminateOne(worker);
    resetWorkerState(worker);
  }
  settlingWorkers.clear();
  workers.length = 0;
  return pending;
}

/** Handle legacy fire-and-forget IPC frames (`progress`, `log`, `stream`). */
export function handleLegacyIpcFrame(params: {
  worker: WorkerProcess;
  job: DomainJob;
  message: { type: string; progress?: unknown; message?: unknown; data?: unknown; event?: string };
  ops: QueueOps;
  enqueueIpc: (worker: WorkerProcess, job: DomainJob, task: () => Promise<void>) => void;
  emitSafe: (event: string, context: string, jobId: string, ...args: unknown[]) => void;
  createEventJob: (job: DomainJob) => unknown;
  reportOpError: (msg: string, context: string, jobId: string, cause: unknown) => void;
}): void {
  const { worker, job, message, ops, enqueueIpc, emitSafe, createEventJob, reportOpError } = params;
  const id = String(job.id);
  if (message.type === 'progress' && message.progress !== undefined) {
    const p = message.progress;
    enqueueIpc(worker, job, () =>
      ops
        .updateProgress(job.id, p)
        .catch((c) => reportOpError('Failed to update job progress', 'progress', id, c))
    );
    emitSafe('progress', 'progress-listener', id, createEventJob(job), p);
    return;
  }
  if (message.type === 'log' && typeof message.message === 'string') {
    const text = message.message;
    enqueueIpc(worker, job, () => ops.addLog(job.id, text).catch(() => undefined));
    emitSafe('log', 'log-listener', id, createEventJob(job), text);
    return;
  }
  if (message.type === 'stream') {
    const token = worker.currentToken ?? undefined;
    enqueueIpc(worker, job, () =>
      ops
        .streamChunk(job.id, message.data, message.event, token)
        .then(() => undefined)
        .catch((c) => reportOpError('Failed to stream job chunk', 'stream', id, c))
    );
  }
}

/** Fail a pulled job that could not be dispatched to any live sandbox thread. */
export function failUndispatchedJob(params: {
  ops: QueueOps;
  job: DomainJob;
  token: string | null;
  reason: string;
  removeOnFail: boolean | number | KeepJobs | undefined;
  outcomeController: AbortController | null;
  emitJobFailed: (job: DomainJob, error: string) => void;
}): Promise<void> {
  const signal = params.outcomeController?.signal;
  return params.ops
    .fail(params.job.id, params.reason, params.token ?? undefined, {
      removeOnFail: params.removeOnFail,
      abortController: params.outcomeController ?? undefined,
      shouldAbandon: () => Boolean(signal?.aborted),
    })
    .then((applied) => {
      if (applied && !signal?.aborted) params.emitJobFailed(params.job, params.reason);
    })
    .catch((failure: unknown) => {
      log('error', 'Failed to mark undispatched job as failed', {
        jobId: String(params.job.id),
        error: failure instanceof Error ? failure.message : String(failure),
      });
    });
}

/** Construct a failure Error with preserved UnrecoverableError class, name, and stack. */
export function buildFailureError(error: string, details?: FailDetails): Error {
  const failErr =
    details?.unrecoverable === true || details?.errorName === 'UnrecoverableError'
      ? new UnrecoverableError(error)
      : new Error(error);
  if (details?.errorName && !(failErr instanceof UnrecoverableError)) {
    failErr.name = details.errorName;
  }
  if (details?.stack) failErr.stack = details.stack;
  return failErr;
}

/** Chain an ordered IPC task onto `worker.pendingIpc`, guarded by delivery/abort fencing. */
export function enqueueWorkerIpc(
  worker: WorkerProcess,
  job: DomainJob,
  outcomeSignal: AbortSignal | undefined,
  task: () => Promise<void>
): void {
  const prev = worker.pendingIpc ?? Promise.resolve();
  worker.pendingIpc = prev.then(() => {
    if (
      worker.currentJob !== job ||
      worker.ipcCancelled ||
      worker.lockLost ||
      outcomeSignal?.aborted ||
      (!worker.settling && worker.terminated)
    ) {
      return;
    }
    return task();
  });
}
