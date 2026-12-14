/**
 * Queue Operations for SandboxedWorker
 * Provides a unified interface for embedded and TCP mode queue operations
 */

import type { Job as DomainJob, JobId } from '../../domain/types/job';
import { jobId } from '../../domain/types/job';
import { hasActiveKeepJobs, normalizeKeepJobs } from '../../domain/types/jobs/retention';
import type { PullFilterOptions } from '../../domain/types/pullFilter';
import type { SharedManager } from '../manager';
import type { JobStreamReceipt, KeepJobs } from '../types';
import { progressUpdate } from '../queue/commandArgs';
import { computeStackLines } from '../worker/processorHandlers';
import {
  racePullBatchWithAbort,
  racePullWithAbort,
  resolveGroupPullOptions,
  type GroupPullOptionsSource,
} from './tcpQueueOps';

export {
  createTcpOps,
  resolveGroupPullOptions,
  type GroupPullOptionsSource,
  type TcpAckBatchingOptions,
} from './tcpQueueOps';

export interface SandboxedPullOptions {
  readonly lockTtl?: number;
  readonly useLocks?: boolean;
  readonly signal?: AbortSignal;
}

export interface SandboxedAckOptions {
  readonly shouldAbandon?: () => boolean;
  readonly abortController?: AbortController;
  readonly removeOnComplete?: boolean | number | KeepJobs;
}

export interface SandboxedFailOptions {
  readonly shouldAbandon?: () => boolean;
  readonly abortController?: AbortController;
  readonly removeOnFail?: boolean | number | KeepJobs;
  readonly unrecoverable?: boolean;
  readonly stack?: string;
}

export interface SandboxedControlFlowOptions {
  readonly shouldAbandon?: () => boolean;
  readonly abortController?: AbortController;
}

/** Unified queue operations interface */
export interface QueueOps {
  pull(
    queue: string,
    workerId: string,
    timeout: number,
    opts?: SandboxedPullOptions
  ): Promise<{ job: DomainJob | null; token: string | null }>;
  pullBatch?(
    queue: string,
    workerId: string,
    count: number,
    timeout: number,
    opts?: SandboxedPullOptions
  ): Promise<Array<{ job: DomainJob; token: string | null }>>;
  ack(id: JobId, result: unknown, token?: string, opts?: SandboxedAckOptions): Promise<boolean>;
  flushAcks?(): Promise<void>;
  stopAcks?(): void;
  resetAcks?(): void;
  notifyAckCapacity?(): void;
  fail(id: JobId, error: string, token?: string, opts?: SandboxedFailOptions): Promise<boolean>;
  moveToDelayed(
    id: JobId,
    delay: number,
    token?: string,
    opts?: SandboxedControlFlowOptions
  ): Promise<boolean>;
  moveToWait(id: JobId, token?: string, opts?: SandboxedControlFlowOptions): Promise<boolean>;
  moveToWaitingChildren(
    id: JobId,
    token?: string,
    opts?: SandboxedControlFlowOptions
  ): Promise<boolean>;
  discard(id: JobId, token?: string): Promise<boolean>;
  /** Release an undispatched active job back to waiting (best-effort during stop). */
  release?(id: JobId, token?: string): Promise<void>;
  /**
   * Store the progress a processor reported from its thread, mapped as every job object
   * maps it (`progressUpdate`): an object is progress 0 with its JSON as the message, a
   * number is stored as-is, anything else rejects with `progress must be a number`.
   */
  updateProgress(id: JobId, progress: unknown): Promise<void>;
  checkpointResult(id: JobId, result: unknown, token?: string): Promise<boolean>;
  addLog(id: JobId, message: string): Promise<void>;
  streamChunk(id: JobId, data: unknown, event?: string, token?: string): Promise<JobStreamReceipt>;
  sendHeartbeat(ids: string[], tokens?: string[]): Promise<string[]>;
  countWaiting(queue: string): Promise<number>;
}

/** Create embedded mode operations using shared or custom QueueManager */
export function createEmbeddedOps(
  manager: SharedManager,
  pullFilter?: PullFilterOptions,
  workerName?: string,
  group?: GroupPullOptionsSource
): QueueOps {
  const release = async (id: JobId, token?: string) => {
    await manager.moveActiveToWait(id, token);
  };
  return {
    pull: (queue, workerId, timeout, opts) => {
      const useLocks = opts?.useLocks !== false;
      const currentGroup = resolveGroupPullOptions(group);
      const pullPromise = useLocks
        ? manager.pullWithLock(
            queue,
            workerId,
            timeout,
            opts?.lockTtl,
            opts?.signal,
            currentGroup,
            pullFilter,
            workerName
          )
        : manager
            .pull(queue, timeout, opts?.signal, currentGroup, pullFilter, workerName)
            .then((job) => ({ job, token: null }));
      return racePullWithAbort(pullPromise, opts?.signal, (id, token) => {
        void release(id, token ?? undefined).catch(() => undefined);
      });
    },
    ...(typeof manager.pullBatchWithLock === 'function' && typeof manager.pullBatch === 'function'
      ? {
          pullBatch: (queue, workerId, count, timeout, opts) => {
            const useLocks = opts?.useLocks !== false;
            const currentGroup = resolveGroupPullOptions(group);
            const batchPromise = useLocks
              ? manager
                  .pullBatchWithLock(
                    queue,
                    count,
                    workerId,
                    timeout,
                    opts?.lockTtl,
                    opts?.signal,
                    currentGroup,
                    pullFilter,
                    workerName
                  )
                  .then(({ jobs, tokens }) =>
                    jobs.map((job, i) => ({ job, token: tokens[i] || null }))
                  )
              : manager
                  .pullBatch(
                    queue,
                    count,
                    timeout,
                    opts?.signal,
                    currentGroup,
                    pullFilter,
                    workerName
                  )
                  .then((jobs) => jobs.map((job) => ({ job, token: null })));
            return racePullBatchWithAbort(batchPromise, opts?.signal, (id, token) => {
              void release(id, token ?? undefined).catch(() => undefined);
            });
          },
        }
      : {}),
    ack: async (id, result, token, opts) => {
      if (opts?.shouldAbandon?.()) return false;
      const removeOnComplete =
        opts?.removeOnComplete !== undefined ? normalizeKeepJobs(opts.removeOnComplete) : undefined;
      const outcome = await manager.ack(
        id,
        result,
        token,
        hasActiveKeepJobs(removeOnComplete) ? { removeOnComplete } : undefined
      );
      return outcome?.applied !== false;
    },
    fail: async (id, error, token, opts) => {
      if (opts?.shouldAbandon?.()) return false;
      const removeOnFail =
        opts?.removeOnFail !== undefined ? normalizeKeepJobs(opts.removeOnFail) : undefined;
      const wireStack = opts?.stack
        ? computeStackLines(Object.assign(new Error(error), { stack: opts.stack })).wireStack
        : undefined;
      const outcome = await manager.fail(
        id,
        error,
        token,
        opts?.unrecoverable === true,
        wireStack,
        hasActiveKeepJobs(removeOnFail) ? removeOnFail : undefined
      );
      return outcome?.applied !== false;
    },
    moveToDelayed: async (id, delay, token, opts) => {
      if (opts?.shouldAbandon?.()) return false;
      return await manager.moveToDelayed(id, delay, token);
    },
    moveToWait: async (id, token, opts) => {
      if (opts?.shouldAbandon?.()) return false;
      return await manager.moveActiveToWait(id, token);
    },
    moveToWaitingChildren: async (id, token, opts) => {
      if (opts?.shouldAbandon?.()) return false;
      return await manager.moveToWaitingChildren(id, token);
    },
    discard: async (id, token) => {
      return await manager.discard(id, token);
    },
    release,
    updateProgress: async (id, progress) => {
      const update = progressUpdate(progress);
      await manager.updateProgress(id, update.progress, update.message);
    },
    checkpointResult: async (id, result, token) => {
      return await manager.checkpointResult(id, result, token);
    },
    addLog: async (id, message) => {
      manager.addLog(id, message);
    },
    streamChunk: async (id, data, event, token) => {
      return await manager.streamJobChunkAsync(id, data, event, token);
    },
    sendHeartbeat: async (ids, tokens) => {
      const stale: string[] = [];
      for (let i = 0; i < ids.length; i++) {
        const token = tokens?.[i] || undefined;
        if (!manager.jobHeartbeat(jobId(ids[i]), token)) stale.push(ids[i]);
      }
      return stale;
    },
    countWaiting: async (queue) => {
      const counts = manager.getQueueJobCounts(queue);
      return counts.waiting + counts.delayed;
    },
  };
}

/** Return an undispatched pulled job to waiting (best-effort; errors are ignored). */
export async function releasePulledJob(
  ops: QueueOps,
  id: JobId,
  token: string | null
): Promise<void> {
  if (!ops.release) return;
  try {
    await ops.release(id, token ?? undefined);
  } catch {
    // Lock expiration recovers anything that could not be released.
  }
}
