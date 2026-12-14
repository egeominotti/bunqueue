/**
 * Pull Operations
 * Job pull logic with timeout support
 */

import type { Job } from '../../domain/types/job';
import { assertGroupPullOptions, type GroupPullOptions } from '../../domain/types/group';
import {
  assertPullFilterOptions,
  normalizePullFilter,
  type PullFilterOptions,
} from '../../domain/types/pullFilter';
import { withWriteLock } from '../../shared/lock';
import { shardIndex } from '../../shared/hash';
import { latencyTracker } from '../latencyTracker';
import { checkReadyThreshold, lockBatchGroupAffinity, waitForNextCandidate } from './pullFilter';
import { finalizeProcessing, finalizeProcessingBatch } from './pullFinalization';
import {
  createDequeueScan,
  requeueJob,
  restoreParkedJobs,
  tryDequeueNextJob,
  type PullContext,
} from './pullStateTransition';

export type { PullContext } from './pullStateTransition';

interface PullAttempt {
  job: Job | null;
  nextRunAt: number | null;
  notifyEpoch: number;
}

interface BatchPullAttempt {
  jobs: Job[];
  nextRunAt: number | null;
  notifyEpoch: number;
}

interface PullRequestOptions {
  signal?: AbortSignal;
  group?: GroupPullOptions;
  pullFilter?: PullFilterOptions;
  processedBy?: string;
}

/**
 * Pull next job from queue
 */
export async function pullJob(
  queue: string,
  timeoutMs: number,
  ctx: PullContext,
  signal?: AbortSignal,
  groupOptions?: GroupPullOptions,
  pullFilter?: PullFilterOptions,
  processedBy?: string
): Promise<Job | null> {
  assertGroupPullOptions(groupOptions);
  assertPullFilterOptions(pullFilter);
  const normalizedFilter = normalizePullFilter(pullFilter);
  const startNs = Bun.nanoseconds();
  const deadline = timeoutMs > 0 ? Date.now() + timeoutMs : 0;
  const idx = shardIndex(queue);

  while (true) {
    if (signal?.aborted || ctx.isShutdown?.()) return null;
    const attempt = await tryPullFromShard(
      queue,
      idx,
      ctx,
      signal,
      groupOptions,
      normalizedFilter,
      processedBy
    );
    const job = attempt.job;

    if (job) {
      if (ctx.isShutdown?.()) return null;
      if (signal?.aborted) {
        await requeueJob(job, queue, idx, ctx);
        return null;
      }
      let delivered = false;
      try {
        delivered = finalizeProcessing(job, queue, ctx);
      } catch {
        // Safety net: if the handoff fails, push job back to prevent loss
        await requeueJob(job, queue, idx, ctx);
        return null;
      }
      // Claimed by a management op during the handoff: try the next job
      if (!delivered) continue;
      latencyTracker.pull.observe((Bun.nanoseconds() - startNs) / 1e6);
      return job;
    }

    // No job available, check timeout (cache Date.now() once per iteration)
    const now = Date.now();
    if (deadline === 0 || now >= deadline || ctx.isShutdown?.()) {
      return null;
    }

    await waitForNextCandidate({
      shard: ctx.shards[idx],
      queue,
      deadline,
      now,
      nextRunAt: attempt.nextRunAt,
      signal,
      pullFilter: normalizedFilter,
      groupOptions,
      sinceEpoch: attempt.notifyEpoch,
    });
  }
}

/**
 * Try to pull a job from a specific shard
 */
async function tryPullFromShard(
  queue: string,
  idx: number,
  ctx: PullContext,
  signal?: AbortSignal,
  groupOptions?: GroupPullOptions,
  pullFilter?: PullFilterOptions,
  processedBy?: string
): Promise<PullAttempt> {
  return await withWriteLock(ctx.shardLocks[idx], () => {
    const shard = ctx.shards[idx];
    const notifyEpoch = shard.getNotifyEpoch();
    if (signal?.aborted || ctx.isShutdown?.()) {
      return { job: null, nextRunAt: null, notifyEpoch };
    }

    if (shard.isPaused(queue)) {
      return { job: null, nextRunAt: null, notifyEpoch };
    }

    const now = Date.now();
    const minWaiting = pullFilter?.minWaiting ?? 0;
    if (minWaiting > 0) {
      const threshold = checkReadyThreshold(
        shard.queues.get(queue),
        now,
        minWaiting,
        pullFilter?.tags
      );
      if (!threshold.satisfied) {
        return { job: null, nextRunAt: threshold.nextRunAt, notifyEpoch };
      }
    }

    const scan = createDequeueScan(groupOptions, pullFilter, processedBy);
    try {
      const result = tryDequeueNextJob(shard, queue, now, ctx, scan);
      return result.status === 'job'
        ? { job: result.job, nextRunAt: null, notifyEpoch }
        : { job: null, nextRunAt: scan.nextRunAt, notifyEpoch };
    } finally {
      restoreParkedJobs(shard, queue, scan);
    }
  });
}

/**
 * Pull multiple jobs from queue
 */
export async function pullJobBatch(
  queue: string,
  count: number,
  timeoutMs: number,
  ctx: PullContext,
  options: PullRequestOptions = {}
): Promise<Job[]> {
  assertGroupPullOptions(options.group);
  assertPullFilterOptions(options.pullFilter);
  const pullFilter = normalizePullFilter(options.pullFilter);
  const normalizedOptions: PullRequestOptions = { ...options, pullFilter };
  const { signal } = normalizedOptions;
  const startNs = Bun.nanoseconds();
  const deadline = timeoutMs > 0 ? Date.now() + timeoutMs : 0;
  const idx = shardIndex(queue);

  while (true) {
    if (signal?.aborted || ctx.isShutdown?.()) return [];
    const attempt = await tryPullBatchFromShard(queue, idx, count, ctx, normalizedOptions);
    const jobs = attempt.jobs;

    if (jobs.length > 0) {
      if (ctx.isShutdown?.()) return [];
      if (signal?.aborted) {
        for (const job of jobs) {
          await requeueJob(job, queue, idx, ctx);
        }
        return [];
      }
      let delivered: Job[];
      try {
        delivered = finalizeProcessingBatch(jobs, queue, ctx);
      } catch {
        // Safety net: push all jobs back to prevent loss (requeueJob skips
        // jobs a management op already claimed)
        for (const job of jobs) {
          await requeueJob(job, queue, idx, ctx);
        }
        return [];
      }
      if (delivered.length > 0) {
        if (delivered.length > 1) {
          ctx.dashboardEmit?.('batch:pulled', { queue, count: delivered.length });
        }
        latencyTracker.pull.observe((Bun.nanoseconds() - startNs) / 1e6);
        return delivered;
      }
      // Every dequeued job was claimed by a management op: fall through to
      // the timeout/wait logic below (nothing to deliver this round)
    }

    // No jobs available, check timeout (cache Date.now() once per iteration)
    const now = Date.now();
    if (deadline === 0 || now >= deadline || ctx.isShutdown?.()) {
      return [];
    }

    await waitForNextCandidate({
      shard: ctx.shards[idx],
      queue,
      deadline,
      now,
      nextRunAt: attempt.nextRunAt,
      signal,
      pullFilter,
      groupOptions: normalizedOptions.group,
      sinceEpoch: attempt.notifyEpoch,
    });
  }
}

/**
 * Try to pull multiple jobs from a shard
 */
async function tryPullBatchFromShard(
  queue: string,
  idx: number,
  count: number,
  ctx: PullContext,
  options: PullRequestOptions
): Promise<BatchPullAttempt> {
  const { signal, group: groupOptions, pullFilter, processedBy } = options;
  return await withWriteLock(ctx.shardLocks[idx], () => {
    const shard = ctx.shards[idx];
    const notifyEpoch = shard.getNotifyEpoch();
    const jobs: Job[] = [];
    if (signal?.aborted || ctx.isShutdown?.()) {
      return { jobs, nextRunAt: null, notifyEpoch };
    }

    if (shard.isPaused(queue)) {
      return { jobs, nextRunAt: null, notifyEpoch };
    }

    const now = Date.now();
    const minWaiting = pullFilter?.minWaiting ?? 0;
    if (minWaiting > 0) {
      const threshold = checkReadyThreshold(
        shard.queues.get(queue),
        now,
        minWaiting,
        pullFilter?.tags
      );
      if (!threshold.satisfied) {
        return { jobs, nextRunAt: threshold.nextRunAt, notifyEpoch };
      }
    }

    const scan = createDequeueScan(groupOptions, pullFilter, processedBy);

    try {
      while (jobs.length < count) {
        const result = tryDequeueNextJob(shard, queue, now, ctx, scan);
        if (result.status !== 'job') break;
        jobs.push(result.job);
        if (jobs.length === 1) scan.groupOptions = lockBatchGroupAffinity(groupOptions, result.job);
      }

      return { jobs, nextRunAt: scan.nextRunAt, notifyEpoch };
    } finally {
      restoreParkedJobs(shard, queue, scan);
    }
  });
}
