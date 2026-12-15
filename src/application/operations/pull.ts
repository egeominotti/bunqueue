/** Job pull operations with timeout and deferred-failure auto-fail support. */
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
import { lockBatchGroupAffinity, waitForNextCandidate } from './pullFilter';
import { finalizeProcessing, finalizeProcessingBatch } from './pullFinalization';
import {
  checkPullShardGate,
  clearPreviousAttemptsStarted,
  hasDeferredFailure,
  isMissingProcessingJobError,
  MAX_DEFERRED_FAILURE_SKIPS,
  processClaimedBatch,
} from './pullClaimHelpers';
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

function finishBatchDelivery(
  queue: string,
  collected: Job[],
  startNs: number,
  ctx: PullContext
): Job[] {
  if (collected.length > 1) ctx.dashboardEmit?.('batch:pulled', { queue, count: collected.length });
  if (collected.length > 0) latencyTracker.pull.observe((Bun.nanoseconds() - startNs) / 1e6);
  return collected;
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
  let deferredSkips = 0;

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
      clearPreviousAttemptsStarted(job);
      // Claimed by a management op during the handoff: try the next job
      if (!delivered) continue;
      if (hasDeferredFailure(job) && ctx.failDeferredJob) {
        try {
          await ctx.failDeferredJob(job, job.deferredFailure);
        } catch (err) {
          if (!isMissingProcessingJobError(err)) throw err;
        }
        if (++deferredSkips >= MAX_DEFERRED_FAILURE_SKIPS) return null;
        continue;
      }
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
    const now = Date.now();
    const gate = checkPullShardGate(shard, queue, now, ctx, signal, pullFilter);
    if (gate.blocked) return { job: null, nextRunAt: gate.nextRunAt, notifyEpoch };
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
  const collected: Job[] = [];
  let deferredSkips = 0;

  while (true) {
    if (signal?.aborted || ctx.isShutdown?.()) return collected;
    const remaining = count - collected.length;
    if (remaining <= 0) return collected;
    const attempt = await tryPullBatchFromShard(queue, idx, remaining, ctx, normalizedOptions);
    const jobs = attempt.jobs;

    if (jobs.length > 0) {
      if (ctx.isShutdown?.()) return collected;
      if (signal?.aborted) {
        for (const job of jobs) await requeueJob(job, queue, idx, ctx);
        return collected;
      }
      let delivered: Job[];
      try {
        delivered = finalizeProcessingBatch(jobs, queue, ctx);
      } catch {
        for (const job of jobs) await requeueJob(job, queue, idx, ctx);
        return collected;
      }
      for (const job of jobs) clearPreviousAttemptsStarted(job);
      let hasDeferred = false;
      if (ctx.failDeferredJob) {
        for (let i = 0; i < delivered.length; i++) {
          if (hasDeferredFailure(delivered[i])) {
            hasDeferred = true;
            break;
          }
        }
      }
      if (!hasDeferred) {
        if (collected.length === 0) {
          if (delivered.length > 0) return finishBatchDelivery(queue, delivered, startNs, ctx);
        } else {
          for (let i = 0; i < delivered.length; i++) collected.push(delivered[i]);
          return finishBatchDelivery(queue, collected, startNs, ctx);
        }
      } else {
        const skipped = await processClaimedBatch(delivered, ctx, collected);
        deferredSkips += skipped;
        if (
          collected.length >= count ||
          (skipped === 0 && collected.length > 0) ||
          deferredSkips >= MAX_DEFERRED_FAILURE_SKIPS
        ) {
          return finishBatchDelivery(queue, collected, startNs, ctx);
        }
        if (skipped > 0) continue;
      }
    } else if (collected.length > 0) {
      return finishBatchDelivery(queue, collected, startNs, ctx);
    }

    const now = Date.now();
    if (deadline === 0 || now >= deadline || ctx.isShutdown?.()) return collected;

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
    const now = Date.now();
    const gate = checkPullShardGate(shard, queue, now, ctx, signal, pullFilter);
    if (gate.blocked) return { jobs, nextRunAt: gate.nextRunAt, notifyEpoch };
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
