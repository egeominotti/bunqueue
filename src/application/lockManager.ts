/**
 * Lock Manager - Job lock and client tracking
 * Handles BullMQ-style lock-based job ownership
 */

import { isProtectedCronJob } from '../domain/types/cron';
import type { Job, JobId, JobInput, JobLock } from '../domain/types/job';
import { isLeaseFromEarlierGeneration, isLockExpired } from '../domain/types/job';
import { FailureReason, recordJobFailureAttempt } from '../domain/types/dlq';
import { StallAction } from '../domain/types/stall';
import { EventType } from '../domain/types/queue';
import type { IndexedPriorityQueue } from '../domain/queue/priorityQueue';
import { shardIndex, processingShardIndex } from '../shared/hash';
import { withWriteLock } from '../shared/lock';
import { detachClientJob } from './clientOwnership';
import {
  applyRecoveredChildFailurePolicy,
  commitRecoveredTerminalFailure,
  emitFlowChildFailed,
  flowFailureRecord,
} from './flowChildFailure';
import { getExpiredJobLocks, getStallRetryTokens } from './operations/jobClaim';
import {
  shouldPreserveDedupKeyOnRequeue,
  takeOwnedDedupNextJob,
} from './operations/dedupLifecycle';
import type { LockContext } from './types';

export {
  createLock,
  verifyLock,
  renewJobLock,
  renewJobLockBatch,
  releaseLock,
  getLockInfo,
} from './lockOperations';
export {
  detachEndedClientJob,
  registerClientJob,
  unregisterClientJob,
  releaseClientJobs,
  forceReleaseClientJobs,
} from './clientTracking';
export type { ReleaseClientJobsOptions } from './clientTracking';

/** Check and handle expired locks, requeuing jobs for retry. Lock order: shards[N] -> processingShards[N]. */
export async function checkExpiredLocks(ctx: LockContext, queue?: string): Promise<void> {
  const now = Date.now();
  const expiredLocks = getExpiredJobLocks(ctx.jobLocks);
  const stallRetryTokens = getStallRetryTokens(ctx.jobLocks);

  // Phase 1: Collect expired locks from both active jobLocks and expired-renewal tracking.
  const expired: Array<{
    jobId: JobId;
    lock: JobLock;
    procIdx: number;
    shardIdx: number;
    job: Job;
  }> = [];

  for (const map of [ctx.jobLocks, expiredLocks]) {
    for (const [jobId, lock] of map) {
      if (!isLockExpired(lock, now)) continue;
      const procIdx = processingShardIndex(jobId);
      const job = ctx.processingShards[procIdx].get(jobId);
      if (job && !isLeaseFromEarlierGeneration(job, lock)) {
        if (queue !== undefined && job.queue !== queue) continue;
        expired.push({ jobId, lock, procIdx, shardIdx: shardIndex(job.queue), job });
      } else {
        const loc = ctx.jobIndex.get(jobId);
        if (queue !== undefined && loc && loc.queueName !== queue) continue;
        if (loc?.type === 'queue') stallRetryTokens.set(jobId, lock.token);
        map.delete(jobId);
      }
    }
  }

  if (expired.length === 0) return;

  // Phase 2: Group by shardIdx -> procIdx to obey shards[N] -> processingShards[N] order.
  const byShard = new Map<number, Map<number, typeof expired>>();
  for (const item of expired) {
    let procMap = byShard.get(item.shardIdx);
    if (!procMap) {
      procMap = new Map();
      byShard.set(item.shardIdx, procMap);
    }
    let list = procMap.get(item.procIdx);
    if (!list) {
      list = [];
      procMap.set(item.procIdx, list);
    }
    list.push(item);
  }

  // Phase 3: Process with correct lock hierarchy: shardLock -> processingLock.
  const failedFlowChildren: FailedFlowChild[] = [];
  const dedupNextJobs: Array<{ queue: string; input: JobInput }> = [];
  try {
    for (const [shardIdx, procMap] of byShard) {
      await withWriteLock(ctx.shardLocks[shardIdx], async () => {
        for (const [procIdx, items] of procMap) {
          await withWriteLock(ctx.processingLocks[procIdx], () => {
            const lockedNow = Date.now();
            for (const { jobId, lock, job } of items) {
              const currentJob = ctx.processingShards[procIdx].get(jobId);
              const currentLock = ctx.jobLocks.get(jobId) ?? expiredLocks.get(jobId);
              if (
                currentJob !== job ||
                currentLock !== lock ||
                !isLockExpired(currentLock, lockedNow) ||
                isLeaseFromEarlierGeneration(currentJob, currentLock)
              ) {
                continue;
              }
              const outcome = processExpiredLockInner(
                jobId,
                lock,
                job,
                shardIdx,
                procIdx,
                ctx,
                lockedNow
              );
              if (outcome.flow) failedFlowChildren.push(outcome.flow);
              if (outcome.dedupNext) dedupNextJobs.push(outcome.dedupNext);
            }
          });
        }
      });
    }
  } finally {
    for (const { job, error } of failedFlowChildren) {
      await applyRecoveredChildFailurePolicy(job, error, ctx);
    }
    for (const next of dedupNextJobs) {
      await ctx.onDedupNextJob?.(next.queue, next.input);
    }
  }
}

interface FailedFlowChild {
  job: Job;
  error: string;
}
interface ExpiredLockOutcome {
  flow: FailedFlowChild | null;
  dedupNext?: { queue: string; input: JobInput };
}

function processExpiredLockInner(
  jobId: JobId,
  lock: JobLock,
  job: Job,
  shardIdx: number,
  procIdx: number,
  ctx: LockContext,
  now: number
): ExpiredLockOutcome {
  const shard = ctx.shards[shardIdx];
  const queue = shard.getQueue(job.queue);

  ctx.processingShards[procIdx].delete(jobId);
  ctx.timeoutScheduler.cancel(jobId);
  detachClientJob(jobId, ctx);

  if (isProtectedCronJob(job)) {
    ctx.retiredCronLeaseTokens.set(jobId, lock.token);
    shard.clearPendingDedupNextJob(job.id);
    shard.releaseJobResources(job.queue, job.uniqueKey, job.groupId, job.id);
    ctx.jobIndex.delete(jobId);
    ctx.jobLocks.delete(jobId);
    getExpiredJobLocks(ctx.jobLocks).delete(jobId);
    shard.notify(job.queue);
    ctx.storage?.deleteJob(jobId);
    ctx.dependencyResults?.releaseConsumer(jobId);
    ctx.clearFlowFailures?.(jobId);
    return { flow: null };
  }

  job.attempts++;
  job.lastHeartbeat = now;
  job.stallCount++;

  const stallConfig = shard.getStallConfig(job.queue);
  const attemptsExhausted = job.attempts >= job.maxAttempts;
  const stallsExhausted = stallConfig.maxStalls > 0 && job.stallCount >= stallConfig.maxStalls;
  let outcome: ExpiredLockOutcome = { flow: null };
  if (attemptsExhausted || stallsExhausted) {
    outcome = handleRecoveryBoundExceeded({
      jobId,
      job,
      lock,
      shard,
      ctx,
      now,
      attemptsExhausted,
    });
    getStallRetryTokens(ctx.jobLocks).delete(jobId);
  } else {
    requeueExpiredJob({ jobId, job, lock, queue, idx: shardIdx, ctx, now });
    getStallRetryTokens(ctx.jobLocks).set(jobId, lock.token);
  }

  ctx.jobLocks.delete(jobId);
  getExpiredJobLocks(ctx.jobLocks).delete(jobId);

  ctx.dashboardEmit?.('job:lock-expired', {
    jobId: String(jobId),
    queue: job.queue,
    renewalCount: lock.renewalCount,
  });
  return outcome;
}

function handleRecoveryBoundExceeded(opts: {
  jobId: JobId;
  job: Job;
  lock: JobLock;
  shard: LockContext['shards'][number];
  ctx: LockContext;
  now: number;
  attemptsExhausted: boolean;
}): ExpiredLockOutcome {
  const { jobId, job, lock, shard, ctx, now, attemptsExhausted } = opts;
  const dedupNextInput = takeOwnedDedupNextJob(job, shard);
  shard.releaseJobResources(job.queue, job.uniqueKey, job.groupId, job.id);
  shard.notify(job.queue);
  const error = attemptsExhausted
    ? `Lock expired at max attempts (${job.maxAttempts})`
    : `Lock expired after ${lock.renewalCount} renewals`;
  job.startedAt = null;
  const flowFailure = flowFailureRecord(job, error);
  commitRecoveredTerminalFailure({
    job,
    reason: attemptsExhausted ? FailureReason.MaxAttemptsExceeded : FailureReason.Stalled,
    error,
    flowFailure,
    now,
    shard,
    ctx,
  });
  ctx.dependencyResults?.releaseConsumer(jobId);
  ctx.clearFlowFailures?.(jobId);
  if (flowFailure) emitFlowChildFailed(ctx.dashboardEmit, job, error);

  ctx.eventsManager.broadcast({
    eventType: EventType.Stalled,
    jobId,
    queue: job.queue,
    timestamp: now,
    data: { stallCount: job.stallCount, action: StallAction.MoveToDlq },
  });
  ctx.eventsManager.broadcast({
    eventType: EventType.Failed,
    jobId,
    queue: job.queue,
    timestamp: now,
    error: attemptsExhausted
      ? 'Lock expired (max attempts reached)'
      : 'Lock expired (max stalls reached)',
    attemptsMade: job.attempts,
  });
  return {
    flow: flowFailure ? { job, error } : null,
    ...(dedupNextInput && { dedupNext: { queue: job.queue, input: dedupNextInput } }),
  };
}

function requeueExpiredJob(opts: {
  jobId: JobId;
  job: Job;
  lock: JobLock;
  queue: IndexedPriorityQueue;
  idx: number;
  ctx: LockContext;
  now: number;
}): void {
  const { jobId, job, queue, idx, ctx, now } = opts;
  const shard = ctx.shards[idx];
  recordJobFailureAttempt(job, FailureReason.Stalled, 'Lock expired', now);
  job.startedAt = null;
  const releaseKey = shouldPreserveDedupKeyOnRequeue(job, shard) ? null : job.uniqueKey;
  shard.releaseJobResources(job.queue, releaseKey, job.groupId, job.id);
  queue.push(job);
  const isDelayed = job.runAt > now;
  shard.incrementQueued(jobId, isDelayed, job.createdAt, job.queue, job.runAt);
  ctx.jobIndex.set(jobId, { type: 'queue', shardIdx: idx, queueName: job.queue });
  ctx.storage?.updateForRetry(job);
  shard.notify(job.queue);

  ctx.eventsManager.broadcast({
    eventType: EventType.Stalled,
    jobId,
    queue: job.queue,
    timestamp: now,
  });
}
