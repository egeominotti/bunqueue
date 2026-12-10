/**
 * Lock Manager - Job lock and client tracking
 * Handles BullMQ-style lock-based job ownership
 */

import { isProtectedCronJob } from '../domain/types/cron';
import type { Job, JobId, JobLock } from '../domain/types/job';
import { isLeaseFromEarlierGeneration, isLockExpired } from '../domain/types/job';
import { FailureReason, recordJobFailureAttempt } from '../domain/types/dlq';
import { StallAction } from '../domain/types/stall';
import { EventType } from '../domain/types/queue';
import { dlqJobLocation } from '../domain/queue/jobLocation';
import type { IndexedPriorityQueue } from '../domain/queue/priorityQueue';
import { shardIndex, processingShardIndex } from '../shared/hash';
import { withWriteLock } from '../shared/lock';
import { detachClientJob } from './clientOwnership';
import {
  applyRecoveredChildFailurePolicy,
  emitFlowChildFailed,
  flowFailureRecord,
  persistRecoveryDlqMove,
} from './flowChildFailure';
import { getExpiredJobLocks, getStallRetryTokens } from './operations/jobClaim';
import type { LockContext } from './types';

// Re-export lock operations
export {
  createLock,
  verifyLock,
  renewJobLock,
  renewJobLockBatch,
  releaseLock,
  getLockInfo,
} from './lockOperations';

// Re-export client tracking
export {
  detachEndedClientJob,
  registerClientJob,
  unregisterClientJob,
  releaseClientJobs,
  forceReleaseClientJobs,
} from './clientTracking';

/**
 * Check and handle expired locks.
 * Jobs with expired locks are requeued for retry.
 *
 * Uses proper locking to prevent race conditions.
 * Lock hierarchy: shards[N] -> processingShards[N] (per CLAUDE.md)
 */
export async function checkExpiredLocks(ctx: LockContext): Promise<void> {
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
        expired.push({ jobId, lock, procIdx, shardIdx: shardIndex(job.queue), job });
      } else {
        if (ctx.jobIndex.get(jobId)?.type === 'queue') stallRetryTokens.set(jobId, lock.token);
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
              const failed = processExpiredLockInner(
                jobId,
                lock,
                job,
                shardIdx,
                procIdx,
                ctx,
                lockedNow
              );
              if (failed) failedFlowChildren.push(failed);
            }
          });
        }
      });
    }
  } finally {
    for (const { job, error } of failedFlowChildren) {
      await applyRecoveredChildFailurePolicy(job, error, ctx);
    }
  }
}

/** A flow child the sweep failed terminally, whose policy still has to reach its parent. */
interface FailedFlowChild {
  job: Job;
  error: string;
}

/**
 * Process a single expired lock (called with both locks already held)
 * Lock hierarchy already satisfied: shardLock -> processingLock held by caller
 */
function processExpiredLockInner(
  jobId: JobId,
  lock: JobLock,
  job: Job,
  shardIdx: number,
  procIdx: number,
  ctx: LockContext,
  now: number
): FailedFlowChild | null {
  const shard = ctx.shards[shardIdx];
  const queue = shard.getQueue(job.queue);

  // Remove from processing; the delivery ends, and so does its client ownership.
  ctx.processingShards[procIdx].delete(jobId);
  ctx.timeoutScheduler.cancel(jobId);
  detachClientJob(jobId, ctx);

  // Retire the scheduler's lost delivery (#75). Its next tick supplies fresh work.
  if (isProtectedCronJob(job)) {
    ctx.retiredCronLeaseTokens.set(jobId, lock.token);
    shard.releaseJobResources(job.queue, job.uniqueKey, job.groupId, job.id);
    ctx.jobIndex.delete(jobId);
    ctx.jobLocks.delete(jobId);
    getExpiredJobLocks(ctx.jobLocks).delete(jobId);
    shard.notify(job.queue);
    ctx.storage?.deleteJob(jobId);
    ctx.dependencyResults?.releaseConsumer(jobId);
    ctx.clearFlowFailures?.(jobId);
    return null;
  }

  // Increment attempts and reset state
  job.attempts++;
  job.lastHeartbeat = now;
  job.stallCount++;

  // A lost lock consumes both retry budgets. Never requeue beyond either bound.
  const stallConfig = shard.getStallConfig(job.queue);
  const attemptsExhausted = job.attempts >= job.maxAttempts;
  const stallsExhausted = stallConfig.maxStalls > 0 && job.stallCount >= stallConfig.maxStalls;
  let failedFlowChild: FailedFlowChild | null = null;
  if (attemptsExhausted || stallsExhausted) {
    failedFlowChild = handleRecoveryBoundExceeded({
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

  // Remove the expired lock from both active and expired tracking maps.
  ctx.jobLocks.delete(jobId);
  getExpiredJobLocks(ctx.jobLocks).delete(jobId);

  ctx.dashboardEmit?.('job:lock-expired', {
    jobId: String(jobId),
    queue: job.queue,
    renewalCount: lock.renewalCount,
  });
  return failedFlowChild;
}

/** Move job to DLQ when either crash-recovery budget is exhausted. */
function handleRecoveryBoundExceeded(opts: {
  jobId: JobId;
  job: Job;
  lock: JobLock;
  shard: LockContext['shards'][number];
  ctx: LockContext;
  now: number;
  attemptsExhausted: boolean;
}): FailedFlowChild | null {
  const { jobId, job, lock, shard, ctx, now, attemptsExhausted } = opts;
  shard.releaseJobResources(job.queue, job.uniqueKey, job.groupId, job.id);
  shard.notify(job.queue);
  const error = attemptsExhausted
    ? `Lock expired at max attempts (${job.maxAttempts})`
    : `Lock expired after ${lock.renewalCount} renewals`;
  const entry = shard.addToDlq(
    job,
    attemptsExhausted ? FailureReason.MaxAttemptsExceeded : FailureReason.Stalled,
    error
  );
  job.startedAt = null;
  ctx.jobIndex.set(jobId, dlqJobLocation(job.queue));
  // Persist DLQ move + deleteJob atomically with any flow failure outbox record (#97).
  const flowFailure = flowFailureRecord(job, error);
  persistRecoveryDlqMove(ctx.storage, jobId, entry, flowFailure);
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
  });
  return flowFailure ? { job, error } : null;
}

/** Requeue job for retry. */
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
  shard.releaseJobResources(job.queue, job.uniqueKey, job.groupId, job.id);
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
