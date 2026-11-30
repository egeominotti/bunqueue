/**
 * Stats Manager - Queue statistics and memory management
 * Provides system metrics and memory compaction utilities
 */

import { isLockExpired } from '../domain/types/job';
import { SHARD_COUNT } from '../shared/hash';
import { getExpiredJobLocks, getStallRetryTokens } from './operations/jobClaim';
import type { StatsContext } from './types';

export { getAllQueueJobCounts, getPerQueueStats, getQueueJobCounts } from './queueStatsAggregator';
export type { PerQueueStats, QueueJobCounts } from './queueStatsAggregator';

export interface QueueStats {
  waiting: number;
  prioritized: number;
  delayed: number;
  active: number;
  dlq: number;
  completed: number;
  'waiting-children': number;
  totalPushed: bigint;
  totalPulled: bigint;
  totalCompleted: bigint;
  totalFailed: bigint;
  uptime: number;
  cronJobs: number;
  cronPending: number;
}

export interface MemoryStats {
  jobIndex: number;
  completedJobs: number;
  jobResults: number;
  /** Retained results of jobs removed on completion (memory only, short-lived). */
  removedResults: number;
  jobLogs: number;
  customIdMap: number;
  jobLocks: number;
  clientJobs: number;
  clientJobsTotal: number;
  pendingDepChecks: number;
  stalledCandidates: number;
  processingTotal: number;
  queuedTotal: number;
  waitingDepsTotal: number;
  temporalIndexTotal: number;
  delayedHeapTotal: number;
}

/**
 * Get queue statistics - uses running counters + priority scan
 */
export function getStats(
  ctx: StatsContext,
  cronScheduler: { getStats(): { total: number; pending: number } }
): QueueStats {
  let waiting = 0,
    prioritized = 0,
    delayed = 0,
    active = 0,
    dlq = 0,
    waitingChildren = 0;

  const now = Date.now();

  for (let i = 0; i < SHARD_COUNT; i++) {
    const shardStats = ctx.shards[i].getStats();
    dlq += shardStats.dlqJobs;
    active += ctx.processingShards[i].size;
    // getJobState reports BOTH waitingChildren (flow parents) and waitingDeps
    // (jobs blocked on dependsOn) as state 'waiting-children', and getJobs lists
    // both — so the count must include both or it undercounts vs state/list (#95 class).
    waitingChildren += ctx.shards[i].waitingChildren.size + ctx.shards[i].waitingDeps.size;

    // Split waiting vs prioritized (BullMQ v5 compat), kept incrementally per queue
    for (const queue of ctx.shards[i].queues.values()) {
      const states = queue.countStatesAt(now);
      delayed += states.delayed;
      prioritized += states.prioritized;
      waiting += states.waiting;
    }
  }

  const cronStats = cronScheduler.getStats();
  return {
    waiting,
    prioritized,
    delayed,
    active,
    dlq,
    completed: ctx.storage?.countCompletedJobs() ?? ctx.completedJobs.size,
    'waiting-children': waitingChildren,
    totalPushed: ctx.metrics.totalPushed.value,
    totalPulled: ctx.metrics.totalPulled.value,
    totalCompleted: ctx.metrics.totalCompleted.value,
    totalFailed: ctx.metrics.totalFailed.value,
    uptime: Date.now() - ctx.startTime,
    cronJobs: cronStats.total,
    cronPending: cronStats.pending,
  };
}

/**
 * Get detailed memory statistics for debugging memory issues.
 * Returns counts of entries in all major collections.
 */
export function getMemoryStats(ctx: StatsContext): MemoryStats {
  let processingTotal = 0;
  let queuedTotal = 0;
  let waitingDepsTotal = 0;
  let temporalIndexTotal = 0;
  let delayedHeapTotal = 0;

  for (let i = 0; i < SHARD_COUNT; i++) {
    processingTotal += ctx.processingShards[i].size;
    const shardStats = ctx.shards[i].getStats();
    queuedTotal += shardStats.queuedJobs;
    waitingDepsTotal += ctx.shards[i].waitingDeps.size;
    // Get internal structure sizes
    const internalSizes = ctx.shards[i].getInternalSizes();
    temporalIndexTotal += internalSizes.temporalIndex;
    delayedHeapTotal += internalSizes.delayedHeap;
  }

  // Count total jobs across all clients
  let clientJobsTotal = 0;
  for (const jobs of ctx.clientJobs.values()) {
    clientJobsTotal += jobs.size;
  }

  return {
    jobIndex: ctx.jobIndex.size,
    completedJobs: ctx.completedJobs.size,
    jobResults: ctx.jobResults.size,
    removedResults: ctx.removedResults?.size ?? 0,
    jobLogs: ctx.jobLogs.size,
    customIdMap: ctx.customIdMap.size,
    jobLocks: ctx.jobLocks.size,
    clientJobs: ctx.clientJobs.size,
    clientJobsTotal,
    pendingDepChecks: ctx.pendingDepChecks.size,
    stalledCandidates: ctx.stalledCandidates.size,
    processingTotal,
    queuedTotal,
    waitingDepsTotal,
    temporalIndexTotal,
    delayedHeapTotal,
  };
}

/**
 * Force compact all collections to reduce memory usage.
 * Use after large batch operations or when memory pressure is high.
 */
export function compactMemory(ctx: StatsContext): void {
  // Compact priority queues that have high stale ratios
  for (let i = 0; i < SHARD_COUNT; i++) {
    for (const q of ctx.shards[i].queues.values()) {
      if (q.needsCompaction(0.1)) {
        // More aggressive: 10% stale threshold
        q.compact();
      }
    }
  }

  // Clean up empty client tracking entries
  for (const [clientId, jobs] of ctx.clientJobs) {
    if (jobs.size === 0) {
      ctx.clientJobs.delete(clientId);
    }
  }

  // Clean orphaned job locks while preserving unexpired stall-retry guard locks.
  const now = Date.now();
  const stallRetryTokens = getStallRetryTokens(ctx.jobLocks);
  for (const [jobId, lock] of ctx.jobLocks) {
    const loc = ctx.jobIndex.get(jobId);
    if (loc?.type === 'processing') continue;
    if (loc?.type === 'queue' && !isLockExpired(lock, now)) continue;
    if (loc?.type === 'queue') stallRetryTokens.set(jobId, lock.token);
    ctx.jobLocks.delete(jobId);
  }
  const expiredLocks = getExpiredJobLocks(ctx.jobLocks);
  for (const jobId of expiredLocks.keys()) {
    if (ctx.jobIndex.get(jobId)?.type !== 'processing') expiredLocks.delete(jobId);
  }
}
