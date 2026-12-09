/**
 * Cleanup Tasks - Periodic maintenance and garbage collection
 * Handles orphaned entries, stale data, and memory management
 */

import { isLockExpired, type JobId } from '../domain/types/job';
import type { JobLocation } from '../domain/types/queue';
import { processingShardIndex, SHARD_COUNT } from '../shared/hash';
import { withWriteLock } from '../shared/lock';
import type { BackgroundContext } from './types';
import { pruneEndedClientDeliveries } from './clientOwnership';
import { recoverOrphanedProcessingEntries } from './orphanRecovery';
import { releaseDependencyCompletionPins } from './dependencyCompletions';
import { cleanCompletedJobs } from './completedCleanup';
import { cleanEmptyQueues } from './emptyQueueCleanup';
import { getExpiredJobLocks, getStallRetryTokens } from './operations/jobClaim';

/**
 * Main cleanup function - called periodically to maintain system health
 * Cleans orphaned entries, stale data, and manages memory
 */
export async function cleanup(ctx: BackgroundContext): Promise<void> {
  const now = Date.now();
  // The TTL also bounds how long a result is held when no completion evicts it.
  ctx.removedResults?.purgeExpired();
  ctx.jobStreamStore?.pruneExpired(now);

  const retention = ctx.config.completedRetentionMs;
  if (retention !== null && retention !== undefined) {
    const removed = cleanCompletedJobs(null, now - retention, 1_000, ctx);
    if (removed.length > 0) {
      ctx.dashboardEmit?.('cleanup:completed-removed', { count: removed.length });
    }
  }

  // Refresh delayed counters
  for (let i = 0; i < SHARD_COUNT; i++) {
    ctx.shards[i].refreshDelayedCount(now);
  }

  // Compact priority queues if stale ratio > 20%
  for (let i = 0; i < SHARD_COUNT; i++) {
    for (const q of ctx.shards[i].queues.values()) {
      if (q.needsCompaction(0.2)) {
        q.compact();
      }
    }
    ctx.shards[i].compactSecondaryQueues(0.2);
  }

  // A backstop for the stall checker; see orphanRecovery.ts for the window.
  await recoverOrphanedProcessingEntries(ctx, now);
  await cleanStaleWaitingDependencies(ctx, now);
  cleanUniqueKeysAndGroups(ctx, now);
  cleanStalledCandidates(ctx);
  await cleanOrphanedJobIndex(ctx, now);
  cleanOrphanedJobLocks(ctx, now);
  pruneEndedClientDeliveries(ctx);
  cleanEmptyQueues(ctx);
}

async function cleanStaleWaitingDependencies(ctx: BackgroundContext, now: number): Promise<void> {
  const depTimeout = 60 * 60 * 1000; // 1 hour

  for (let i = 0; i < SHARD_COUNT; i++) {
    const shard = ctx.shards[i];
    const staleIds: JobId[] = [];
    for (const [_id, job] of shard.waitingDeps) {
      if (now - job.createdAt > depTimeout) {
        staleIds.push(job.id);
      }
    }

    if (staleIds.length === 0) continue;

    const removed = await withWriteLock(ctx.shardLocks[i], () => {
      let count = 0;
      const released: JobId[] = [];
      for (const id of staleIds) {
        const job = shard.waitingDeps.get(id);
        if (!job || now - job.createdAt <= depTimeout) continue;

        // Persistence first: deleteJob also removes a pending buffered insert.
        // If SQLite throws, the in-memory lifecycle remains live and coherent.
        ctx.storage?.deleteJob(job.id);
        shard.waitingDeps.delete(job.id);
        shard.unregisterDependencies(job.id, job.dependsOn);
        released.push(...job.dependsOn);
        if (job.uniqueKey && shard.getUniqueKeyEntry(job.queue, job.uniqueKey)?.jobId === job.id) {
          shard.releaseUniqueKeyIfOwned(job.queue, job.uniqueKey, job.id);
        }
        if (job.customId && ctx.customIdMap.get(job.customId) === job.id) {
          ctx.customIdMap.delete(job.customId);
        }
        ctx.dependencyResults?.releaseConsumer(job.id);
        ctx.clearFlowFailures?.(job.id);
        ctx.jobIndex.delete(job.id);
        count++;
      }
      return { count, released };
    });

    releaseDependencyCompletionPins(removed.released, ctx);
    if (removed.count > 0) {
      ctx.dashboardEmit?.('cleanup:stale-deps-removed', { count: removed.count });
    }
  }
}

function cleanUniqueKeysAndGroups(ctx: BackgroundContext, now: number): void {
  for (let i = 0; i < SHARD_COUNT; i++) {
    const shard = ctx.shards[i];
    shard.cleanExpiredGroupWindows(now);

    // Clean expired unique keys
    shard.cleanExpiredUniqueKeys();

    // Trim if too many keys remain
    for (const [_queueName, keys] of shard.uniqueKeys) {
      if (keys.size > 1000) {
        const toRemove = Math.floor(keys.size / 2);
        const iter = keys.keys();
        for (let j = 0; j < toRemove; j++) {
          const { value, done } = iter.next();
          if (done) break;
          keys.delete(value);
        }
      }
    }
  }
}

function cleanStalledCandidates(ctx: BackgroundContext): void {
  for (const jobId of ctx.stalledCandidates) {
    const loc = ctx.jobIndex.get(jobId);
    // Remove from stalledCandidates if the job is no longer actively processing:
    // 1. Job no longer exists in jobIndex (completed/removed)
    // 2. Job was moved back to queue (retried)
    // 3. Any other state that's not 'processing'
    if (loc?.type !== 'processing') {
      ctx.stalledCandidates.delete(jobId);
    }
  }
}

/**
 * How long a `processing` index entry must stay without its processing-shard
 * entry before cleanup deletes it. An ACK, fail or move takes the job out of
 * its processing shard under the processing lock and re-indexes it later under
 * the queue shard lock; in between, the entry looks orphaned. Deleting it then
 * made that ACK drop the job and leak its concurrency slot, group slot and
 * unique key. A transition in flight lasts at most a few lock waits.
 */
export const ORPHAN_INDEX_CONFIRM_MS = 60_000;

interface IndexSuspect {
  location: JobLocation;
  since: number;
}

/** Entries seen without a processing-shard entry, per job index, at the last sweep. */
const indexSuspects = new WeakMap<Map<JobId, JobLocation>, Map<JobId, IndexSuspect>>();

async function cleanOrphanedJobIndex(ctx: BackgroundContext, now: number): Promise<void> {
  // Expensive operation - only run when index is large
  if (ctx.jobIndex.size <= 100_000) {
    indexSuspects.delete(ctx.jobIndex);
    return;
  }

  // Phase 1: Collect candidates grouped by shard (read-only)
  const processingCandidates = new Map<number, JobId[]>();
  const queueCandidates = new Map<number, { jobIds: JobId[]; queueNames: string[] }>();

  for (const [jobId, loc] of ctx.jobIndex) {
    if (loc.type === 'processing') {
      const procIdx = processingShardIndex(jobId);
      let list = processingCandidates.get(procIdx);
      if (!list) {
        list = [];
        processingCandidates.set(procIdx, list);
      }
      list.push(jobId);
    } else if (loc.type === 'queue') {
      let list = queueCandidates.get(loc.shardIdx);
      if (!list) {
        list = { jobIds: [], queueNames: [] };
        queueCandidates.set(loc.shardIdx, list);
      }
      list.jobIds.push(jobId);
      list.queueNames.push(loc.queueName);
    }
  }

  // Phase 2: a processing entry without its job is deleted only when a later
  // sweep finds the very same location object, at least ORPHAN_INDEX_CONFIRM_MS
  // after it was first seen. Any transition re-indexes the job with a new object.
  const previous = indexSuspects.get(ctx.jobIndex);
  const suspects = new Map<JobId, IndexSuspect>();
  for (const [procIdx, candidates] of processingCandidates) {
    await withWriteLock(ctx.processingLocks[procIdx], () => {
      for (const jobId of candidates) {
        if (ctx.processingShards[procIdx].has(jobId)) continue;
        const location = ctx.jobIndex.get(jobId);
        if (location?.type !== 'processing') continue;
        const seen = previous?.get(jobId);
        if (seen?.location !== location) suspects.set(jobId, { location, since: now });
        else if (now - seen.since >= ORPHAN_INDEX_CONFIRM_MS) ctx.jobIndex.delete(jobId);
        else suspects.set(jobId, seen);
      }
    });
  }
  indexSuspects.set(ctx.jobIndex, suspects);

  // Phase 3: Check and delete queue entries with locks
  for (const [shardIdx, candidates] of queueCandidates) {
    await withWriteLock(ctx.shardLocks[shardIdx], () => {
      const shard = ctx.shards[shardIdx];
      const { jobIds, queueNames } = candidates;
      for (let i = 0; i < jobIds.length; i++) {
        const jobId = jobIds[i];
        const queueName = queueNames[i];
        const loc = ctx.jobIndex.get(jobId);
        if (loc?.type !== 'queue' || loc.shardIdx !== shardIdx || loc.queueName !== queueName) {
          continue;
        }
        if (
          !shard.queues.get(queueName)?.has(jobId) &&
          !shard.waitingDeps.has(jobId) &&
          !shard.waitingChildren.has(jobId)
        ) {
          ctx.jobIndex.delete(jobId);
        }
      }
    });
  }
}

function cleanOrphanedJobLocks(ctx: BackgroundContext, now: number): void {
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
  for (const jobId of stallRetryTokens.keys()) {
    if (ctx.jobIndex.get(jobId)?.type !== 'queue') stallRetryTokens.delete(jobId);
  }
}
