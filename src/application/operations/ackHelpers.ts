/** Shared batch acknowledgement utilities. */
import {
  hasActiveKeepJobs,
  MAX_TIMELINE_ENTRIES,
  resolveEffectiveKeepJobs,
  type Job,
  type JobId,
  type ResolvedKeepJobs,
} from '../../domain/types/job';
import { setDlqRetryState } from '../../domain/types/dlq';
import { EventType } from '../../domain/types/queue';
import { withWriteLock } from '../../shared/lock';
import { shardIndex } from '../../shared/hash';
import { applyCompletedKeepJobs } from '../completedCleanup';
import { throughputTracker } from '../throughputTracker';
import { commitRemovedCompletionsBatch } from '../dependencyCompletions';
import { batchedCompletionWriter } from './ackResultWrites';
import type { BatchContext, ExtractedJob, FinalizeContext } from '../types/ack';
import { takeOwnedDedupNextJob } from './dedupLifecycle';

export type { BatchContext, ExtractedJob, FinalizeContext } from '../types/ack';
export {
  extractJobs,
  extractJobsChecked,
  extractJobsWithResults,
  groupByProcShard,
  groupForLeaseCheck,
  groupItemsByProcShard,
  groupItemsForLeaseCheck,
  type BatchExtractItem,
  type BatchExtractionResult,
  type BatchLeaseConflict,
} from './ack/extract';

/** Batch only when no per-job durable result/removal ordering must be preserved. */
function persistCompletedBatch<T>(
  extractedJobs: readonly ExtractedJob<T>[],
  ctx: FinalizeContext,
  includeResults: boolean,
  now: number
): boolean {
  const storage = ctx.storage;
  if (!storage || extractedJobs.length === 0) return false;
  if (
    extractedJobs.some(
      ({ job, removeOnComplete }) =>
        hasActiveKeepJobs(job.removeOnComplete) || hasActiveKeepJobs(removeOnComplete)
    ) ||
    (includeResults && extractedJobs.some(({ result }) => result !== undefined))
  ) {
    return false;
  }
  try {
    storage.markCompletedBatch(
      extractedJobs.map(({ id: jobId, job }) => ({
        jobId,
        completedAt: now,
        timeline:
          job.timeline.length < MAX_TIMELINE_ENTRIES
            ? [...job.timeline, { state: 'completed' as const, timestamp: now }]
            : job.timeline,
      }))
    );
    return true;
  } catch {
    return false;
  }
}

/**
 * Group extracted jobs by queue shard
 */
export function groupByQueueShard(extractedJobs: ExtractedJob[]): Map<number, Job[]> {
  const byQueueShard = new Map<number, Job[]>();
  for (let i = 0; i < extractedJobs.length; i++) {
    const job = extractedJobs[i].job;
    const idx = shardIndex(job.queue);
    let group = byQueueShard.get(idx);
    if (!group) {
      group = [];
      byQueueShard.set(idx, group);
    }
    group.push(job);
  }
  return byQueueShard;
}

/**
 * Release resources for each queue shard (one lock per shard)
 */
export async function releaseResources(
  byQueueShard: Map<number, Job[]>,
  ctx: BatchContext
): Promise<Array<{ queue: string; input: NonNullable<Job['deduplicationNextJob']> }>> {
  const dedupNextJobs: Array<{ queue: string; input: NonNullable<Job['deduplicationNextJob']> }> =
    [];
  await Promise.all(
    Array.from(byQueueShard.entries()).map(async ([idx, jobs]) => {
      await withWriteLock(ctx.shardLocks[idx], () => {
        const shard = ctx.shards[idx];
        for (const job of jobs) {
          if (ctx.jobIndex) {
            const loc = ctx.jobIndex.get(job.id);
            if (loc?.type !== 'processing' || loc.queueName !== job.queue) continue;
          }
          const next = takeOwnedDedupNextJob(job, shard);
          if (next) dedupNextJobs.push({ queue: job.queue, input: next });
          shard.releaseJobResources(job.queue, job.uniqueKey, job.groupId, job.id);
        }
      });
    })
  );
  return dedupNextJobs;
}

/**
 * Finalize batch ack - update indexes, metrics, broadcast, notify
 */
export function finalizeBatchAck<T>(
  extractedJobs: Array<ExtractedJob<T>>,
  ctx: FinalizeContext,
  includeResults: boolean
): void {
  const now = Date.now();
  const storage = ctx.storage;
  const jobCount = extractedJobs.length;

  const needsBroadcast = ctx.needsBroadcast?.() ?? true;
  const hasPendingDeps = ctx.hasPendingDeps?.() ?? true;
  const completionBatchPersisted = persistCompletedBatch(extractedJobs, ctx, includeResults, now);
  const writer =
    storage && !completionBatchPersisted
      ? (batchedCompletionWriter(extractedJobs, storage, includeResults, now) ?? storage)
      : storage;

  // Batch counter update
  ctx.totalCompleted.value += BigInt(jobCount);

  // Per-queue completed counter update
  if (ctx.perQueueMetrics) {
    for (let i = 0; i < jobCount; i++) {
      const qName = extractedJobs[i].job.queue;
      const pq = ctx.perQueueMetrics.get(qName);
      if (pq) {
        pq.totalCompleted++;
      } else {
        ctx.perQueueMetrics.set(qName, { totalCompleted: 1n, totalFailed: 0n });
      }
    }
  }

  // One clock reading stamps the batch's removed results; no work at all when disabled.
  const removedResults = ctx.removedResults?.enabled ? ctx.removedResults : undefined;
  const recordedAt = removedResults ? removedResults.now() : 0;
  const prunePasses: Array<{ queue: string; retention: ResolvedKeepJobs }> = [];
  const removedImmediately: Array<ExtractedJob<T>> = [];
  // Main loop
  // IMPORTANT: Order of operations matters for race condition prevention.
  // jobResults must be set BEFORE completedJobs.add() so that dependent jobs
  // checking completedJobs.has(jobId) will always find the result available.
  for (let i = 0; i < jobCount; i++) {
    const { id: jobId, job, result } = extractedJobs[i];
    setDlqRetryState(job, null);
    delete job.checkpointResult;

    // Release customId so it can be reused
    if (job.customId && ctx.customIdMap) {
      ctx.customIdMap.delete(job.customId);
    }

    const retention = resolveEffectiveKeepJobs(
      job.removeOnComplete,
      extractedJobs[i].removeOnComplete
    );
    if (retention.mode !== 'remove-immediately') {
      // Mark completion timestamp + timeline
      job.completedAt = now;
      if (job.timeline.length < MAX_TIMELINE_ENTRIES) {
        job.timeline.push({ state: 'completed', timestamp: now });
      }
      // 1. Store result first (if any) - must happen before completedJobs.add()
      if (includeResults && result !== undefined) {
        ctx.jobResults.set(jobId, result);
        ctx.jobResultQueues.set(jobId, job.queue);
        if (writer) writer.storeResult(jobId, result);
      }
      // 2. Update job index and store job data for completed listing
      ctx.jobIndex.set(jobId, { type: 'completed' as const, queueName: job.queue });
      ctx.completedJobsData.set(jobId, job);
      if (writer && !completionBatchPersisted) writer.markCompleted(jobId, now, job.timeline);
      // 3. Mark as completed LAST - this is the signal other threads wait for
      ctx.completedJobs.add(jobId);
      if (retention.mode === 'prune') prunePasses.push({ queue: job.queue, retention });
    } else {
      removedImmediately.push(extractedJobs[i]);
    }
  }
  if (removedImmediately.length > 0) {
    commitRemovedCompletionsBatch(
      removedImmediately.map((entry) => entry.job),
      ctx,
      now
    );
    for (let i = 0; i < removedImmediately.length; i++) {
      const { id: jobId, job, result } = removedImmediately[i];
      removedResults?.record(jobId, job.queue, includeResults ? result : undefined, recordedAt);
      ctx.jobIndex.delete(jobId);
    }
  }
  if (prunePasses.length > 0 && ctx.dependencyResults) {
    const cleanupCtx = { ...ctx, dependencyResults: ctx.dependencyResults };
    const seen = new Set<string>();
    const prunedIds = new Set<JobId>();
    for (const { queue, retention } of prunePasses) {
      if (retention.mode !== 'prune') continue;
      const key = `${queue}\0${retention.ageSeconds ?? ''}\0${retention.count ?? ''}\0${retention.limit}`;
      if (seen.has(key)) continue;
      seen.add(key);
      for (const id of applyCompletedKeepJobs(queue, retention, now, cleanupCtx)) {
        prunedIds.add(id);
      }
    }
    if (prunedIds.size > 0) {
      const prunedEntries: Array<ExtractedJob<T>> = [];
      for (let i = 0; i < jobCount; i++) {
        if (prunedIds.has(extractedJobs[i].id)) prunedEntries.push(extractedJobs[i]);
      }
      if (prunedEntries.length > 0) {
        commitRemovedCompletionsBatch(
          prunedEntries.map((entry) => entry.job),
          ctx,
          now
        );
        for (let i = 0; i < prunedEntries.length; i++) {
          const { id: jobId, job, result } = prunedEntries[i];
          removedResults?.record(jobId, job.queue, includeResults ? result : undefined, recordedAt);
        }
      }
    }
  }

  const hasFlowFailures = ctx.clearFlowFailures ? (ctx.hasFlowFailures?.() ?? true) : false;
  for (let i = 0; i < jobCount; i++) {
    const { id, result } = extractedJobs[i];
    if (includeResults && result !== undefined) ctx.dependencyResults?.retain(id, result);
    ctx.dependencyResults?.releaseConsumer(id);
    if (hasFlowFailures) ctx.clearFlowFailures!(id);
  }

  // Broadcast events
  if (needsBroadcast) {
    const events = extractedJobs.map(({ id: jobId, job, result }) => ({
      eventType: 'completed' as EventType,
      queue: job.queue,
      jobId,
      timestamp: now,
      data: includeResults ? result : undefined,
    }));
    if (ctx.broadcastBatch) ctx.broadcastBatch(events);
    else {
      for (const event of events) ctx.broadcast(event);
    }
  }

  // Notify completions
  if (hasPendingDeps && ctx.onJobsCompleted) {
    const completedIds = extractedJobs.map((e) => e.id);
    ctx.onJobsCompleted(completedIds);
  } else if (hasPendingDeps) {
    for (let i = 0; i < jobCount; i++) {
      ctx.onJobCompleted(extractedJobs[i].id);
    }
  }

  // Throughput tracking
  throughputTracker.completeRate.increment(jobCount);

  // Schedule repeat jobs
  if (ctx.onRepeat) {
    for (let i = 0; i < jobCount; i++) {
      const job = extractedJobs[i].job;
      if (job.repeat) {
        const shouldRepeat = job.repeat.limit === undefined || job.repeat.count < job.repeat.limit;
        if (shouldRepeat) {
          ctx.onRepeat(job);
        }
      }
    }
  }
}
