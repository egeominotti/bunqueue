/**
 * Job move operations that claim active jobs for delayed or DLQ state.
 */

import { dlqJobLocation } from '../../domain/queue/jobLocation';
import type { Job, JobId } from '../../domain/types/job';
import { EventType } from '../../domain/types/queue';
import { processingShardIndex, shardIndex } from '../../shared/hash';
import { withWriteLock } from '../../shared/lock';
import {
  assertProcessingLease,
  clearJobLeaseTracking,
  getStallRetryTokens,
  releaseClaimedJobOwnership,
} from './jobClaim';
import { shouldPreserveDedupKeyOnRequeue, takeOwnedDedupNextJob } from './dedupLifecycle';
import {
  applyJobFieldsUpdate,
  assertApplicableFieldsUpdate,
  assertValidFieldsToUpdate,
  persistUpdatedJobFields,
  type MoveToDelayedEngineOpts,
} from './jobFieldsUpdate';
import type { JobManagementContext } from './jobManagement';

/** Move active job back to delayed. */
export async function moveJobToDelayed(
  jobId: JobId,
  delay: number,
  ctx: JobManagementContext,
  token?: string,
  opts?: MoveToDelayedEngineOpts
): Promise<boolean> {
  assertValidFieldsToUpdate(opts?.fieldsToUpdate);
  const location = ctx.jobIndex.get(jobId);
  if (location?.type !== 'processing') return false;

  const procIdx = processingShardIndex(jobId);
  const job = await withWriteLock(ctx.processingLocks[procIdx], () => {
    const claimed = ctx.processingShards[procIdx].get(jobId);
    if (claimed) {
      assertProcessingLease(jobId, claimed, token, ctx.jobLocks);
      assertApplicableFieldsUpdate(claimed, opts?.fieldsToUpdate);
      ctx.processingShards[procIdx].delete(jobId);
      releaseClaimedJobOwnership(jobId, ctx);
    }
    return claimed;
  });
  if (!job) return false;

  const idx = shardIndex(job.queue);
  const queueName = job.queue;

  const moved = await withWriteLock(ctx.shardLocks[idx], () => {
    const shard = ctx.shards[idx];
    const releaseKey = shouldPreserveDedupKeyOnRequeue(job, shard) ? null : job.uniqueKey;
    shard.releaseJobResources(job.queue, releaseKey, job.groupId, job.id);
    const current = ctx.jobIndex.get(jobId);
    if (current?.type !== 'processing' || current.queueName !== job.queue) {
      if (shard.queues.has(job.queue)) shard.notify(job.queue);
      return false;
    }
    const now = Date.now();
    const applied = applyJobFieldsUpdate(job, opts?.fieldsToUpdate);
    const countAttempt = opts?.skipAttempt === false;
    if (countAttempt) job.attempts += 1;
    job.runAt = now + delay;
    job.startedAt = null;
    shard.getQueue(job.queue).push(job);
    const isDelayed = job.runAt > now;
    shard.incrementQueued(jobId, isDelayed, job.createdAt, job.queue, job.runAt);
    ctx.jobIndex.set(jobId, { type: 'queue', shardIdx: idx, queueName: job.queue });
    shard.notify(job.queue);
    if (countAttempt) ctx.storage?.updateForRetry(job);
    ctx.storage?.updateRunAt(jobId, job.runAt);
    persistUpdatedJobFields(job, applied, ctx.storage);
    return true;
  });
  if (!moved) return false;

  ctx.eventsManager.broadcast({
    eventType: EventType.Delayed,
    jobId,
    queue: queueName,
    timestamp: Date.now(),
    delay,
  });
  return true;
}

function commitDiscardToDlq(
  job: Job,
  jobId: JobId,
  shard: JobManagementContext['shards'][number],
  ctx: JobManagementContext
): void {
  const dlqEntry = shard.addToDlq(job);
  ctx.jobIndex.set(jobId, dlqJobLocation(job.queue));
  ctx.dependencyResults.releaseConsumer(jobId);
  if (job.customId && ctx.customIdMap.get(job.customId) === jobId) {
    ctx.customIdMap.delete(job.customId);
  }
  // Single SQLite transaction prevents SIGKILL from splitting DLQ insert and jobs delete (P5-1).
  ctx.storage?.commitFailedJob(jobId, dlqEntry, null);
  ctx.clearFlowFailures?.(jobId);
}

/** Discard a waiting or active job to the DLQ. */
export async function discardJob(
  jobId: JobId,
  ctx: JobManagementContext,
  token?: string
): Promise<boolean> {
  const location = ctx.jobIndex.get(jobId);
  if (!location) return false;

  if (location.type === 'queue') {
    return withWriteLock(ctx.shardLocks[location.shardIdx], () => {
      const current = ctx.jobIndex.get(jobId);
      if (
        current?.type !== 'queue' ||
        current.shardIdx !== location.shardIdx ||
        current.queueName !== location.queueName
      ) {
        return false;
      }
      const lock = ctx.jobLocks.get(jobId);
      if (lock) {
        if (!token || lock.token !== token) {
          throw new Error(
            !token
              ? `Lock token required for job ${jobId}`
              : `Invalid or expired lock token for job ${jobId}`
          );
        }
      } else {
        const stallToken = getStallRetryTokens(ctx.jobLocks).get(jobId);
        if (stallToken && token && token !== stallToken) {
          throw new Error(`Invalid or expired lock token for job ${jobId}`);
        }
      }
      const shard = ctx.shards[location.shardIdx];
      const removed = shard.queues.get(location.queueName)?.remove(jobId) ?? null;
      if (!removed) return false;
      clearJobLeaseTracking(jobId, ctx.jobLocks);
      shard.decrementQueued(jobId);
      shard.removeFromTemporalIndex(jobId);
      shard.clearPendingDedupNextJob(removed.id);
      delete removed.deduplicationNextJob;
      if (removed.uniqueKey) {
        shard.releaseUniqueKeyIfOwned(removed.queue, removed.uniqueKey, removed.id);
      }
      commitDiscardToDlq(removed, jobId, shard, ctx);
      return true;
    });
  }

  if (location.type !== 'processing') return false;

  const procIdx = processingShardIndex(jobId);
  const job = await withWriteLock(ctx.processingLocks[procIdx], () => {
    const claimed = ctx.processingShards[procIdx].get(jobId) ?? null;
    if (claimed) {
      assertProcessingLease(jobId, claimed, token, ctx.jobLocks);
      ctx.processingShards[procIdx].delete(jobId);
      releaseClaimedJobOwnership(jobId, ctx);
    }
    return claimed;
  });

  if (!job) return false;
  const idx = shardIndex(job.queue);
  let dedupNextInput: Job['deduplicationNextJob'];
  const discarded = await withWriteLock(ctx.shardLocks[idx], () => {
    const shard = ctx.shards[idx];
    const current = ctx.jobIndex.get(jobId);
    if (current?.type !== 'processing' || current.queueName !== job.queue) {
      shard.releaseJobResources(job.queue, job.uniqueKey, job.groupId, job.id);
      if (shard.queues.has(job.queue)) shard.notify(job.queue);
      return false;
    }
    dedupNextInput = takeOwnedDedupNextJob(job, shard);
    shard.releaseJobResources(job.queue, job.uniqueKey, job.groupId, job.id);
    shard.notify(job.queue);
    commitDiscardToDlq(job, jobId, shard, ctx);
    return true;
  });
  if (discarded && dedupNextInput && ctx.onDedupNextJob) {
    await ctx.onDedupNextJob(job.queue, dedupNextInput);
  }
  return discarded;
}
