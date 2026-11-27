/**
 * Job move operations that claim active jobs for delayed or DLQ state.
 */

import type { Job, JobId } from '../../domain/types/job';
import { EventType } from '../../domain/types/queue';
import { processingShardIndex, shardIndex } from '../../shared/hash';
import { withWriteLock } from '../../shared/lock';
import { releaseClaimedJobOwnership } from './jobClaim';
import type { JobManagementContext } from './jobManagement';

/** Move active job back to delayed. */
export async function moveJobToDelayed(
  jobId: JobId,
  delay: number,
  ctx: JobManagementContext
): Promise<boolean> {
  const location = ctx.jobIndex.get(jobId);
  if (location?.type !== 'processing') return false;

  const procIdx = processingShardIndex(jobId);
  const job = await withWriteLock(ctx.processingLocks[procIdx], () => {
    const claimed = ctx.processingShards[procIdx].get(jobId);
    if (claimed) {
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
    shard.releaseJobResources(job.queue, job.uniqueKey, job.groupId, job.id);
    const current = ctx.jobIndex.get(jobId);
    if (current?.type !== 'processing' || current.queueName !== job.queue) {
      if (shard.queues.has(job.queue)) shard.notify(job.queue);
      return false;
    }
    const now = Date.now();
    job.runAt = now + delay;
    job.startedAt = null;
    shard.getQueue(job.queue).push(job);
    const isDelayed = job.runAt > now;
    shard.incrementQueued(jobId, isDelayed, job.createdAt, job.queue, job.runAt);
    ctx.jobIndex.set(jobId, { type: 'queue', shardIdx: idx, queueName: job.queue });
    shard.notify(job.queue);
    ctx.storage?.updateRunAt(jobId, job.runAt);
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
  ctx.jobIndex.set(jobId, { type: 'dlq', queueName: job.queue });
  ctx.dependencyResults.releaseConsumer(jobId);
  if (job.customId && ctx.customIdMap.get(job.customId) === jobId) {
    ctx.customIdMap.delete(job.customId);
  }
  // SQLite writes are synchronous. Keeping them in this critical section
  // prevents a concurrent permanent removal from racing a late DLQ insert.
  ctx.storage?.saveDlqEntry(dlqEntry);
  ctx.storage?.deleteJob(jobId);
}

/** Discard a waiting or active job to the DLQ. */
export async function discardJob(jobId: JobId, ctx: JobManagementContext): Promise<boolean> {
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
      const shard = ctx.shards[location.shardIdx];
      const removed = shard.queues.get(location.queueName)?.remove(jobId) ?? null;
      if (!removed) return false;
      shard.decrementQueued(jobId);
      shard.removeFromTemporalIndex(jobId);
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
      ctx.processingShards[procIdx].delete(jobId);
      releaseClaimedJobOwnership(jobId, ctx);
    }
    return claimed;
  });

  if (!job) return false;
  const idx = shardIndex(job.queue);
  return withWriteLock(ctx.shardLocks[idx], () => {
    const shard = ctx.shards[idx];
    shard.releaseJobResources(job.queue, job.uniqueKey, job.groupId, job.id);
    const current = ctx.jobIndex.get(jobId);
    if (current?.type !== 'processing' || current.queueName !== job.queue) {
      if (shard.queues.has(job.queue)) shard.notify(job.queue);
      return false;
    }
    shard.notify(job.queue);
    commitDiscardToDlq(job, jobId, shard, ctx);
    return true;
  });
}
