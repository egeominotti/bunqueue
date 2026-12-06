/**
 * Job State Transition Operations
 * BullMQ v5 compatible manual state transitions:
 * - moveActiveToWait: Active -> Waiting
 * - changeWaitingDelay: Waiting -> Delayed
 * - moveToWaitingChildren: Active -> WaitingChildren
 */

import { MAX_TIMELINE_ENTRIES, preserveReadyRunAt, type JobId } from '../../domain/types/job';
import { EventType } from '../../domain/types/queue';
import type { JobManagementContext } from './jobManagement';
import { shardIndex, processingShardIndex } from '../../shared/hash';
import { withWriteLock } from '../../shared/lock';
import { assertProcessingLease, releaseClaimedJobOwnership } from './jobClaim';

/** Move active job back to waiting */
export async function moveActiveToWait(
  jobId: JobId,
  ctx: JobManagementContext,
  token?: string
): Promise<boolean> {
  const location = ctx.jobIndex.get(jobId);
  if (location?.type !== 'processing') return false;

  const procIdx = processingShardIndex(jobId);

  const job = await withWriteLock(ctx.processingLocks[procIdx], () => {
    const job = ctx.processingShards[procIdx].get(jobId);
    if (job) {
      assertProcessingLease(jobId, job, token, ctx.jobLocks);
      ctx.processingShards[procIdx].delete(jobId);
      releaseClaimedJobOwnership(jobId, ctx);
    }
    return job;
  });

  if (!job) return false;

  const idx = shardIndex(job.queue);

  const movedAt = await withWriteLock(ctx.shardLocks[idx], () => {
    const shard = ctx.shards[idx];
    // Release concurrency/uniqueKey/group slots before re-queueing
    shard.releaseJobResources(job.queue, job.uniqueKey, job.groupId, job.id);
    const current = ctx.jobIndex.get(jobId);
    if (current?.type !== 'processing' || current.queueName !== job.queue) {
      if (shard.queues.has(job.queue)) shard.notify(job.queue);
      return null;
    }
    const now = Date.now();
    job.runAt = preserveReadyRunAt(job.runAt, now);
    job.startedAt = null;
    shard.getQueue(job.queue).push(job);
    shard.incrementQueued(jobId, false, job.createdAt, job.queue, job.runAt);
    ctx.jobIndex.set(jobId, { type: 'queue', shardIdx: idx, queueName: job.queue });
    shard.notify(job.queue);
    ctx.storage?.updateRunAt(jobId, job.runAt);
    return now;
  });
  if (movedAt === null) return false;

  ctx.eventsManager.broadcast({
    eventType: 'waiting' as EventType,
    jobId,
    queue: job.queue,
    timestamp: movedAt,
    prev: 'active',
  });

  return true;
}

/** Change delay for a waiting/delayed job in queue */
export async function changeWaitingDelay(
  jobId: JobId,
  delay: number,
  ctx: JobManagementContext
): Promise<boolean> {
  const location = ctx.jobIndex.get(jobId);
  if (location?.type !== 'queue') return false;

  return withWriteLock(ctx.shardLocks[location.shardIdx], () => {
    const shard = ctx.shards[location.shardIdx];
    const q = shard.queues.get(location.queueName);
    const job = q?.find(jobId);
    if (!q || !job) return false;

    const now = Date.now();
    const prevRunAt = job.runAt;
    const newRunAt = now + delay;
    q.updateRunAt(jobId, newRunAt);
    shard.updateDelayed(jobId, newRunAt, newRunAt > now);
    if (newRunAt <= now || newRunAt < prevRunAt) {
      shard.notify(location.queueName);
    }
    // Persist so the delay survives a restart (otherwise recovery reloads the
    // stale on-disk run_at and the job is immediately pullable again).
    ctx.storage?.updateRunAt(jobId, newRunAt);
    return true;
  });
}

/** Move active job to waiting-children state */
export async function moveToWaitingChildren(
  jobId: JobId,
  ctx: JobManagementContext,
  token?: string
): Promise<boolean> {
  const location = ctx.jobIndex.get(jobId);
  if (location?.type !== 'processing') return false;

  const procIdx = processingShardIndex(jobId);

  const job = await withWriteLock(ctx.processingLocks[procIdx], () => {
    const job = ctx.processingShards[procIdx].get(jobId);
    if (job) {
      assertProcessingLease(jobId, job, token, ctx.jobLocks);
      ctx.processingShards[procIdx].delete(jobId);
      releaseClaimedJobOwnership(jobId, ctx);
    }
    return job;
  });

  if (!job) return false;

  const idx = shardIndex(job.queue);

  const movedAt = await withWriteLock(ctx.shardLocks[idx], () => {
    const shard = ctx.shards[idx];
    // Release concurrency/uniqueKey/group slots before moving to waitingChildren
    shard.releaseJobResources(job.queue, job.uniqueKey, job.groupId, job.id);
    const current = ctx.jobIndex.get(jobId);
    if (current?.type !== 'processing' || current.queueName !== job.queue) {
      if (shard.queues.has(job.queue)) shard.notify(job.queue);
      return null;
    }
    const now = Date.now();
    job.startedAt = null;
    if (job.timeline.length < MAX_TIMELINE_ENTRIES) {
      job.timeline.push({ state: 'waiting-children', timestamp: now });
    }
    job.manuallyParked = true;
    shard.waitingChildren.set(jobId, job);
    ctx.jobIndex.set(jobId, { type: 'queue', shardIdx: idx, queueName: job.queue });
    shard.notify(job.queue);
    ctx.storage?.markWaitingChildren(job.id, job.timeline, job);
    return now;
  });
  if (movedAt === null) return false;

  ctx.eventsManager.broadcast({
    eventType: EventType.WaitingChildren,
    jobId,
    queue: job.queue,
    timestamp: movedAt,
    prev: 'active',
  });

  return true;
}
