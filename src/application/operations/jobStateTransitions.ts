/**
 * Job State Transition Operations
 * BullMQ v5 compatible manual state transitions:
 * - moveActiveToWait: Active -> Waiting
 * - changeWaitingDelay: Waiting -> Delayed
 * - moveToWaitingChildren: Active -> WaitingChildren
 */

import {
  jobId as toJobId,
  MAX_TIMELINE_ENTRIES,
  preserveReadyRunAt,
  type JobId,
} from '../../domain/types/job';
import { EventType } from '../../domain/types/queue';
import type { JobManagementContext } from './jobManagement';
import { shardIndex, processingShardIndex } from '../../shared/hash';
import { withWriteLock } from '../../shared/lock';
import { assertProcessingLease, releaseClaimedJobOwnership } from './jobClaim';
import { shouldPreserveDedupKeyOnRequeue } from './dedupLifecycle';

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
    // Release concurrency/uniqueKey/group slots before re-queueing (preserve key for keepLastIfActive)
    const releaseKey = shouldPreserveDedupKeyOnRequeue(job, shard) ? null : job.uniqueKey;
    shard.releaseJobResources(job.queue, releaseKey, job.groupId, job.id);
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

export interface MoveToWaitingChildrenOpts {
  readonly child?: { readonly id: string; readonly queue: string };
}

export type MoveToWaitingChildrenOutcome =
  'moved' | 'children-done' | 'not-active' | 'invalid-token';

/** Move active job to waiting-children state with detailed outcome. */
export async function moveToWaitingChildrenOutcome(
  jobId: JobId,
  ctx: JobManagementContext,
  token?: string,
  opts?: MoveToWaitingChildrenOpts
): Promise<MoveToWaitingChildrenOutcome> {
  const location = ctx.jobIndex.get(jobId);
  if (location?.type !== 'processing') return 'not-active';

  const idx = shardIndex(location.queueName);
  const procIdx = processingShardIndex(jobId);
  const shardGuard = await ctx.shardLocks[idx].acquireWrite();
  let procGuard: Awaited<ReturnType<(typeof ctx.processingLocks)[number]['acquireWrite']>> | null =
    null;
  let movedQueue: string | null = null;
  let movedAt = 0;

  try {
    procGuard = await ctx.processingLocks[procIdx].acquireWrite();
    const job = ctx.processingShards[procIdx].get(jobId);
    const current = ctx.jobIndex.get(jobId);
    if (!job || current?.type !== 'processing' || current.queueName !== job.queue) {
      return 'not-active';
    }
    assertProcessingLease(jobId, job, token, ctx.jobLocks);

    const shard = ctx.shards[idx];
    const isCompleted = (depId: JobId): boolean =>
      ctx.completedJobs.has(depId) || (ctx.depCompletions?.has(depId) ?? false);
    const isLivePending = (depId: JobId, expectedQueue?: string): boolean => {
      if (isCompleted(depId)) return false;
      const depLoc = ctx.jobIndex.get(depId);
      if (!depLoc || (depLoc.type !== 'queue' && depLoc.type !== 'processing')) return false;
      if (expectedQueue !== undefined && depLoc.queueName !== expectedQueue) return false;
      return true;
    };

    let useWaitingDeps = false;
    if (opts?.child) {
      const childId = toJobId(opts.child.id);
      if (childId === jobId) throw new Error('A job cannot be its own child');
      if (!isLivePending(childId, opts.child.queue)) {
        return 'children-done';
      }
      // Prune pre-existing dead deps so the parent cannot orphan after this child finishes.
      const prunedDeps = job.dependsOn.filter(
        (depId) => isCompleted(depId) || isLivePending(depId)
      );
      if (!prunedDeps.includes(childId)) prunedDeps.push(childId);
      if (prunedDeps.length !== job.dependsOn.length || !job.dependsOn.includes(childId)) {
        (job as { dependsOn: JobId[] }).dependsOn = prunedDeps;
      }
      if (!job.childrenIds.includes(childId)) {
        job.childrenIds = [...job.childrenIds, childId];
      }
      useWaitingDeps = true;
    } else {
      const liveDeps = job.dependsOn.filter((depId) => isLivePending(depId));
      const dynamicChildLinkedThisRun =
        job.dynamicChildStartedAt !== undefined &&
        job.dynamicChildStartedAt === (job.startedAt ?? 1);
      if (liveDeps.length > 0) {
        // Drop dependencies that already terminated in DLQ or were removed so the
        // parent cannot stay permanently orphaned once remaining live children finish.
        const nextDeps = job.dependsOn.filter(
          (depId) => isCompleted(depId) || isLivePending(depId)
        );
        if (nextDeps.length !== job.dependsOn.length) {
          (job as { dependsOn: JobId[] }).dependsOn = nextDeps;
        }
        useWaitingDeps = true;
      } else if (dynamicChildLinkedThisRun) {
        delete job.dynamicChildStartedAt;
        return 'children-done';
      }
    }
    delete job.dynamicChildStartedAt;

    ctx.processingShards[procIdx].delete(jobId);
    releaseClaimedJobOwnership(jobId, ctx);
    const releaseKey = shouldPreserveDedupKeyOnRequeue(job, shard) ? null : job.uniqueKey;
    shard.releaseJobResources(job.queue, releaseKey, job.groupId, job.id);

    const now = Date.now();
    job.startedAt = null;
    if (job.timeline.length < MAX_TIMELINE_ENTRIES) {
      job.timeline.push({ state: 'waiting-children', timestamp: now });
    }

    if (useWaitingDeps) {
      job.manuallyParked = false;
      shard.waitingDeps.set(jobId, job);
      shard.registerDependencies(jobId, job.dependsOn);
      for (const depId of job.dependsOn) {
        if (ctx.depCompletions?.has(depId)) ctx.depCompletions.pin(depId);
      }
      ctx.dependencyResults.registerConsumer(jobId, job.dependsOn);
    } else {
      job.manuallyParked = true;
      shard.waitingChildren.set(jobId, job);
    }

    ctx.jobIndex.set(jobId, { type: 'queue', shardIdx: idx, queueName: job.queue });
    shard.notify(job.queue);
    ctx.storage?.markWaitingChildren(job.id, job.timeline, job);
    movedQueue = job.queue;
    movedAt = now;
  } finally {
    procGuard?.release();
    shardGuard.release();
  }

  ctx.eventsManager.broadcast({
    eventType: EventType.WaitingChildren,
    jobId,
    queue: movedQueue,
    timestamp: movedAt,
    prev: 'active',
  });

  return 'moved';
}

/** Move active job to waiting-children state */
export async function moveToWaitingChildren(
  jobId: JobId,
  ctx: JobManagementContext,
  token?: string,
  opts?: MoveToWaitingChildrenOpts
): Promise<boolean> {
  return (await moveToWaitingChildrenOutcome(jobId, ctx, token, opts)) === 'moved';
}
