import type { Shard } from '../../domain/queue/shard';
import { isLockExpired, type Job, type JobId, type JobLock } from '../../domain/types/job';
import type { EventType, JobLocation } from '../../domain/types/queue';
import type { SqliteStorage } from '../../infrastructure/persistence/sqlite';
import { processingShardIndex, shardIndex } from '../../shared/hash';
import type { RWLock } from '../../shared/lock';
import { withWriteLock } from '../../shared/lock';
import type { MapLike, SetLike } from '../../shared/lru';
import { detachClientJob, type ClientJobOwner } from '../clientOwnership';
import type { DependencyResultTracker } from '../dependencyResultTracker';
import { checkExpiredLocks } from '../lockManager';
import type { LockContext } from '../types';
import { clearJobLeaseTracking, getExpiredJobLocks, getStallRetryTokens } from './jobClaim';

export interface GroupMaintenanceContext {
  shards: Shard[];
  shardLocks: RWLock[];
  processingShards: Map<JobId, Job>[];
  processingLocks: RWLock[];
  jobIndex: Map<JobId, JobLocation>;
  completedJobs: SetLike<JobId>;
  completedJobsData: MapLike<JobId, Job>;
  jobLocks: Map<JobId, JobLock>;
  stalledCandidates: Set<JobId>;
  customIdMap: MapLike<string, JobId>;
  jobResults: MapLike<JobId, unknown>;
  jobResultQueues: Map<JobId, string>;
  jobLogs: MapLike<JobId, unknown>;
  jobLogQueues: Map<JobId, string>;
  jobStreamStore: { delete(id: string): void };
  clientJobs: Map<string, Set<JobId>>;
  clientJobOwners: Map<JobId, ClientJobOwner>;
  dependencyResults: DependencyResultTracker;
  clearFlowFailures: (jobId: JobId) => void;
  releaseCompletionPins: (ids: Iterable<JobId>) => void;
  broadcast: (event: {
    eventType: EventType;
    queue: string;
    jobId: JobId;
    timestamp: number;
    prev?: string;
  }) => void;
  storage: SqliteStorage | null;
}

export function resolveOrphanLimit(count?: number, limit?: number): number {
  const raw = limit ?? count ?? 1000;
  if (typeof raw !== 'number' || !Number.isFinite(raw) || raw < 0) {
    throw new Error('limit must be a non-negative finite number');
  }
  return Math.trunc(raw);
}

function dropOrphanIndexEntry(ctx: GroupMaintenanceContext, id: JobId): void {
  detachClientJob(id, { clientJobs: ctx.clientJobs, clientJobOwners: ctx.clientJobOwners });
  ctx.jobIndex.delete(id);
  clearJobLeaseTracking(id, ctx.jobLocks);
  ctx.stalledCandidates.delete(id);
  ctx.dependencyResults.releaseConsumer(id);
  ctx.clearFlowFailures(id);
  ctx.jobResults.delete(id);
  ctx.jobResultQueues.delete(id);
  ctx.jobLogs.delete(id);
  ctx.jobLogQueues.delete(id);
  ctx.jobStreamStore.delete(String(id));
}

function purgePendingJobStateInMemory(
  ctx: GroupMaintenanceContext,
  shard: Shard,
  queue: string,
  job: Job
): void {
  shard.clearPendingDedupNextJob(job.id);
  if (job.uniqueKey) shard.releaseUniqueKeyIfOwned(queue, job.uniqueKey, job.id);
  if (job.customId && ctx.customIdMap.get(job.customId) === job.id) {
    ctx.customIdMap.delete(job.customId);
  }
  ctx.jobIndex.delete(job.id);
  clearJobLeaseTracking(job.id, ctx.jobLocks);
  ctx.stalledCandidates.delete(job.id);
  ctx.dependencyResults.releaseConsumer(job.id);
  ctx.clearFlowFailures(job.id);
  ctx.jobStreamStore.delete(String(job.id));
}

export async function deletePendingGroupJobsOp(
  ctx: GroupMaintenanceContext,
  queue: string,
  targetGroupId: string | null,
  removedEventType: EventType
): Promise<void> {
  const idx = shardIndex(queue);
  const matches = (job: Job): boolean =>
    targetGroupId !== null ? job.groupId === targetGroupId : job.groupId !== null;
  const removedJobs: Array<{ id: JobId; prev: string }> = [];
  const releasedDeps: JobId[] = [];

  try {
    await withWriteLock(ctx.shardLocks[idx], () => {
      const shard = ctx.shards[idx];
      const affectedGroups = new Set<string>(
        targetGroupId !== null ? [targetGroupId] : shard.getTrackedGroupIds(queue)
      );

      const priorityQueue = shard.queues.get(queue);
      if (priorityQueue) {
        for (const job of [...priorityQueue.values()].filter(matches)) {
          if (!priorityQueue.has(job.id)) continue;
          // Persistence first: if SQLite throws (e.g. SQLITE_FULL), RAM stays coherent.
          ctx.storage?.deleteJob(job.id);
          if (!priorityQueue.remove(job.id)) continue;
          if (job.groupId) affectedGroups.add(job.groupId);
          shard.decrementQueued(job.id);
          shard.removeFromTemporalIndex(job.id);
          purgePendingJobStateInMemory(ctx, shard, queue, job);
          removedJobs.push({ id: job.id, prev: 'waiting' });
        }
      }

      for (const job of [...shard.waitingChildren.values()]) {
        if (job.queue !== queue || !matches(job)) continue;
        ctx.storage?.deleteJob(job.id);
        shard.waitingChildren.delete(job.id);
        if (job.groupId) affectedGroups.add(job.groupId);
        purgePendingJobStateInMemory(ctx, shard, queue, job);
        removedJobs.push({ id: job.id, prev: 'waiting-children' });
      }

      for (const job of [...shard.waitingDeps.values()]) {
        if (job.queue !== queue || !matches(job)) continue;
        ctx.storage?.deleteJob(job.id);
        shard.waitingDeps.delete(job.id);
        shard.unregisterDependencies(job.id, job.dependsOn);
        releasedDeps.push(...job.dependsOn);
        if (job.groupId) affectedGroups.add(job.groupId);
        purgePendingJobStateInMemory(ctx, shard, queue, job);
        removedJobs.push({ id: job.id, prev: 'waiting-children' });
      }

      for (const gid of affectedGroups) {
        if (shard.getGroupActiveCount(queue, gid) === 0) {
          ctx.storage?.deleteGroupStateForGroup(queue, gid);
          shard.clearGroupState(queue, gid);
        }
      }
    });
  } finally {
    if (releasedDeps.length > 0) ctx.releaseCompletionPins(releasedDeps);
    if (removedJobs.length > 0) {
      const now = Date.now();
      for (const item of removedJobs) {
        ctx.broadcast({
          eventType: removedEventType,
          jobId: item.id,
          queue,
          timestamp: now,
          prev: item.prev,
        });
      }
    }
  }
}

export async function removeOrphanedJobsOp(
  ctx: GroupMaintenanceContext,
  queue: string,
  count?: number,
  limit?: number
): Promise<number> {
  const maxRemove = resolveOrphanLimit(count, limit);
  if (maxRemove === 0) return 0;
  const idx = shardIndex(queue);
  let removed = 0;

  await withWriteLock(ctx.shardLocks[idx], () => {
    const shard = ctx.shards[idx];
    const priorityQueue = shard.queues.get(queue);
    let dlqIds: Set<JobId> | null = null;
    for (const [id, loc] of [...ctx.jobIndex.entries()]) {
      if (removed >= maxRemove) break;
      if (loc.queueName !== queue) continue;
      // Never drop `processing` entries on a single observation: ack/fail/move legitimately
      // remove from processingShards under processingLocks before acquiring shardLocks.
      if (loc.type === 'processing') continue;
      if (loc.type === 'queue') {
        const exists =
          (priorityQueue?.has(id) ?? false) ||
          shard.waitingDeps.has(id) ||
          shard.waitingChildren.has(id);
        if (!exists) {
          dropOrphanIndexEntry(ctx, id);
          removed++;
        }
      } else if (loc.type === 'completed') {
        const exists =
          ctx.completedJobs.has(id) ||
          ctx.completedJobsData.has(id) ||
          (ctx.storage
            ? ctx.storage.getBufferedJob(id) !== null || ctx.storage.getJob(id) !== null
            : false);
        if (!exists) {
          dropOrphanIndexEntry(ctx, id);
          removed++;
        }
      } else if (loc.type === 'dlq') {
        dlqIds ??= new Set(shard.getDlqEntries(queue).map((entry) => entry.job.id));
        if (!dlqIds.has(id)) {
          dropOrphanIndexEntry(ctx, id);
          removed++;
        }
      }
    }
  });

  if (removed < maxRemove && ctx.storage) {
    removed += ctx.storage.removeOrphanedJobResults(maxRemove - removed);
  }
  return removed;
}

export async function repairStalledKeyOp(
  ctx: GroupMaintenanceContext,
  lockCtx: LockContext,
  queue: string
): Promise<void> {
  // Phase 1: Reclaim expired active locks belonging to `queue` (lock order: shard -> processing).
  await checkExpiredLocks(lockCtx, queue);

  // Phase 2: Reconcile stale candidates and orphaned locks while preserving queue stall fencing.
  const idx = shardIndex(queue);
  await withWriteLock(ctx.shardLocks[idx], () => {
    const now = Date.now();
    const stallRetryTokens = getStallRetryTokens(ctx.jobLocks);
    const expiredLocks = getExpiredJobLocks(ctx.jobLocks);

    for (const id of [...ctx.stalledCandidates]) {
      const loc = ctx.jobIndex.get(id);
      if (loc && loc.queueName !== queue) continue;
      if (loc?.type !== 'processing' || !ctx.processingShards[processingShardIndex(id)].has(id)) {
        ctx.stalledCandidates.delete(id);
      }
    }

    for (const [id, lock] of [...ctx.jobLocks.entries()]) {
      const loc = ctx.jobIndex.get(id);
      if (loc && loc.queueName !== queue) continue;
      if (loc?.type === 'processing') {
        if (!ctx.processingShards[processingShardIndex(id)].has(id) && isLockExpired(lock, now)) {
          ctx.jobLocks.delete(id);
        }
        continue;
      }
      if (loc?.type === 'queue' && !isLockExpired(lock, now)) continue;
      if (loc?.type === 'queue') stallRetryTokens.set(id, lock.token);
      ctx.jobLocks.delete(id);
    }

    for (const [id, lock] of [...expiredLocks.entries()]) {
      const loc = ctx.jobIndex.get(id);
      if (loc && loc.queueName !== queue) continue;
      if (loc?.type === 'processing' && ctx.processingShards[processingShardIndex(id)].has(id)) {
        continue;
      }
      if (loc?.type === 'queue') stallRetryTokens.set(id, lock.token);
      expiredLocks.delete(id);
    }

    for (const id of [...stallRetryTokens.keys()]) {
      const loc = ctx.jobIndex.get(id);
      if (loc && loc.queueName !== queue) continue;
      if (loc?.type !== 'queue') stallRetryTokens.delete(id);
    }

    const pending = ctx.shards[idx].getWaitingCount(queue);
    if (pending > 0) ctx.shards[idx].notifyBatch(queue, pending);
  });
}
