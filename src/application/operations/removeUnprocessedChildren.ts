/** Atomic SQLite/Memory `removeUnprocessedChildren` (P4-5): detaches shared children, removes unprotected ones, and promotes ready parents. */
import { MAX_TIMELINE_ENTRIES, type Job, type JobId, type JobLock } from '../../domain/types/job';
import type { Shard } from '../../domain/queue/shard';
import { EventType, type JobLocation } from '../../domain/types/queue';
import type { SqliteStorage } from '../../infrastructure/persistence/sqlite';
import { processingShardIndex, shardIndex } from '../../shared/hash';
import type { LockGuard, RWLock } from '../../shared/lock';
import type { MapLike } from '../../shared/lru';
import { isDependencyComplete, loadColdDependencyCompletions } from '../dependencyCompletions';
import { dependencyReadyState } from '../dependencyProcessor';
import type { DependencyResultTracker } from '../dependencyResultTracker';
import type { EventsManager } from '../eventsManager';
import { clearJobLeaseTracking } from './jobClaim';
import type { PushContext } from './pushContext';

export interface RemoveUnprocessedChildrenContext {
  readonly storage: SqliteStorage | null;
  readonly shards: Shard[];
  readonly shardLocks: RWLock[];
  readonly processingShards: Map<JobId, Job>[];
  readonly processingLocks: RWLock[];
  readonly jobIndex: Map<JobId, JobLocation>;
  readonly jobLocks: Map<JobId, JobLock>;
  readonly customIdMap: MapLike<string, JobId>;
  readonly dependencyResults: DependencyResultTracker;
  readonly clearFlowFailures?: (jobId: JobId) => void;
  readonly eventsManager: EventsManager;
  getJob(jobId: JobId): Promise<Job | null>;
  getPushContext(): PushContext;
  releaseCompletionPins(ids: readonly JobId[]): void;
}

type PendingMembership = 'queue' | 'waiting-deps' | 'waiting-children';
interface PendingEntry {
  job: Job;
  shardIdx: number;
  queueName: string;
  membership: PendingMembership;
}

function findPendingInShard(
  shard: Shard,
  queueName: string,
  id: JobId
): { job: Job; membership: PendingMembership } | null {
  const queued = shard.getQueue(queueName).find(id);
  if (queued) return { job: queued, membership: 'queue' };
  const waitingDeps = shard.waitingDeps.get(id);
  if (waitingDeps) return { job: waitingDeps, membership: 'waiting-deps' };
  const waitingChildren = shard.waitingChildren.get(id);
  if (waitingChildren) return { job: waitingChildren, membership: 'waiting-children' };
  return null;
}

function stripParentFields(data: unknown): unknown {
  if (!data || typeof data !== 'object' || Array.isArray(data)) return data;
  const copy = { ...(data as Record<string, unknown>) };
  delete copy.__parentId;
  delete copy.__parentQueue;
  return copy;
}

function updateParentChildrenData(data: unknown, childrenIds: readonly JobId[]): unknown {
  if (!data || typeof data !== 'object' || Array.isArray(data)) return data;
  const copy = { ...(data as Record<string, unknown>) };
  if (childrenIds.length > 0) copy.__childrenIds = childrenIds.map(String);
  else delete copy.__childrenIds;
  return copy;
}

function computeProtectedIds(
  parentJobId: JobId,
  removable: ReadonlyMap<JobId, { job: Job }>,
  shards: readonly Shard[]
): Set<JobId> {
  const protectedIds = new Set<JobId>();
  const queue: JobId[] = [];
  for (const id of removable.keys()) {
    const hasExternal = shards.some((shard) => {
      const waiters = shard.getJobsWaitingFor(id);
      if (!waiters) return false;
      for (const waiterId of waiters) {
        if (waiterId !== parentJobId && !removable.has(waiterId)) return true;
      }
      return false;
    });
    if (hasExternal) {
      protectedIds.add(id);
      queue.push(id);
    }
  }
  while (queue.length > 0) {
    const current = queue.pop()!;
    const entry = removable.get(current);
    if (!entry) continue;
    for (const dep of entry.job.dependsOn) {
      if (removable.has(dep) && !protectedIds.has(dep)) {
        protectedIds.add(dep);
        queue.push(dep);
      }
    }
  }
  return protectedIds;
}

export async function removeUnprocessedChildrenOp(
  parentJobId: JobId,
  ctx: RemoveUnprocessedChildrenContext
): Promise<void> {
  const initialParent = await ctx.getJob(parentJobId);
  if (!initialParent?.childrenIds || initialParent.childrenIds.length === 0) return;

  const candidateLocs: Array<{ id: JobId; shardIdx: number; queueName: string }> = [];
  const shardIndexSet = new Set<number>([shardIndex(initialParent.queue)]);
  for (const childId of initialParent.childrenIds) {
    const loc = ctx.jobIndex.get(childId);
    if (loc?.type === 'queue') {
      candidateLocs.push({ id: childId, shardIdx: loc.shardIdx, queueName: loc.queueName });
      shardIndexSet.add(loc.shardIdx);
    }
  }
  if (candidateLocs.length === 0) return;

  const parentLocBefore = ctx.jobIndex.get(parentJobId);
  const shardIndexes = [...shardIndexSet].sort((a, b) => a - b);
  const procIndexes =
    parentLocBefore?.type === 'queue' || parentLocBefore?.type === 'processing'
      ? [processingShardIndex(parentJobId)]
      : [];

  const guards: LockGuard[] = [];
  const removedEvents: Array<{ id: JobId; queue: string }> = [];
  const releasedDeps: JobId[] = [];
  let promotedQueue: string | null = null;
  let promotedAt = 0;

  try {
    for (const idx of shardIndexes) guards.push(await ctx.shardLocks[idx].acquireWrite());
    for (const procIdx of procIndexes)
      guards.push(await ctx.processingLocks[procIdx].acquireWrite());

    const parentLoc = ctx.jobIndex.get(parentJobId);
    const parentShardIdx = shardIndex(initialParent.queue);
    const parentShard = ctx.shards[parentShardIdx];
    const parentInShard =
      parentLoc?.type === 'queue'
        ? findPendingInShard(parentShard, parentLoc.queueName, parentJobId)
        : null;
    const parentJob =
      parentInShard?.job ??
      (parentLoc?.type === 'processing'
        ? (ctx.processingShards[processingShardIndex(parentJobId)].get(parentJobId) ?? null)
        : initialParent);
    if (!parentJob) return;

    const removable = new Map<JobId, PendingEntry>();
    for (const { id, shardIdx, queueName } of candidateLocs) {
      const loc = ctx.jobIndex.get(id);
      if (loc?.type !== 'queue' || loc.shardIdx !== shardIdx || loc.queueName !== queueName)
        continue;
      const found = findPendingInShard(ctx.shards[shardIdx], queueName, id);
      if (!found || (found.job.parentId !== null && found.job.parentId !== parentJobId)) continue;
      removable.set(id, { ...found, shardIdx, queueName });
    }
    if (removable.size === 0) return;

    const protectedIds = computeProtectedIds(parentJobId, removable, ctx.shards);
    const toDelete: PendingEntry[] = [];
    const toDetach: Array<{ job: Job; nextData: unknown }> = [];
    for (const [id, entry] of removable) {
      if (protectedIds.has(id)) {
        if (entry.job.parentId === parentJobId) {
          toDetach.push({ job: entry.job, nextData: stripParentFields(entry.job.data) });
        }
      } else toDelete.push(entry);
    }

    const nextChildrenIds = parentJob.childrenIds.filter((id) => !removable.has(id));
    const nextDependsOn = parentJob.dependsOn.filter((id) => !removable.has(id));
    const nextParentData = updateParentChildrenData(parentJob.data, nextChildrenIds);
    const now = Date.now();
    let nextParentState: 'waiting-children' | 'waiting' | 'prioritized' | 'delayed' | null = null;
    let willPromote = false;
    const nextTimeline = [...parentJob.timeline];

    if (parentInShard?.membership === 'waiting-deps') {
      const pushCtx = ctx.getPushContext();
      const stored = loadColdDependencyCompletions(nextDependsOn, pushCtx);
      const ready = nextDependsOn.every((dep) => isDependencyComplete(dep, pushCtx, stored));
      if (ready) {
        willPromote = true;
        nextParentState = dependencyReadyState(parentJob, now);
        if (nextTimeline.length < MAX_TIMELINE_ENTRIES) {
          nextTimeline.push({ state: nextParentState, timestamp: now });
        }
      } else {
        nextParentState = 'waiting-children';
      }
    }

    // Persist SQLite changes atomically before mutating RAM.
    const persistParent =
      parentLoc?.type === 'queue' || parentLoc?.type === 'processing'
        ? {
            id: parentJobId,
            childrenIds: nextChildrenIds,
            dependsOn: nextDependsOn,
            data: nextParentData,
            state: nextParentState,
            timeline: willPromote ? nextTimeline : null,
          }
        : null;
    ctx.storage?.commitRemoveUnprocessedChildren({
      parentId: parentJobId,
      deleteIds: toDelete.map((item) => item.job.id),
      detachChildren: toDetach.map(({ job, nextData }) => ({ id: job.id, data: nextData })),
      removedChildIds: [...removable.keys()],
      parentUpdate: persistParent,
    });

    // Apply RAM mutations for detached children.
    for (const { job, nextData } of toDetach) {
      (job as { parentId: JobId | null }).parentId = null;
      (job as { data: unknown }).data = nextData;
    }

    // Apply RAM mutations for deleted children.
    for (const { job, shardIdx, queueName, membership } of toDelete) {
      const shard = ctx.shards[shardIdx];
      if (membership === 'queue') {
        shard.getQueue(queueName).remove(job.id);
        shard.decrementQueued(job.id);
        shard.removeFromTemporalIndex(job.id);
      } else if (membership === 'waiting-deps') {
        shard.waitingDeps.delete(job.id);
        shard.unregisterDependencies(job.id, job.dependsOn);
        releasedDeps.push(...job.dependsOn);
      } else {
        shard.waitingChildren.delete(job.id);
      }
      if (job.uniqueKey) shard.releaseUniqueKeyIfOwned(queueName, job.uniqueKey, job.id);
      if (job.customId && ctx.customIdMap.get(job.customId) === job.id) {
        ctx.customIdMap.delete(job.customId);
      }
      ctx.dependencyResults.releaseConsumer(job.id);
      ctx.clearFlowFailures?.(job.id);
      clearJobLeaseTracking(job.id, ctx.jobLocks);
      ctx.jobIndex.delete(job.id);
      removedEvents.push({ id: job.id, queue: queueName });
    }

    // Apply RAM mutations for parent.
    const removedDeps = parentJob.dependsOn.filter((id) => removable.has(id));
    parentJob.childrenIds = nextChildrenIds;
    (parentJob as { dependsOn: JobId[] }).dependsOn = nextDependsOn;
    (parentJob as { data: unknown }).data = nextParentData;
    if (parentInShard?.membership === 'waiting-deps') {
      parentShard.unregisterDependencies(parentJobId, removedDeps);
      for (const dep of removedDeps) ctx.dependencyResults.releaseDependency(parentJobId, dep);
      if (willPromote && nextParentState) {
        parentJob.timeline = nextTimeline;
        parentShard.waitingDeps.delete(parentJobId);
        parentShard.unregisterDependencies(parentJobId, nextDependsOn);
        releasedDeps.push(...nextDependsOn);
        parentShard.getQueue(parentJob.queue).push(parentJob);
        parentShard.incrementQueued(
          parentJobId,
          nextParentState === 'delayed',
          parentJob.createdAt,
          parentJob.queue,
          parentJob.runAt
        );
        parentShard.notify(parentJob.queue);
        promotedQueue = parentJob.queue;
        promotedAt = now;
      }
    }
  } finally {
    for (let i = guards.length - 1; i >= 0; i--) guards[i].release();
  }

  ctx.releaseCompletionPins(releasedDeps);
  const ts = Date.now();
  for (const { id, queue } of removedEvents) {
    ctx.eventsManager.broadcast({ eventType: EventType.Removed, jobId: id, queue, timestamp: ts });
  }
  if (promotedQueue) {
    ctx.eventsManager.broadcast({
      eventType: 'waiting' as EventType,
      jobId: parentJobId,
      queue: promotedQueue,
      timestamp: promotedAt,
      prev: 'waiting-children',
    });
  }
}
