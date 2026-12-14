import { GroupMaxSizeExceededError } from '../../domain/types/errors';
import type { Shard } from '../../domain/queue/shard';
import { isUniqueKeyExpired } from '../../domain/types/deduplication';
import {
  assertWellFormedJobId,
  type Job,
  type JobId,
  type JobInput,
  jobId,
} from '../../domain/types/job';
import { shardIndex } from '../../shared/hash';
import { loadColdDependencyCompletions } from '../dependencyCompletions';
import { isParentLinkInput } from './parentLinkInput';
import type { PushContext } from './pushContext';

type PendingLoc = 'queue' | 'waiting-deps' | 'waiting-children';

interface SimJob {
  readonly id?: JobId;
  readonly customId?: string;
  readonly groupId?: string;
  readonly dependsOn: readonly JobId[];
  readonly location: 'queue' | 'waiting-deps';
}

type SimReplacement =
  | { readonly source: 'batch'; readonly job: SimJob; readonly location: PendingLoc }
  | { readonly source: 'existing'; readonly job: Job; readonly location: PendingLoc };

type CustomIdOutcome =
  | { readonly kind: 'skip' }
  | { readonly kind: 'abort' }
  | { readonly kind: 'admit'; readonly id?: JobId; readonly retires: boolean };

type DedupOutcome =
  | { readonly kind: 'skip' }
  | { readonly kind: 'abort' }
  | { readonly kind: 'proceed'; readonly replacement?: SimReplacement };

function createSimState(
  queue: string,
  shard: Shard,
  ctx: PushContext,
  lockedShardIndexes: ReadonlySet<number>
) {
  return {
    queue,
    shard,
    ctx,
    lockedShardIndexes,
    now: Date.now(),
    counts: new Map<string, number>(),
    liveCustomIds: new Map<string, SimJob>(),
    liveById: new Map<JobId, SimJob>(),
    uniqueKeys: new Map<string, SimJob>(),
    consumersByDep: new Map<JobId, Set<SimJob>>(),
    consumedJobs: new Set<SimJob>(),
    removedIds: new Set<JobId>(),
    removedCustomIds: new Set<string>(),
    demotedParents: new Set<JobId>(),
    retiredIds: new Set<JobId>(),
  };
}

type SimState = ReturnType<typeof createSimState>;

function getCount(s: SimState, groupId: string): number {
  let count = s.counts.get(groupId);
  if (count === undefined) {
    count = s.shard.getGroupJobsCount(s.queue, groupId);
    s.counts.set(groupId, count);
  }
  return count;
}

function adjustCount(s: SimState, groupId: string, delta: number): void {
  s.counts.set(groupId, Math.max(0, getCount(s, groupId) + delta));
}

function inspectCustomId(input: JobInput, s: SimState): CustomIdOutcome {
  if (!input.customId) return { kind: 'admit', retires: false };
  try {
    assertWellFormedJobId(input.customId, 'custom ID');
  } catch {
    return { kind: 'abort' };
  }
  const id = jobId(input.customId);
  if (s.liveCustomIds.has(input.customId) || s.liveById.has(id)) return { kind: 'skip' };

  const { ctx } = s;
  const existing = s.removedCustomIds.has(input.customId)
    ? id
    : (ctx.customIdMap.get(input.customId) ?? id);
  if (
    !s.removedIds.has(existing) &&
    !s.retiredIds.has(existing) &&
    !ctx.completedJobs.has(existing)
  ) {
    const loc = ctx.jobIndex.get(existing);
    if (loc?.type === 'queue') {
      if (!s.lockedShardIndexes.has(loc.shardIdx)) return { kind: 'abort' };
      const exShard = ctx.shards[loc.shardIdx];
      if (
        exShard.queues.get(loc.queueName)?.find(existing) ||
        exShard.waitingChildren.has(existing) ||
        exShard.waitingDeps.has(existing)
      ) {
        return { kind: 'skip' };
      }
    } else if (loc?.type === 'processing') {
      return { kind: 'skip' };
    }
  }

  const buffered = ctx.storage?.getBufferedJob(id);
  const completed =
    !s.retiredIds.has(id) &&
    (ctx.completedJobs.has(id) ||
      Boolean(ctx.storage?.getCompletedJob(id)) ||
      Boolean(buffered && buffered.completedAt !== null));
  const termLoc = !s.removedIds.has(id) ? ctx.jobIndex.get(id) : undefined;
  if (termLoc?.type === 'dlq' && !s.lockedShardIndexes.has(shardIndex(termLoc.queueName))) {
    return { kind: 'abort' };
  }
  const depComp = !s.retiredIds.has(id) && (ctx.depCompletions?.has(id) ?? false);
  const hasWaiters =
    (completed || depComp) &&
    ctx.shards.some((shard) => {
      const waiters = shard.getJobsWaitingFor(id);
      if (!waiters || waiters.size === 0) return false;
      for (const w of waiters) if (!s.removedIds.has(w) && !s.liveById.has(w)) return true;
      return false;
    });
  if (hasWaiters) return { kind: 'abort' };
  return { kind: 'admit', id, retires: completed || depComp };
}

function hasConsumers(id: JobId, input: JobInput, s: SimState): boolean {
  if (input.dependsOn?.includes(id) || (s.consumersByDep.get(id)?.size ?? 0) > 0) return true;
  return s.ctx.dependencyResults.hasLiveConsumersExcept(id, s.removedIds);
}

function locatePending(
  ownerId: JobId,
  s: SimState
): { job: Job; location: PendingLoc } | undefined {
  const queued = s.shard.queues.get(s.queue)?.find(ownerId);
  if (queued) {
    return { job: queued, location: s.demotedParents.has(ownerId) ? 'waiting-deps' : 'queue' };
  }
  const waitingDeps = s.shard.waitingDeps.get(ownerId);
  if (waitingDeps) return { job: waitingDeps, location: 'waiting-deps' };
  const waitingChildren = s.shard.waitingChildren.get(ownerId);
  return waitingChildren ? { job: waitingChildren, location: 'waiting-children' } : undefined;
}

function inspectDedup(input: JobInput, s: SimState): DedupOutcome {
  if (!input.uniqueKey) return { kind: 'proceed' };
  const batchOwner = s.uniqueKeys.get(input.uniqueKey);
  if (batchOwner) {
    if (input.dedup?.replace) {
      const blocked =
        s.consumedJobs.has(batchOwner) ||
        (batchOwner.id !== undefined && hasConsumers(batchOwner.id, input, s));
      if (blocked) return { kind: 'abort' };
      return {
        kind: 'proceed',
        replacement: { source: 'batch', job: batchOwner, location: batchOwner.location },
      };
    }
    if (input.dedup?.extend && input.dedup.ttl) {
      return batchOwner.location === 'queue' ? { kind: 'skip' } : { kind: 'abort' };
    }
    return { kind: 'skip' };
  }

  const entry = s.shard.uniqueKeys.get(s.queue)?.get(input.uniqueKey);
  if (!entry || isUniqueKeyExpired(entry, s.now) || s.removedIds.has(entry.jobId)) {
    return { kind: 'proceed' };
  }
  const ownerId = entry.jobId;
  const pending = locatePending(ownerId, s);
  if (input.dedup?.replace) {
    if (hasConsumers(ownerId, input, s)) return { kind: 'abort' };
    return pending
      ? { kind: 'proceed', replacement: { source: 'existing', ...pending } }
      : { kind: 'proceed' };
  }
  if (input.dedup?.extend && input.dedup.ttl) {
    return pending?.location === 'queue' ? { kind: 'skip' } : { kind: 'abort' };
  }
  return pending?.location === 'queue' || s.ctx.jobIndex.has(ownerId)
    ? { kind: 'skip' }
    : { kind: 'proceed' };
}

function entersWaitingDeps(dependsOn: readonly JobId[], s: SimState): boolean {
  if (dependsOn.length === 0) return false;
  const { ctx } = s;
  const isHot = (id: JobId): boolean =>
    !s.retiredIds.has(id) &&
    !s.liveById.has(id) &&
    (ctx.completedJobs.has(id) || Boolean(ctx.depCompletions?.has(id)));
  if (dependsOn.every(isHot)) return false;
  const hasUnfinished = dependsOn.some((id) => {
    if (s.liveById.has(id) || s.retiredIds.has(id) || s.removedIds.has(id)) return true;
    const loc = ctx.jobIndex.get(id);
    return loc !== undefined && loc.type !== 'completed';
  });
  if (hasUnfinished) return true;
  const stored = ctx.storage ? loadColdDependencyCompletions(dependsOn, ctx) : undefined;
  return !dependsOn.every((id) => isHot(id) || Boolean(stored?.has(id)));
}

function applyReplacement(rep: SimReplacement, s: SimState): void {
  if (rep.location === 'queue' && rep.job.groupId) adjustCount(s, rep.job.groupId, -1);
  if (rep.source === 'batch') {
    const old = rep.job;
    if (old.customId && s.liveCustomIds.get(old.customId) === old) {
      s.liveCustomIds.delete(old.customId);
    }
    if (old.id !== undefined && s.liveById.get(old.id) === old) s.liveById.delete(old.id);
    for (const dep of old.dependsOn) s.consumersByDep.get(dep)?.delete(old);
    return;
  }
  const old = rep.job;
  s.removedIds.add(old.id);
  if (old.customId && s.ctx.customIdMap.get(old.customId) === old.id) {
    s.removedCustomIds.add(old.customId);
  }
}

/** Validate per-group capacity across an ordered batch before any shard state is mutated. */
export function validateBatchGroupCapacity(
  queue: string,
  inputs: readonly JobInput[],
  shard: Shard,
  ctx: PushContext,
  lockedShardIndexes: ReadonlySet<number>
): void {
  if (!inputs.some((input) => input.groupId !== undefined && input.groupMaxSize !== undefined)) {
    return;
  }
  const s = createSimState(queue, shard, ctx, lockedShardIndexes);

  for (const input of inputs) {
    const cid = inspectCustomId(input, s);
    if (cid.kind === 'skip') continue;
    if (cid.kind === 'abort') return;

    const dedup = inspectDedup(input, s);
    if (dedup.kind === 'skip') continue;
    if (dedup.kind === 'abort') return;

    const rep = dedup.replacement;
    if (input.groupId && input.groupMaxSize !== undefined) {
      const sameGroupQueued = rep?.location === 'queue' && rep.job.groupId === input.groupId;
      if (getCount(s, input.groupId) - (sameGroupQueued ? 1 : 0) >= input.groupMaxSize) {
        throw new GroupMaxSizeExceededError(
          `Group ${input.groupId} has reached its maximum size of ${input.groupMaxSize}`
        );
      }
    }
    if (isParentLinkInput(input) && input.parentId && s.removedIds.has(input.parentId)) return;

    if (rep) applyReplacement(rep, s);
    if (cid.retires && cid.id !== undefined) s.retiredIds.add(cid.id);

    const dependsOn = input.dependsOn ?? [];
    const location = entersWaitingDeps(dependsOn, s) ? 'waiting-deps' : 'queue';
    if (location === 'queue' && input.groupId) adjustCount(s, input.groupId, 1);

    const simJob: SimJob = {
      id: cid.id,
      customId: input.customId,
      groupId: input.groupId,
      dependsOn,
      location,
    };
    if (input.customId) s.liveCustomIds.set(input.customId, simJob);
    if (cid.id !== undefined) s.liveById.set(cid.id, simJob);
    if (input.uniqueKey) s.uniqueKeys.set(input.uniqueKey, simJob);
    for (const dep of dependsOn) {
      const consumers = s.consumersByDep.get(dep) ?? new Set<SimJob>();
      consumers.add(simJob);
      s.consumersByDep.set(dep, consumers);
    }
    if (isParentLinkInput(input) && input.parentId) {
      s.consumedJobs.add(simJob);
      const parentJob = shard.queues.get(queue)?.find(input.parentId);
      if (parentJob && !s.demotedParents.has(parentJob.id)) {
        s.demotedParents.add(parentJob.id);
        if (parentJob.groupId) adjustCount(s, parentJob.groupId, -1);
      }
    }
  }
}
