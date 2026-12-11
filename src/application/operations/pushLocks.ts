import type { JobId, JobInput } from '../../domain/types/job';
import { jobId } from '../../domain/types/job';
import type { JobLocation } from '../../domain/types/queue';
import { processingShardIndex, shardIndex } from '../../shared/hash';
import type { LockGuard, RWLock } from '../../shared/lock';
import { isParentLinkInput } from './parentLinkInput';

interface PushLockContext {
  shardLocks: RWLock[];
  acquireActiveLock?: (procIndex: number) => Promise<LockGuard>;
  customIdLock: RWLock;
  jobIndex: Map<JobId, JobLocation>;
}

function requiredShardIndexes(
  queue: string,
  inputs: readonly JobInput[],
  jobIndex: Map<JobId, JobLocation>
): number[] {
  const indexes = new Set<number>([shardIndex(queue)]);
  for (const input of inputs) {
    if (input.customId) {
      const location = jobIndex.get(jobId(input.customId));
      if (location?.type === 'queue') {
        indexes.add(location.shardIdx);
      } else if (location?.type === 'dlq') {
        indexes.add(shardIndex(location.queueName));
      }
    }
    const parentLocation =
      input.parentId && isParentLinkInput(input) ? jobIndex.get(input.parentId) : undefined;
    if (parentLocation?.type === 'queue') indexes.add(parentLocation.shardIdx);
    else if (parentLocation?.type === 'processing') {
      indexes.add(shardIndex(parentLocation.queueName));
    }
  }
  return [...indexes].sort((a, b) => a - b);
}

function requiredProcessingIndexes(
  inputs: readonly JobInput[],
  jobIndex: Map<JobId, JobLocation>
): number[] {
  const indexes = new Set<number>();
  for (const input of inputs) {
    const parentLocation =
      input.parentId && isParentLinkInput(input) ? jobIndex.get(input.parentId) : undefined;
    if (parentLocation?.type === 'processing') {
      indexes.add(processingShardIndex(input.parentId!));
    }
  }
  return [...indexes].sort((a, b) => a - b);
}

/**
 * Lock the target shard plus any shard owning a terminal custom-ID generation
 * or linked parent (acquiring shard locks before processing locks per lock hierarchy).
 * The required set is rechecked after acquisition because jobIndex may change
 * while an earlier lock is awaited.
 */
export async function withPushWriteLocks<T>(
  queue: string,
  inputs: readonly JobInput[],
  ctx: PushLockContext,
  fn: (lockedShardIndexes: ReadonlySet<number>) => T
): Promise<T> {
  while (true) {
    const customIdGuard = inputs.some((input) => input.customId || isParentLinkInput(input))
      ? await ctx.customIdLock.acquireWrite()
      : null;
    const guards: LockGuard[] = [];
    try {
      const indexes = requiredShardIndexes(queue, inputs, ctx.jobIndex);
      for (const index of indexes) {
        guards.push(await ctx.shardLocks[index].acquireWrite());
      }
      const procIndexes = ctx.acquireActiveLock
        ? requiredProcessingIndexes(inputs, ctx.jobIndex)
        : [];
      for (const procIndex of procIndexes) {
        guards.push(await ctx.acquireActiveLock!(procIndex));
      }

      const locked = new Set(indexes);
      const current = requiredShardIndexes(queue, inputs, ctx.jobIndex);
      if (current.some((index) => !locked.has(index))) continue;
      if (ctx.acquireActiveLock) {
        const lockedProc = new Set(procIndexes);
        const currentProc = requiredProcessingIndexes(inputs, ctx.jobIndex);
        if (currentProc.some((index) => !lockedProc.has(index))) continue;
      }
      return fn(locked);
    } finally {
      for (let i = guards.length - 1; i >= 0; i--) {
        guards[i].release();
      }
      customIdGuard?.release();
    }
  }
}
