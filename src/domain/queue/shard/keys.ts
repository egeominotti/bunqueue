import type { UniqueKeyEntry } from '../../types/deduplication';
import type { JobId, JobInput } from '../../types/job';
import { ShardState } from './state';

/** Deduplication keys and per-job group slot ownership. */
export class ShardKeys extends ShardState {
  isUniqueAvailable(queue: string, key: string): boolean {
    return this.uniqueKeyManager.isAvailable(queue, key);
  }
  getUniqueKeyEntry(queue: string, key: string): UniqueKeyEntry | null {
    return this.uniqueKeyManager.getEntry(queue, key);
  }
  registerUniqueKey(queue: string, key: string, jobId: JobId): void {
    this.uniqueKeyManager.register(queue, key, jobId);
  }
  registerUniqueKeyWithTtl(queue: string, key: string, jobId: JobId, ttl?: number): void {
    this.uniqueKeyManager.registerWithTtl(queue, key, jobId, ttl);
  }
  extendUniqueKeyTtl(queue: string, key: string, ttl: number): boolean {
    return this.uniqueKeyManager.extendTtl(queue, key, ttl);
  }
  releaseUniqueKey(queue: string, key: string): boolean {
    return this.uniqueKeyManager.release(queue, key);
  }
  releaseUniqueKeyIfOwned(queue: string, key: string, ownerId: JobId): boolean {
    return this.uniqueKeyManager.releaseIfOwned(queue, key, ownerId);
  }
  setPendingDedupNextJob(ownerId: JobId, queue: string, input: JobInput): void {
    this.pendingDedupNextJobs.set(ownerId, { queue, input });
  }
  hasPendingDedupNextJob(ownerId: JobId): boolean {
    return this.pendingDedupNextJobs.has(ownerId);
  }
  takePendingDedupNextJob(ownerId: JobId): JobInput | undefined {
    const entry = this.pendingDedupNextJobs.get(ownerId);
    if (!entry) return undefined;
    this.pendingDedupNextJobs.delete(ownerId);
    return entry.input;
  }
  clearPendingDedupNextJob(ownerId: JobId): void {
    this.pendingDedupNextJobs.delete(ownerId);
  }
  clearPendingDedupNextJobsForQueue(queue: string): void {
    for (const [id, entry] of this.pendingDedupNextJobs) {
      if (entry.queue === queue) this.pendingDedupNextJobs.delete(id);
    }
  }
  cleanExpiredUniqueKeys(): number {
    return this.uniqueKeyManager.cleanExpired();
  }
  get uniqueKeys(): Map<string, Map<string, UniqueKeyEntry>> {
    return this.uniqueKeyManager.getMap();
  }
  isGroupActive(queue: string, groupId: string): boolean {
    return (this.activeGroupCounts.get(queue)?.get(groupId) ?? 0) > 0;
  }
  /**
   * Record that active job `jobId` holds a slot of its group. A job holds at most
   * one slot: activating a holder again changes nothing.
   */
  activateGroup(queue: string, groupId: string, jobId: JobId): void {
    let holders = this.activeGroupHolders.get(queue);
    if (!holders) {
      holders = new Map();
      this.activeGroupHolders.set(queue, holders);
    }
    if (holders.get(jobId) === groupId) return;
    holders.set(jobId, groupId);
    let groups = this.activeGroups.get(queue);
    if (!groups) {
      groups = new Set();
      this.activeGroups.set(queue, groups);
    }
    groups.add(groupId);
    let counts = this.activeGroupCounts.get(queue);
    if (!counts) {
      counts = new Map();
      this.activeGroupCounts.set(queue, counts);
    }
    counts.set(groupId, (counts.get(groupId) ?? 0) + 1);
  }
  /**
   * Release the group slot held by `jobId`. A job that holds no slot of this group
   * (already released, never active, or of another group) changes nothing, so a
   * duplicate or late release can never free a slot another job still holds.
   */
  releaseGroup(queue: string, groupId: string, jobId: JobId): void {
    const holders = this.activeGroupHolders.get(queue);
    if (holders?.get(jobId) !== groupId) return;
    holders.delete(jobId);
    if (holders.size === 0) this.activeGroupHolders.delete(queue);
    const counts = this.activeGroupCounts.get(queue);
    const count = (counts?.get(groupId) ?? 0) - 1;
    if (count > 0) {
      counts?.set(groupId, count);
    } else {
      counts?.delete(groupId);
      const groups = this.activeGroups.get(queue);
      groups?.delete(groupId);
      if (groups?.size === 0) this.activeGroups.delete(queue);
    }
    if (counts?.size === 0) this.activeGroupCounts.delete(queue);
    this.notify(queue);
  }
  getGroupActiveCount(queue: string, groupId: string): number {
    return this.activeGroupCounts.get(queue)?.get(groupId) ?? 0;
  }
  /** Reconcile active group holders for `(queue, groupId)` against live processing jobs. */
  reconcileActiveGroupHolders(
    queue: string,
    groupId: string,
    isLiveHolder: (jobId: JobId) => boolean
  ): number {
    const holders = this.activeGroupHolders.get(queue);
    let removed = 0;
    let liveCount = 0;
    if (holders) {
      for (const [jobId, heldGroup] of [...holders.entries()]) {
        if (heldGroup !== groupId) continue;
        if (isLiveHolder(jobId)) {
          liveCount++;
        } else {
          holders.delete(jobId);
          removed++;
        }
      }
      if (holders.size === 0) this.activeGroupHolders.delete(queue);
    }
    const counts = this.activeGroupCounts.get(queue);
    if (liveCount > 0) {
      if (counts) counts.set(groupId, liveCount);
      else this.activeGroupCounts.set(queue, new Map([[groupId, liveCount]]));
      let groups = this.activeGroups.get(queue);
      if (!groups) {
        groups = new Set();
        this.activeGroups.set(queue, groups);
      }
      groups.add(groupId);
    } else {
      counts?.delete(groupId);
      if (counts?.size === 0) this.activeGroupCounts.delete(queue);
      const groups = this.activeGroups.get(queue);
      groups?.delete(groupId);
      if (groups?.size === 0) this.activeGroups.delete(queue);
    }
    return removed;
  }
  /** Forget every active group slot of the queue (obliterate, empty-queue cleanup). */
  protected clearActiveGroups(queue: string): void {
    this.activeGroups.delete(queue);
    this.activeGroupCounts.delete(queue);
    this.activeGroupHolders.delete(queue);
  }
}
