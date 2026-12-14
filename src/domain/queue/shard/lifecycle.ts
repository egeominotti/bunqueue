import type { JobId } from '../../types/job';
import { ShardMetrics } from './metrics';

/** Drain and obliterate transitions across all shard collaborators. */
export class ShardLifecycle extends ShardMetrics {
  drain(queue: string): {
    count: number;
    jobIds: JobId[];
    customIds: Array<{ customId: string; jobId: JobId }>;
  } {
    const priorityQueue = this.queues.get(queue);
    if (!priorityQueue) return { count: 0, jobIds: [], customIds: [] };

    const count = priorityQueue.size;
    const jobIds: JobId[] = [];
    const customIds: Array<{ customId: string; jobId: JobId }> = [];
    for (const job of priorityQueue.values()) {
      jobIds.push(job.id);
      this.temporalManager.removeDelayed(job.id);
      if (job.uniqueKey) this.uniqueKeyManager.releaseIfOwned(queue, job.uniqueKey, job.id);
      if (job.customId) customIds.push({ customId: job.customId, jobId: job.id });
    }
    priorityQueue.clear();
    this.groupScheduler.clearQueue(queue);
    this.temporalManager.clearIndexForQueue(queue);
    this.counters.adjustQueued(-count);
    this.counters.syncDelayedCount();
    return { count, jobIds, customIds };
  }

  obliterate(queue: string): JobId[] {
    const removed = new Set<JobId>(this.dependencyTracker.removeQueue(queue));
    const priorityQueue = this.queues.get(queue);
    if (priorityQueue) {
      for (const job of priorityQueue.values()) {
        removed.add(job.id);
        this.temporalManager.removeDelayed(job.id);
      }
      this.counters.adjustQueued(-priorityQueue.size);
    }

    for (const entry of this.dlqManager.getEntries(queue)) removed.add(entry.job.id);
    const dlqCount = this.dlqManager.deleteQueue(queue);
    if (dlqCount > 0) this.counters.adjustDlq(-dlqCount);

    this.counters.syncDelayedCount();
    this.temporalManager.clearIndexForQueue(queue);
    this.queues.delete(queue);
    this.uniqueKeyManager.clearQueue(queue);
    this.limiterManager.deleteQueue(queue);
    this.groupScheduler.clearQueue(queue);
    this.groupLimiterManager.clearQueue(queue);
    this.expiryWakeTimers.cancelQueue(queue);
    this.clearActiveGroups(queue);
    this.waiterManager.clearQueue(queue);
    return Array.from(removed);
  }

  clear(): void {
    this.queues.clear();
    this.dlqManager.clearAll();
    this.waiterManager.clear();
    this.temporalManager.clear();
    this.groupScheduler.clear();
    this.limiterManager.clear();
    this.groupLimiterManager.clear();
    this.expiryWakeTimers.clear();
    this.dependencyTracker.clear();
    this.uniqueKeyManager.clear();
    this.activeGroups.clear();
    this.activeGroupCounts.clear();
    this.activeGroupHolders.clear();
    this.counters.resetQueuedCounters();
    this.counters.resetDlqCounter();
  }
}
