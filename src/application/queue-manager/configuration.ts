import type { JobId, JobLock } from '../../domain/types/job';
import { jobId } from '../../domain/types/job';
import type { JobLogEntry } from '../../domain/types/worker';
import type { StallConfig } from '../../domain/types/stall';
import type { DlqConfig } from '../../domain/types/dlq';
import { processingShardIndex, shardIndex } from '../../shared/hash';
import { withWriteLock } from '../../shared/lock';
import { QueueManagerGroupAdmin } from './groupAdmin';

export class QueueManagerConfiguration extends QueueManagerGroupAdmin {
  getDeduplicationJobId(queue: string, key: string): string | null {
    return this.shards[shardIndex(queue)].getUniqueKeyEntry(queue, key)?.jobId ?? null;
  }

  private clearActiveDedupNextJob(ownerId: JobId): void {
    const active = this.processingShards[processingShardIndex(ownerId)].get(ownerId);
    if (active?.deduplicationNextJob !== undefined) {
      delete active.deduplicationNextJob;
      this.storage?.updateJobOptions(active);
    }
  }

  async removeDeduplicationKey(queue: string, key: string): Promise<number> {
    const index = shardIndex(queue);
    const owner = await withWriteLock(this.shardLocks[index], () => {
      const shard = this.shards[index];
      const currentOwner = shard.getUniqueKeyEntry(queue, key)?.jobId;
      if (!currentOwner || !shard.releaseUniqueKeyIfOwned(queue, key, currentOwner)) return null;
      shard.clearPendingDedupNextJob(currentOwner);
      this.storage?.clearJobUniqueKey(currentOwner);
      return currentOwner;
    });
    if (!owner) return 0;
    this.clearActiveDedupNextJob(owner);
    return 1;
  }

  async removeJobDeduplicationKey(id: string): Promise<boolean> {
    const targetId = jobId(id);
    const job = await this.getJob(targetId);
    if (!job?.uniqueKey) return false;
    const uniqueKey = job.uniqueKey;
    const index = shardIndex(job.queue);
    const removed = await withWriteLock(this.shardLocks[index], () => {
      const shard = this.shards[index];
      const ok = shard.releaseUniqueKeyIfOwned(job.queue, uniqueKey, targetId);
      if (ok) {
        shard.clearPendingDedupNextJob(targetId);
        this.storage?.clearJobUniqueKey(targetId);
      }
      return ok;
    });
    if (removed) this.clearActiveDedupNextJob(targetId);
    return removed;
  }

  getAllJobResults(): Map<JobId, unknown> {
    return new Map(this.jobResults.entries());
  }

  getAllJobLogs(): Map<JobId, JobLogEntry[]> {
    return new Map(this.jobLogs.entries());
  }

  getAllJobLocks(): Map<JobId, JobLock> {
    return this.jobLocks;
  }

  setStallConfig(queue: string, config: Record<string, unknown>): void {
    const shard = this.shards[shardIndex(queue)];
    shard.setStallConfig(queue, config);
    if (shard.getConfiguredQueueNames().includes(queue)) this.registerQueueName(queue);
    this.persistQueueState(queue);
  }

  getStallConfig(queue: string): StallConfig {
    return this.shards[shardIndex(queue)].getStallConfig(queue);
  }

  setDlqConfig(queue: string, config: Record<string, unknown>): void {
    const shard = this.shards[shardIndex(queue)];
    shard.setDlqConfig(queue, config);
    if (shard.getConfiguredQueueNames().includes(queue)) this.registerQueueName(queue);
    this.persistQueueState(queue);
  }

  getDlqConfig(queue: string): DlqConfig {
    return this.shards[shardIndex(queue)].getDlqConfig(queue);
  }

  getCloudTelemetry(queueNames: string[]) {
    const perQueue: Record<
      string,
      { uniqueKeys: number; activeGroups: number; waitingDeps: number; waitingChildren: number }
    > = {};

    for (const name of queueNames) {
      const shard = this.shards[shardIndex(name)];
      let waitingDeps = 0;
      for (const job of shard.waitingDeps.values()) {
        if (job.queue === name) waitingDeps++;
      }
      let waitingChildren = 0;
      for (const job of shard.waitingChildren.values()) {
        if (job.queue === name) waitingChildren++;
      }
      perQueue[name] = {
        uniqueKeys: shard.uniqueKeys.get(name)?.size ?? 0,
        activeGroups: shard.activeGroups.get(name)?.size ?? 0,
        waitingDeps,
        waitingChildren,
      };
    }

    return {
      perQueue,
      eventSubscribers: this.eventsManager.subscriberCount,
      pendingDepChecks: this.pendingDepChecks.size,
    };
  }
}
