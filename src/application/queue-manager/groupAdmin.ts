import {
  assertGroupId,
  assertGroupStatus,
  assertPositiveSafeInteger,
  GroupStatus,
  sliceInclusiveRange,
  validatePrioritiesList,
  type GroupMetaOptions,
  type GroupsCountByStatus,
  type GroupStatusCountEntry,
  type GroupStatusEntry,
} from '../../domain/types/group';
import type { Job } from '../../domain/types/job';
import { EventType } from '../../domain/types/queue';
import { processingShardIndex, shardIndex } from '../../shared/hash';
import { withWriteLock } from '../../shared/lock';
import {
  deletePendingGroupJobsOp,
  removeOrphanedJobsOp,
  repairStalledKeyOp,
  type GroupMaintenanceContext,
} from '../operations/groupMaintenance';
import { QueueManagerLimits } from './limits';

/** Group discovery, status classification, meta, deletion, and maintenance operations. */
export class QueueManagerGroupAdmin extends QueueManagerLimits {
  getGroups(queue: string, start = 0, end = -1): GroupStatusEntry[] | Promise<GroupStatusEntry[]> {
    const shard = this.shards[shardIndex(queue)];
    const now = Date.now();
    const entries = shard.getPendingGroupEntries(queue);
    return sliceInclusiveRange(entries, start, end).map((entry) => ({
      id: entry.id,
      status: shard.classifyGroupStatus(queue, entry.id, now),
    }));
  }

  getGroupsByStatus(
    queue: string,
    status: GroupStatus,
    start = 0,
    end = -1
  ): GroupStatusCountEntry[] | Promise<GroupStatusCountEntry[]> {
    assertGroupStatus(status);
    const shard = this.shards[shardIndex(queue)];
    const now = Date.now();
    const matched = shard
      .getPendingGroupEntries(queue)
      .filter((entry) => shard.classifyGroupStatus(queue, entry.id, now) === status);
    return sliceInclusiveRange(matched, start, end);
  }

  getGroupsCount(queue: string): number | Promise<number> {
    return this.shards[shardIndex(queue)].getPendingGroupEntries(queue).length;
  }

  getGroupsCountByStatus(queue: string): GroupsCountByStatus | Promise<GroupsCountByStatus> {
    const shard = this.shards[shardIndex(queue)];
    const now = Date.now();
    const counts: GroupsCountByStatus = { limited: 0, maxed: 0, paused: 0, waiting: 0 };
    for (const entry of shard.getPendingGroupEntries(queue)) {
      counts[shard.classifyGroupStatus(queue, entry.id, now)]++;
    }
    return counts;
  }

  getGroupStatus(queue: string, groupId: string): GroupStatus | null | Promise<GroupStatus | null> {
    assertGroupId(groupId);
    return this.shards[shardIndex(queue)].getGroupStatus(queue, groupId);
  }

  getGroupJobs(queue: string, groupId: string, start = 0, end = -1): Job[] | Promise<Job[]> {
    assertGroupId(groupId);
    return this.shards[shardIndex(queue)].getGroupJobs(queue, groupId, start, end);
  }

  getCountsPerPriorityForGroup(
    queue: string,
    groupId: string,
    priorities?: readonly number[]
  ): Record<string, number> | Promise<Record<string, number>> {
    assertGroupId(groupId);
    const priorityError = validatePrioritiesList(priorities);
    if (priorityError) throw new Error(priorityError);
    return this.shards[shardIndex(queue)].getCountsPerPriorityForGroup(queue, groupId, priorities);
  }

  getGroupMeta(queue: string, groupId: string): GroupMetaOptions | Promise<GroupMetaOptions> {
    assertGroupId(groupId);
    return this.shards[shardIndex(queue)].getGroupMeta(queue, groupId);
  }

  removeGroupMeta(queue: string, groupId: string): number | Promise<number> {
    assertGroupId(groupId);
    const shard = this.shards[shardIndex(queue)];
    const hadRate = shard.getGroupRateLimit(queue, groupId) !== null;
    const hadConcurrency = shard.getGroupConcurrency(queue, groupId) !== null;
    if (!hadRate && !hadConcurrency) return 0;
    if (hadRate) {
      this.storage?.removeGroupRateLimit(queue, groupId);
      shard.removeGroupRateLimit(queue, groupId);
    }
    if (hadConcurrency) {
      this.storage?.removeGroupConcurrency(queue, groupId);
      shard.removeGroupConcurrency(queue, groupId);
    }
    shard.notifyBatch(queue, Math.max(1, shard.getGroupJobsCount(queue, groupId)));
    return 1;
  }

  async deleteGroup(queue: string, groupId: string): Promise<void> {
    assertGroupId(groupId);
    await deletePendingGroupJobsOp(
      this.groupMaintenanceContext(),
      queue,
      groupId,
      EventType.Removed
    );
  }

  async deleteGroups(queue: string): Promise<void> {
    await deletePendingGroupJobsOp(this.groupMaintenanceContext(), queue, null, EventType.Removed);
  }

  async removeOrphanedJobs(queue: string, count?: number, limit?: number): Promise<number> {
    return await removeOrphanedJobsOp(this.groupMaintenanceContext(), queue, count, limit);
  }

  async repairMaxedGroup(queue: string, groupId: string, concurrency?: number): Promise<void> {
    assertGroupId(groupId);
    if (concurrency !== undefined) assertPositiveSafeInteger(concurrency, 'concurrency');
    const idx = shardIndex(queue);
    await withWriteLock(this.shardLocks[idx], () => {
      const shard = this.shards[idx];
      shard.reconcileActiveGroupHolders(queue, groupId, (id) => {
        const live = this.processingShards[processingShardIndex(id)].get(id);
        return live !== undefined && live.queue === queue && live.groupId === groupId;
      });
      if (concurrency !== undefined) {
        this.storage?.saveGroupConcurrency(queue, groupId, concurrency, null);
        shard.setGroupConcurrency(queue, groupId, concurrency, null);
        this.registerQueueName(queue);
      } else {
        shard.getGroupConcurrency(queue, groupId);
      }
      const pending = shard.getGroupJobsCount(queue, groupId);
      if (pending > 0) shard.notifyBatch(queue, pending);
      else shard.notify(queue);
    });
  }

  async repairStalledKey(queue: string): Promise<void> {
    await repairStalledKeyOp(
      this.groupMaintenanceContext(),
      this.contextFactory.getLockContext(),
      queue
    );
  }

  private groupMaintenanceContext(): GroupMaintenanceContext {
    return {
      shards: this.shards,
      shardLocks: this.shardLocks,
      processingShards: this.processingShards,
      processingLocks: this.processingLocks,
      jobIndex: this.jobIndex,
      completedJobs: this.completedJobs,
      completedJobsData: this.completedJobsData,
      jobLocks: this.jobLocks,
      stalledCandidates: this.stalledCandidates,
      customIdMap: this.customIdMap,
      jobResults: this.jobResults,
      jobResultQueues: this.jobResultQueues,
      jobLogs: this.jobLogs,
      jobLogQueues: this.jobLogQueues,
      jobStreamStore: this.jobStreamStore,
      clientJobs: this.clientJobs,
      clientJobOwners: this.clientJobOwners,
      dependencyResults: this.dependencyResults,
      clearFlowFailures: (id) => this.clearFlowFailures(id),
      releaseCompletionPins: (ids) => this.releaseCompletionPins(ids),
      broadcast: (event) => this.eventsManager.broadcast(event),
      storage: this.storage,
    };
  }
}
