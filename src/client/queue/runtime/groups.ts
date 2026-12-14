import type { ConcurrencyOptions, GroupMetaOptions, GroupStatus, Job } from '../../types';
import * as groupAdminOps from '../operations/groupAdmin';
import * as groupOps from '../operations/groups';
import { QueueState } from './state';

/** FIFO group discovery, status, metadata, deletion, rate/concurrency, and maintenance operations. */
export class QueueGroups<T = unknown, R = unknown, N extends string = string> extends QueueState<
  T,
  R,
  N
> {
  getGroupJobsCount(groupId: string | number): Promise<number> {
    return groupOps.getGroupJobsCount(this.ctx, groupId);
  }

  getGroupsJobsCount(maxCount?: number): Promise<number> {
    return groupOps.getGroupsJobsCount(this.ctx, maxCount);
  }

  getGroupActiveCount(groupId: string | number): Promise<number> {
    return groupOps.getGroupActiveCount(this.ctx, groupId);
  }

  setGroupRateLimit(groupId: string | number, max: number, duration: number): Promise<void> {
    return groupOps.setGroupRateLimit(this.ctx, groupId, max, duration);
  }

  getGroupRateLimit(groupId: string | number): Promise<{ max: number; duration: number } | null> {
    return groupOps.getGroupRateLimit(this.ctx, groupId);
  }

  removeGroupRateLimit(groupId: string | number): Promise<number> {
    return groupOps.removeGroupRateLimit(this.ctx, groupId);
  }

  getGroupRateLimitTtl(groupId: string | number, maxJobs?: number): Promise<number> {
    return groupOps.getGroupRateLimitTtl(this.ctx, groupId, maxJobs);
  }

  setGroupConcurrency(
    groupId: string | number,
    concurrency: number,
    opts?: ConcurrencyOptions
  ): Promise<void> {
    return groupOps.setGroupConcurrency(this.ctx, groupId, concurrency, opts);
  }

  getGroupConcurrency(groupId: string | number): Promise<number | null> {
    return groupOps.getGroupConcurrency(this.ctx, groupId);
  }

  removeGroupConcurrency(groupId: string | number): Promise<number> {
    return groupOps.removeGroupConcurrency(this.ctx, groupId);
  }

  deleteGroupConcurrency(groupId: string | number): Promise<number> {
    return this.removeGroupConcurrency(groupId);
  }

  pauseGroup(groupId: string | number): Promise<boolean> {
    return groupOps.pauseGroup(this.ctx, groupId);
  }

  resumeGroup(groupId: string | number): Promise<boolean> {
    return groupOps.resumeGroup(this.ctx, groupId);
  }

  isGroupPaused(groupId: string | number): Promise<boolean> {
    return groupOps.isGroupPaused(this.ctx, groupId);
  }

  getGroups(start?: number, end?: number): Promise<{ id: string; status: GroupStatus }[]> {
    return groupAdminOps.getGroups(this.ctx, start, end);
  }

  getGroupsByStatus(
    status: GroupStatus,
    start?: number,
    end?: number
  ): Promise<{ id: string; count: number }[]> {
    return groupAdminOps.getGroupsByStatus(this.ctx, status, start, end);
  }

  getGroupsCount(): Promise<number> {
    return groupAdminOps.getGroupsCount(this.ctx);
  }

  getGroupsCountByStatus(): Promise<{
    limited: number;
    maxed: number;
    paused: number;
    waiting: number;
  }> {
    return groupAdminOps.getGroupsCountByStatus(this.ctx);
  }

  getGroupStatus(groupId: string | number): Promise<GroupStatus | null> {
    return groupAdminOps.getGroupStatus(this.ctx, groupId);
  }

  getGroupJobs(groupId: string | number, start = 0, end = -1): Promise<Job<T, R, N>[]> {
    return groupAdminOps.getGroupJobs<T, R, N>(this.queryCtx, groupId, start, end);
  }

  getCountsPerPriorityForGroup(
    groupId: string | number,
    priorities?: number[]
  ): Promise<Record<string, number>> {
    return groupAdminOps.getCountsPerPriorityForGroup(this.ctx, groupId, priorities);
  }

  deleteGroup(groupId: string | number): Promise<void> {
    return groupAdminOps.deleteGroup(this.ctx, groupId);
  }

  deleteGroups(): Promise<void> {
    return groupAdminOps.deleteGroups(this.ctx);
  }

  getGroupMeta(groupId: string | number): Promise<GroupMetaOptions> {
    return groupAdminOps.getGroupMeta(this.ctx, groupId);
  }

  removeGroupMeta(groupId: string | number): Promise<number> {
    return groupAdminOps.removeGroupMeta(this.ctx, groupId);
  }

  removeOrphanedJobs(count?: number, limit?: number): Promise<number> {
    return groupAdminOps.removeOrphanedJobs(this.ctx, count, limit);
  }

  repairMaxedGroup(groupId: string | number, concurrency?: number): Promise<void> {
    return groupAdminOps.repairMaxedGroup(this.ctx, groupId, concurrency);
  }

  repairStalledKey(): Promise<void> {
    return groupAdminOps.repairStalledKey(this.ctx);
  }
}
