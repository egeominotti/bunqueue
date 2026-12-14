import type { JobId } from '../../../domain/types/job';
import { ExpiryWakeTimers } from '../../../domain/queue/expiryWakeTimers';
import {
  assertGroupPullOptions,
  type GroupPullOptions,
  type GroupStatus,
} from '../../../domain/types/group';
import { assertPullFilterOptions, type PullFilterOptions } from '../../../domain/types/pullFilter';
import { PostgresAdmissionStore } from './admissionStore';
import { listPostgresClusterBrokers, type PostgresClusterStatus } from './brokerSessions';
import {
  getPostgresGroupActiveCount,
  getPostgresGroupConcurrency,
  getPostgresGroupJobsCount,
  getPostgresGroupPaused,
  getPostgresGroupRateLimit,
  getPostgresGroupRateLimitTtl,
  rateLimitPostgresGroup,
  setPostgresGroupConcurrency,
  setPostgresGroupPaused,
  setPostgresGroupRateLimit,
} from './groups';
import { claimPostgresJobs } from './claims';
import {
  getPostgresCountsPerPriorityForGroup,
  getPostgresGroupJobs,
  getPostgresGroupMeta,
  getPostgresGroups,
  getPostgresGroupsByStatus,
  getPostgresGroupsCount,
  getPostgresGroupsCountByStatus,
  getPostgresGroupStatus,
} from './groupQueries';
import {
  deletePostgresGroup,
  deletePostgresGroups,
  removePostgresOrphanedJobs,
  repairPostgresMaxedGroup,
  repairPostgresStalledKey,
} from './groupMaintenance';
import {
  renewPostgresLease,
  renewPostgresLeases,
  type PostgresLeaseRenewalInput,
  type PostgresLeaseRenewalResult,
} from './leaseRenewal';
import type { ClaimedPostgresJob } from './types';

/** Lease claim, renewal, and cluster-session queries exposed by the PostgreSQL store facade. */
export class PostgresLeaseStore extends PostgresAdmissionStore {
  private readonly expiryWakeTimers = new ExpiryWakeTimers();

  wakeQueue(queue: string): void {
    this.events.wake(queue);
  }

  scheduleQueueWake(queue: string, key: string, ttlMs: number | null): void {
    const expiresAt = ttlMs === null ? null : Date.now() + ttlMs;
    this.expiryWakeTimers.schedule(queue, key, expiresAt, () => this.events.wake(queue));
  }

  cancelQueueWake(key: string): void {
    this.expiryWakeTimers.cancel(key);
  }

  cancelQueueWakes(queue: string): void {
    this.expiryWakeTimers.cancelQueue(queue);
  }

  override async close(): Promise<void> {
    this.expiryWakeTimers.clear();
    await super.close();
  }

  getGroupJobsCount = (queue: string, groupId?: string) =>
    getPostgresGroupJobsCount(this.context, queue, groupId);
  getGroupActiveCount = (queue: string, groupId: string) =>
    getPostgresGroupActiveCount(this.context, queue, groupId);
  setGroupRateLimit = (queue: string, groupId: string, max: number, duration: number) =>
    setPostgresGroupRateLimit(this.context, queue, groupId, max, duration);
  getGroupRateLimit = (queue: string, groupId: string) =>
    getPostgresGroupRateLimit(this.context, queue, groupId);
  getGroupRateLimitTtl = (queue: string, groupId: string, maxJobs?: number) =>
    getPostgresGroupRateLimitTtl(this.context, queue, groupId, maxJobs);
  setGroupConcurrency = (
    queue: string,
    groupId: string,
    concurrency: number,
    ttlMs?: number | null
  ) => setPostgresGroupConcurrency(this.context, queue, groupId, concurrency, ttlMs);
  getGroupConcurrency = (queue: string, groupId: string) =>
    getPostgresGroupConcurrency(this.context, queue, groupId);
  setGroupPaused = (queue: string, groupId: string, paused: boolean) =>
    setPostgresGroupPaused(this.context, queue, groupId, paused);
  getGroupPaused = (queue: string, groupId: string) =>
    getPostgresGroupPaused(this.context, queue, groupId);
  rateLimitGroup = (queue: string, groupId: string, duration: number) =>
    rateLimitPostgresGroup(this.context, queue, groupId, duration);
  getGroups = (queue: string, start?: number, end?: number) =>
    getPostgresGroups(this.context, queue, start, end);
  getGroupsByStatus = (queue: string, status: GroupStatus, start?: number, end?: number) =>
    getPostgresGroupsByStatus(this.context, queue, status, start, end);
  getGroupsCount = (queue: string) => getPostgresGroupsCount(this.context, queue);
  getGroupsCountByStatus = (queue: string) => getPostgresGroupsCountByStatus(this.context, queue);
  getGroupStatus = (queue: string, groupId: string) =>
    getPostgresGroupStatus(this.context, queue, groupId);
  getGroupJobs = (queue: string, groupId: string, start?: number, end?: number) =>
    getPostgresGroupJobs(this.context, queue, groupId, start, end);
  getCountsPerPriorityForGroup = (queue: string, groupId: string, priorities?: readonly number[]) =>
    getPostgresCountsPerPriorityForGroup(this.context, queue, groupId, priorities);
  getGroupMeta = (queue: string, groupId: string) =>
    getPostgresGroupMeta(this.context, queue, groupId);
  deleteGroup = (queue: string, groupId: string) =>
    deletePostgresGroup(this.context, queue, groupId);
  deleteGroups = (queue: string) => deletePostgresGroups(this.context, queue);
  removeOrphanedJobs = (queue: string, count?: number, limit?: number) =>
    removePostgresOrphanedJobs(this.context, queue, count, limit);
  repairMaxedGroup = (queue: string, groupId: string, concurrency?: number) =>
    repairPostgresMaxedGroup(this.context, queue, groupId, concurrency);
  repairStalledKey = (queue: string) => repairPostgresStalledKey(this.context, queue);

  async claim(
    queue: string,
    count: number,
    owner = this.config.brokerId,
    leaseDurationMs = this.config.leaseDurationMs,
    groupOptions?: GroupPullOptions,
    pullFilter?: PullFilterOptions,
    processedBy?: string,
    onWakeDelay?: (delayMs: number) => void
  ): Promise<ClaimedPostgresJob[]> {
    assertGroupPullOptions(groupOptions);
    assertPullFilterOptions(pullFilter);
    await this.initialize();
    return await claimPostgresJobs(this.context, {
      queue,
      count,
      owner,
      leaseDurationMs,
      groupOptions,
      pullFilter,
      processedBy,
      onWakeDelay,
    });
  }

  async listClusterBrokers(): Promise<PostgresClusterStatus> {
    await this.initialize();
    return await listPostgresClusterBrokers(this.context);
  }
  async renew(id: JobId, token: string, durationMs: number): Promise<number | null> {
    await this.initialize();
    return await renewPostgresLease(this.context, id, token, durationMs);
  }

  async renewMany(
    inputs: readonly PostgresLeaseRenewalInput[]
  ): Promise<PostgresLeaseRenewalResult[]> {
    await this.initialize();
    return await renewPostgresLeases(this.context, inputs);
  }
}
