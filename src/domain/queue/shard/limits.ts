import type { Job, JobId } from '../../types/job';
import type {
  GroupMetaOptions,
  GroupPullOptions,
  GroupRateLimitOverride,
  GroupStatus,
} from '../../types/group';
import type { GroupCandidate, GroupEligibility } from '../groupScheduler';
import type { QueueState } from '../../types/queue';
import { ShardKeys } from './keys';

/** Queue rate, concurrency, and resource ownership operations. */
export class ShardLimits extends ShardKeys {
  hasGroupScheduler(queue: string): boolean {
    return this.groupScheduler.isActive(queue);
  }
  assignGroupFifoOrder(job: Job): void {
    this.groupScheduler.assignFifoOrder(job);
  }
  observeGroupFifoOrder(job: Job): void {
    this.groupScheduler.observeFifoOrder(job);
  }
  peekGroupCandidate(
    queue: string,
    now: number,
    options?: GroupPullOptions,
    minWaitMs = 0,
    tags?: readonly string[]
  ): GroupCandidate {
    return this.groupScheduler.peek(
      queue,
      now,
      (groupId, cost = 1): GroupEligibility =>
        this.groupLimiterManager.status(
          queue,
          groupId,
          options,
          this.getGroupActiveCount(queue, groupId),
          now,
          cost
        ),
      options?.affinity,
      minWaitMs,
      tags,
      options?.batch
    );
  }
  /** Admit job `jobId` into its group; on success the job holds one group slot. */
  acquireGroup(
    queue: string,
    groupId: string,
    jobId: JobId,
    options?: GroupPullOptions,
    now?: number,
    cost = 1
  ): boolean {
    const acquired = this.groupLimiterManager.acquire(
      queue,
      groupId,
      options,
      this.getGroupActiveCount(queue, groupId),
      now,
      cost
    );
    if (acquired) this.activateGroup(queue, groupId, jobId);
    return acquired;
  }
  advanceGroup(queue: string, groupId: string): void {
    this.groupScheduler.advance(queue, groupId);
  }
  getGroupJobsCount(queue: string, groupId: string): number {
    return this.groupScheduler.getGroupJobsCount(queue, groupId);
  }
  getGroupsJobsCount(queue: string): number {
    return this.groupScheduler.getGroupsJobsCount(queue);
  }
  getPendingGroupEntries(queue: string): Array<{ id: string; count: number }> {
    return this.groupScheduler.getPendingGroupEntries(queue);
  }
  getGroupJobs(queue: string, groupId: string, start = 0, end = -1): Job[] {
    return this.groupScheduler.getGroupJobs(queue, groupId, start, end);
  }
  getCountsPerPriorityForGroup(
    queue: string,
    groupId: string,
    priorities?: readonly number[]
  ): Record<string, number> {
    return this.groupScheduler.getCountsPerPriorityForGroup(queue, groupId, priorities);
  }
  classifyGroupStatus(queue: string, groupId: string, now = Date.now()): GroupStatus {
    return this.groupLimiterManager.classifyStatus(
      queue,
      groupId,
      this.getGroupActiveCount(queue, groupId),
      now
    );
  }
  getGroupStatus(queue: string, groupId: string, now = Date.now()): GroupStatus | null {
    const pending = this.groupScheduler.getGroupJobsCount(queue, groupId);
    const active = this.getGroupActiveCount(queue, groupId);
    if (
      pending === 0 &&
      active === 0 &&
      !this.groupLimiterManager.hasAnyState(queue, groupId, now)
    ) {
      return null;
    }
    return this.groupLimiterManager.classifyStatus(queue, groupId, active, now);
  }
  getGroupMeta(queue: string, groupId: string, now = Date.now()): GroupMetaOptions {
    const concurrency = this.groupLimiterManager.getConcurrency(queue, groupId, now);
    const limit = this.groupLimiterManager.getRateLimit(queue, groupId);
    return {
      ...(concurrency !== null ? { concurrency } : {}),
      ...(limit !== null ? { limit } : {}),
    };
  }
  clearGroupState(queue: string, groupId: string): void {
    this.expiryWakeTimers.cancel(`group:${queue}\0${groupId}`);
    this.groupLimiterManager.clearGroup(queue, groupId);
  }
  getTrackedGroupIds(queue: string): string[] {
    return this.groupLimiterManager.getGroupIdsForQueue(queue);
  }
  cleanExpiredGroupWindows(now: number): void {
    this.groupLimiterManager.pruneExpiredWindows(now);
  }
  clearEmptyGroupRuntime(queue: string): void {
    this.groupScheduler.clearQueue(queue);
    this.clearActiveGroups(queue);
  }
  compactSecondaryQueues(staleThreshold = 0.2): void {
    this.groupScheduler.compact(staleThreshold);
  }
  setGroupRateLimit(queue: string, groupId: string, max: number, duration: number): void {
    this.groupLimiterManager.setRateLimit(queue, groupId, max, duration);
  }
  getGroupRateLimit(queue: string, groupId: string): GroupRateLimitOverride | null {
    return this.groupLimiterManager.getRateLimit(queue, groupId);
  }
  removeGroupRateLimit(queue: string, groupId: string): number {
    return this.groupLimiterManager.removeRateLimit(queue, groupId);
  }
  getGroupRateLimitTtl(queue: string, groupId: string, maxJobs?: number): number {
    return this.groupLimiterManager.getRateLimitTtl(queue, groupId, maxJobs);
  }
  setGroupConcurrency(
    queue: string,
    groupId: string,
    concurrency: number,
    expiresAt: number | null = null
  ): void {
    this.groupLimiterManager.setConcurrency(queue, groupId, concurrency, expiresAt);
    this.expiryWakeTimers.schedule(queue, `group:${queue}\0${groupId}`, expiresAt, () => {
      this.groupLimiterManager.expireConcurrencyIfNeeded(queue, groupId);
      const queued = this.groupScheduler.getGroupJobsCount(queue, groupId);
      if (queued > 0) this.waiterManager.notifyBatch(queue, queued);
    });
  }
  getGroupConcurrency(queue: string, groupId: string, now?: number): number | null {
    return this.groupLimiterManager.getConcurrency(queue, groupId, now);
  }
  getGroupConcurrencyExpiresAt(queue: string, groupId: string, now?: number): number | null {
    return this.groupLimiterManager.getConcurrencyExpiresAt(queue, groupId, now);
  }
  removeGroupConcurrency(queue: string, groupId: string, now?: number): number {
    this.expiryWakeTimers.cancel(`group:${queue}\0${groupId}`);
    return this.groupLimiterManager.removeConcurrency(queue, groupId, now);
  }
  pauseGroup(queue: string, groupId: string): boolean {
    return this.groupLimiterManager.pause(queue, groupId);
  }
  resumeGroup(queue: string, groupId: string): boolean {
    return this.groupLimiterManager.resume(queue, groupId);
  }
  isGroupPaused(queue: string, groupId: string): boolean {
    return this.groupLimiterManager.isPaused(queue, groupId);
  }
  rateLimitGroup(queue: string, groupId: string, duration: number): void {
    this.groupLimiterManager.rateLimit(queue, groupId, duration);
  }
  setRateLimit(queue: string, limit: number, durationMs?: number, ttlMs?: number): void {
    this.limiterManager.setRateLimit(queue, limit, durationMs, ttlMs);
  }
  clearRateLimit(queue: string): void {
    this.limiterManager.clearRateLimit(queue);
  }
  expireRateLimitIfNeeded(queue: string): void {
    this.limiterManager.expireRateLimitIfNeeded(queue);
  }
  tryAcquireRateLimit(queue: string, cost = 1, now?: number): boolean {
    return this.limiterManager.tryAcquireRateLimit(queue, cost, now);
  }
  getRateLimitRetryAfter(queue: string, cost = 1, now?: number): number {
    return this.limiterManager.getRateLimitRetryAfter(queue, cost, now);
  }
  getRateLimit(queue: string): { max: number; duration: number } | null {
    return this.limiterManager.getRateLimit(queue);
  }
  getRateLimitTtl(queue: string, maxJobs?: number): number {
    return this.limiterManager.getRateLimitTtl(queue, maxJobs);
  }
  setConcurrency(
    queue: string,
    limit: number,
    activeJobIds?: () => Iterable<JobId>,
    ttlMs?: number | null
  ): void {
    this.limiterManager.setConcurrency(queue, limit, activeJobIds, ttlMs);
    const expiresAt = this.limiterManager.getConcurrencyExpiresAt(queue);
    this.expiryWakeTimers.schedule(queue, `global:${queue}`, expiresAt, () => {
      this.limiterManager.expireConcurrencyIfNeeded(queue);
      const queued = this.queues.get(queue)?.size ?? 0;
      if (queued > 0) this.waiterManager.notifyBatch(queue, queued);
    });
  }
  clearConcurrency(queue: string): void {
    this.expiryWakeTimers.cancel(`global:${queue}`);
    this.limiterManager.clearConcurrency(queue);
  }
  expireConcurrencyIfNeeded(queue: string, now?: number): boolean {
    return this.limiterManager.expireConcurrencyIfNeeded(queue, now);
  }
  tryAcquireConcurrency(queue: string, jobId: JobId, now?: number): boolean {
    return this.limiterManager.tryAcquireConcurrency(queue, jobId, now);
  }
  releaseConcurrency(queue: string, jobId: JobId): void {
    this.limiterManager.releaseConcurrency(queue, jobId);
  }
  getConcurrency(queue: string, now?: number): number | null {
    return this.limiterManager.getConcurrency(queue, now);
  }
  getConcurrencyExpiresAt(queue: string, now?: number): number | null {
    return this.limiterManager.getConcurrencyExpiresAt(queue, now);
  }
  isConcurrencyMaxed(queue: string, now?: number): boolean {
    return this.limiterManager.isConcurrencyMaxed(queue, now);
  }
  get queueState(): Map<string, QueueState> {
    return this.limiterManager.getStateMap();
  }
  clearQueueLimiters(queue: string): void {
    this.expiryWakeTimers.cancelQueue(queue);
    this.limiterManager.deleteQueue(queue);
  }
  /**
   * Release what the job `ownerId` held while active: unique key, group and concurrency
   * slot. Every release is owner-checked, so a duplicate or late call is a no-op.
   */
  releaseJobResources(
    queue: string,
    uniqueKey: string | null,
    groupId: string | null,
    ownerId: JobId
  ): void {
    if (uniqueKey) this.releaseUniqueKeyIfOwned(queue, uniqueKey, ownerId);
    if (groupId) this.releaseGroup(queue, groupId, ownerId);
    this.releaseConcurrency(queue, ownerId);
  }
}
