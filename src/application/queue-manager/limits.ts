import type { Job, JobId } from '../../domain/types/job';
import type { DlqEntry, DlqFilter, DlqStats } from '../../domain/types/dlq';
import { DEFAULT_DLQ_CONFIG } from '../../domain/types/dlq';
import { DEFAULT_STALL_CONFIG } from '../../domain/types/stall';
import { shardIndex, SHARD_COUNT } from '../../shared/hash';
import { activeJobIdsOf } from '../activeJobIds';
import * as dlqOps from '../dlqManager';
import * as queryOps from '../operations/queryOperations';
import { QueueManagerControl } from './control';
import {
  assertGroupId,
  assertPositiveSafeInteger,
  resolveConcurrencyTtlMs,
  type ConcurrencyOptions,
  type GroupRateLimitOverride,
} from '../../domain/types/group';

export class QueueManagerLimits extends QueueManagerControl {
  getGroupJobsCount(queue: string, groupId: string): number | Promise<number> {
    assertGroupId(groupId);
    return this.shards[shardIndex(queue)].getGroupJobsCount(queue, groupId);
  }

  getGroupsJobsCount(queue: string): number | Promise<number> {
    return this.shards[shardIndex(queue)].getGroupsJobsCount(queue);
  }

  getGroupActiveCount(queue: string, groupId: string): number | Promise<number> {
    assertGroupId(groupId);
    return this.shards[shardIndex(queue)].getGroupActiveCount(queue, groupId);
  }

  setGroupRateLimit(
    queue: string,
    groupId: string,
    max: number,
    duration: number
  ): void | Promise<void> {
    assertGroupId(groupId);
    assertPositiveSafeInteger(max, 'max');
    assertPositiveSafeInteger(duration, 'duration');
    const shard = this.shards[shardIndex(queue)];
    this.storage?.saveGroupRateLimit(queue, groupId, max, duration);
    shard.setGroupRateLimit(queue, groupId, max, duration);
    this.registerQueueName(queue);
    shard.notifyBatch(queue, Math.max(1, shard.getGroupJobsCount(queue, groupId)));
  }

  getGroupRateLimit(
    queue: string,
    groupId: string
  ): GroupRateLimitOverride | null | Promise<GroupRateLimitOverride | null> {
    assertGroupId(groupId);
    return this.shards[shardIndex(queue)].getGroupRateLimit(queue, groupId);
  }

  removeGroupRateLimit(queue: string, groupId: string): number | Promise<number> {
    assertGroupId(groupId);
    const shard = this.shards[shardIndex(queue)];
    if (!shard.getGroupRateLimit(queue, groupId)) return 0;
    this.storage?.removeGroupRateLimit(queue, groupId);
    const removed = shard.removeGroupRateLimit(queue, groupId);
    shard.notifyBatch(queue, Math.max(1, shard.getGroupJobsCount(queue, groupId)));
    return removed;
  }

  getGroupRateLimitTtl(queue: string, groupId: string, maxJobs?: number): number | Promise<number> {
    assertGroupId(groupId);
    return this.shards[shardIndex(queue)].getGroupRateLimitTtl(queue, groupId, maxJobs);
  }

  setGroupConcurrency(
    queue: string,
    groupId: string,
    concurrency: number,
    opts?: ConcurrencyOptions
  ): void | Promise<void> {
    assertGroupId(groupId);
    assertPositiveSafeInteger(concurrency, 'concurrency');
    const ttlMs = resolveConcurrencyTtlMs(opts);
    const expiresAt = ttlMs === null ? null : Date.now() + ttlMs;
    const shard = this.shards[shardIndex(queue)];
    this.storage?.saveGroupConcurrency(queue, groupId, concurrency, expiresAt);
    shard.setGroupConcurrency(queue, groupId, concurrency, expiresAt);
    this.registerQueueName(queue);
    shard.notifyBatch(queue, Math.max(1, shard.getGroupJobsCount(queue, groupId)));
  }

  getGroupConcurrency(queue: string, groupId: string): number | null | Promise<number | null> {
    assertGroupId(groupId);
    return this.shards[shardIndex(queue)].getGroupConcurrency(queue, groupId);
  }

  removeGroupConcurrency(queue: string, groupId: string): number | Promise<number> {
    assertGroupId(groupId);
    const shard = this.shards[shardIndex(queue)];
    if (shard.getGroupConcurrency(queue, groupId) === null) return 0;
    this.storage?.removeGroupConcurrency(queue, groupId);
    const removed = shard.removeGroupConcurrency(queue, groupId);
    shard.notifyBatch(queue, Math.max(1, shard.getGroupJobsCount(queue, groupId)));
    return removed;
  }

  pauseGroup(queue: string, groupId: string): boolean | Promise<boolean> {
    return this.setGroupPaused(queue, groupId, true);
  }

  resumeGroup(queue: string, groupId: string): boolean | Promise<boolean> {
    return this.setGroupPaused(queue, groupId, false);
  }

  private setGroupPaused(queue: string, groupId: string, paused: boolean): boolean {
    assertGroupId(groupId);
    const shard = this.shards[shardIndex(queue)];
    const changed = paused ? shard.pauseGroup(queue, groupId) : shard.resumeGroup(queue, groupId);
    if (!changed) return false;
    if (paused) this.registerQueueName(queue);
    this.storage?.saveGroupPaused(queue, groupId, paused);
    if (!paused) shard.notifyBatch(queue, Math.max(1, shard.getGroupJobsCount(queue, groupId)));
    this.emitGroupPauseEvent(queue, groupId, paused);
    return true;
  }

  isGroupPaused(queue: string, groupId: string): boolean | Promise<boolean> {
    assertGroupId(groupId);
    return this.shards[shardIndex(queue)].isGroupPaused(queue, groupId);
  }

  rateLimitGroup(queue: string, groupId: string, duration: number): void | Promise<void> {
    assertGroupId(groupId);
    assertPositiveSafeInteger(duration, 'duration');
    this.shards[shardIndex(queue)].rateLimitGroup(queue, groupId, duration);
    this.registerQueueName(queue);
  }

  getCountsPerPriority(queue: string): Record<number, number> {
    const counts = this.shards[shardIndex(queue)].getCountsPerPriority(queue);
    return Object.fromEntries(counts);
  }

  getJobs(
    queue: string,
    options: { state?: string | string[]; start?: number; end?: number; asc?: boolean } = {}
  ): Job[] {
    const index = shardIndex(queue);
    return queryOps.getJobs(queue, index, options, {
      ...this.contextFactory.getQueryContext(),
      shardCount: SHARD_COUNT,
    });
  }

  getDlq(queue: string, count?: number): Job[] {
    return dlqOps.getDlqJobs(queue, this.contextFactory.getDlqContext(), count);
  }

  getDlqEntries(queue: string, filter?: DlqFilter): DlqEntry[] {
    return dlqOps.getDlqEntries(queue, this.contextFactory.getDlqContext(), filter);
  }

  getDlqCount(queue: string): number {
    return this.shards[shardIndex(queue)].getDlqCount(queue);
  }

  getDlqStats(queue: string): DlqStats {
    return dlqOps.getDlqStats(queue, this.contextFactory.getDlqContext());
  }

  retryDlq(queue: string, jobId?: JobId, limit?: number): number {
    return dlqOps.retryDlqJobs(queue, this.contextFactory.getDlqContext(), jobId, limit);
  }

  retryDlqByFilter(queue: string, filter: DlqFilter): number {
    return dlqOps.retryDlqByFilter(queue, this.contextFactory.getDlqContext(), filter);
  }

  purgeDlq(queue: string): number {
    return dlqOps.purgeDlqJobs(queue, this.contextFactory.getDlqContext());
  }

  /** Remove one terminal DLQ job without re-enqueuing it. */
  removeDlqJob(queue: string, jobId: JobId): boolean {
    return dlqOps.removeDlqJob(queue, jobId, this.contextFactory.getDlqContext());
  }

  retryCompleted(
    queue: string,
    jobId?: JobId,
    options?: { limit?: number; timestamp?: number }
  ): number {
    return dlqOps.retryCompletedJobs(
      queue,
      this.contextFactory.getRetryCompletedContext(),
      jobId,
      options
    );
  }

  setRateLimit(queue: string, limit: number, durationMs?: number, ttlMs?: number): void {
    this.shards[shardIndex(queue)].setRateLimit(queue, limit, durationMs, ttlMs);
    this.registerQueueName(queue);
    this.persistQueueState(queue);
  }

  clearRateLimit(queue: string): void {
    this.shards[shardIndex(queue)].clearRateLimit(queue);
    this.persistQueueState(queue);
  }

  setConcurrency(queue: string, limit: number, opts?: ConcurrencyOptions): void {
    const ttlMs = resolveConcurrencyTtlMs(opts);
    const shard = this.shards[shardIndex(queue)];
    // Jobs already active count toward a new limit (BullMQ global concurrency).
    shard.setConcurrency(
      queue,
      limit,
      () => activeJobIdsOf(queue, this.processingShards, this.jobIndex),
      ttlMs
    );
    this.registerQueueName(queue);
    this.persistQueueState(queue);
    shard.notifyBatch(queue, Math.max(1, shard.queues.get(queue)?.size ?? 0));
  }

  clearConcurrency(queue: string): void {
    const shard = this.shards[shardIndex(queue)];
    shard.clearConcurrency(queue);
    this.persistQueueState(queue);
    shard.notifyBatch(queue, Math.max(1, shard.queues.get(queue)?.size ?? 0));
  }

  protected override persistQueueState(queue: string): void {
    if (!this.storage) return;
    const shard = this.shards[shardIndex(queue)];
    const state = shard.peekState(queue);
    const stallConfig = shard.getStallConfig(queue);
    const dlqConfig = shard.getDlqConfig(queue);
    const hasCustomStallConfig =
      stallConfig.enabled !== DEFAULT_STALL_CONFIG.enabled ||
      stallConfig.stallInterval !== DEFAULT_STALL_CONFIG.stallInterval ||
      stallConfig.maxStalls !== DEFAULT_STALL_CONFIG.maxStalls ||
      stallConfig.gracePeriod !== DEFAULT_STALL_CONFIG.gracePeriod;
    const hasCustomDlqConfig =
      dlqConfig.autoRetry !== DEFAULT_DLQ_CONFIG.autoRetry ||
      dlqConfig.autoRetryInterval !== DEFAULT_DLQ_CONFIG.autoRetryInterval ||
      dlqConfig.maxAutoRetries !== DEFAULT_DLQ_CONFIG.maxAutoRetries ||
      dlqConfig.maxAge !== DEFAULT_DLQ_CONFIG.maxAge ||
      dlqConfig.maxEntries !== DEFAULT_DLQ_CONFIG.maxEntries;
    const paused = state?.paused ?? false;
    const rateLimit = state?.rateLimit ?? null;
    const concurrencyLimit = state?.concurrencyLimit ?? null;
    if (
      !paused &&
      rateLimit === null &&
      concurrencyLimit === null &&
      !hasCustomStallConfig &&
      !hasCustomDlqConfig
    ) {
      this.storage.deleteQueueState(queue);
      return;
    }
    this.storage.saveQueueState(queue, {
      paused,
      rateLimit,
      concurrencyLimit,
      concurrencyExpiresAt: state?.concurrencyExpiresAt ?? null,
      rateLimitDuration: state?.rateLimitDuration ?? null,
      rateLimitExpiresAt: state?.rateLimitExpiresAt ?? null,
      stallConfig,
      dlqConfig,
    });
  }

  getQueueLimits(queue: string): {
    rateLimit: number | null;
    concurrencyLimit: number | null;
  } {
    const shard = this.shards[shardIndex(queue)];
    shard.expireRateLimitIfNeeded(queue);
    shard.expireConcurrencyIfNeeded(queue);
    const state = shard.peekState(queue);
    return {
      rateLimit: state?.rateLimit ?? null,
      concurrencyLimit: state?.concurrencyLimit ?? null,
    };
  }

  getQueueLimitStatus(queue: string, maxJobs?: number) {
    const shard = this.shards[shardIndex(queue)];
    return {
      rateLimit: shard.getRateLimit(queue),
      rateLimitTtl: shard.getRateLimitTtl(queue, maxJobs),
      concurrencyLimit: shard.getConcurrency(queue),
      maxed: shard.isConcurrencyMaxed(queue),
    };
  }
}
