import type { Job, JobId, JobInput, JobLock, KeepJobsPolicy } from '../../domain/types/job';
import {
  DEFAULT_LOCK_TTL,
  isLeaseFromEarlierGeneration,
  MAX_TIMELINE_ENTRIES,
  resolveEffectiveKeepJobs,
} from '../../domain/types/job';
import { applyCompletedKeepJobs } from '../completedCleanup';
import {
  assertLockDuration,
  normalizeJobInput,
  pullTimeoutArgument,
} from '../../domain/job/options';
import type { AtomicFlowBatchInput, AtomicFlowBatchResult } from '../../domain/types/flow';
import type { GroupPullOptions } from '../../domain/types/group';
import type { PullFilterOptions } from '../../domain/types/pullFilter';
import { normalizeWorkerName } from '../../domain/types/worker';
import { EventType } from '../../domain/types/queue';
import { setDlqRetryState } from '../../domain/types/dlq';
import { withWriteLock } from '../../shared/lock';
import { pushJob, pushJobBatch } from '../operations/push';
import { withPendingQueueAdmissions } from '../operations/pushContext';
import { pushFlowBatch } from '../operations/flowPush';
import { pullJob, pullJobBatch } from '../operations/pull';
import { commitRemovedCompletion } from '../dependencyCompletions';
import * as lockMgr from '../lockManager';
import * as jobClaim from '../operations/jobClaim';
import { throughputTracker } from '../throughputTracker';
import { QueueManagerState } from './state';

export class QueueManagerDelivery extends QueueManagerState {
  async push(queue: string, input: JobInput, _signal?: AbortSignal): Promise<Job> {
    const ctx = this.contextFactory.getPushContext();
    // Every caller (embedded, TCP, HTTP, cron, direct) stores the same normalized options.
    const normalized = normalizeJobInput(input);
    return withPendingQueueAdmissions([queue], ctx, () => pushJob(queue, normalized, ctx));
  }

  async pushBatch(queue: string, inputs: JobInput[], _signal?: AbortSignal): Promise<JobId[]> {
    const ctx = this.contextFactory.getPushContext();
    const normalized = inputs.map(normalizeJobInput);
    return withPendingQueueAdmissions([queue], ctx, () => pushJobBatch(queue, normalized, ctx));
  }

  async pushFlow(
    batch: AtomicFlowBatchInput,
    _signal?: AbortSignal
  ): Promise<AtomicFlowBatchResult> {
    return pushFlowBatch(batch, this.contextFactory.getPushContext());
  }

  protected resolveProcessedBy(owner: string, workerName?: string): string | undefined {
    const explicit = normalizeWorkerName(workerName);
    if (explicit !== undefined) return explicit;
    if (typeof owner !== 'string') return undefined;
    return normalizeWorkerName(this.workerManager?.get(owner)?.name) ?? normalizeWorkerName(owner);
  }

  async pull(
    queue: string,
    timeoutMs = 0,
    signal?: AbortSignal,
    group?: GroupPullOptions,
    pullFilter?: PullFilterOptions,
    workerName?: string
  ): Promise<Job | null> {
    const wait = pullTimeoutArgument(timeoutMs);
    const ctx = this.contextFactory.getPullContext();
    const who = normalizeWorkerName(workerName);
    const job = await pullJob(queue, wait, ctx, signal, group, pullFilter, who);
    if (job) this.scheduleJobTimeout(job);
    return job;
  }

  async pullWithLock(
    queue: string,
    owner: string,
    timeoutMs = 0,
    lockTtl = DEFAULT_LOCK_TTL,
    signal?: AbortSignal,
    group?: GroupPullOptions,
    pullFilter?: PullFilterOptions,
    workerName?: string
  ): Promise<{ job: Job | null; token: string | null }> {
    assertLockDuration(lockTtl, 'lockTtl');
    const who = this.resolveProcessedBy(owner, workerName);
    const job = await this.pull(queue, timeoutMs, signal, group, pullFilter, who);
    if (!job) return { job: null, token: null };
    const token = lockMgr.createLock(job.id, owner, this.contextFactory.getLockContext(), lockTtl);
    return { job, token };
  }

  async pullBatch(
    queue: string,
    count: number,
    timeoutMs = 0,
    signal?: AbortSignal,
    group?: GroupPullOptions,
    pullFilter?: PullFilterOptions,
    workerName?: string
  ): Promise<Job[]> {
    const wait = pullTimeoutArgument(timeoutMs);
    const ctx = this.contextFactory.getPullContext();
    const opts = { signal, group, pullFilter, processedBy: normalizeWorkerName(workerName) };
    const jobs = await pullJobBatch(queue, count, wait, ctx, opts);
    for (const job of jobs) this.scheduleJobTimeout(job);
    return jobs;
  }

  async pullBatchWithLock(
    queue: string,
    count: number,
    owner: string,
    timeoutMs = 0,
    lockTtl = DEFAULT_LOCK_TTL,
    signal?: AbortSignal,
    group?: GroupPullOptions,
    pullFilter?: PullFilterOptions,
    workerName?: string
  ): Promise<{ jobs: Job[]; tokens: string[] }> {
    assertLockDuration(lockTtl, 'lockTtl');
    const who = this.resolveProcessedBy(owner, workerName);
    const jobs = await this.pullBatch(queue, count, timeoutMs, signal, group, pullFilter, who);
    const lockCtx = this.contextFactory.getLockContext();
    const tokens = jobs.map((job) => lockMgr.createLock(job.id, owner, lockCtx, lockTtl) ?? '');
    return { jobs, tokens };
  }

  protected throwIfOwnershipConflict(
    jobId: JobId,
    lockCtx: { jobLocks: Map<JobId, JobLock> }
  ): void {
    const location = this.jobIndex.get(jobId);
    if (location?.type === 'processing' && jobClaim.getTrackedJobLock(jobId, lockCtx.jobLocks)) {
      throw new Error(`Invalid or expired lock token for job ${jobId}`);
    }
  }

  /** Require the exact current lease token whenever a lock record exists. */
  protected assertLeaseToken(
    jobId: JobId,
    token: string | undefined,
    lockCtx: { jobLocks: Map<JobId, JobLock> },
    enforceQueuedStallToken = false
  ): void {
    const lock = jobClaim.getTrackedJobLock(jobId, lockCtx.jobLocks);
    const location = this.jobIndex.get(jobId);
    if (!lock) {
      if (location?.type === 'processing') {
        if (token && jobClaim.isStaleActiveToken(jobId, token, lockCtx.jobLocks)) {
          throw new Error(`Invalid or expired lock token for job ${jobId}`);
        }
        return;
      }
      if (location?.type === 'queue') {
        const stallToken = jobClaim.getStallRetryTokens(lockCtx.jobLocks).get(jobId);
        if (stallToken) {
          if (enforceQueuedStallToken && !token) {
            throw new Error(`Lock token required for job ${jobId}`);
          }
          if (token && token !== stallToken) {
            throw new Error(`Invalid or expired lock token for job ${jobId}`);
          }
          return;
        }
        if (enforceQueuedStallToken && token) {
          throw new Error(`Invalid or expired lock token for job ${jobId}`);
        }
      }
      return;
    }
    if (!token) throw new Error(`Lock token required for job ${jobId}`);
    if (lock.token !== token) throw new Error(`Invalid or expired lock token for job ${jobId}`);

    if (location?.type !== 'processing') return;
    const job = this.processingShards[location.shardIdx].get(jobId);
    if (!job || isLeaseFromEarlierGeneration(job, lock)) {
      throw new Error(`Invalid or expired lock token for job ${jobId}`);
    }
  }

  protected isExpiredButOwned(
    jobId: JobId,
    token: string,
    lockCtx: { jobLocks: Map<JobId, JobLock> }
  ): boolean {
    const location = this.jobIndex.get(jobId);
    if (location?.type !== 'processing') return false;
    const lock = jobClaim.getTrackedJobLock(jobId, lockCtx.jobLocks);
    if (lock?.token !== token) return false;
    const job = this.processingShards[location.shardIdx].get(jobId);
    return !(job && isLeaseFromEarlierGeneration(job, lock));
  }

  protected isStallRetried(jobId: JobId): boolean {
    const location = this.jobIndex.get(jobId);
    if (location?.type !== 'queue') return false;
    const job = this.shards[location.shardIdx].getQueue(location.queueName).find(jobId);
    return job !== null && job.attempts > 0;
  }

  protected isRetiredCronOutcome(jobId: JobId, token: string | undefined): boolean {
    return (
      token !== undefined &&
      !this.jobIndex.has(jobId) &&
      this.retiredCronLeaseTokens.get(jobId) === token
    );
  }

  protected async completeStallRetriedJob(
    jobId: JobId,
    result: unknown,
    removeOnComplete?: KeepJobsPolicy,
    token?: string
  ): Promise<boolean> {
    const location = this.jobIndex.get(jobId);
    if (location?.type !== 'queue') return false;
    const shard = this.shards[location.shardIdx];
    let job: Job | null = null;
    await withWriteLock(this.shardLocks[location.shardIdx], () => {
      const current = this.jobIndex.get(jobId);
      if (current?.type !== 'queue' || current.queueName !== location.queueName) return;
      const candidate = shard.getQueue(location.queueName).find(jobId);
      if (!candidate || candidate.attempts <= 0) return;
      if (!jobClaim.isQueuedRetryTokenAllowed(jobId, token, this.jobLocks)) return;
      job = shard.getQueue(location.queueName).remove(jobId);
      if (job) {
        shard.decrementQueued(jobId);
        shard.removeFromTemporalIndex(jobId);
        jobClaim.clearJobLeaseTracking(jobId, this.jobLocks);
        if (job.uniqueKey) shard.releaseUniqueKeyIfOwned(location.queueName, job.uniqueKey, jobId);
      }
    });
    if (!job) return false;
    const completedJob = job as Job;
    const currentLocation = this.jobIndex.get(jobId);
    if (currentLocation?.type !== 'queue' || currentLocation.queueName !== completedJob.queue) {
      return false;
    }

    const ctx = this.contextFactory.getAckContext();
    if (completedJob.customId && ctx.customIdMap?.get(completedJob.customId) === jobId) {
      ctx.customIdMap.delete(completedJob.customId);
    }
    setDlqRetryState(completedJob, null);
    const now = Date.now();
    const retention = resolveEffectiveKeepJobs(completedJob.removeOnComplete, removeOnComplete);
    if (retention.mode !== 'remove-immediately') {
      completedJob.completedAt = now;
      if (completedJob.timeline.length < MAX_TIMELINE_ENTRIES) {
        completedJob.timeline.push({ state: 'completed', timestamp: now });
      }
      if (result !== undefined) {
        ctx.jobResults.set(jobId, result);
        ctx.jobResultQueues.set(jobId, completedJob.queue);
        ctx.storage?.storeResult(jobId, result);
      }
      ctx.jobIndex.set(jobId, { type: 'completed', queueName: completedJob.queue });
      ctx.completedJobsData.set(jobId, completedJob);
      ctx.storage?.markCompleted(jobId, now, completedJob.timeline);
      ctx.completedJobs.add(jobId);
      if (retention.mode === 'prune') {
        if (applyCompletedKeepJobs(completedJob.queue, retention, now, ctx).includes(jobId)) {
          commitRemovedCompletion(completedJob, ctx, now);
          ctx.removedResults?.record(jobId, completedJob.queue, result);
        }
      }
    } else {
      commitRemovedCompletion(completedJob, ctx, now);
      ctx.removedResults?.record(jobId, completedJob.queue, result);
      ctx.jobIndex.delete(jobId);
    }
    if (result !== undefined) ctx.dependencyResults.retain(jobId, result);
    ctx.dependencyResults.releaseConsumer(jobId);
    ctx.totalCompleted.value++;
    if (ctx.perQueueMetrics) {
      const pq = ctx.perQueueMetrics.get(completedJob.queue);
      if (pq) pq.totalCompleted++;
      else ctx.perQueueMetrics.set(completedJob.queue, { totalCompleted: 1n, totalFailed: 0n });
    }
    throughputTracker.completeRate.increment();
    ctx.broadcast({
      eventType: EventType.Completed,
      queue: location.queueName,
      jobId,
      timestamp: now,
      data: result,
    });
    ctx.onJobCompleted(jobId);
    if (
      completedJob.repeat &&
      ctx.onRepeat &&
      (completedJob.repeat.limit === undefined ||
        completedJob.repeat.count < completedJob.repeat.limit)
    ) {
      ctx.onRepeat(completedJob);
    }
    return true;
  }
}
