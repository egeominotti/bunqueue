import { dlqJobLocation } from '../../../domain/queue/jobLocation';
import { FailureReason, recordJobFailureAttempt } from '../../../domain/types/dlq';
import {
  canRetry,
  computeRetryRunAt,
  MAX_TIMELINE_ENTRIES,
  normalizeStacktrace,
  resolveEffectiveKeepJobs,
  type JobId,
} from '../../../domain/types/job';
import { EventType } from '../../../domain/types/queue';
import { processingShardIndex, shardIndex } from '../../../shared/hash';
import { withWriteLock } from '../../../shared/lock';
import { applyChildFailurePolicy, flowFailureRecord } from '../../flowChildFailure';
import { throughputTracker } from '../../throughputTracker';
import type { AckContext, FailJobOptions, TerminalFailureInput } from '../../types/ack';
import { assertProcessingLease, clearJobLeaseTracking } from '../jobClaim';
import { shouldPreserveDedupKeyOnRequeue, takeOwnedDedupNextJob } from '../dedupLifecycle';

function moveFailedJobToDlq(input: TerminalFailureInput): void {
  const { job, jobId, error, shard, ctx, flowFailure, reason } = input;
  const entry = shard.addToDlq(job, reason, error ?? null);
  ctx.jobIndex.set(jobId, dlqJobLocation(job.queue));
  ctx.storage?.commitFailedJob(jobId, entry, flowFailure);
  ctx.totalFailed.value++;
  if (ctx.perQueueMetrics) {
    const queueMetrics = ctx.perQueueMetrics.get(job.queue);
    if (queueMetrics) queueMetrics.totalFailed++;
    else ctx.perQueueMetrics.set(job.queue, { totalCompleted: 0n, totalFailed: 1n });
  }
  throughputTracker.failRate.increment();
  if (job.customId && ctx.customIdMap) ctx.customIdMap.delete(job.customId);
  ctx.emitDashboardEvent?.('dlq:added', {
    queue: job.queue,
    jobId: String(jobId),
    reason,
  });
  if (job.parentId) {
    ctx.emitDashboardEvent?.('flow:failed', {
      parentJobId: String(job.parentId),
      failedChildId: String(jobId),
      queue: job.queue,
      error: error ?? 'Max attempts exceeded',
    });
  }
}

export async function failJob(
  jobId: JobId,
  error: string | undefined,
  ctx: AckContext,
  options: FailJobOptions = {}
): Promise<void> {
  const {
    unrecoverable = false,
    stack,
    failureReason,
    removeOnFail,
    retryDelay,
    leaseToken,
    enforceLease = false,
  } = options;
  const processingIndex = processingShardIndex(jobId);
  const job = await withWriteLock(ctx.processingLocks[processingIndex], () => {
    const job = ctx.processingShards[processingIndex].get(jobId);
    if (job) {
      if (enforceLease && ctx.jobLocks) {
        assertProcessingLease(jobId, job, leaseToken, ctx.jobLocks);
      }
      options.onClaim?.(job);
      if (ctx.jobLocks) {
        clearJobLeaseTracking(jobId, ctx.jobLocks);
      }
      ctx.processingShards[processingIndex].delete(jobId);
    }
    return job;
  });

  if (!job) throw new Error(`Job not found or not in processing state: ${jobId}`);

  job.attempts++;
  if (stack) job.stacktrace = normalizeStacktrace(stack, job.stackTraceLimit);
  const failedAt = Date.now();
  if (job.timeline.length < MAX_TIMELINE_ENTRIES) {
    job.timeline.push({ state: 'failed', timestamp: failedAt, error, attempt: job.attempts });
  }

  const index = shardIndex(job.queue);
  let wasRetried = false;
  let dedupNextInput: typeof job.deduplicationNextJob;
  const willRetry = !unrecoverable && canRetry(job);
  const flowFailure = willRetry ? null : flowFailureRecord(job, error);
  if (willRetry) {
    recordJobFailureAttempt(
      job,
      failureReason ?? FailureReason.ExplicitFail,
      error ?? null,
      failedAt
    );
  }

  await withWriteLock(ctx.shardLocks[index], () => {
    const location = ctx.jobIndex.get(jobId);
    if (location?.type !== 'processing' || location.queueName !== job.queue) {
      throw new Error(`Job not found or not in processing state: ${jobId}`);
    }
    const shard = ctx.shards[index];
    const keepUniqueKey = willRetry && shouldPreserveDedupKeyOnRequeue(job, shard);
    if (!willRetry) {
      dedupNextInput = takeOwnedDedupNextJob(job, shard);
    }
    shard.releaseJobResources(job.queue, keepUniqueKey ? null : job.uniqueKey, job.groupId, job.id);

    const failRetention = willRetry
      ? null
      : resolveEffectiveKeepJobs(job.removeOnFail, removeOnFail);
    if (willRetry) {
      const now = Date.now();
      job.runAt = computeRetryRunAt(job, now, retryDelay);
      job.startedAt = null;
      if (job.timeline.length < MAX_TIMELINE_ENTRIES) {
        job.timeline.push({ state: 'waiting', timestamp: now, attempt: job.attempts + 1 });
      }
      shard.getQueue(job.queue).push(job);
      shard.incrementQueued(jobId, job.runAt > now, job.createdAt, job.queue, job.runAt);
      ctx.jobIndex.set(jobId, { type: 'queue', shardIdx: index, queueName: job.queue });
      ctx.storage?.updateForRetry(job);
      wasRetried = true;
    } else if (failRetention?.mode === 'remove-immediately') {
      ctx.jobIndex.delete(jobId);
      ctx.storage?.commitFailedJob(jobId, null, flowFailure);
      ctx.totalFailed.value++;
      if (ctx.perQueueMetrics) {
        const queueMetrics = ctx.perQueueMetrics.get(job.queue);
        if (queueMetrics) queueMetrics.totalFailed++;
        else ctx.perQueueMetrics.set(job.queue, { totalCompleted: 0n, totalFailed: 1n });
      }
      throughputTracker.failRate.increment();
      if (job.customId && ctx.customIdMap) ctx.customIdMap.delete(job.customId);
    } else {
      moveFailedJobToDlq({
        job,
        jobId,
        error,
        shard,
        ctx,
        flowFailure,
        reason: failureReason ?? FailureReason.MaxAttemptsExceeded,
      });
      if (failRetention?.mode === 'prune') {
        shard.pruneDlqRetention(job.queue, failRetention, failedAt);
      }
    }

    shard.notify(job.queue);
  });

  ctx.broadcast({
    eventType: 'failed' as EventType,
    queue: job.queue,
    jobId,
    timestamp: Date.now(),
    error,
    data: job.data,
    terminal: !wasRetried,
    attemptsMade: job.attempts,
  });

  if (wasRetried) {
    ctx.broadcast({
      eventType: EventType.Retried,
      queue: job.queue,
      jobId,
      timestamp: Date.now(),
      prev: 'failed',
    });
  } else {
    ctx.dependencyResults.releaseConsumer(jobId);
    ctx.onJobFailed?.(jobId);
    if (dedupNextInput && ctx.onDedupNextJob) {
      await ctx.onDedupNextJob(job.queue, dedupNextInput);
    }
  }

  if (!wasRetried) await applyChildFailurePolicy(job, error, ctx);
}
