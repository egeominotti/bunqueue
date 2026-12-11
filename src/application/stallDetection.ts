/**
 * Stall Detection - Job stall detection and recovery
 * Uses two-phase detection (like BullMQ) to prevent false positives
 */

import { isProtectedCronJob } from '../domain/types/cron';
import type { Job } from '../domain/types/job';
import { computeRetryRunAt, MAX_TIMELINE_ENTRIES } from '../domain/types/job';
import { FailureReason, recordJobFailureAttempt } from '../domain/types/dlq';
import { StallAction, getStallAction, incrementStallCount } from '../domain/types/stall';
import { EventType } from '../domain/types/queue';
import type { WebhookEvent } from '../domain/types/webhook';
import { queueLog } from '../shared/logger';
import { shardIndex, processingShardIndex, SHARD_COUNT } from '../shared/hash';
import { withWriteLock } from '../shared/lock';
import { detachClientJob } from './clientOwnership';
import {
  shouldPreserveDedupKeyOnRequeue,
  takeOwnedDedupNextJob,
} from './operations/dedupLifecycle';
import {
  applyRecoveredChildFailurePolicy,
  commitRecoveredTerminalFailure,
  emitFlowChildFailed,
  flowFailureRecord,
} from './flowChildFailure';
import type { BackgroundContext } from './types';

/**
 * Check for stalled jobs and handle them
 * Uses two-phase detection to prevent false positives
 */
export function checkStalledJobs(ctx: BackgroundContext): Promise<void> {
  const now = Date.now();
  const confirmedStalled: Array<{ job: Job; action: StallAction }> = [];

  // Phase 1: Check jobs that were candidates from previous cycle
  for (const jobId of ctx.stalledCandidates) {
    const procIdx = processingShardIndex(jobId);
    const job = ctx.processingShards[procIdx].get(jobId);

    if (!job) {
      ctx.stalledCandidates.delete(jobId);
      continue;
    }

    const stallConfig = ctx.shards[shardIndex(job.queue)].getStallConfig(job.queue);
    if (!stallConfig.enabled) {
      ctx.stalledCandidates.delete(jobId);
      continue;
    }

    const action = getStallAction(job, stallConfig, now);
    if (action !== StallAction.Keep) {
      confirmedStalled.push({ job, action });
    }

    ctx.stalledCandidates.delete(jobId);
  }

  // Phase 2: Mark current processing jobs as candidates for NEXT check
  for (let i = 0; i < SHARD_COUNT; i++) {
    const procShard = ctx.processingShards[i];

    for (const [jobId, job] of procShard) {
      const stallConfig = ctx.shards[shardIndex(job.queue)].getStallConfig(job.queue);
      if (!stallConfig.enabled) continue;

      const action = getStallAction(job, stallConfig, now);
      if (action !== StallAction.Keep) {
        ctx.stalledCandidates.add(jobId);
      }
    }
  }

  // Process confirmed stalled jobs. The confirmation is re-checked under the
  // stall-path locks: a heartbeat, progress update or new delivery of the same
  // job object can land while the handler waits for them.
  const stillStalled: StallRecheck = (job, lockedNow) => {
    const config = ctx.shards[shardIndex(job.queue)].getStallConfig(job.queue);
    return config.enabled && getStallAction(job, config, lockedNow) !== StallAction.Keep;
  };
  const pending: Promise<void>[] = [];
  for (const { job, action } of confirmedStalled) {
    pending.push(
      handleStalledJob(job, action, ctx, stillStalled)
        .then(() => undefined)
        .catch((err: unknown) => {
          queueLog.error('Failed to handle stalled job', {
            jobId: String(job.id),
            error: String(err),
          });
        })
    );
  }
  return pending.length === 0 ? Promise.resolve() : Promise.all(pending).then(() => undefined);
}

/**
 * Caller-specific condition evaluated with both write locks held, right after
 * the stall path confirms the same job object is still in processing. Returning
 * false leaves the job untouched, so a caller can re-verify its own trigger
 * (for example cleanup's orphan liveness rule) atomically with the transition.
 */
export type StallRecheck = (job: Job, now: number) => boolean;

/**
 * Recover a stalled job: retry it with the attempt counted and backoff applied,
 * or move it to the DLQ once attempts are exhausted or `action` says so.
 * Takes `shardLocks[idx]` then `processingLocks[procIdx]` (lock hierarchy).
 * @returns true when this call performed the transition.
 */
export async function handleStalledJob(
  job: Job,
  action: StallAction,
  ctx: BackgroundContext,
  recheck?: StallRecheck
): Promise<boolean> {
  const idx = shardIndex(job.queue);
  const procIdx = processingShardIndex(job.id);

  // Lock order: shardLocks BEFORE processingLocks (per lock hierarchy in CLAUDE.md)
  // Broadcast events AFTER verifying job is still stalled to avoid false positives
  let handled = false;
  let handledAction = action;
  let flowChildError: string | null = null;
  let dedupNextInput: Job['deduplicationNextJob'];

  await withWriteLock(ctx.shardLocks[idx], async () => {
    await withWriteLock(ctx.processingLocks[procIdx], () => {
      // Verify the same job is still in processing (it might have been handled
      // already, or its id reused by a different job object).
      if (ctx.processingShards[procIdx].get(job.id) !== job) {
        return; // Job already completed, don't broadcast stalled event
      }
      if (recheck && !recheck(job, Date.now())) return;

      const shard = ctx.shards[idx];
      const attemptsExhausted = job.attempts + 1 >= job.maxAttempts;

      if (action === StallAction.MoveToDlq || attemptsExhausted) {
        handledAction = StallAction.MoveToDlq;
        dedupNextInput = takeOwnedDedupNextJob(job, shard);
        flowChildError = moveStalliedJobToDlq(job, ctx, shard, procIdx, attemptsExhausted);
      } else {
        retryStalliedJob(job, ctx, shard, procIdx, idx);
      }
      // The silent connection no longer owns this job: its disconnect must not
      // release the job's next delivery.
      detachClientJob(job.id, ctx);

      handled = true;
    });
  });

  // Broadcast events AFTER confirming job is actually stalled and handled
  if (handled) {
    ctx.dashboardEmit?.('job:stalled', {
      jobId: String(job.id),
      queue: job.queue,
      stallCount: job.stallCount,
      action: handledAction,
    });
    ctx.eventsManager.broadcast({
      eventType: EventType.Stalled,
      queue: job.queue,
      jobId: job.id,
      timestamp: Date.now(),
      data: { stallCount: job.stallCount, action: handledAction },
    });
    void ctx.webhookManager.trigger('stalled' as WebhookEvent, String(job.id), job.queue, {
      data: { stallCount: job.stallCount, action: handledAction },
    });
  }
  // The flow policy takes the parent's shard lock, so it runs after both are released.
  if (flowChildError !== null) await applyRecoveredChildFailurePolicy(job, flowChildError, ctx);
  if (dedupNextInput && ctx.onDedupNextJob) await ctx.onDedupNextJob(job.queue, dedupNextInput);
  return handled;
}

/**
 * Move stalled job to DLQ.
 * @returns the DLQ error of a flow child whose failure policy must still be applied.
 */
function moveStalliedJobToDlq(
  job: Job,
  ctx: BackgroundContext,
  shard: BackgroundContext['shards'][number],
  procIdx: number,
  attemptsExhausted: boolean
): string | null {
  ctx.processingShards[procIdx].delete(job.id);
  ctx.timeoutScheduler.cancel(job.id);
  shard.releaseJobResources(job.queue, job.uniqueKey, job.groupId, job.id);

  // Discard cron jobs with preventOverlap instead of sending to DLQ (#73).
  if (isProtectedCronJob(job)) {
    ctx.jobIndex.delete(job.id);
    shard.notify(job.queue);
    ctx.storage?.deleteJob(job.id);
    ctx.dependencyResults?.releaseConsumer(job.id);
    ctx.clearFlowFailures?.(job.id);
    return null;
  }

  const now = Date.now();
  incrementStallCount(job);
  job.attempts++;
  job.startedAt = null;
  job.lastHeartbeat = now;
  const error = attemptsExhausted
    ? `Job stalled at max attempts (${job.maxAttempts})`
    : `Job stalled ${job.stallCount} times`;
  const flowFailure = flowFailureRecord(job, error);
  commitRecoveredTerminalFailure({
    job,
    reason: attemptsExhausted ? FailureReason.MaxAttemptsExceeded : FailureReason.Stalled,
    error,
    flowFailure,
    now,
    shard,
    ctx,
  });
  shard.notify(job.queue);
  ctx.dependencyResults?.releaseConsumer(job.id);
  ctx.clearFlowFailures?.(job.id);
  if (!flowFailure) return null;
  emitFlowChildFailed(ctx.dashboardEmit, job, error);
  return error;
}

/** Retry stalled job */
function retryStalliedJob(
  job: Job,
  ctx: BackgroundContext,
  shard: BackgroundContext['shards'][number],
  procIdx: number,
  idx: number
): void {
  // Discard cron jobs with preventOverlap instead of retrying (#73).
  // The cron scheduler will re-create them at the next scheduled tick.
  if (isProtectedCronJob(job)) {
    ctx.processingShards[procIdx].delete(job.id);
    ctx.timeoutScheduler.cancel(job.id);
    shard.releaseJobResources(job.queue, job.uniqueKey, job.groupId, job.id);
    ctx.jobIndex.delete(job.id);
    shard.notify(job.queue);
    ctx.storage?.deleteJob(job.id);
    ctx.dependencyResults?.releaseConsumer(job.id);
    ctx.clearFlowFailures?.(job.id);
    return;
  }

  incrementStallCount(job);
  job.attempts++;
  const stallNow = Date.now();
  recordJobFailureAttempt(job, FailureReason.Stalled, 'stalled', stallNow);
  job.startedAt = null;
  job.runAt = computeRetryRunAt(job, stallNow);
  job.lastHeartbeat = stallNow;
  if (job.timeline.length < MAX_TIMELINE_ENTRIES) {
    job.timeline.push({
      state: 'failed',
      timestamp: stallNow,
      error: 'stalled',
      attempt: job.attempts,
    });
    job.timeline.push({ state: 'waiting', timestamp: stallNow, attempt: job.attempts + 1 });
  }

  ctx.processingShards[procIdx].delete(job.id);
  ctx.timeoutScheduler.cancel(job.id);
  const releaseKey = shouldPreserveDedupKeyOnRequeue(job, shard) ? null : job.uniqueKey;
  shard.releaseJobResources(job.queue, releaseKey, job.groupId, job.id);

  shard.getQueue(job.queue).push(job);
  const isDelayed = job.runAt > Date.now();
  shard.incrementQueued(job.id, isDelayed, job.createdAt, job.queue, job.runAt);
  ctx.jobIndex.set(job.id, { type: 'queue', shardIdx: idx, queueName: job.queue });
  shard.notify(job.queue);
  ctx.storage?.updateForRetry(job);
}
