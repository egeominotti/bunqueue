import { isProtectedCronJob } from '../../../domain/types/cron';
import { createDlqEntry, FailureReason, recordJobFailureAttempt } from '../../../domain/types/dlq';
import {
  computeRetryRunAt,
  createJob,
  generateJobId,
  jobId as toJobId,
  type JobId,
} from '../../../domain/types/job';
import { isCorruptDependsOn } from '../../../infrastructure/persistence/sqliteSerializer';
import { shardIndex } from '../../../shared/hash';
import { flowFailureRecord, persistRecoveryDlqMove } from '../../flowChildFailure';
import type { BackgroundContext } from '../../types';
import { quarantineCorruptDependsOn, RECOVERY_BATCH_SIZE } from './shared';

export function restoreGroupPolicies(
  ctx: BackgroundContext,
  groupStates: ReturnType<NonNullable<BackgroundContext['storage']>['loadGroupState']>
): void {
  const now = Date.now();
  for (const state of groupStates) {
    const shard = ctx.shards[shardIndex(state.queue)];
    if (state.rateLimit !== null && state.rateDuration !== null) {
      shard.setGroupRateLimit(state.queue, state.groupId, state.rateLimit, state.rateDuration);
    }
    if (state.concurrencyLimit !== null) {
      if (state.concurrencyExpiresAt === null || state.concurrencyExpiresAt > now) {
        shard.setGroupConcurrency(
          state.queue,
          state.groupId,
          state.concurrencyLimit,
          state.concurrencyExpiresAt
        );
      } else {
        ctx.storage?.removeGroupConcurrency(state.queue, state.groupId);
      }
    }
    if (state.paused) shard.pauseGroup(state.queue, state.groupId);
    if (
      shard.getGroupRateLimit(state.queue, state.groupId) !== null ||
      shard.getGroupConcurrency(state.queue, state.groupId, now) !== null ||
      shard.isGroupPaused(state.queue, state.groupId)
    ) {
      ctx.registerQueueName(state.queue);
    }
  }
}

export function restoreRecoveryPolicies(
  ctx: BackgroundContext,
  queueStates: ReturnType<NonNullable<BackgroundContext['storage']>['loadQueueState']>
): void {
  for (const queueState of queueStates) {
    if (queueState.stallConfig) {
      ctx.shards[shardIndex(queueState.name)].setStallConfig(
        queueState.name,
        queueState.stallConfig
      );
    }
    if (queueState.dlqConfig) {
      ctx.shards[shardIndex(queueState.name)].setDlqConfig(queueState.name, queueState.dlqConfig);
    }
  }
}

export function recoverActiveJobs(
  ctx: BackgroundContext,
  dlqJobIds: Set<JobId>,
  now: number
): void {
  if (!ctx.storage) return;

  while (true) {
    const activeJobs = ctx.storage.loadActiveJobs(RECOVERY_BATCH_SIZE, 0);
    if (activeJobs.length === 0) break;

    for (const job of activeJobs) {
      const shard = ctx.shards[shardIndex(job.queue)];
      const stallConfig = shard.getStallConfig(job.queue);

      if (isProtectedCronJob(job)) {
        ctx.storage.deleteJob(job.id);
        ctx.registerQueueName(job.queue);
        continue;
      }
      if (dlqJobIds.has(job.id)) {
        ctx.storage.deleteJob(job.id);
        ctx.registerQueueName(job.queue);
        continue;
      }
      if (isCorruptDependsOn(job)) {
        quarantineCorruptDependsOn(ctx, job);
        continue;
      }

      job.stallCount = (job.stallCount || 0) + 1;
      job.attempts++;
      job.lastHeartbeat = now;
      const maxStalls = stallConfig.maxStalls ?? 3;
      const attemptsExhausted = job.attempts >= job.maxAttempts;
      const stallsExhausted = maxStalls > 0 && job.stallCount >= maxStalls;

      if (attemptsExhausted || stallsExhausted) {
        const reason = attemptsExhausted
          ? FailureReason.MaxAttemptsExceeded
          : FailureReason.Stalled;
        const error = attemptsExhausted
          ? `Job reached max attempts (${job.maxAttempts}) during startup recovery`
          : `Job stalled ${job.stallCount} times (recovered at startup)`;
        const dedupNextInput = job.deduplicationNextJob;
        delete job.deduplicationNextJob;
        const entry = createDlqEntry(job, reason, error, shard.getDlqConfig(job.queue));
        job.startedAt = null;
        // A flow child's policy record commits with the DLQ move; the flow-failure
        // outbox replay that runs after recovery applies it to the parent.
        persistRecoveryDlqMove(ctx.storage, job.id, entry, flowFailureRecord(job, error));
        if (dedupNextInput) {
          const nextId = dedupNextInput.customId
            ? toJobId(dedupNextInput.customId)
            : generateJobId();
          const successor = createJob(nextId, job.queue, dedupNextInput, now);
          ctx.storage.insertJob(successor, true);
        }
      } else {
        recordJobFailureAttempt(job, FailureReason.Stalled, 'Interrupted during recovery', now);
        job.startedAt = null;
        job.runAt = computeRetryRunAt(job, now);
        ctx.storage.updateForRetry(job);
      }

      ctx.registerQueueName(job.queue);
    }

    if (activeJobs.length < RECOVERY_BATCH_SIZE) break;
  }
}
