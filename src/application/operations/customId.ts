import type { Shard } from '../../domain/queue/shard';
import {
  assertWellFormedJobId,
  type Job,
  type JobId,
  type JobInput,
  type JobLock,
  generateJobId,
  jobId,
} from '../../domain/types/job';
import type { JobLocation } from '../../domain/types/queue';
import type { JobLogEntry } from '../../domain/types/worker';
import type { SqliteStorage } from '../../infrastructure/persistence/sqlite';
import { shardIndex } from '../../shared/hash';
import type { MapLike, SetLike } from '../../shared/lru';
import type { DependencyCompletionTracker } from '../dependencyCompletions';
import type { RemovedResults } from '../removedResults';
import type { RetiredTimeoutGeneration } from '../types/background';
import { clearJobLeaseTracking } from './jobClaim';

export interface CustomIdContext {
  storage: SqliteStorage | null;
  shards: Shard[];
  completedJobs: SetLike<JobId>;
  completedJobsData: MapLike<JobId, Job>;
  depCompletions?: DependencyCompletionTracker;
  maxDependencyCompletions: number;
  timedOutJobs?: MapLike<JobId, RetiredTimeoutGeneration>;
  retiredTimeoutLeaseTokens?: MapLike<string, RetiredTimeoutGeneration>;
  retiredCronLeaseTokens?: MapLike<JobId, string>;
  jobResults: MapLike<JobId, unknown>;
  jobResultQueues: Map<JobId, string>;
  jobLogs: MapLike<JobId, JobLogEntry[]>;
  jobLogQueues: Map<JobId, string>;
  customIdMap: MapLike<string, JobId>;
  jobIndex: Map<JobId, JobLocation>;
  jobLocks?: Map<JobId, JobLock>;
  removedResults?: RemovedResults;
  clearFlowFailures?: (jobId: JobId) => void;
}

export type CustomIdResult =
  | { skip: true; existingJob: Job }
  | { skip: true; existingId: JobId }
  | { skip: false; id: JobId; retirement?: CustomIdRetirement };

export interface CustomIdRetirement {
  readonly completed: boolean;
  readonly dlqQueue?: string;
  readonly dependencyCompletion: boolean;
}

/**
 * Inspect custom-ID idempotency while the caller holds the target shard lock.
 * Terminal retirement is deliberately deferred until persistence commits, so
 * a rejected durable generation cannot destroy the previous one.
 */
export function handleCustomId(
  input: JobInput,
  ctx: CustomIdContext,
  lockedShardIndexes: ReadonlySet<number>,
  exemptConsumers?: ReadonlySet<JobId>
): CustomIdResult {
  if (!input.customId) {
    return { skip: false, id: generateJobId() };
  }

  assertWellFormedJobId(input.customId, 'custom ID');
  const id = jobId(input.customId);
  const existing = ctx.customIdMap.get(input.customId) ?? id;

  if (!ctx.completedJobs.has(existing)) {
    const location = ctx.jobIndex.get(existing);
    if (location?.type === 'queue') {
      if (!lockedShardIndexes.has(location.shardIdx)) {
        throw new Error('Live custom ID shard must be locked before lookup');
      }
      const existingShard = ctx.shards[location.shardIdx];
      const existingJob =
        existingShard.getQueue(location.queueName).find(existing) ??
        existingShard.waitingChildren.get(existing);
      if (existingJob) {
        return { skip: true, existingJob };
      }
      if (existingShard.waitingDeps.has(existing)) {
        return { skip: true, existingId: existing };
      }
    } else if (location?.type === 'processing') {
      return { skip: true, existingId: existing };
    }
  }

  const buffered = ctx.storage?.getBufferedJob(id);
  const completed =
    ctx.completedJobs.has(id) ||
    Boolean(ctx.storage?.getCompletedJob(id)) ||
    Boolean(buffered && buffered.completedAt !== null);

  const terminalLocation = ctx.jobIndex.get(id);
  let dlqQueue: string | undefined;
  if (terminalLocation?.type === 'dlq') {
    const terminalShardIdx = shardIndex(terminalLocation.queueName);
    if (!lockedShardIndexes.has(terminalShardIdx)) {
      throw new Error('Terminal custom ID shard must be locked before reuse');
    }
    dlqQueue = terminalLocation.queueName;
  }

  const dependencyCompletion = ctx.depCompletions?.has(id) ?? false;
  if (completed || dependencyCompletion) {
    const hasUnresolvedConsumers = ctx.shards.some((shard) => {
      const waiters = shard.getJobsWaitingFor(id);
      if (!waiters || waiters.size === 0) return false;
      if (!exemptConsumers || exemptConsumers.size === 0) return true;
      for (const waiterId of waiters) {
        if (!exemptConsumers.has(waiterId)) return true;
      }
      return false;
    });
    if (hasUnresolvedConsumers) {
      throw new Error(`Custom ID ${String(id)} still has unresolved dependency consumers`);
    }
  }

  const retirement =
    completed || dlqQueue || dependencyCompletion
      ? { completed, dlqQueue, dependencyCompletion }
      : undefined;
  return { skip: false, id, retirement };
}

/** Publish custom-ID ownership after the matching storage admission succeeds. */
export function commitCustomIdAdmission(
  input: JobInput,
  decision: Exclude<CustomIdResult, { skip: true }>,
  ctx: CustomIdContext
): void {
  const { id, retirement } = decision;
  if (retirement?.completed) {
    ctx.completedJobs.delete(id);
    ctx.completedJobsData.delete(id);
    ctx.jobIndex.delete(id);
  }
  if (retirement?.dlqQueue) {
    const terminalShard = ctx.shards[shardIndex(retirement.dlqQueue)];
    terminalShard.removeFromDlq(retirement.dlqQueue, id);
    ctx.jobIndex.delete(id);
  }
  if (retirement?.dependencyCompletion) ctx.depCompletions?.delete(id);

  // A deterministic ID is a new generation after admission commits. No
  // generation-scoped result, log, or owner metadata may cross that boundary.
  if (input.customId) {
    ctx.jobResults.delete(id);
    ctx.jobResultQueues.delete(id);
    ctx.jobLogs.delete(id);
    ctx.jobLogQueues.delete(id);
    // Nor the retained result of an earlier generation removed on completion.
    ctx.removedResults?.forget(id);
    ctx.clearFlowFailures?.(id);
  }

  // A recycled deterministic ID starts with no timeout or retired-lease state.
  const timedOutGeneration = ctx.timedOutJobs?.get(id);
  ctx.timedOutJobs?.delete(id);
  if (timedOutGeneration?.token) ctx.retiredTimeoutLeaseTokens?.delete(timedOutGeneration.token);
  ctx.retiredCronLeaseTokens?.delete(id);
  if (ctx.jobLocks) clearJobLeaseTracking(id, ctx.jobLocks);
  if (input.customId) ctx.customIdMap.set(input.customId, id);
}
