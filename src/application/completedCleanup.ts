import type { Job, JobId, ResolvedKeepJobs } from '../domain/types/job';
import type { SqliteStorage } from '../infrastructure/persistence/sqlite';
import { compareSqliteBinaryText } from '../shared/serialization';
import type { DependencyResultTracker } from './dependencyResultTracker';

export interface CompletedCleanupContext {
  jobIndex: Map<JobId, { type: string; queueName?: string }>;
  completedJobs: {
    delete(jobId: JobId): boolean;
    [Symbol.iterator]?(): IterableIterator<JobId>;
  };
  completedJobsData: { get(jobId: JobId): Job | undefined; delete(jobId: JobId): boolean };
  jobResults?: { delete(jobId: JobId): boolean };
  jobResultQueues?: {
    get(jobId: JobId): string | undefined;
    delete(jobId: JobId): boolean;
  };
  jobLogs?: { delete(jobId: JobId): boolean };
  jobLogQueues?: {
    get(jobId: JobId): string | undefined;
    delete(jobId: JobId): boolean;
  };
  dependencyResults: DependencyResultTracker;
  clearFlowFailures?: (jobId: JobId) => void;
  storage: SqliteStorage | null;
}

interface MemoryCandidate {
  jobId: JobId;
  queue: string;
  timestamp: number;
}

function collectMemoryCandidates(
  queue: string | null,
  completedBefore: number,
  ctx: CompletedCleanupContext
): { candidates: MemoryCandidate[]; sorted: boolean } {
  const candidates: MemoryCandidate[] = [];
  let sorted = true;
  let prevTs = Number.NEGATIVE_INFINITY;
  let prevId = '';

  const consider = (
    jobId: JobId,
    location: { type: string; queueName?: string } | undefined
  ): void => {
    if (location?.type !== 'completed') return;
    const ownerQueue = location.queueName ?? '';
    if (queue !== null && ownerQueue !== queue) return;
    if (ctx.dependencyResults.hasConsumers(jobId)) return;
    const job = ctx.completedJobsData.get(jobId);
    const timestamp = job?.completedAt ?? job?.createdAt ?? 0;
    if (timestamp > completedBefore) return;
    if (sorted && candidates.length > 0) {
      if (
        timestamp < prevTs ||
        (timestamp === prevTs && compareSqliteBinaryText(jobId, prevId) < 0)
      ) {
        sorted = false;
      }
    }
    prevTs = timestamp;
    prevId = jobId;
    candidates.push({ jobId, queue: ownerQueue, timestamp });
  };

  if (typeof ctx.completedJobs[Symbol.iterator] === 'function') {
    for (const jobId of ctx.completedJobs as Iterable<JobId>) {
      consider(jobId, ctx.jobIndex.get(jobId));
    }
  } else {
    for (const [jobId, location] of ctx.jobIndex) {
      consider(jobId, location);
    }
  }
  return { candidates, sorted };
}

function sortMemoryCandidates(candidates: MemoryCandidate[]): void {
  candidates.sort(
    (left, right) =>
      left.timestamp - right.timestamp || compareSqliteBinaryText(left.jobId, right.jobId)
  );
}

function takeRemovals(
  candidates: MemoryCandidate[],
  count: number
): Array<{ jobId: JobId; queue: string }> {
  const result = new Array<{ jobId: JobId; queue: string }>(count);
  for (let i = 0; i < count; i++) {
    result[i] = { jobId: candidates[i].jobId, queue: candidates[i].queue };
  }
  return result;
}

function memoryCandidates(
  queue: string | null,
  completedBefore: number,
  limit: number,
  ctx: CompletedCleanupContext
): Array<{ jobId: JobId; queue: string }> {
  const { candidates, sorted } = collectMemoryCandidates(queue, completedBefore, ctx);
  if (!sorted) sortMemoryCandidates(candidates);
  return takeRemovals(candidates, Math.min(candidates.length, limit));
}

/** Delete completed rows first, then converge every bounded in-memory projection. */
export function cleanCompletedJobs(
  queue: string | null,
  completedBefore: number,
  limit: number,
  ctx: CompletedCleanupContext
): JobId[] {
  const normalizedLimit = Number.isFinite(limit) ? Math.max(0, Math.trunc(limit)) : 0;
  if (normalizedLimit === 0 || !Number.isFinite(completedBefore)) return [];
  const removals = ctx.storage
    ? ctx.storage.cleanCompletedJobs(queue, completedBefore, normalizedLimit, (jobId) =>
        ctx.dependencyResults.hasConsumers(jobId)
      )
    : memoryCandidates(queue, completedBefore, normalizedLimit, ctx);

  for (const { jobId, queue: ownerQueue } of removals) {
    releaseCompletedProjections(jobId, ownerQueue, ctx);
  }
  return removals.map(({ jobId }) => jobId);
}

/** Trim oldest unprotected completed jobs in `queue` beyond `maxCount` (SQLite or Memory). */
export function cleanExcessCompletedJobs(
  queue: string,
  maxCount: number,
  ctx: CompletedCleanupContext
): JobId[] {
  const keep = Number.isSafeInteger(maxCount) ? Math.max(0, maxCount) : 0;
  let removals: Array<{ jobId: JobId; queue: string }>;
  if (ctx.storage) {
    removals = ctx.storage.cleanExcessCompletedJobs(queue, keep, (jobId) =>
      ctx.dependencyResults.hasConsumers(jobId)
    );
  } else {
    const { candidates, sorted } = collectMemoryCandidates(queue, Number.MAX_SAFE_INTEGER, ctx);
    const excess = candidates.length - keep;
    if (excess <= 0) {
      removals = [];
    } else {
      if (!sorted) sortMemoryCandidates(candidates);
      removals = takeRemovals(candidates, excess);
    }
  }
  for (const { jobId, queue: ownerQueue } of removals) {
    releaseCompletedProjections(jobId, ownerQueue, ctx);
  }
  return removals.map(({ jobId }) => jobId);
}

/** Apply BullMQ `KeepJobs` age/count/limit retention for completed jobs in `queue`. */
export function applyCompletedKeepJobs(
  queue: string,
  retention: ResolvedKeepJobs,
  now: number,
  ctx: CompletedCleanupContext
): JobId[] {
  if (retention.mode !== 'prune') return [];
  const removed: JobId[] = [];
  if (retention.ageSeconds !== undefined) {
    const cutoff = now - Math.round(retention.ageSeconds * 1000);
    removed.push(...cleanCompletedJobs(queue, cutoff, retention.limit, ctx));
  }
  if (retention.count !== undefined) {
    removed.push(...cleanExcessCompletedJobs(queue, retention.count, ctx));
  }
  return removed;
}

/**
 * Drop the in-memory projections of a completed generation of `ownerQueue` whose rows
 * are already gone. Each projection is dropped only when that generation owns it, so a
 * newer generation reusing the same custom ID is never touched.
 */
export function releaseCompletedProjections(
  jobId: JobId,
  ownerQueue: string,
  ctx: Omit<CompletedCleanupContext, 'storage'>
): void {
  const location = ctx.jobIndex.get(jobId);
  const ownsCurrentCompletion = location?.type === 'completed' && location.queueName === ownerQueue;
  const hasNoCurrentGeneration = location === undefined;
  const resultOwner = ctx.jobResultQueues?.get(jobId);
  if (resultOwner === ownerQueue || (resultOwner === undefined && ownsCurrentCompletion)) {
    ctx.jobResults?.delete(jobId);
    ctx.jobResultQueues?.delete(jobId);
  }
  const logOwner = ctx.jobLogQueues?.get(jobId);
  if (logOwner === ownerQueue || (logOwner === undefined && ownsCurrentCompletion)) {
    ctx.jobLogs?.delete(jobId);
    ctx.jobLogQueues?.delete(jobId);
  }
  if (!hasNoCurrentGeneration && !ownsCurrentCompletion) return;
  ctx.completedJobs.delete(jobId);
  ctx.completedJobsData.delete(jobId);
  ctx.jobIndex.delete(jobId);
  ctx.dependencyResults.releaseConsumer(jobId);
  ctx.clearFlowFailures?.(jobId);
}
