import type { IndexedPriorityQueue } from '../../domain/queue/priorityQueue';
import type { Shard } from '../../domain/queue/shard';
import type { GroupPullOptions } from '../../domain/types/group';
import { type Job, isExpired, isReady } from '../../domain/types/job';
import {
  hasPullFilter,
  jobMatchesPullTags,
  type PullFilterOptions,
} from '../../domain/types/pullFilter';

export interface ReadyThresholdResult {
  readonly satisfied: boolean;
  readonly nextRunAt: number | null;
}

/**
 * Check whether a queue has at least `minWaiting` ready non-expired jobs.
 * Early-exits as soon as `minWaiting` ready jobs are counted. When unsatisfied,
 * returns the earliest delayed `runAt` only if maturing delayed jobs can reach
 * `minWaiting`; otherwise `null` (wait for a push notification).
 */
export function checkReadyThreshold(
  queue: IndexedPriorityQueue | undefined,
  now: number,
  minWaiting: number,
  tags?: readonly string[]
): ReadyThresholdResult {
  if (minWaiting <= 0) return { satisfied: true, nextRunAt: null };
  if (!queue || queue.size < minWaiting) return { satisfied: false, nextRunAt: null };

  const requiredTags = tags && tags.length > 0 ? tags : undefined;
  let ready = 0;
  let delayed = 0;
  let earliestDelayed: number | null = null;
  for (const job of queue.valuesIter()) {
    if (isExpired(job, now)) continue;
    if (requiredTags && !jobMatchesPullTags(job, requiredTags)) continue;
    if (isReady(job, now)) {
      ready++;
      if (ready >= minWaiting) return { satisfied: true, nextRunAt: null };
    } else {
      delayed++;
      if (earliestDelayed === null || job.runAt < earliestDelayed) {
        earliestDelayed = job.runAt;
      }
    }
  }
  return {
    satisfied: false,
    nextRunAt: ready + delayed >= minWaiting ? earliestDelayed : null,
  };
}

export function recordWakeAt(scan: { nextRunAt: number | null }, wakeAt: number | null): void {
  if (wakeAt === null) return;
  scan.nextRunAt = scan.nextRunAt === null ? wakeAt : Math.min(scan.nextRunAt, wakeAt);
}

/** Lock remaining `pullBatch` picks to the first claimed job's group (or ungrouped-only). */
export function lockBatchGroupAffinity(
  groupOptions: GroupPullOptions | undefined,
  first: Job
): GroupPullOptions | undefined {
  if (!groupOptions?.batch || groupOptions.affinity !== undefined) return groupOptions;
  return { ...groupOptions, affinity: first.groupId ?? null, batch: undefined };
}

/**
 * Wait until a notification arrives, the next delay/minWaitMs/batch-timeout matures, or deadline.
 */
export async function waitForNextCandidate(options: {
  shard: Shard;
  queue: string;
  deadline: number;
  now: number;
  nextRunAt: number | null;
  signal?: AbortSignal;
  pullFilter?: PullFilterOptions;
  groupOptions?: GroupPullOptions;
  sinceEpoch?: number;
}): Promise<void> {
  const { shard, queue, deadline, now, nextRunAt, signal, pullFilter, groupOptions, sinceEpoch } =
    options;
  const remaining = deadline - now;
  const untilNextRun = nextRunAt === null ? remaining : nextRunAt - now;
  const wait = untilNextRun < remaining ? Math.max(1, untilNextRun) : remaining;
  const deferred =
    hasPullFilter(pullFilter) ||
    Boolean(
      groupOptions?.batch && groupOptions.batch.minSize > 1 && groupOptions.affinity === undefined
    );
  await shard.waitForJob(queue, wait, signal, deferred, sinceEpoch);
}
