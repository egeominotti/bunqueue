import type { IndexedPriorityQueue } from '../../domain/queue/priorityQueue';
import type { Shard } from '../../domain/queue/shard';
import { isExpired, isReady } from '../../domain/types/job';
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

/**
 * Wait until a notification arrives, the next delay/minWaitMs matures, or the pull deadline.
 */
export async function waitForNextCandidate(options: {
  shard: Shard;
  queue: string;
  deadline: number;
  now: number;
  nextRunAt: number | null;
  signal?: AbortSignal;
  pullFilter?: PullFilterOptions;
  sinceEpoch?: number;
}): Promise<void> {
  const { shard, queue, deadline, now, nextRunAt, signal, pullFilter, sinceEpoch } = options;
  const remaining = deadline - now;
  const untilNextRun = nextRunAt === null ? remaining : nextRunAt - now;
  const wait = untilNextRun < remaining ? Math.max(1, untilNextRun) : remaining;
  await shard.waitForJob(queue, wait, signal, hasPullFilter(pullFilter), sinceEpoch);
}
