import type { GroupBatchPullOptions } from '../types/group';
import { type Job, isExpired, isReady } from '../types/job';
import { jobMatchesPullTags } from '../types/pullFilter';
import type { GroupLane, GroupQueueState } from './groupSchedulerOrder';
import { minWakeAt } from './groupSchedulerPeek';

export interface GroupLaneBatchCheck {
  readonly ready: boolean;
  readonly nextRunAt: number | null;
}

/**
 * Evaluate whether a ready, eligible group lane satisfies broker-side `minSize` or `timeoutMs`
 * without blocking subsequent groups in the round-robin rotation.
 *
 * Precondition: `headJob` is ready, non-expired, passes `reqTags` and `minWaitMs`, and its
 * group passes `eligibility(groupId, weight(headJob))`.
 */
export function evaluateGroupLaneBatch(
  state: GroupQueueState,
  lane: GroupLane,
  headJob: Job,
  now: number,
  batch: GroupBatchPullOptions,
  minWaitMs: number,
  reqTags?: readonly string[]
): GroupLaneBatchCheck {
  if (batch.minSize <= 1) return { ready: true, nextRunAt: null };
  if (batch.timeoutMs > 0 && now - headJob.runAt >= batch.timeoutMs) {
    return { ready: true, nextRunAt: null };
  }

  if (!reqTags && minWaitMs <= 0) {
    return evaluateUnfilteredLaneBatch(state, lane, headJob, now, batch);
  }
  return evaluateFilteredLaneBatch(state, lane, headJob, now, batch, minWaitMs, reqTags);
}

function evaluateUnfilteredLaneBatch(
  state: GroupQueueState,
  lane: GroupLane,
  headJob: Job,
  now: number,
  batch: GroupBatchPullOptions
): GroupLaneBatchCheck {
  if (batch.timeoutMs === 0 && lane.jobs.size < batch.minSize) {
    return { ready: false, nextRunAt: null };
  }

  let eligibleCount = 0;
  let oldestRunAt = headJob.runAt;
  for (const raw of lane.jobs.valuesIter()) {
    const job = state.jobs.get(raw.id) ?? raw;
    if (!isReady(job, now) || isExpired(job, now)) continue;
    eligibleCount++;
    if (job.runAt < oldestRunAt) oldestRunAt = job.runAt;
    if (
      eligibleCount >= batch.minSize ||
      (batch.timeoutMs > 0 && now - oldestRunAt >= batch.timeoutMs)
    ) {
      return { ready: true, nextRunAt: null };
    }
  }
  return {
    ready: false,
    nextRunAt: batch.timeoutMs > 0 ? oldestRunAt + batch.timeoutMs : null,
  };
}

function evaluateFilteredLaneBatch(
  state: GroupQueueState,
  lane: GroupLane,
  headJob: Job,
  now: number,
  batch: GroupBatchPullOptions,
  minWaitMs: number,
  reqTags?: readonly string[]
): GroupLaneBatchCheck {
  const cutoff = minWaitMs > 0 ? now - minWaitMs : now;
  const parked: Job[] = [];
  let eligibleCount = 0;
  let oldestRunAt = headJob.runAt;
  let prefixWakeAt: number | null = null;
  try {
    while (eligibleCount < batch.minSize) {
      const popped = lane.jobs.pop();
      if (!popped) break;
      parked.push(popped);
      const job = state.jobs.get(popped.id) ?? popped;
      if (isExpired(job, now)) continue;
      if (!isReady(job, now)) {
        prefixWakeAt = minWakeAt(prefixWakeAt, job.runAt + minWaitMs);
        break;
      }
      if (reqTags && !jobMatchesPullTags(job, reqTags)) break;
      if (minWaitMs > 0 && job.runAt > cutoff) {
        prefixWakeAt = minWakeAt(prefixWakeAt, job.runAt + minWaitMs);
        break;
      }
      eligibleCount++;
      if (job.runAt < oldestRunAt) oldestRunAt = job.runAt;
      if (
        eligibleCount >= batch.minSize ||
        (batch.timeoutMs > 0 && now - oldestRunAt >= batch.timeoutMs)
      ) {
        return { ready: true, nextRunAt: null };
      }
    }
    const timeoutWakeAt = batch.timeoutMs > 0 ? oldestRunAt + batch.timeoutMs : null;
    return { ready: false, nextRunAt: minWakeAt(timeoutWakeAt, prefixWakeAt) };
  } finally {
    for (const job of parked) lane.jobs.push(job);
  }
}
