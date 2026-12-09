import { type Job, isExpired, isReady } from '../types/job';
import { jobMatchesPullTags } from '../types/pullFilter';
import type { GroupCandidate, GroupQueueState } from './groupSchedulerOrder';

export function minWakeAt(current: number | null, candidate: number | null): number | null {
  if (candidate === null) return current;
  return current === null ? candidate : Math.min(current, candidate);
}

/** Earliest eligibility time for the head delayed job in a grouped queue. */
export function delayedWakeAt(state: GroupQueueState, minWaitMs: number): number | null {
  const head = state.delayed.peek();
  if (!head) return null;
  if (minWaitMs <= 0) return head.runAt;
  const full = state.jobs.get(head.id);
  return full && full.ttl !== null ? head.runAt : head.runAt + minWaitMs;
}

/**
 * Scan ready ungrouped ("plain") jobs in a grouped queue, using the fast heap head
 * path when neither `minWaitMs` nor `tags` is active and parking non-matching or
 * too-young jobs otherwise without demoting them into `state.delayed`.
 */
export function peekPlainCandidate(
  state: GroupQueueState,
  now: number,
  minWaitMs: number,
  demote: (state: GroupQueueState, job: Job) => void,
  tags?: readonly string[]
): GroupCandidate {
  if (minWaitMs <= 0 && !tags) {
    let plain = state.plain.peek();
    while (plain) {
      const job = state.jobs.get(plain.id) ?? plain;
      if (isReady(job, now) || isExpired(job, now)) return { job, nextRunAt: null };
      demote(state, job);
      plain = state.plain.peek();
    }
    return { job: null, nextRunAt: null };
  }
  return peekFilteredPlain(state, now, minWaitMs, demote, tags);
}

/**
 * Scan ready ungrouped ("plain") jobs in a grouped queue when `minWaitMs > 0` or `tags`
 * is active without demoting ready-but-ineligible jobs into `state.delayed`.
 */
export function peekFilteredPlain(
  state: GroupQueueState,
  now: number,
  minWaitMs: number,
  demote: (state: GroupQueueState, job: Job) => void,
  tags?: readonly string[]
): GroupCandidate {
  const cutoff = now - minWaitMs;
  const parked: Job[] = [];
  let nextRunAt: number | null = null;
  try {
    let plain = state.plain.peek();
    while (plain) {
      const job = state.jobs.get(plain.id) ?? plain;
      if (!isReady(job, now) && !isExpired(job, now)) {
        demote(state, job);
      } else if (isExpired(job, now)) {
        return { job, nextRunAt: null };
      } else if (tags && !jobMatchesPullTags(job, tags)) {
        const popped = state.plain.pop();
        if (popped) parked.push(popped);
      } else if (minWaitMs <= 0 || job.runAt <= cutoff) {
        return { job, nextRunAt: null };
      } else {
        const popped = state.plain.pop();
        if (popped) parked.push(popped);
        nextRunAt = minWakeAt(nextRunAt, job.runAt + minWaitMs);
      }
      plain = state.plain.peek();
    }
    return { job: null, nextRunAt };
  } finally {
    for (const job of parked) state.plain.push(job);
  }
}
