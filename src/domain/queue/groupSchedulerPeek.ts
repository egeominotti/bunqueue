import { type Job, isExpired, isReady } from '../types/job';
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
 * Scan ready ungrouped ("plain") jobs in a grouped queue when `minWaitMs > 0`
 * without demoting ready-but-young jobs into `state.delayed`.
 */
export function peekFilteredPlain(
  state: GroupQueueState,
  now: number,
  minWaitMs: number,
  demote: (state: GroupQueueState, job: Job) => void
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
      } else if (isExpired(job, now) || job.runAt <= cutoff) {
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
