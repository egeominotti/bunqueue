import { MinHeap } from '../../shared/minHeap';
import type { Job, JobId } from '../types/job';

/** Not yet counted as due; counted as due waiting; counted as due prioritized. */
const PENDING = 0;
const DUE_WAITING = 1;
const DUE_PRIORITIZED = 2;

/** Holds the id only, never the job, so a removed job is not kept alive by the heap. */
interface PendingEntry {
  readonly jobId: JobId;
  readonly runAt: number;
}

const byRunAt = (left: PendingEntry, right: PendingEntry): number => left.runAt - right.runAt;

export interface QueueStateCounts {
  waiting: number;
  prioritized: number;
  delayed: number;
}

/**
 * Incremental waiting/prioritized/delayed counts for one indexed queue, with the same
 * classification as a full scan at time `now`: `runAt > now` is delayed, otherwise
 * `priority > 0` is prioritized and anything else is waiting.
 */
export class PriorityQueueCounters {
  private clock: number;
  private dueWaiting = 0;
  private duePrioritized = 0;
  private readonly pending = new MinHeap<PendingEntry>(byRunAt);
  private readonly dueState = new Map<JobId, number>();
  private highWater = 0;
  /** Live jobs per priority value (every state), for per-priority counts. */
  readonly byPriority = new Map<number, number>();

  constructor(
    private readonly jobs: Map<JobId, Job>,
    now: number
  ) {
    this.clock = now;
    for (const [jobId, job] of jobs) this.add(jobId, job);
  }

  add(jobId: JobId, job: Job): void {
    this.byPriority.set(job.priority, (this.byPriority.get(job.priority) ?? 0) + 1);
    if (!(job.runAt > this.clock)) {
      this.markDue(jobId, job);
      return;
    }
    const now = Date.now();
    if (!(job.runAt > now) && now >= this.clock) {
      this.clock = now;
      this.markDue(jobId, job);
      return;
    }
    this.dueState.set(jobId, PENDING);
    this.pending.push({ jobId, runAt: job.runAt });
    if (this.jobs.size > this.highWater) this.highWater = this.jobs.size;
    if (this.pending.size > 2 * this.highWater + 1024) this.compact();
  }

  remove(job: Job): void {
    const left = (this.byPriority.get(job.priority) ?? 1) - 1;
    if (left > 0) this.byPriority.set(job.priority, left);
    else this.byPriority.delete(job.priority);
    const state = this.dueState.get(job.id);
    if (state === DUE_WAITING) this.dueWaiting--;
    else if (state === DUE_PRIORITIZED) this.duePrioritized--;
    this.dueState.delete(job.id);
  }

  /** Counts at `now`, or null when `now` is before the clock or not a number (rescan). */
  countAt(now: number, size: number): QueueStateCounts | null {
    if (!(now >= this.clock)) return null;
    this.clock = now;
    while (!this.pending.isEmpty) {
      const top = this.pending.peek()!;
      if (top.runAt > now) break;
      this.pending.pop();
      const job = this.jobs.get(top.jobId);
      if (job && this.dueState.get(top.jobId) === PENDING && job.runAt === top.runAt) {
        this.markDue(top.jobId, job);
      }
    }
    const due = this.dueWaiting + this.duePrioritized;
    return { waiting: this.dueWaiting, prioritized: this.duePrioritized, delayed: size - due };
  }

  /** Drop stale runAt entries left by removed or updated jobs. */
  compact(): void {
    this.highWater = this.jobs.size;
    const live: PendingEntry[] = [];
    for (const [jobId, job] of this.jobs) {
      if (this.dueState.get(jobId) === PENDING) live.push({ jobId, runAt: job.runAt });
    }
    this.pending.buildFrom(live);
  }

  private markDue(jobId: JobId, job: Job): void {
    if (job.priority > 0) {
      this.dueState.set(jobId, DUE_PRIORITIZED);
      this.duePrioritized++;
    } else {
      this.dueState.set(jobId, DUE_WAITING);
      this.dueWaiting++;
    }
  }
}

/** Full scan with the same classification, used when the clock moved backwards. */
export function scanQueueStates(jobs: Iterable<Job>, now: number): QueueStateCounts {
  const counts = { waiting: 0, prioritized: 0, delayed: 0 };
  for (const job of jobs) {
    if (job.runAt > now) counts.delayed++;
    else if (job.priority > 0) counts.prioritized++;
    else counts.waiting++;
  }
  return counts;
}
