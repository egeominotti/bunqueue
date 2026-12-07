import { MinHeap } from '../../shared/minHeap';
import type { Job, JobId } from '../types/job';

/** Holds the id only, never the job, so a removed job is not kept alive by the heaps. */
interface TimedEntry {
  readonly jobId: JobId;
  readonly at: number;
}

const byAt = (left: TimedEntry, right: TimedEntry): number => left.at - right.at;

function dueAt(job: Job): number {
  const at = job.ttl === null ? job.runAt : Math.min(job.runAt, job.createdAt + job.ttl);
  return Number.isNaN(at) ? Number.NEGATIVE_INFINITY : at;
}

/**
 * Lower bound of when any job of a queue can be ready or expired, plus the earliest runAt.
 */
export class DueTracker {
  private readonly due = new MinHeap<TimedEntry>(byAt);
  private readonly runAt = new MinHeap<TimedEntry>(byAt);
  private highWater = 0;

  add(job: Job, jobs: Map<JobId, Job>): void {
    this.due.push({ jobId: job.id, at: dueAt(job) });
    if (!Number.isNaN(job.runAt)) this.runAt.push({ jobId: job.id, at: job.runAt });
    if (jobs.size > this.highWater) this.highWater = jobs.size;
    if (this.due.size + this.runAt.size > 4 * this.highWater + 2048) this.rebuild(jobs);
  }

  idleRunAt(now: number, jobs: Map<JobId, Job>): number | null | undefined {
    const due = this.liveTop(this.due, jobs, dueAt);
    if (due !== null && !(due.at > now)) return undefined;
    return this.liveTop(this.runAt, jobs, (job) => job.runAt)?.at ?? null;
  }

  rebuild(jobs: Map<JobId, Job>): void {
    this.highWater = jobs.size;
    const due: TimedEntry[] = [];
    const runAt: TimedEntry[] = [];
    for (const [jobId, job] of jobs) {
      due.push({ jobId, at: dueAt(job) });
      if (!Number.isNaN(job.runAt)) runAt.push({ jobId, at: job.runAt });
    }
    this.due.buildFrom(due);
    this.runAt.buildFrom(runAt);
  }

  private liveTop(
    heap: MinHeap<TimedEntry>,
    jobs: Map<JobId, Job>,
    timeOf: (job: Job) => number
  ): TimedEntry | null {
    while (!heap.isEmpty) {
      const top = heap.peek()!;
      const queued = jobs.get(top.jobId);
      if (queued && timeOf(queued) === top.at) return top;
      heap.pop();
    }
    return null;
  }
}
