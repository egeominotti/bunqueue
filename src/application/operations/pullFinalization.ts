import type { Job, JobId } from '../../domain/types/job';
import type { EventType, JobEvent } from '../../domain/types/queue';
import { processingShardIndex } from '../../shared/hash';
import { throughputTracker } from '../throughputTracker';
import type { PullContext } from './pullStateTransition';

const previousProcessedBy = new WeakMap<Job, string | undefined>();

/** Snapshot a job's previous processedBy before a pull overwrites it. */
export function recordPreviousProcessedBy(job: Job): void {
  previousProcessedBy.set(job, job.processedBy);
}

/** Restore a job's pre-claim processedBy when a pull handoff is aborted. */
export function restorePreviousProcessedBy(job: Job): void {
  if (!previousProcessedBy.has(job)) return;
  const prev = previousProcessedBy.get(job);
  if (prev === undefined) delete job.processedBy;
  else job.processedBy = prev;
  previousProcessedBy.delete(job);
}

/** Drop the pre-claim processedBy snapshot once delivery succeeds. */
export function clearPreviousProcessedBy(job: Job): void {
  previousProcessedBy.delete(job);
}

interface PulledEvent extends JobEvent {
  readonly jobId: JobId;
}

function createPulledEvent(job: Job, queue: string, ctx: PullContext): PulledEvent | null {
  const loc = ctx.jobIndex.get(job.id);
  const procIdx = loc?.type === 'processing' ? loc.shardIdx : processingShardIndex(job.id);
  if (!ctx.processingShards[procIdx].has(job.id)) return null;
  return {
    eventType: 'pulled' as EventType,
    queue,
    jobId: job.id,
    timestamp: Date.now(),
  };
}

function needsOptionsUpdate(job: Job): boolean {
  return (
    job.attemptsStarted !== undefined ||
    job.processedBy !== undefined ||
    previousProcessedBy.get(job) !== undefined
  );
}

function persistActive(job: Job, fallbackStartedAt: number, ctx: PullContext): void {
  try {
    ctx.storage?.markActive(
      job.id,
      job.startedAt ?? fallbackStartedAt,
      job.timeline,
      job,
      needsOptionsUpdate(job)
    );
  } catch {
    // Non-fatal: the in-memory processing map remains authoritative.
  }
}

function persistActiveBatch(
  jobs: readonly Job[],
  events: readonly PulledEvent[],
  ctx: PullContext
): void {
  const storage = ctx.storage;
  if (!storage || jobs.length === 0) return;
  try {
    storage.markActiveBatch(
      jobs.map((job, index) => ({
        jobId: job.id,
        startedAt: job.startedAt ?? events[index].timestamp,
        timeline: job.timeline,
        job,
        updateOptions: needsOptionsUpdate(job),
      }))
    );
  } catch {
    for (let index = 0; index < jobs.length; index++) {
      persistActive(jobs[index], events[index].timestamp, ctx);
    }
  }
}

/** Persist and publish a single processing handoff. */
export function finalizeProcessing(job: Job, queue: string, ctx: PullContext): boolean {
  const event = createPulledEvent(job, queue, ctx);
  if (!event) {
    clearPreviousProcessedBy(job);
    return false;
  }
  persistActive(job, event.timestamp, ctx);
  ctx.totalPulled.value++;
  throughputTracker.pullRate.increment();
  ctx.broadcast(event);
  clearPreviousProcessedBy(job);
  return true;
}

/** Persist and publish all processing handoffs with one durable state transaction. */
export function finalizeProcessingBatch(jobs: Job[], queue: string, ctx: PullContext): Job[] {
  const delivered: Job[] = [];
  const events: PulledEvent[] = [];
  for (const job of jobs) {
    const event = createPulledEvent(job, queue, ctx);
    if (!event) continue;
    delivered.push(job);
    events.push(event);
  }
  persistActiveBatch(delivered, events, ctx);
  ctx.totalPulled.value += BigInt(delivered.length);
  throughputTracker.pullRate.increment(delivered.length);
  if (ctx.broadcastBatch) ctx.broadcastBatch(events);
  else for (const event of events) ctx.broadcast(event);
  for (const job of jobs) clearPreviousProcessedBy(job);
  return delivered;
}
