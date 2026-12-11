import type { Shard } from '../../domain/queue/shard';
import type { Job, JobInput } from '../../domain/types/job';

/** Whether a re-queued / retried / parked job must retain its uniqueKey for keepLastIfActive. */
export function shouldPreserveDedupKeyOnRequeue(job: Job, shard: Shard): boolean {
  if (job.uniqueKey === null) return false;
  if (shard.getUniqueKeyEntry?.(job.queue, job.uniqueKey)?.jobId !== job.id) return false;
  return Boolean(
    job.deduplicationKeepLastIfActive ||
    job.deduplicationNextJob ||
    shard.hasPendingDedupNextJob?.(job.id)
  );
}

/**
 * Extract any owned keepLastIfActive successor input on terminal transition and
 * unconditionally clear in-memory successor tracking to avoid map leaks.
 */
export function takeOwnedDedupNextJob(job: Job, shard: Shard): JobInput | undefined {
  const ownsKey =
    job.uniqueKey !== null && shard.getUniqueKeyEntry?.(job.queue, job.uniqueKey)?.jobId === job.id;
  const next = ownsKey
    ? (shard.takePendingDedupNextJob?.(job.id) ?? job.deduplicationNextJob)
    : undefined;
  shard.clearPendingDedupNextJob?.(job.id);
  delete job.deduplicationNextJob;
  return next;
}
