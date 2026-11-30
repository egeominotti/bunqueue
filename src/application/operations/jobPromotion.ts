/** Delayed-job promotion operations shared by embedded and server modes. */

import type { Job, JobId } from '../../domain/types/job';
import { shardIndex } from '../../shared/hash';
import { withWriteLock } from '../../shared/lock';
import type { JobManagementContext } from './jobManagement';

function compareOldestFirst(a: Job, b: Job): number {
  if (a.createdAt !== b.createdAt) return a.createdAt - b.createdAt;
  if (a.id === b.id) return 0;
  return a.id < b.id ? -1 : 1;
}

/** Promote one delayed job and persist the transition inside shardLocks before notifying. */
export async function promoteJob(jobId: JobId, ctx: JobManagementContext): Promise<boolean> {
  const location = ctx.jobIndex.get(jobId);
  if (location?.type !== 'queue') return false;

  return withWriteLock(ctx.shardLocks[location.shardIdx], () => {
    const promotedAt = Date.now();
    const shard = ctx.shards[location.shardIdx];
    const queue = shard.getQueue(location.queueName);
    const job = queue.find(jobId);
    if (!job || job.runAt <= promotedAt) return false;

    ctx.storage?.updateRunAt(jobId, promotedAt);
    if (!queue.updateRunAt(jobId, promotedAt)) return false;
    shard.promoteDelayed(jobId);
    shard.notify(location.queueName);
    return true;
  });
}

/** Promote the oldest delayed jobs from the live shard, persisting inside shardLocks. */
export async function promoteJobs(
  queueName: string,
  count: number | undefined,
  ctx: JobManagementContext
): Promise<number> {
  const idx = shardIndex(queueName);
  return withWriteLock(ctx.shardLocks[idx], () => {
    const promotedAt = Date.now();
    const shard = ctx.shards[idx];
    const queue = shard.getQueue(queueName);
    const delayed = queue
      .values()
      .filter((job) => job.runAt > promotedAt)
      .sort(compareOldestFirst);
    const limit = count === undefined ? delayed.length : Math.max(0, Math.floor(count));
    const toPromote = delayed.slice(0, limit).map((job) => job.id);
    if (toPromote.length === 0) return 0;

    ctx.storage?.updateRunAtBatch(toPromote, promotedAt);
    let promotedCount = 0;
    for (const id of toPromote) {
      if (!queue.updateRunAt(id, promotedAt)) continue;
      shard.promoteDelayed(id);
      promotedCount++;
    }
    if (promotedCount > 0) shard.notifyBatch(queueName, promotedCount);
    return promotedCount;
  });
}
