import type { Job, JobId } from '../../../domain/types/job';
import type { Shard } from '../../../domain/queue/shard';
import type { AckContext, CompletionOptions } from '../../types/ack';
import {
  extractJobsChecked,
  finalizeBatchAck,
  groupByQueueShard,
  groupForLeaseCheck,
  groupItemsForLeaseCheck,
  releaseResources,
  type BatchLeaseConflict,
} from '../ackHelpers';
import { ackJob } from './completion';

function notifyReleasedQueues(shard: Shard, jobs: Job[]): void {
  const releasedByQueue = new Map<string, number>();
  for (const job of jobs) {
    releasedByQueue.set(job.queue, (releasedByQueue.get(job.queue) ?? 0) + 1);
  }
  for (const [queue, count] of releasedByQueue) shard.notifyBatch(queue, count);
}

function alignApplied(jobIds: JobId[], appliedIds: JobId[]): boolean[] {
  const counts = new Map<JobId, number>();
  for (const id of appliedIds) counts.set(id, (counts.get(id) ?? 0) + 1);
  return jobIds.map((id) => {
    const remaining = counts.get(id) ?? 0;
    if (remaining === 0) return false;
    counts.set(id, remaining - 1);
    return true;
  });
}

function retainOwnedProcessing<T extends { id: JobId; job: Job }>(jobs: T[], ctx: AckContext): T[] {
  return jobs.filter(({ id, job }) => {
    const location = ctx.jobIndex.get(id);
    return location?.type === 'processing' && location.queueName === job.queue;
  });
}

function throwFirstUnretiredConflict(
  conflicts: readonly BatchLeaseConflict[],
  isRetired?: (id: JobId, token: string | undefined) => boolean
): void {
  for (const conflict of conflicts) {
    if (!isRetired?.(conflict.id, conflict.token)) throw conflict.error;
  }
}

export async function ackJobBatch(
  jobIds: JobId[],
  ctx: AckContext,
  leaseTokens?: Array<string | undefined>,
  isRetired?: (id: JobId, token: string | undefined) => boolean
): Promise<boolean[]> {
  if (jobIds.length === 0) return [];
  if (jobIds.length <= 4) {
    const results = await Promise.all(
      jobIds.map(async (id, index) => {
        const token = leaseTokens?.[index];
        try {
          return await ackJob(id, undefined, ctx, { leaseToken: token });
        } catch (caught) {
          if (isRetired?.(id, token)) return false;
          throw caught;
        }
      })
    );
    return results;
  }

  const batchContext = {
    processingShards: ctx.processingShards,
    processingLocks: ctx.processingLocks,
    shards: ctx.shards,
    shardLocks: ctx.shardLocks,
    jobLocks: ctx.jobLocks,
    jobIndex: ctx.jobIndex,
  };
  const byProcessingShard = groupForLeaseCheck(jobIds, leaseTokens);
  const { extracted: extractedJobs, conflicts } = await extractJobsChecked(
    byProcessingShard,
    batchContext
  );
  const byQueueShard = groupByQueueShard(extractedJobs);
  const dedupNextJobs = await releaseResources(byQueueShard, batchContext);
  for (const [index, jobs] of byQueueShard) notifyReleasedQueues(ctx.shards[index], jobs);
  const ownedJobs = retainOwnedProcessing(extractedJobs, ctx);
  finalizeBatchAck(ownedJobs, ctx, false);
  if (ctx.onDedupNextJob) {
    for (const next of dedupNextJobs) await ctx.onDedupNextJob(next.queue, next.input);
  }
  throwFirstUnretiredConflict(conflicts, isRetired);
  return alignApplied(
    jobIds,
    ownedJobs.map((entry) => entry.id)
  );
}

export async function ackJobBatchWithResults(
  items: Array<{ id: JobId; result: unknown; token?: string } & CompletionOptions>,
  ctx: AckContext,
  isRetired?: (id: JobId, token: string | undefined) => boolean
): Promise<boolean[]> {
  if (items.length === 0) return [];
  if (items.length <= 4) {
    const results = await Promise.all(
      items.map(async (item) => {
        try {
          return await ackJob(item.id, item.result, ctx, { ...item, leaseToken: item.token });
        } catch (caught) {
          if (isRetired?.(item.id, item.token)) return false;
          throw caught;
        }
      })
    );
    return results;
  }

  const batchContext = {
    processingShards: ctx.processingShards,
    processingLocks: ctx.processingLocks,
    shards: ctx.shards,
    shardLocks: ctx.shardLocks,
    jobLocks: ctx.jobLocks,
    jobIndex: ctx.jobIndex,
  };
  const byProcessingShard = groupItemsForLeaseCheck(items);
  const { extracted: extractedJobs, conflicts } = await extractJobsChecked(
    byProcessingShard,
    batchContext
  );
  const byQueueShard = groupByQueueShard(extractedJobs);
  const dedupNextJobs = await releaseResources(byQueueShard, batchContext);
  for (const [index, jobs] of byQueueShard) notifyReleasedQueues(ctx.shards[index], jobs);
  const ownedJobs = retainOwnedProcessing(extractedJobs, ctx);
  finalizeBatchAck(ownedJobs, ctx, true);
  if (ctx.onDedupNextJob) {
    for (const next of dedupNextJobs) await ctx.onDedupNextJob(next.queue, next.input);
  }
  throwFirstUnretiredConflict(conflicts, isRetired);
  return alignApplied(
    items.map((item) => item.id),
    ownedJobs.map((entry) => entry.id)
  );
}
