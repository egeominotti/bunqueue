/**
 * Processing-shard extraction helpers for batch ACK operations.
 * Split from ackHelpers.ts to keep every source module <= 300 lines and to
 * validate lease tokens atomically inside processingLocks.
 */

import type { JobId, KeepJobsPolicy } from '../../../domain/types/job';
import { processingShardIndex } from '../../../shared/hash';
import { withWriteLock } from '../../../shared/lock';
import type { BatchContext, ExtractedJob } from '../../types/ack';
import { assertProcessingLease, clearJobLeaseTracking } from '../jobClaim';

export interface BatchExtractItem<T = unknown> {
  index: number;
  id: JobId;
  result?: T;
  token?: string;
  removeOnComplete?: KeepJobsPolicy;
}

export interface BatchLeaseConflict {
  index: number;
  id: JobId;
  token?: string;
  error: Error;
}

export interface BatchExtractionResult<T = unknown> {
  extracted: Array<ExtractedJob<T>>;
  conflicts: BatchLeaseConflict[];
}

/** Group job IDs by processing shard. */
export function groupByProcShard(jobIds: JobId[]): Map<number, JobId[]> {
  const byProcShard = new Map<number, JobId[]>();
  for (const id of jobIds) {
    const procIdx = processingShardIndex(id);
    let group = byProcShard.get(procIdx);
    if (!group) {
      group = [];
      byProcShard.set(procIdx, group);
    }
    group.push(id);
  }
  return byProcShard;
}

/** Group items with results by processing shard. */
export function groupItemsByProcShard<T extends { id: JobId; result: unknown }>(
  items: T[]
): Map<number, T[]> {
  const byProcShard = new Map<number, T[]>();
  for (const item of items) {
    const procIdx = processingShardIndex(item.id);
    let group = byProcShard.get(procIdx);
    if (!group) {
      group = [];
      byProcShard.set(procIdx, group);
    }
    group.push(item);
  }
  return byProcShard;
}

/** Group job IDs with optional lease tokens by processing shard for lease-checked extraction. */
export function groupForLeaseCheck(
  jobIds: JobId[],
  leaseTokens?: Array<string | undefined>
): Map<number, BatchExtractItem[]> {
  const byProcShard = new Map<number, BatchExtractItem[]>();
  for (let index = 0; index < jobIds.length; index++) {
    const id = jobIds[index];
    const procIdx = processingShardIndex(id);
    let group = byProcShard.get(procIdx);
    if (!group) {
      group = [];
      byProcShard.set(procIdx, group);
    }
    group.push({ index, id, token: leaseTokens?.[index] });
  }
  return byProcShard;
}

/** Group batch items with results and optional lease tokens by processing shard. */
export function groupItemsForLeaseCheck<
  T extends { id: JobId; result: unknown; token?: string; removeOnComplete?: KeepJobsPolicy },
>(items: T[]): Map<number, Array<BatchExtractItem<T['result']>>> {
  const byProcShard = new Map<number, Array<BatchExtractItem<T['result']>>>();
  for (let index = 0; index < items.length; index++) {
    const item = items[index];
    const procIdx = processingShardIndex(item.id);
    let group = byProcShard.get(procIdx);
    if (!group) {
      group = [];
      byProcShard.set(procIdx, group);
    }
    group.push({
      index,
      id: item.id,
      result: item.result,
      token: item.token,
      removeOnComplete: item.removeOnComplete,
    });
  }
  return byProcShard;
}

/**
 * Extract active jobs from processing shards while validating each lease token
 * atomically inside processingLocks. Jobs whose lease conflicts are left untouched.
 */
export async function extractJobsChecked<T = unknown>(
  byProcShard: Map<number, Array<BatchExtractItem<T>>>,
  ctx: BatchContext
): Promise<BatchExtractionResult<T>> {
  const extracted: Array<ExtractedJob<T>> = [];
  const conflicts: BatchLeaseConflict[] = [];

  await Promise.all(
    Array.from(byProcShard.entries()).map(async ([procIdx, items]) => {
      await withWriteLock(ctx.processingLocks[procIdx], () => {
        for (const item of items) {
          const job = ctx.processingShards[procIdx].get(item.id);
          if (!job) continue;
          if (ctx.jobLocks) {
            try {
              assertProcessingLease(item.id, job, item.token, ctx.jobLocks);
            } catch (caught) {
              conflicts.push({
                index: item.index,
                id: item.id,
                token: item.token,
                error: caught instanceof Error ? caught : new Error(String(caught)),
              });
              continue;
            }
            clearJobLeaseTracking(item.id, ctx.jobLocks);
          }
          ctx.processingShards[procIdx].delete(item.id);
          extracted.push({
            id: item.id,
            job,
            result: item.result,
            removeOnComplete: item.removeOnComplete,
          });
        }
      });
    })
  );

  conflicts.sort((left, right) => left.index - right.index);
  return { extracted, conflicts };
}

/** Extract jobs from processing shards without lease validation (legacy helper). */
export async function extractJobs(
  byProcShard: Map<number, JobId[]>,
  ctx: BatchContext
): Promise<ExtractedJob[]> {
  const mapped = new Map<number, BatchExtractItem[]>();
  for (const [procIdx, ids] of byProcShard) {
    mapped.set(
      procIdx,
      ids.map((id, index) => ({ index, id }))
    );
  }
  return (await extractJobsChecked(mapped, ctx)).extracted;
}

/** Extract jobs with results from processing shards (legacy helper). */
export async function extractJobsWithResults<T>(
  byProcShard: Map<number, Array<{ id: JobId; result: T }>>,
  ctx: BatchContext
): Promise<Array<ExtractedJob<T>>> {
  const mapped = new Map<number, Array<BatchExtractItem<T>>>();
  for (const [procIdx, items] of byProcShard) {
    mapped.set(
      procIdx,
      items.map((item, index) => ({ index, id: item.id, result: item.result }))
    );
  }
  return (await extractJobsChecked(mapped, ctx)).extracted;
}
