/**
 * Incremental checkpointResult operation with strict lease-token fencing.
 * Persists `jobs.checkpoint_result` in SQLite before mutating the active Job in RAM.
 */

import {
  isLeaseFromEarlierGeneration,
  isLockExpired,
  type Job,
  type JobId,
  type JobLock,
} from '../../domain/types/job';
import type { JobLocation } from '../../domain/types/queue';
import type { SqliteStorage } from '../../infrastructure/persistence/sqlite';
import { processingShardIndex } from '../../shared/hash';
import { type RWLock, withWriteLock } from '../../shared/lock';
import { getTrackedJobLock } from './jobClaim';

export interface CheckpointResultContext {
  readonly storage: SqliteStorage | null;
  readonly processingShards: Map<JobId, Job>[];
  readonly processingLocks: RWLock[];
  readonly jobIndex: Map<JobId, JobLocation>;
  readonly jobLocks: Map<JobId, JobLock>;
}

/**
 * Checkpoint an intermediate Observable `returnvalue` for an active job.
 * Returns `false` if the job is not active or if the lease token is missing/mismatched/expired.
 */
export async function checkpointJobResult(
  jobId: JobId,
  result: unknown,
  ctx: CheckpointResultContext,
  token?: string
): Promise<boolean> {
  const location = ctx.jobIndex.get(jobId);
  if (location?.type !== 'processing') return false;

  const procIdx = processingShardIndex(jobId);
  return withWriteLock(ctx.processingLocks[procIdx], () => {
    if (ctx.jobIndex.get(jobId)?.type !== 'processing') return false;
    const job = ctx.processingShards[procIdx].get(jobId);
    if (!job) return false;

    const now = Date.now();
    const lock = getTrackedJobLock(jobId, ctx.jobLocks);
    if (lock) {
      if (
        !token ||
        lock.token !== token ||
        isLeaseFromEarlierGeneration(job, lock) ||
        isLockExpired(lock, now)
      ) {
        return false;
      }
    } else if (token !== undefined) {
      return false;
    }

    ctx.storage?.updateJobCheckpointResult(jobId, result);
    if (result === undefined) delete job.checkpointResult;
    else job.checkpointResult = result;
    return true;
  });
}
