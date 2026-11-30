/**
 * Shared lease-fencing and ownership cleanup helpers for active job claims.
 *
 * Uses WeakMaps keyed by `jobLocks` so per-manager expired-active locks,
 * stall-retry guard tokens, and retired previous-delivery tokens automatically
 * track the manager's lifetime without expanding every context interface.
 */

import {
  isLeaseFromEarlierGeneration,
  type Job,
  type JobId,
  type JobLock,
} from '../../domain/types/job';
import { BoundedMap } from '../../shared/lru';
import { detachClientJob, type ClientOwnershipMaps } from '../clientOwnership';

export interface JobClaimContext extends ClientOwnershipMaps {
  jobLocks: Map<JobId, JobLock>;
}

const expiredLocksByMap = new WeakMap<Map<JobId, JobLock>, Map<JobId, JobLock>>();
const stallRetryTokensByMap = new WeakMap<Map<JobId, JobLock>, BoundedMap<JobId, string>>();
const staleActiveTokensByMap = new WeakMap<Map<JobId, JobLock>, BoundedMap<JobId, string>>();

/** Locks moved out of `jobLocks` on failed expired renewal, awaiting sweep reclaim. */
export function getExpiredJobLocks(jobLocks: Map<JobId, JobLock>): Map<JobId, JobLock> {
  let map = expiredLocksByMap.get(jobLocks);
  if (!map) {
    map = new Map();
    expiredLocksByMap.set(jobLocks, map);
  }
  return map;
}

/** Guard tokens retained after an expired/cleaned queue lock for stall-retried jobs. */
export function getStallRetryTokens(jobLocks: Map<JobId, JobLock>): BoundedMap<JobId, string> {
  let map = stallRetryTokensByMap.get(jobLocks);
  if (!map) {
    map = new BoundedMap(50_000);
    stallRetryTokensByMap.set(jobLocks, map);
  }
  return map;
}

function getStaleActiveTokens(jobLocks: Map<JobId, JobLock>): BoundedMap<JobId, string> {
  let map = staleActiveTokensByMap.get(jobLocks);
  if (!map) {
    map = new BoundedMap(50_000);
    staleActiveTokensByMap.set(jobLocks, map);
  }
  return map;
}

/** Look up either a live lock or an expired active lock awaiting sweep reclaim. */
export function getTrackedJobLock(
  jobId: JobId,
  jobLocks: Map<JobId, JobLock>
): JobLock | undefined {
  return jobLocks.get(jobId) ?? expiredLocksByMap.get(jobLocks)?.get(jobId);
}

/** Check whether `token` is permitted to complete a queued stall-retried job. */
export function isQueuedRetryTokenAllowed(
  jobId: JobId,
  token: string | undefined,
  jobLocks: Map<JobId, JobLock>
): boolean {
  const guard = getTrackedJobLock(jobId, jobLocks);
  if (guard) return Boolean(token && guard.token === token);
  const stallToken = stallRetryTokensByMap.get(jobLocks)?.get(jobId);
  if (stallToken) return Boolean(token && stallToken === token);
  return !token;
}

/** Check whether `token` belongs to an evicted previous delivery of a now-unlocked active job. */
export function isStaleActiveToken(
  jobId: JobId,
  token: string,
  jobLocks: Map<JobId, JobLock>
): boolean {
  return staleActiveTokensByMap.get(jobLocks)?.get(jobId) === token;
}

/**
 * Retire any earlier-generation guard lock or stall token on a new pull.
 * If the new pull stays lockless, the retired token remains blocked from
 * hijacking the active delivery while arbitrary optional tokens on never-locked
 * jobs keep their backward-compatible behavior.
 */
export function retirePreviousDeliveryLock(jobId: JobId, jobLocks: Map<JobId, JobLock>): void {
  const previousToken =
    getTrackedJobLock(jobId, jobLocks)?.token ?? stallRetryTokensByMap.get(jobLocks)?.get(jobId);
  clearJobLeaseTracking(jobId, jobLocks);
  if (previousToken) {
    getStaleActiveTokens(jobLocks).set(jobId, previousToken);
  }
}

/** Remove all lease-tracking entries for a job (live lock, expired lock, stall/stale tokens). */
export function clearJobLeaseTracking(jobId: JobId, jobLocks: Map<JobId, JobLock>): void {
  jobLocks.delete(jobId);
  expiredLocksByMap.get(jobLocks)?.delete(jobId);
  stallRetryTokensByMap.get(jobLocks)?.delete(jobId);
  staleActiveTokensByMap.get(jobLocks)?.delete(jobId);
}

/**
 * Validate lease ownership synchronously while `processingLocks[procIdx]` is held.
 * Prevents TOCTOU fencing bypasses when a job is reclaimed and re-pulled while
 * an earlier worker's ACK/FAIL/move waits for the processing lock.
 */
export function assertProcessingLease(
  jobId: JobId,
  job: Job,
  token: string | undefined,
  jobLocks: Map<JobId, JobLock>
): void {
  const lock = getTrackedJobLock(jobId, jobLocks);
  if (!lock) {
    if (token && isStaleActiveToken(jobId, token, jobLocks)) {
      throw new Error(`Invalid or expired lock token for job ${jobId}`);
    }
    return;
  }
  if (!token) throw new Error(`Lock token required for job ${jobId}`);
  if (lock.token !== token || isLeaseFromEarlierGeneration(job, lock)) {
    throw new Error(`Invalid or expired lock token for job ${jobId}`);
  }
}

/**
 * Release the live lease and detach the job from its TCP client owner.
 *
 * Map/Set deletion is intentionally idempotent: management commands can race
 * with disconnect cleanup, but ownership must be removed exactly once from the
 * observable state.
 */
export function releaseClaimedJobOwnership(jobId: JobId, ctx: JobClaimContext): void {
  clearJobLeaseTracking(jobId, ctx.jobLocks);
  detachClientJob(jobId, ctx);
}
