import type { JobId, JobLock, LockToken } from '../../domain/types/job';
import { DEFAULT_LOCK_TTL } from '../../domain/types/job';
import { assertLockDuration } from '../../domain/job/options';
import * as lockMgr from '../lockManager';
import { checkpointJobResult } from '../operations/checkpointResult';
import { clearJobLeaseTracking } from '../operations/jobClaim';
import { QueueManagerAck } from './ack';

export class QueueManagerLocks extends QueueManagerAck {
  jobHeartbeat(jobId: JobId, token?: string): boolean {
    const location = this.jobIndex.get(jobId);
    if (location?.type !== 'processing') return false;
    const lockCtx = this.contextFactory.getLockContext();
    if (token !== undefined) {
      if (token) return lockMgr.renewJobLock(jobId, token, lockCtx);
      if (lockCtx.jobLocks.has(jobId)) return false;
    }
    const job = this.processingShards[location.shardIdx].get(jobId);
    if (!job) return false;
    job.lastHeartbeat = Date.now();
    return true;
  }

  jobHeartbeatBatch(jobIds: JobId[], tokens?: string[]): number {
    let count = 0;
    for (let index = 0; index < jobIds.length; index++) {
      if (this.jobHeartbeat(jobIds[index], tokens?.[index])) count++;
    }
    return count;
  }

  jobHeartbeatBatchWithStale(
    jobIds: JobId[],
    tokens?: string[]
  ): { count: number; stale: string[] } {
    let count = 0;
    const stale: string[] = [];
    for (let index = 0; index < jobIds.length; index++) {
      const id = jobIds[index];
      if (this.jobHeartbeat(id, tokens?.[index])) count++;
      else stale.push(String(id));
    }
    return { count, stale };
  }

  removeLock(jobId: JobId): void {
    clearJobLeaseTracking(jobId, this.contextFactory.getLockContext().jobLocks);
  }

  createLock(jobId: JobId, owner: string, ttl = DEFAULT_LOCK_TTL): LockToken | null {
    assertLockDuration(ttl, 'lockTtl');
    return lockMgr.createLock(jobId, owner, this.contextFactory.getLockContext(), ttl);
  }

  verifyLock(jobId: JobId, token: string): boolean {
    return lockMgr.verifyLock(jobId, token, this.contextFactory.getLockContext());
  }

  renewJobLock(jobId: JobId, token: string, newTtl?: number): boolean {
    assertLockDuration(newTtl, 'duration');
    return lockMgr.renewJobLock(jobId, token, this.contextFactory.getLockContext(), newTtl);
  }

  renewJobLockBatch(items: Array<{ id: JobId; token: string; ttl?: number }>): string[] {
    for (const item of items) assertLockDuration(item.ttl, 'duration');
    return lockMgr.renewJobLockBatch(items, this.contextFactory.getLockContext());
  }

  releaseLock(jobId: JobId, token?: string): boolean {
    return lockMgr.releaseLock(jobId, this.contextFactory.getLockContext(), token);
  }

  getLockInfo(jobId: JobId): JobLock | null {
    return lockMgr.getLockInfo(jobId, this.contextFactory.getLockContext());
  }

  registerClientJob(clientId: string, jobId: JobId): void {
    lockMgr.registerClientJob(clientId, jobId, this.contextFactory.getLockContext());
  }

  unregisterClientJob(clientId: string | undefined, jobId: JobId): void {
    lockMgr.unregisterClientJob(clientId, jobId, this.contextFactory.getLockContext());
  }

  detachEndedClientJob(jobId: JobId): void {
    lockMgr.detachEndedClientJob(jobId, this.contextFactory.getLockContext());
  }

  releaseClientJobs(clientId: string, options?: lockMgr.ReleaseClientJobsOptions): Promise<number> {
    return lockMgr.releaseClientJobs(clientId, this.contextFactory.getLockContext(), options);
  }

  forceReleaseClientJobs(clientId: string): number {
    return lockMgr.forceReleaseClientJobs(clientId, this.contextFactory.getLockContext());
  }

  checkpointResult(jobId: JobId, result: unknown, token?: string): Promise<boolean> {
    return checkpointJobResult(
      jobId,
      result,
      {
        storage: this.storage,
        processingShards: this.processingShards,
        processingLocks: this.processingLocks,
        jobIndex: this.jobIndex,
        jobLocks: this.jobLocks,
      },
      token
    );
  }
}
