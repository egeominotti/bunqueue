import type { JobId, KeepJobsPolicy } from '../../domain/types/job';
import { FailureReason } from '../../domain/types/dlq';
import { ackJob, ackJobBatch, ackJobBatchWithResults, failJob } from '../operations/ack';
import type { AckBatchOutcome, AckOutcome, CompletionOptions, FailJobOptions } from '../types/ack';
import * as lockMgr from '../lockManager';
import { detachClientJob } from '../clientOwnership';
import { getTrackedJobLock } from '../operations/jobClaim';
import { QueueManagerDelivery } from './delivery';

export class QueueManagerAck extends QueueManagerDelivery {
  private async tryCompleteStallRetried(
    jobId: JobId,
    result: unknown,
    removeOnComplete: KeepJobsPolicy | undefined,
    token: string | undefined
  ): Promise<boolean> {
    if (this.jobIndex.get(jobId)?.type !== 'queue') return false;
    if (this.isQueuedTimeoutGeneration(jobId) || !this.isStallRetried(jobId)) return false;
    return this.completeStallRetriedJob(jobId, result, removeOnComplete, token);
  }

  async ack(
    jobId: JobId,
    result?: unknown,
    token?: string,
    options: CompletionOptions = {}
  ): Promise<AckOutcome> {
    try {
      const lockCtx = this.contextFactory.getLockContext();
      if (this.isRetiredOutcome(jobId, token)) return this.ignoredOutcome();
      this.assertLeaseToken(jobId, token, lockCtx, true);
      if (
        this.jobIndex.get(jobId)?.type === 'queue' &&
        (await this.tryCompleteStallRetried(jobId, result, options.removeOnComplete, token))
      ) {
        return;
      }
      let applied: boolean;
      try {
        applied = await ackJob(jobId, result, this.contextFactory.getAckContext(), {
          ...options,
          leaseToken: token,
        });
      } catch (caught) {
        if (this.isRetiredOutcome(jobId, token)) return this.ignoredOutcome();
        throw caught;
      }
      if (!applied) {
        if (this.isRetiredOutcome(jobId, token)) return this.ignoredOutcome();
        if (await this.tryCompleteStallRetried(jobId, result, options.removeOnComplete, token)) {
          return;
        }
        throw this.missingJobError(jobId);
      }
    } finally {
      this.syncJobTimeout(jobId);
    }
  }

  async ackBatch(jobIds: JobId[], tokens?: string[]): Promise<AckBatchOutcome> {
    try {
      const lockCtx = this.contextFactory.getLockContext();
      const retiredOutcomes = jobIds.map((id, index) => this.isRetiredOutcome(id, tokens?.[index]));
      for (let index = 0; index < jobIds.length; index++) {
        if (!retiredOutcomes[index]) {
          this.assertLeaseToken(jobIds[index], tokens?.[index], lockCtx, true);
        }
      }
      const candidateIndices: number[] = [];
      for (let index = 0; index < jobIds.length; index++) {
        const id = jobIds[index];
        if (retiredOutcomes[index]) continue;
        if (await this.tryCompleteStallRetried(id, undefined, undefined, tokens?.[index])) continue;
        candidateIndices.push(index);
      }
      const applied = await ackJobBatch(
        candidateIndices.map((index) => jobIds[index]),
        this.contextFactory.getAckContext(),
        candidateIndices.map((index) => tokens?.[index]),
        (id, tok) => this.isRetiredOutcome(id, tok)
      );
      for (let offset = 0; offset < candidateIndices.length; offset++) {
        const index = candidateIndices[offset];
        const id = jobIds[index];
        if (applied[offset]) continue;
        if (this.isRetiredOutcome(id, tokens?.[index])) retiredOutcomes[index] = true;
        else throw this.missingJobError(id);
      }
      return this.batchOutcome(jobIds, retiredOutcomes);
    } finally {
      for (const id of jobIds) this.syncJobTimeout(id);
    }
  }

  async ackBatchWithResults(
    items: Array<{ id: JobId; result: unknown; token?: string } & CompletionOptions>
  ): Promise<AckBatchOutcome> {
    try {
      const lockCtx = this.contextFactory.getLockContext();
      const retiredOutcomes = items.map((item) => this.isRetiredOutcome(item.id, item.token));
      for (let index = 0; index < items.length; index++) {
        const item = items[index];
        if (!retiredOutcomes[index]) this.assertLeaseToken(item.id, item.token, lockCtx, true);
      }
      const candidateIndices: number[] = [];
      for (let index = 0; index < items.length; index++) {
        const item = items[index];
        if (retiredOutcomes[index]) continue;
        if (
          await this.tryCompleteStallRetried(
            item.id,
            item.result,
            item.removeOnComplete,
            item.token
          )
        ) {
          continue;
        }
        candidateIndices.push(index);
      }
      const applied = await ackJobBatchWithResults(
        candidateIndices.map((index) => items[index]),
        this.contextFactory.getAckContext(),
        (id, tok) => this.isRetiredOutcome(id, tok)
      );
      for (let offset = 0; offset < candidateIndices.length; offset++) {
        const index = candidateIndices[offset];
        const item = items[index];
        if (applied[offset]) continue;
        if (this.isRetiredOutcome(item.id, item.token)) retiredOutcomes[index] = true;
        else throw this.missingJobError(item.id);
      }
      return this.batchOutcome(
        items.map((item) => item.id),
        retiredOutcomes
      );
    } finally {
      for (const item of items) this.syncJobTimeout(item.id);
    }
  }

  async fail(
    jobId: JobId,
    error?: string,
    token?: string,
    unrecoverable = false,
    stack?: string[],
    removeOnFail?: KeepJobsPolicy,
    retryDelay?: number
  ): Promise<AckOutcome> {
    return this.failWithOptions(jobId, error, token, {
      unrecoverable,
      stack,
      removeOnFail,
      retryDelay,
    });
  }

  async failWithReason(
    jobId: JobId,
    error: string | undefined,
    failureReason: FailureReason
  ): Promise<AckOutcome> {
    const options: FailJobOptions = { failureReason };
    if (failureReason === FailureReason.Timeout) {
      options.onClaim = (job) => this.retireTimedOutGeneration(job);
    }
    return this.failWithOptions(jobId, error, undefined, options, false);
  }

  private isRetiredTimeoutOutcome(jobId: JobId, token: string | undefined): boolean {
    if (token) return this.retiredTimeoutLeaseTokens.get(token)?.jobId === jobId;
    const generation = this.timedOutJobs.get(jobId);
    if (!generation || generation.token) return false;
    const location = this.jobIndex.get(jobId);
    if (location?.type === 'processing') return false;
    if (location?.type === 'queue') {
      const queued = this.shards[location.shardIdx].getQueue(location.queueName).find(jobId);
      if (queued && !this.matchesQueuedTimeoutGeneration(queued, generation)) return false;
    }
    if (location?.type === 'completed') {
      const completed = this.completedJobsData.get(jobId);
      if (completed && completed.startedAt !== generation.startedAt) return false;
    }
    return true;
  }

  private isRetiredOutcome(jobId: JobId, token: string | undefined): boolean {
    return this.isRetiredCronOutcome(jobId, token) || this.isRetiredTimeoutOutcome(jobId, token);
  }

  private isQueuedTimeoutGeneration(jobId: JobId): boolean {
    const generation = this.timedOutJobs.get(jobId);
    const location = this.jobIndex.get(jobId);
    if (!generation || location?.type !== 'queue') return false;
    const queued = this.shards[location.shardIdx].getQueue(location.queueName).find(jobId);
    return queued !== null && this.matchesQueuedTimeoutGeneration(queued, generation);
  }

  private matchesQueuedTimeoutGeneration(
    queued: { startedAt: number | null; attempts: number },
    generation: { startedAt: number; retryAttempt?: number }
  ): boolean {
    if (queued.startedAt === generation.startedAt) return true;
    return (
      queued.startedAt === null &&
      generation.retryAttempt !== undefined &&
      queued.attempts === generation.retryAttempt
    );
  }

  private ignoredOutcome(): Exclude<AckOutcome, undefined> {
    return { applied: false, reason: 'already-finalized' };
  }

  private batchOutcome(jobIds: JobId[], ignored: boolean[]): AckBatchOutcome {
    const ignoredIndices = ignored.flatMap((value, index) => (value ? [index] : []));
    if (ignoredIndices.length === 0) return;
    return { ignoredIndices, ignoredIds: ignoredIndices.map((index) => jobIds[index]) };
  }

  private missingJobError(jobId: JobId): Error {
    return new Error(`Job not found or not in processing state: ${jobId}`);
  }

  private retireTimedOutGeneration(job: {
    id: JobId;
    startedAt: number | null;
    attempts: number;
  }): void {
    if (job.startedAt === null) return;
    const lockCtx = this.contextFactory.getLockContext();
    const lock = getTrackedJobLock(job.id, lockCtx.jobLocks) ?? null;
    const generation = {
      jobId: job.id,
      startedAt: job.startedAt,
      token: lock?.token,
      retryAttempt: job.attempts + 1,
    };
    this.timedOutJobs.set(job.id, generation);
    if (lock) this.retiredTimeoutLeaseTokens.set(lock.token, generation);
    lockMgr.releaseLock(job.id, lockCtx, lock?.token);
    detachClientJob(job.id, { clientJobs: this.clientJobs, clientJobOwners: this.clientJobOwners });
  }

  private async failWithOptions(
    jobId: JobId,
    error: string | undefined,
    token: string | undefined,
    options: FailJobOptions,
    enforceLease = true
  ): Promise<AckOutcome> {
    try {
      const lockCtx = this.contextFactory.getLockContext();
      if (enforceLease && this.isRetiredOutcome(jobId, token)) return this.ignoredOutcome();
      const hadLock = getTrackedJobLock(jobId, lockCtx.jobLocks) !== undefined;
      if (enforceLease) this.assertLeaseToken(jobId, token, lockCtx);
      if (
        enforceLease &&
        token &&
        !hadLock &&
        !this.isQueuedTimeoutGeneration(jobId) &&
        this.isStallRetried(jobId)
      ) {
        return this.ignoredOutcome();
      }
      if (hadLock && this.jobIndex.get(jobId)?.type !== 'processing') {
        lockMgr.releaseLock(jobId, lockCtx, token);
        return this.ignoredOutcome();
      }
      try {
        await failJob(jobId, error, this.contextFactory.getAckContext(), {
          ...options,
          leaseToken: token,
          enforceLease,
        });
      } catch (caught) {
        if (enforceLease && this.isRetiredOutcome(jobId, token)) {
          return this.ignoredOutcome();
        }
        if (
          hadLock &&
          caught instanceof Error &&
          caught.message.includes('not found') &&
          this.jobIndex.get(jobId)?.type === 'queue'
        ) {
          lockMgr.releaseLock(jobId, lockCtx, token);
          return this.ignoredOutcome();
        }
        throw caught;
      }
    } finally {
      this.syncJobTimeout(jobId);
    }
  }
}
