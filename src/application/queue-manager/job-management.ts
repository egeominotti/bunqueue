import type { GroupPullOptions, ObliterateOptions } from '../../domain/types/group';
import type { Job, JobId } from '../../domain/types/job';
import type { PullFilterOptions } from '../../domain/types/pullFilter';
import { normalizeWorkerName } from '../../domain/types/worker';
import { assertLockDuration, delayArgument, pullTimeoutArgument } from '../../domain/job/options';
import {
  normalizeProgress,
  priorityChange,
  validateUpdatedJobData,
} from '../../domain/job/mutations';
import { retryCompletedJobs, type RetryCompletedOptions } from '../completedRetry';
import { retryDlqJobs } from '../dlqRetry';
import type { BufferedJobEvent } from '../eventsManager';
import * as lockMgr from '../lockManager';
import {
  changeWaitingDelayWithOpts,
  type MoveToDelayedEngineOpts,
  type RetryJobEngineOpts,
} from '../operations/jobFieldsUpdate';
import * as jobMgmt from '../operations/jobManagement';
import * as jobPromotion from '../operations/jobPromotion';
import * as jobTransitions from '../operations/jobStateTransitions';
import { pullJob, pullJobBatch, type PullContext } from '../operations/pull';
import { isMissingProcessingJobError } from '../operations/pullClaimHelpers';
import { QueueManagerConfiguration } from './configuration';

export class QueueManagerJobManagement extends QueueManagerConfiguration {
  private getPullContextWithDeferredFailure(): PullContext {
    const base = this.contextFactory.getPullContext();
    return {
      ...base,
      failDeferredJob: async (job: Job, error: string): Promise<void> => {
        delete job.deferredFailure;
        try {
          await this.fail(job.id, error, undefined, true);
        } catch (err) {
          if (isMissingProcessingJobError(err)) return;
          throw err;
        }
      },
    };
  }

  override async pull(
    queue: string,
    timeoutMs = 0,
    signal?: AbortSignal,
    group?: GroupPullOptions,
    pullFilter?: PullFilterOptions,
    workerName?: string
  ): Promise<Job | null> {
    const wait = pullTimeoutArgument(timeoutMs);
    const ctx = this.getPullContextWithDeferredFailure();
    const who = normalizeWorkerName(workerName);
    const job = await pullJob(queue, wait, ctx, signal, group, pullFilter, who);
    if (job) this.scheduleJobTimeout(job);
    return job;
  }

  override async pullBatch(
    queue: string,
    count: number,
    timeoutMs = 0,
    signal?: AbortSignal,
    group?: GroupPullOptions,
    pullFilter?: PullFilterOptions,
    workerName?: string
  ): Promise<Job[]> {
    const wait = pullTimeoutArgument(timeoutMs);
    const ctx = this.getPullContextWithDeferredFailure();
    const opts = { signal, group, pullFilter, processedBy: normalizeWorkerName(workerName) };
    const jobs = await pullJobBatch(queue, count, wait, ctx, opts);
    for (const job of jobs) this.scheduleJobTimeout(job);
    return jobs;
  }

  override retryDlq(
    queue: string,
    jobId?: JobId,
    limit?: number,
    opts?: RetryJobEngineOpts
  ): number {
    return retryDlqJobs(queue, this.contextFactory.getDlqContext(), jobId, limit, opts);
  }

  override retryCompleted(queue: string, jobId?: JobId, options?: RetryCompletedOptions): number {
    return retryCompletedJobs(
      queue,
      this.contextFactory.getRetryCompletedContext(),
      jobId,
      options
    );
  }

  override obliterate(queue: string, opts?: ObliterateOptions): void {
    super.obliterate(queue, opts);
    this.eventsManager.clearQueueHistory(queue);
  }

  getEventsSince(queue: string, lastEventId: string): BufferedJobEvent[] {
    return this.eventsManager.getEventsSince(queue, lastEventId);
  }

  setMaxEventHistoryPerQueue(max: number): void {
    this.eventsManager.setMaxHistoryPerQueue(max);
  }
  async cancel(jobId: JobId): Promise<boolean> {
    try {
      // A remove makes the retained result of a job removed on completion gone too. Such
      // a job does not exist, so the outcome stays "not found" (clients resolve). The
      // record an ACK writes after this drop (the job was active, so this call refuses)
      // is dropped by the outcome when it reports the job missing (`forgetRemovedResult`).
      this.removedResults.forget(jobId);
      return await jobMgmt.cancelJob(jobId, this.contextFactory.getJobMgmtContext());
    } finally {
      this.syncJobTimeout(jobId);
    }
  }

  /**
   * Drop the retained result of a job removed on completion (`removedResults`). The
   * Cancel outcome (`cancelWithOutcome`) calls it when it reports the job missing, so an
   * ACK that removed the job between the refusal and the state read leaves no result.
   */
  forgetRemovedResult(jobId: JobId): void {
    this.removedResults.forget(jobId);
  }

  async updateProgress(jobId: JobId, progress: number, message?: string): Promise<boolean> {
    // 2.9.10's stored value for any progress (never NaN, never a throw).
    const update = normalizeProgress(progress, message);
    return jobMgmt.updateJobProgress(
      jobId,
      update.progress,
      this.contextFactory.getJobMgmtContext(),
      update.message
    );
  }

  async updateJobData(jobId: JobId, data: unknown): Promise<boolean> {
    // Serializable, with no size limit: 2.9.10 accepted any update size.
    const dataError = validateUpdatedJobData(data);
    if (dataError) throw new Error(dataError);
    return jobMgmt.updateJobData(jobId, data, this.contextFactory.getJobMgmtContext());
  }

  async changePriority(jobId: JobId, priority: number, lifo?: boolean): Promise<boolean> {
    // Any finite priority (missing = 0), grouped jobs included, and a boolean lifo, as
    // 2.9.10 applied them.
    const change = priorityChange(priority, lifo);
    return jobMgmt.changeJobPriority(
      jobId,
      change.priority,
      this.contextFactory.getJobMgmtContext(),
      change.lifo
    );
  }

  async promote(jobId: JobId): Promise<boolean> {
    return jobPromotion.promoteJob(jobId, this.contextFactory.getJobMgmtContext());
  }

  async promoteJobs(queue: string, count?: number): Promise<number> {
    return jobPromotion.promoteJobs(queue, count, this.contextFactory.getJobMgmtContext());
  }

  async moveToDelayed(
    jobId: JobId,
    delay: number,
    token?: string,
    opts?: MoveToDelayedEngineOpts
  ): Promise<boolean> {
    return this.changeDelay(jobId, delay, token, opts);
  }

  async changeDelay(
    jobId: JobId,
    rawDelay: number,
    token?: string,
    opts?: MoveToDelayedEngineOpts
  ): Promise<boolean> {
    // A NaN delay would never come due; a past run time (negative) is "now".
    const delay = delayArgument(rawDelay);
    try {
      const lockContext = this.contextFactory.getLockContext();
      this.assertLeaseToken(jobId, token, lockContext);
      const context = this.contextFactory.getJobMgmtContext();
      const location = context.jobIndex.get(jobId);
      let moved: boolean;
      if (location?.type === 'queue') {
        moved = opts?.fieldsToUpdate
          ? await changeWaitingDelayWithOpts(jobId, delay, context, opts)
          : await jobTransitions.changeWaitingDelay(jobId, delay, context);
        if (moved) lockMgr.releaseLock(jobId, lockContext, token);
      } else {
        moved = await jobMgmt.moveJobToDelayed(jobId, delay, context, token, opts);
      }
      return moved;
    } finally {
      this.syncJobTimeout(jobId);
    }
  }

  async moveActiveToWait(jobId: JobId, token?: string): Promise<boolean> {
    try {
      const lockContext = this.contextFactory.getLockContext();
      this.assertLeaseToken(jobId, token, lockContext);
      return await jobTransitions.moveActiveToWait(
        jobId,
        this.contextFactory.getJobMgmtContext(),
        token
      );
    } finally {
      this.syncJobTimeout(jobId);
    }
  }

  async changeWaitingDelay(jobId: JobId, delay: number): Promise<boolean> {
    return jobTransitions.changeWaitingDelay(
      jobId,
      delayArgument(delay),
      this.contextFactory.getJobMgmtContext()
    );
  }

  async moveToWaitingChildrenOutcome(
    jobId: JobId,
    token?: string,
    opts?: jobTransitions.MoveToWaitingChildrenOpts
  ): Promise<jobTransitions.MoveToWaitingChildrenOutcome> {
    try {
      const lockContext = this.contextFactory.getLockContext();
      this.assertLeaseToken(jobId, token, lockContext);
      return await jobTransitions.moveToWaitingChildrenOutcome(
        jobId,
        this.contextFactory.getJobMgmtContext(),
        token,
        opts
      );
    } finally {
      this.syncJobTimeout(jobId);
    }
  }

  async moveToWaitingChildren(
    jobId: JobId,
    token?: string,
    opts?: jobTransitions.MoveToWaitingChildrenOpts
  ): Promise<boolean> {
    return (await this.moveToWaitingChildrenOutcome(jobId, token, opts)) === 'moved';
  }

  async extendLock(
    jobId: JobId | string,
    token: string | null,
    duration: number
  ): Promise<boolean> {
    assertLockDuration(duration, 'duration');
    const targetId = typeof jobId === 'string' ? (jobId as JobId) : jobId;
    const context = this.contextFactory.getLockContext();
    if (token) return lockMgr.renewJobLock(targetId, token, context, duration);
    const lock = lockMgr.getLockInfo(targetId, context);
    return lock ? lockMgr.renewJobLock(targetId, lock.token, context, duration) : false;
  }

  async discard(jobId: JobId, token?: string): Promise<boolean> {
    try {
      this.assertLeaseToken(jobId, token, this.contextFactory.getLockContext());
      return await jobMgmt.discardJob(jobId, this.contextFactory.getJobMgmtContext(), token);
    } finally {
      this.syncJobTimeout(jobId);
    }
  }
}
