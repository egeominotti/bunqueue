import type {
  GetJobStreamOptions,
  Job,
  JobOptions,
  JobStateType,
  JobStreamEvent,
  JobStreamResult,
  StreamJobOptions,
} from '../../types';
import * as countsOps from '../operations/counts';
import * as addOps from '../operations/add';
import { assertAddOptions } from '../operations/add/validation';
import * as jobStreamOps from '../operations/jobStream';
import * as queryOps from '../operations/query';
import * as queryStateOps from '../operations/queryStates';
import { safeEmitQueueEvent } from '../types/events';
import { traceProducerAdd, traceProducerAddBulk } from '../../telemetryHelpers';
import { QueueGroups } from './groups';

export type JobRangeType = JobStateType | 'wait' | 'paused';

/** Job creation, lookup, state-listing, and count operations. */
export class QueueQueries<T = unknown, R = unknown, N extends string = string> extends QueueGroups<
  T,
  R,
  N
> {
  add(name: N, data: T, opts?: JobOptions): Promise<Job<T, R, N>> {
    const defaultOpts = this.opts.defaultJobOptions;
    const pending = traceProducerAdd(
      this.opts.telemetry,
      this.queueKey,
      name,
      opts,
      defaultOpts?.telemetry,
      (effectiveOpts) => {
        const isDurable = Boolean(effectiveOpts?.durable ?? defaultOpts?.durable);
        const hasGroupMaxSize =
          (effectiveOpts?.group?.maxSize ?? defaultOpts?.group?.maxSize) !== undefined;
        const hasParent = (effectiveOpts?.parent ?? defaultOpts?.parent) !== undefined;
        if (this.addBatcher && !isDurable && !hasGroupMaxSize && !hasParent) {
          // Validate before batching: an invalid add must not fail the rest of its PUSHB.
          try {
            assertAddOptions(defaultOpts, effectiveOpts);
          } catch (error) {
            return Promise.reject(error as Error);
          }
          return this.addBatcher.enqueue(name, data, effectiveOpts) as Promise<Job<T, R, N>>;
        }
        return addOps.add(this.addCtx, name, data, effectiveOpts) as Promise<Job<T, R, N>>;
      }
    );
    if (this.listenerCount('waiting') === 0) return pending;
    return pending.then((job) => {
      safeEmitQueueEvent(this, 'waiting', job);
      return job;
    });
  }

  addBulk(jobs: Array<{ name: N; data: T; opts?: JobOptions }>): Promise<Job<T, R, N>[]> {
    const pending = traceProducerAddBulk(
      this.opts.telemetry,
      this.queueKey,
      jobs,
      this.opts.defaultJobOptions?.telemetry,
      (tracedJobs) => addOps.addBulk(this.addCtx, tracedJobs) as Promise<Job<T, R, N>[]>
    );
    if (this.listenerCount('waiting') === 0) return pending;
    return pending.then((added) => {
      for (const job of added) safeEmitQueueEvent(this, 'waiting', job);
      return added;
    });
  }

  getJob(id: string): Promise<Job<T, R, N> | null> {
    return queryOps.getJob(this.queryCtx, id) as Promise<Job<T, R, N> | null>;
  }

  getJobState(id: string): Promise<JobStateType> {
    return queryOps.getJobState(this.queryCtx, id);
  }

  getChildrenValues(id: string): Promise<Record<string, unknown>> {
    return queryOps.getChildrenValues(this.queryCtx, id);
  }

  getJobStream(id: string, opts?: GetJobStreamOptions): Promise<JobStreamResult> {
    return jobStreamOps.getJobStream(this.ctx, id, opts);
  }

  streamJob(id: string, opts?: StreamJobOptions): AsyncIterable<JobStreamEvent> {
    return jobStreamOps.streamJob(this.ctx, this.opts.connection, id, opts);
  }

  getJobs(opts?: queryOps.GetJobsOptions): Job<T, R, N>[];
  getJobs(types?: string | string[], start?: number, end?: number, asc?: boolean): Job<T, R, N>[];
  getJobs(
    optsOrTypes?: queryOps.GetJobsOptions | string | string[],
    start?: number,
    end?: number,
    asc?: boolean
  ): Job<T, R, N>[] {
    return queryOps.getJobs(
      this.queryCtx,
      queryStateOps.normalizeGetJobsOptions(optsOrTypes, start, end, asc)
    ) as Job<T, R, N>[];
  }

  getJobsAsync(opts?: queryOps.GetJobsOptions): Promise<Job<T, R, N>[]>;
  getJobsAsync(
    types?: string | string[],
    start?: number,
    end?: number,
    asc?: boolean
  ): Promise<Job<T, R, N>[]>;
  getJobsAsync(
    optsOrTypes?: queryOps.GetJobsOptions | string | string[],
    start?: number,
    end?: number,
    asc?: boolean
  ): Promise<Job<T, R, N>[]> {
    return queryOps.getJobsAsync(
      this.queryCtx,
      queryStateOps.normalizeGetJobsOptions(optsOrTypes, start, end, asc)
    ) as Promise<Job<T, R, N>[]>;
  }

  /** Return job IDs in inclusive `[start, end]` range for the requested state(s) (BullMQ v6). */
  async getRanges(
    types: JobRangeType[] | JobRangeType = ['waiting', 'active', 'delayed'],
    start = 0,
    end = -1,
    asc = false
  ): Promise<string[]> {
    if (Array.isArray(types) && types.length === 0) return [];
    if (!Number.isFinite(start) || !Number.isFinite(end)) return [];
    const normStart = Math.trunc(start);
    const normEnd = Math.trunc(end);
    if (normStart >= 0 && normEnd >= 0 && normEnd < normStart) return [];
    if (normStart < 0 || (normEnd < 0 && normEnd !== -1)) {
      const jobs = await this.getJobsAsync(types, 0, -1, asc);
      const from = normStart < 0 ? Math.max(0, jobs.length + normStart) : normStart;
      const to = normEnd < 0 ? jobs.length + normEnd : normEnd;
      if (to < from) return [];
      return jobs.slice(from, to + 1).map((job) => job.id);
    }
    const exclusiveEnd = normEnd === -1 ? -1 : normEnd + 1;
    const jobs = await this.getJobsAsync(types, normStart, exclusiveEnd, asc);
    return jobs.map((job) => job.id);
  }

  getWaiting(start?: number, end?: number): Job<T, R, N>[] {
    return queryStateOps.getWaiting<T>(this.queryCtx, start, end) as Job<T, R, N>[];
  }

  getWaitingAsync(start?: number, end?: number): Promise<Job<T, R, N>[]> {
    return queryStateOps.getWaitingAsync<T>(this.queryCtx, start, end) as Promise<Job<T, R, N>[]>;
  }

  getDelayed(start?: number, end?: number): Job<T, R, N>[] {
    return queryStateOps.getDelayed<T>(this.queryCtx, start, end) as Job<T, R, N>[];
  }

  getDelayedAsync(start?: number, end?: number): Promise<Job<T, R, N>[]> {
    return queryStateOps.getDelayedAsync<T>(this.queryCtx, start, end) as Promise<Job<T, R, N>[]>;
  }

  getActive(start?: number, end?: number): Job<T, R, N>[] {
    return queryStateOps.getActive<T>(this.queryCtx, start, end) as Job<T, R, N>[];
  }

  getActiveAsync(start?: number, end?: number): Promise<Job<T, R, N>[]> {
    return queryStateOps.getActiveAsync<T>(this.queryCtx, start, end) as Promise<Job<T, R, N>[]>;
  }

  getCompleted(start?: number, end?: number): Job<T, R, N>[] {
    return queryStateOps.getCompleted<T>(this.queryCtx, start, end) as Job<T, R, N>[];
  }

  getCompletedAsync(start?: number, end?: number): Promise<Job<T, R, N>[]> {
    return queryStateOps.getCompletedAsync<T>(this.queryCtx, start, end) as Promise<Job<T, R, N>[]>;
  }

  getFailed(start?: number, end?: number): Job<T, R, N>[] {
    return queryStateOps.getFailed<T>(this.queryCtx, start, end) as Job<T, R, N>[];
  }

  getFailedAsync(start?: number, end?: number): Promise<Job<T, R, N>[]> {
    return queryStateOps.getFailedAsync<T>(this.queryCtx, start, end) as Promise<Job<T, R, N>[]>;
  }

  getJobCounts(): countsOps.JobCounts | Promise<countsOps.JobCounts>;
  getJobCounts(
    ...types: countsOps.JobCountType[]
  ): Record<string, number> | Promise<Record<string, number>>;
  getJobCounts(
    ...types: countsOps.JobCountType[]
  ):
    | countsOps.JobCounts
    | Record<string, number>
    | Promise<countsOps.JobCounts | Record<string, number>> {
    return types.length > 0
      ? countsOps.getJobCounts(this.ctx, ...types)
      : countsOps.getJobCounts(this.ctx);
  }

  getJobCountsAsync(): Promise<countsOps.JobCounts>;
  getJobCountsAsync(...types: countsOps.JobCountType[]): Promise<Record<string, number>>;
  getJobCountsAsync(
    ...types: countsOps.JobCountType[]
  ): Promise<countsOps.JobCounts | Record<string, number>> {
    return types.length > 0
      ? countsOps.getJobCountsAsync(this.ctx, ...types)
      : countsOps.getJobCountsAsync(this.ctx);
  }

  getJobCountByTypes(...types: countsOps.JobCountType[]): Promise<number> {
    return countsOps.getJobCountByTypes(this.ctx, ...types);
  }

  getWaitingCount() {
    return countsOps.getWaitingCount(this.ctx);
  }

  getActiveCount() {
    return countsOps.getActiveCount(this.ctx);
  }

  getCompletedCount() {
    return countsOps.getCompletedCount(this.ctx);
  }

  getFailedCount() {
    return countsOps.getFailedCount(this.ctx);
  }

  getDelayedCount() {
    return countsOps.getDelayedCount(this.ctx);
  }

  count() {
    return countsOps.count(this.ctx);
  }

  countAsync() {
    return countsOps.countAsync(this.ctx);
  }

  getCountsPerPriority() {
    return countsOps.getCountsPerPriority(this.ctx);
  }

  getCountsPerPriorityAsync() {
    return countsOps.getCountsPerPriorityAsync(this.ctx);
  }
}
