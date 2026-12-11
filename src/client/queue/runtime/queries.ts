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
import * as groupOps from '../operations/groups';
import { normalizeGroupId } from '../../groupId';
import { safeEmitQueueEvent } from '../types/events';
import { QueueState } from './state';

/** Job creation, lookup, state-listing, and count operations. */
export class QueueQueries<T = unknown, R = unknown, N extends string = string> extends QueueState<
  T,
  R,
  N
> {
  getGroupJobsCount(groupId: string): Promise<number> {
    return groupOps.getGroupJobsCount(this.ctx, groupId);
  }

  getGroupsJobsCount(maxCount?: number): Promise<number> {
    return groupOps.getGroupsJobsCount(this.ctx, maxCount);
  }

  getGroupActiveCount(groupId: string): Promise<number> {
    return groupOps.getGroupActiveCount(this.ctx, groupId);
  }

  setGroupRateLimit(groupId: string, max: number, duration: number): Promise<void> {
    return groupOps.setGroupRateLimit(this.ctx, groupId, max, duration);
  }

  getGroupRateLimit(groupId: string): Promise<{ max: number; duration: number } | null> {
    return groupOps.getGroupRateLimit(this.ctx, groupId);
  }

  removeGroupRateLimit(groupId: string): Promise<number> {
    return groupOps.removeGroupRateLimit(this.ctx, groupId);
  }

  getGroupRateLimitTtl(groupId: string, maxJobs?: number): Promise<number> {
    return groupOps.getGroupRateLimitTtl(this.ctx, groupId, maxJobs);
  }

  setGroupConcurrency(groupId: string, concurrency: number): Promise<void> {
    return groupOps.setGroupConcurrency(this.ctx, groupId, concurrency);
  }

  getGroupConcurrency(groupId: string): Promise<number | null> {
    return groupOps.getGroupConcurrency(this.ctx, groupId);
  }

  removeGroupConcurrency(groupId: string): Promise<number> {
    return groupOps.removeGroupConcurrency(this.ctx, groupId);
  }

  pauseGroup(groupId: string): Promise<boolean> {
    return groupOps.pauseGroup(this.ctx, groupId);
  }

  resumeGroup(groupId: string): Promise<boolean> {
    return groupOps.resumeGroup(this.ctx, groupId);
  }

  isGroupPaused(groupId: string): Promise<boolean> {
    return groupOps.isGroupPaused(this.ctx, groupId);
  }

  async getGroupJobs(groupId: string, start = 0, end = -1): Promise<Job<T, R, N>[]> {
    const normalized = normalizeGroupId(groupId);
    const jobs = (await this.getJobsAsync({
      state: ['waiting', 'prioritized', 'delayed'],
      start: 0,
      end: -1,
      asc: true,
    })) as Job<T, R, N>[];
    const grouped = jobs.filter((job) => String(job.opts.group?.id) === normalized);
    return grouped.slice(start, end < 0 ? undefined : end + 1);
  }

  async getCountsPerPriorityForGroup(groupId: string): Promise<Record<number, number>> {
    const counts: Record<number, number> = {};
    for (const job of await this.getGroupJobs(groupId)) {
      counts[job.priority] = (counts[job.priority] ?? 0) + 1;
    }
    return counts;
  }

  add(name: N, data: T, opts?: JobOptions): Promise<Job<T, R, N>> {
    const defaultOpts = this.opts.defaultJobOptions;
    const isDurable = Boolean(opts?.durable ?? defaultOpts?.durable);
    const hasGroupMaxSize = (opts?.group?.maxSize ?? defaultOpts?.group?.maxSize) !== undefined;
    const hasParent = (opts?.parent ?? defaultOpts?.parent) !== undefined;
    let pending: Promise<Job<T, R, N>>;
    if (this.addBatcher && !isDurable && !hasGroupMaxSize && !hasParent) {
      // Validate before batching: an invalid add must not fail the rest of its PUSHB.
      try {
        assertAddOptions(defaultOpts, opts);
      } catch (error) {
        return Promise.reject(error as Error);
      }
      pending = this.addBatcher.enqueue(name, data, opts) as Promise<Job<T, R, N>>;
    } else {
      pending = addOps.add(this.addCtx, name, data, opts) as Promise<Job<T, R, N>>;
    }
    if (this.listenerCount('waiting') === 0) return pending;
    return pending.then((job) => {
      safeEmitQueueEvent(this, 'waiting', job);
      return job;
    });
  }

  addBulk(jobs: Array<{ name: N; data: T; opts?: JobOptions }>): Promise<Job<T, R, N>[]> {
    const pending = addOps.addBulk(this.addCtx, jobs) as Promise<Job<T, R, N>[]>;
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
