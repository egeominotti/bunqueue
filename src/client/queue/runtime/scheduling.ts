import type {
  GetDependenciesOpts,
  JobDependencies,
  JobDependenciesCount,
  MoveToDelayedOpts,
} from '../../types';
import * as bullmqCompatOps from '../bullmqCompat';
import * as deduplicationOps from '../deduplication';
import * as jobMoveOps from '../jobMove';
import * as jobWaitOps from '../../jobWait';
import * as schedulerOps from '../scheduler';
import type { JobTemplate, RepeatOpts, SchedulerInfo } from '../scheduler';
import { QueueConfiguration } from './configuration';

/** Scheduler, deduplication, job-transition, and dependency operations. */
export class QueueScheduling<
  T = unknown,
  R = unknown,
  N extends string = string,
> extends QueueConfiguration<T, R, N> {
  upsertJobScheduler(
    schedulerId: string,
    repeatOpts: RepeatOpts,
    jobTemplate?: JobTemplate<T, N>
  ): Promise<SchedulerInfo | null> {
    return schedulerOps.upsertJobScheduler(
      {
        ...this.ctx,
        defaultJobOptions: this.opts.defaultJobOptions,
        repeatStrategy: this.opts.settings?.repeatStrategy,
      },
      schedulerId,
      repeatOpts,
      jobTemplate
    );
  }

  removeJobScheduler(schedulerId: string) {
    return schedulerOps.removeJobScheduler(this.ctx, schedulerId);
  }

  getJobScheduler(schedulerId: string) {
    return schedulerOps.getJobScheduler(this.ctx, schedulerId);
  }

  getJobSchedulers(start?: number, end?: number, asc?: boolean) {
    return schedulerOps.getJobSchedulers(this.ctx, start, end, asc);
  }

  getJobSchedulersCount() {
    return schedulerOps.getJobSchedulersCount(this.ctx);
  }

  getDeduplicationJobId(deduplicationId: string) {
    return deduplicationOps.getDeduplicationJobId(this.ctx, deduplicationId);
  }

  removeDeduplicationKey(deduplicationId: string) {
    return deduplicationOps.removeDeduplicationKey(this.ctx, deduplicationId);
  }

  /** @deprecated Use `getDeduplicationJobId` instead (BullMQ v5 alias). */
  getDebounceJobId(debounceId: string) {
    return this.getDeduplicationJobId(debounceId);
  }

  /** @deprecated Use `removeDeduplicationKey` instead (BullMQ v5 alias). */
  removeDebounceKey(debounceId: string) {
    return this.removeDeduplicationKey(debounceId);
  }

  moveJobToCompleted(id: string, returnValue: unknown, token?: string) {
    return jobMoveOps.moveJobToCompleted(this.moveCtx, id, returnValue, token);
  }

  moveJobToFailed(id: string, error: Error, token?: string) {
    return jobMoveOps.moveJobToFailed(this.moveCtx, id, error, token);
  }

  moveJobToWait(id: string, token?: string) {
    return jobMoveOps.moveJobToWait(this.moveCtx, id, token);
  }

  moveJobToDelayed(id: string, timestamp: number, token?: string, opts?: MoveToDelayedOpts) {
    return jobMoveOps.moveJobToDelayed(this.moveCtx, id, timestamp, token, opts);
  }

  moveJobToWaitingChildren(
    id: string,
    token?: string,
    opts?: { child?: { id: string; queue: string } }
  ) {
    return jobMoveOps.moveJobToWaitingChildren(this.moveCtx, id, token, opts);
  }

  waitJobUntilFinished(id: string, queueEvents: unknown, ttl?: number) {
    return jobWaitOps.waitJobUntilFinished(this.moveCtx, id, queueEvents, ttl);
  }

  getJobDependencies(id: string, opts?: GetDependenciesOpts): Promise<JobDependencies> {
    return bullmqCompatOps.getJobDependencies(this.addCtx as never, id, opts);
  }

  getJobDependenciesCount(id: string, opts?: GetDependenciesOpts): Promise<JobDependenciesCount> {
    return bullmqCompatOps.getJobDependenciesCount(this.addCtx as never, id, opts);
  }

  getDependencies(
    parentId: string,
    type?: 'processed' | 'unprocessed' | 'failed' | 'ignored',
    start?: number,
    end?: number
  ) {
    return bullmqCompatOps.getDependencies(this.addCtx as never, parentId, type, start, end);
  }
}
