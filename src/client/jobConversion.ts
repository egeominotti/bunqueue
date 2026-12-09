import type { DlqEntry as InternalDlqEntry } from '../domain/types/dlq';
import type { Job as InternalJob } from '../domain/types/job';
import type {
  Job,
  JobStateType,
  JobOptions,
  JobJson,
  JobJsonRaw,
  ChangePriorityOpts,
  GetDependenciesOpts,
  DlqEntry,
} from './types';
import {
  buildJobOpts,
  buildParentKey,
  buildRepeatJobKey,
  extractParent,
  resolvePublicJobPayload,
} from './jobHelpers';
import { serializeReturnvalue } from './queue/jobMetadata';
import { convertDlqEntry } from './dlqConversion';
import type {
  CreatePublicJobOptions,
  PublicJobMethodContext,
  ToPublicJobOptions,
} from './jobConversionTypes';

export type {
  CreatePublicJobOptions,
  PublicJobMethodContext,
  ToPublicJobOptions,
} from './jobConversionTypes';

type JobContext = (CreatePublicJobOptions | ToPublicJobOptions) & {
  job: InternalJob;
  stacktrace?: string[] | null;
  token?: string;
  processedBy?: string;
  returnvalue?: unknown;
  failedReason?: string;
};

class PublicJob<T> implements Job<T> {
  readonly id: string;
  readonly name: string;
  readonly data: T;
  readonly queueName: string;
  readonly attemptsMade: number;
  readonly timestamp: number;
  progress: number;
  readonly parent?: { id: string; queueQualifiedName: string };
  readonly delay: number;
  readonly processedOn?: number;
  readonly finishedOn?: number;
  readonly stacktrace: string[] | null;
  returnvalue?: unknown;
  readonly failedReason?: string;
  readonly stalledCounter: number;
  readonly priority: number;
  readonly parentKey?: string;
  readonly opts: JobOptions;
  readonly token?: string;
  readonly processedBy?: string;
  readonly deduplicationId?: string;
  readonly repeatJobKey?: string;
  readonly attemptsStarted: number;
  readonly #ctx: JobContext;

  constructor(ctx: JobContext) {
    const { job, name } = ctx;
    const payload = resolvePublicJobPayload(job);
    this.id = String(job.id);
    this.name = name;
    this.data = payload.data as T;
    this.queueName = job.queue;
    this.attemptsMade = job.attempts;
    this.timestamp = job.createdAt;
    this.progress = job.progress;
    this.parent = extractParent(job.data);
    this.delay = job.runAt > job.createdAt ? job.runAt - job.createdAt : 0;
    this.processedOn = job.startedAt ?? undefined;
    this.finishedOn = job.completedAt ?? undefined;
    this.stacktrace = ctx.stacktrace ?? job.stacktrace ?? null;
    this.returnvalue = ctx.returnvalue;
    this.failedReason = ctx.failedReason;
    this.stalledCounter = job.stallCount;
    this.priority = job.priority;
    this.parentKey = buildParentKey(job);
    this.opts = buildJobOpts(job);
    this.token = ctx.token;
    this.processedBy = ctx.processedBy ?? job.processedBy;
    this.deduplicationId = job.customId ?? job.uniqueKey ?? undefined;
    this.repeatJobKey = buildRepeatJobKey(job);
    this.attemptsStarted = job.attempts;
    this.#ctx = ctx;
  }

  updateProgress(progress: number | object, message?: string): Promise<void> {
    const fn = this.#ctx.updateProgress;
    return fn ? fn(this.id, progress, message) : Promise.resolve();
  }
  log(message: string): Promise<void> {
    const fn = this.#ctx.log;
    return fn ? fn(this.id, message) : Promise.resolve();
  }
  stream(data: unknown, opts?: { readonly event?: string }) {
    const fn = this.#ctx.stream;
    return fn ? fn(this.id, data, opts) : Promise.reject(new Error('stream: no connection'));
  }
  getState(): Promise<JobStateType> {
    const fn = this.#ctx.getState;
    return fn ? fn(this.id) : Promise.resolve('unknown' as JobStateType);
  }
  remove(): Promise<void> {
    const fn = this.#ctx.remove;
    return fn ? fn(this.id) : Promise.resolve();
  }
  retry(): Promise<void> {
    const fn = this.#ctx.retry;
    return fn ? fn(this.id) : Promise.resolve();
  }
  getChildrenValues<R = unknown>(): Promise<Record<string, R>> {
    const fn = this.#ctx.getChildrenValues;
    return fn ? (fn(this.id) as unknown as Promise<Record<string, R>>) : Promise.resolve({});
  }
  async isWaiting(): Promise<boolean> {
    return (await this.getState()) === 'waiting';
  }
  async isActive(): Promise<boolean> {
    return (await this.getState()) === 'active';
  }
  async isDelayed(): Promise<boolean> {
    return (await this.getState()) === 'delayed';
  }
  async isCompleted(): Promise<boolean> {
    return (await this.getState()) === 'completed';
  }
  async isFailed(): Promise<boolean> {
    return (await this.getState()) === 'failed';
  }
  async isWaitingChildren(): Promise<boolean> {
    return (await this.getState()) === 'waiting-children';
  }
  updateData(data: T): Promise<void> {
    const fn = this.#ctx.updateData;
    return fn ? fn(this.id, data) : Promise.resolve();
  }
  promote(): Promise<void> {
    const fn = this.#ctx.promote;
    return fn ? fn(this.id) : Promise.resolve();
  }
  changeDelay(delay: number): Promise<void> {
    const fn = this.#ctx.changeDelay;
    return fn ? fn(this.id, delay) : Promise.resolve();
  }
  changePriority(prioOpts: ChangePriorityOpts): Promise<void> {
    const fn = this.#ctx.changePriority;
    return fn ? fn(this.id, prioOpts) : Promise.resolve();
  }
  extendLock(lockToken: string, duration: number): Promise<number> {
    const fn = this.#ctx.extendLock;
    return fn ? fn(this.id, lockToken, duration) : Promise.resolve(0);
  }
  clearLogs(keepLogs?: number): Promise<void> {
    const fn = this.#ctx.clearLogs;
    return fn ? fn(this.id, keepLogs) : Promise.resolve();
  }
  getDependencies(depOpts?: GetDependenciesOpts) {
    const fn = this.#ctx.getDependencies;
    return fn ? fn(this.id, depOpts) : Promise.resolve({ processed: {}, unprocessed: [] });
  }
  getDependenciesCount(depOpts?: GetDependenciesOpts) {
    const fn = this.#ctx.getDependenciesCount;
    return fn ? fn(this.id, depOpts) : Promise.resolve({ processed: 0, unprocessed: 0 });
  }
  moveToCompleted(returnValue: unknown, lockToken?: string, _fetchNext?: boolean) {
    const fn = this.#ctx.moveToCompleted;
    return fn ? fn(this.id, returnValue, lockToken) : Promise.resolve(null);
  }
  moveToFailed(error: Error, lockToken?: string, _fetchNext?: boolean) {
    const fn = this.#ctx.moveToFailed;
    return fn ? fn(this.id, error, lockToken) : Promise.resolve();
  }
  moveToWait(lockToken?: string) {
    const fn = this.#ctx.moveToWait;
    return fn ? fn(this.id, lockToken) : Promise.resolve(false);
  }
  moveToDelayed(timestamp: number, lockToken?: string) {
    const fn = this.#ctx.moveToDelayed;
    return fn ? fn(this.id, timestamp, lockToken) : Promise.resolve();
  }
  moveToWaitingChildren(lockToken?: string, moveOpts?: { child?: { id: string; queue: string } }) {
    const fn = this.#ctx.moveToWaitingChildren;
    return fn ? fn(this.id, lockToken, moveOpts) : Promise.resolve(false);
  }
  waitUntilFinished(queueEvents: unknown, ttl?: number) {
    const fn = this.#ctx.waitUntilFinished;
    return fn
      ? fn(this.id, queueEvents, ttl)
      : Promise.reject(new Error('waitUntilFinished: no connection'));
  }
  discard(): void {
    this.#ctx.discard?.(this.id);
  }
  getFailedChildrenValues(): Promise<Record<string, string>> {
    const fn = this.#ctx.getFailedChildrenValues;
    return fn ? fn(this.id) : Promise.resolve({});
  }
  getIgnoredChildrenFailures(): Promise<Record<string, string>> {
    const fn = this.#ctx.getIgnoredChildrenFailures;
    return fn ? fn(this.id) : Promise.resolve({});
  }
  removeChildDependency(): Promise<boolean> {
    const fn = this.#ctx.removeChildDependency;
    return fn ? fn(this.id) : Promise.resolve(false);
  }
  removeDeduplicationKey(): Promise<boolean> {
    const fn = this.#ctx.removeDeduplicationKey;
    return fn
      ? fn(this.id)
      : Promise.reject(
          new Error('removeDeduplicationKey is not implemented — no server primitive available')
        );
  }
  removeUnprocessedChildren(): Promise<void> {
    const fn = this.#ctx.removeUnprocessedChildren;
    return fn ? fn(this.id) : Promise.resolve();
  }
  toJSON(): JobJson<T> {
    const job = this.#ctx.job;
    return {
      id: this.id,
      name: this.name,
      data: this.data,
      opts: this.opts,
      progress: job.progress,
      delay: this.delay,
      timestamp: this.timestamp,
      attemptsMade: job.attempts,
      stacktrace: this.stacktrace,
      returnvalue: this.returnvalue,
      failedReason: this.failedReason,
      finishedOn: job.completedAt ?? undefined,
      processedOn: job.startedAt ?? undefined,
      queueQualifiedName: `bull:${job.queue}`,
      parentKey: this.parentKey,
    };
  }
  asJSON(): JobJsonRaw {
    const job = this.#ctx.job;
    return {
      id: this.id,
      name: this.name,
      data: JSON.stringify(this.data),
      opts: JSON.stringify(this.opts),
      progress: JSON.stringify(job.progress),
      delay: String(this.delay),
      timestamp: String(this.timestamp),
      attemptsMade: String(job.attempts),
      stacktrace: this.stacktrace ? JSON.stringify(this.stacktrace) : null,
      returnvalue: serializeReturnvalue(this.returnvalue),
      failedReason: this.failedReason,
      finishedOn: job.completedAt ? String(job.completedAt) : undefined,
      processedOn: job.startedAt ? String(job.startedAt) : undefined,
      parentKey: this.parentKey,
    };
  }
}

/** Convert internal job to public job (with prototype-shared methods). */
export function createPublicJob<T>(opts: CreatePublicJobOptions): Job<T> {
  return new PublicJob<T>(opts);
}

/** Simple public job without methods (for Queue.getJob). */
export function toPublicJob<T>(opts: ToPublicJobOptions): Job<T> {
  return new PublicJob<T>(opts);
}

/** Convert internal DLQ entry to public DLQ entry */
export function toDlqEntry<T>(
  entry: InternalDlqEntry,
  methods: PublicJobMethodContext
): DlqEntry<T> {
  return convertDlqEntry(entry, methods, (options) => createPublicJob<T>(options));
}
