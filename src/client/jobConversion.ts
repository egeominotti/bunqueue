import type { DlqEntry as InternalDlqEntry } from '../domain/types/dlq';
import type { Job as InternalJob } from '../domain/types/job';
import type {
  Job,
  JobStateType,
  JobOptions,
  RepeatOptions,
  JobJson,
  JobJsonRaw,
  ChangePriorityOpts,
  GetDependenciesOpts,
  DlqEntry,
} from './types';
import {
  buildBackoffOpts,
  buildJobJson,
  buildJobJsonRaw,
  buildJobOpts,
  buildParentKey,
  buildParentOpts,
  buildRepeatJobKey,
  buildRepeatOpts,
  extractParent,
  resolvePublicJobPayload,
  setJobOptsProperty,
} from './jobHelpers';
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
  readonly opts!: JobOptions;
  readonly token?: string;
  readonly processedBy?: string;
  readonly deduplicationId?: string;
  readonly repeatJobKey?: string;
  readonly attemptsStarted: number;
  readonly #ctx: JobContext;
  readonly #parentOpts: { id: string; queue: string } | undefined;
  readonly #repeatOpts: RepeatOptions | undefined;
  readonly #backoffOpts: JobOptions['backoff'];
  readonly #lifo: boolean;
  readonly #uniqueKey: string | null;
  #opts: JobOptions | undefined;

  static readonly #lazyOpts: PropertyDescriptor = {
    get(this: PublicJob<unknown>): JobOptions {
      const value = (this.#opts ??= buildJobOpts(
        this.#ctx.job,
        this.priority,
        this.delay,
        this.#parentOpts,
        this.#repeatOpts,
        this.#backoffOpts,
        this.#lifo,
        this.#uniqueKey
      ));
      return setJobOptsProperty(this, value);
    },
    set(this: PublicJob<unknown>, value: JobOptions): void {
      if (Object.isFrozen(this)) throw new TypeError("Cannot assign to read only property 'opts'");
      this.#opts = setJobOptsProperty(this, value);
    },
    enumerable: true,
    configurable: true,
  };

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
    this.#parentOpts = buildParentOpts(job);
    this.#repeatOpts = buildRepeatOpts(job.repeat);
    this.#backoffOpts = buildBackoffOpts(job);
    this.#lifo = job.lifo;
    this.#uniqueKey = job.uniqueKey;
    Object.defineProperty(this, 'opts', PublicJob.#lazyOpts);
    this.token = ctx.token;
    this.processedBy = ctx.processedBy ?? job.processedBy;
    this.deduplicationId = job.customId ?? job.uniqueKey ?? undefined;
    this.repeatJobKey = buildRepeatJobKey(job);
    this.attemptsStarted = job.attempts;
    this.#ctx = ctx;
  }

  updateProgress(progress: number | object, message?: string): Promise<void> {
    return this.#ctx.updateProgress?.(this.id, progress, message) ?? Promise.resolve();
  }
  log(message: string): Promise<void> {
    return this.#ctx.log?.(this.id, message) ?? Promise.resolve();
  }
  stream(data: unknown, opts?: { readonly event?: string }) {
    return (
      this.#ctx.stream?.(this.id, data, opts) ?? Promise.reject(new Error('stream: no connection'))
    );
  }
  getState(): Promise<JobStateType> {
    return this.#ctx.getState?.(this.id) ?? Promise.resolve('unknown' as JobStateType);
  }
  remove(): Promise<void> {
    return this.#ctx.remove?.(this.id) ?? Promise.resolve();
  }
  retry(): Promise<void> {
    return this.#ctx.retry?.(this.id) ?? Promise.resolve();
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
    return this.#ctx.updateData?.(this.id, data) ?? Promise.resolve();
  }
  promote(): Promise<void> {
    return this.#ctx.promote?.(this.id) ?? Promise.resolve();
  }
  changeDelay(delay: number): Promise<void> {
    return this.#ctx.changeDelay?.(this.id, delay) ?? Promise.resolve();
  }
  changePriority(prioOpts: ChangePriorityOpts): Promise<void> {
    return this.#ctx.changePriority?.(this.id, prioOpts) ?? Promise.resolve();
  }
  extendLock(lockToken: string, duration: number): Promise<number> {
    return this.#ctx.extendLock?.(this.id, lockToken, duration) ?? Promise.resolve(0);
  }
  clearLogs(keepLogs?: number): Promise<void> {
    return this.#ctx.clearLogs?.(this.id, keepLogs) ?? Promise.resolve();
  }
  getDependencies(depOpts?: GetDependenciesOpts) {
    return (
      this.#ctx.getDependencies?.(this.id, depOpts) ??
      Promise.resolve({ processed: {}, unprocessed: [] })
    );
  }
  getDependenciesCount(depOpts?: GetDependenciesOpts) {
    return (
      this.#ctx.getDependenciesCount?.(this.id, depOpts) ??
      Promise.resolve({ processed: 0, unprocessed: 0 })
    );
  }
  moveToCompleted(returnValue: unknown, lockToken?: string, _fetchNext?: boolean) {
    return this.#ctx.moveToCompleted?.(this.id, returnValue, lockToken) ?? Promise.resolve(null);
  }
  moveToFailed(error: Error, lockToken?: string, _fetchNext?: boolean) {
    return this.#ctx.moveToFailed?.(this.id, error, lockToken) ?? Promise.resolve();
  }
  moveToWait(lockToken?: string) {
    return this.#ctx.moveToWait?.(this.id, lockToken) ?? Promise.resolve(false);
  }
  moveToDelayed(timestamp: number, lockToken?: string) {
    return this.#ctx.moveToDelayed?.(this.id, timestamp, lockToken) ?? Promise.resolve();
  }
  moveToWaitingChildren(lockToken?: string, moveOpts?: { child?: { id: string; queue: string } }) {
    return (
      this.#ctx.moveToWaitingChildren?.(this.id, lockToken, moveOpts) ?? Promise.resolve(false)
    );
  }
  waitUntilFinished(queueEvents: unknown, ttl?: number) {
    return (
      this.#ctx.waitUntilFinished?.(this.id, queueEvents, ttl) ??
      Promise.reject(new Error('waitUntilFinished: no connection'))
    );
  }
  discard(): void {
    this.#ctx.discard?.(this.id);
  }
  getFailedChildrenValues(): Promise<Record<string, string>> {
    return this.#ctx.getFailedChildrenValues?.(this.id) ?? Promise.resolve({});
  }
  getIgnoredChildrenFailures(): Promise<Record<string, string>> {
    return this.#ctx.getIgnoredChildrenFailures?.(this.id) ?? Promise.resolve({});
  }
  removeChildDependency(): Promise<boolean> {
    return this.#ctx.removeChildDependency?.(this.id) ?? Promise.resolve(false);
  }
  removeDeduplicationKey(): Promise<boolean> {
    return (
      this.#ctx.removeDeduplicationKey?.(this.id) ??
      Promise.reject(
        new Error('removeDeduplicationKey is not implemented — no server primitive available')
      )
    );
  }
  removeUnprocessedChildren(): Promise<void> {
    return this.#ctx.removeUnprocessedChildren?.(this.id) ?? Promise.resolve();
  }
  toJSON(): JobJson<T> {
    return buildJobJson(this, this.#ctx.job);
  }
  asJSON(): JobJsonRaw {
    return buildJobJsonRaw(this, this.#ctx.job);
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
