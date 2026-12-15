import type { DlqEntry as InternalDlqEntry } from '../domain/types/dlq';
import type { Job as InternalJob } from '../domain/types/job';
import { Job } from './job';
import { bindJobRawPrefix } from './jobClone';
import type {
  JobStateType,
  JobOptions,
  RepeatOptions,
  JobJson,
  JobJsonRaw,
  ChangePriorityOpts,
  GetDependenciesOpts,
  DlqEntry,
} from './types';
import type { MoveToDelayedOpts, RetryJobOpts } from './types/job';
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

class PublicJob<T, R = unknown, N extends string = string> extends Job<T, R, N> {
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
    super();
    const { job, name } = ctx;
    const rawName = job.name;
    const rawData = job.data;
    const userData =
      typeof rawName === 'string' && rawName.length > 0 && rawName.length <= 256
        ? rawData
        : resolvePublicJobPayload(job).data;
    const hasParentMeta =
      job.parentId !== null ||
      (typeof rawData === 'object' &&
        rawData !== null &&
        (rawData as Record<string, unknown>).__parentQueue !== undefined);
    this.id = String(job.id);
    this.name = name as N;
    this.data = userData as T;
    this.queueName = job.queue;
    this.attemptsMade = job.attempts;
    this.timestamp = job.createdAt;
    this.progress = job.progress;
    this.parent = hasParentMeta ? extractParent(rawData) : undefined;
    this.delay = job.runAt > job.createdAt ? job.runAt - job.createdAt : 0;
    this.processedOn = job.startedAt ?? undefined;
    this.finishedOn = job.completedAt ?? undefined;
    this.stacktrace = ctx.stacktrace ?? job.stacktrace ?? null;
    this.returnvalue = (ctx.returnvalue !== undefined ? ctx.returnvalue : job.checkpointResult) as
      R | undefined;
    this.failedReason = ctx.failedReason;
    this.stalledCounter = job.stallCount;
    this.priority = job.priority;
    this.parentKey = hasParentMeta ? buildParentKey(job) : undefined;
    this.#parentOpts = hasParentMeta ? buildParentOpts(job) : undefined;
    this.#repeatOpts = buildRepeatOpts(job.repeat);
    this.#backoffOpts = buildBackoffOpts(job);
    this.#lifo = job.lifo;
    this.#uniqueKey = job.uniqueKey;
    Object.defineProperty(this, 'opts', PublicJob.#lazyOpts);
    this.token = ctx.token;
    this.processedBy = ctx.processedBy ?? job.processedBy;
    this.deduplicationId = job.customId ?? job.uniqueKey ?? undefined;
    this.repeatJobKey = buildRepeatJobKey(job);
    this.gid = job.groupId ?? undefined;
    this.deferredFailure = job.deferredFailure;
    this.attemptsStarted = job.attemptsStarted ?? job.attempts;
    if (ctx.prefix !== undefined) {
      this.prefix = ctx.prefix;
      bindJobRawPrefix(this, ctx.prefix);
    }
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
  remove(_opts?: { removeChildren?: boolean }): Promise<void> {
    return this.#ctx.remove?.(this.id) ?? Promise.resolve();
  }
  retry(state?: 'completed' | 'failed', opts?: RetryJobOpts): Promise<void> {
    return this.#ctx.retry?.(this.id, state, opts) ?? Promise.resolve();
  }
  override getChildrenValues<ChildR = unknown>(): Promise<Record<string, ChildR>> {
    const fn = this.#ctx.getChildrenValues;
    return fn ? (fn(this.id) as unknown as Promise<Record<string, ChildR>>) : Promise.resolve({});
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
  async updateData(data: T): Promise<void> {
    await this.#ctx.updateData?.(this.id, data);
    this.data = data;
  }
  promote(): Promise<void> {
    return this.#ctx.promote?.(this.id) ?? Promise.resolve();
  }
  changeDelay(delay: number): Promise<void> {
    return this.#ctx.changeDelay?.(this.id, delay) ?? Promise.resolve();
  }
  changePriority(prioOpts: ChangePriorityOpts): Promise<void> {
    const normalized = { priority: prioOpts.priority ?? 0, lifo: prioOpts.lifo };
    return this.#ctx.changePriority?.(this.id, normalized) ?? Promise.resolve();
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
  moveToDelayed(timestamp: number, lockToken?: string, opts?: MoveToDelayedOpts) {
    return this.#ctx.moveToDelayed?.(this.id, timestamp, lockToken, opts) ?? Promise.resolve();
  }
  moveToWaitingChildren(lockToken?: string, moveOpts?: { child?: { id: string; queue: string } }) {
    return (
      this.#ctx.moveToWaitingChildren?.(this.id, lockToken, moveOpts) ?? Promise.resolve(false)
    );
  }
  override waitUntilFinished(queueEvents: unknown, ttl?: number): Promise<R> {
    return (this.#ctx.waitUntilFinished?.(this.id, queueEvents, ttl) ??
      Promise.reject(new Error('waitUntilFinished: no connection'))) as Promise<R>;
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
  override toJSON(): JobJson<T, R, N> {
    return buildJobJson(this, this.#ctx.job) as JobJson<T, R, N>;
  }
  override asJSON(): JobJsonRaw {
    return buildJobJsonRaw(this, this.#ctx.job);
  }
}

/** Convert internal job to public job (with prototype-shared methods). */
export function createPublicJob<T, R = unknown, N extends string = string>(
  opts: CreatePublicJobOptions
): Job<T, R, N> {
  return new PublicJob<T, R, N>(opts);
}

/** Simple public job without methods (for Queue.getJob). */
export function toPublicJob<T, R = unknown, N extends string = string>(
  opts: ToPublicJobOptions
): Job<T, R, N> {
  return new PublicJob<T, R, N>(opts);
}

/** Convert internal DLQ entry to public DLQ entry */
export function toDlqEntry<T, R = unknown, N extends string = string>(
  entry: InternalDlqEntry,
  methods: PublicJobMethodContext
): DlqEntry<T, R, N> {
  return convertDlqEntry(entry, methods, (options) =>
    createPublicJob<T, R, N>(options)
  ) as DlqEntry<T, R, N>;
}
