import type { JobStreamReceipt, StreamChunkOptions } from '../domain/types/jobStream';
import type {
  ChangePriorityOpts,
  GetDependenciesOpts,
  JobDependencies,
  JobDependenciesCount,
  JobJson,
  JobJsonRaw,
  JobJsonSandbox,
  JobQueueLike,
  JobQueueMethods,
  JobStateType,
  RemoveJobOpts,
  RetryJobOpts,
} from './types/job';
import type { JobOptions } from './types/options';
import { buildBaseJobJsonSandbox, hydrateJobFromJob } from './jobClone';
import { buildBaseJobJson, buildBaseJobJsonRaw, hydrateJobFromJson } from './jobJson';

export type { JobQueueLike, JobQueueMethods } from './types/job';

/** Module-private queue & batch bindings so `class Job` stays structurally typed (zero private fields). */
const jobQueueBindings = new WeakMap<object, JobQueueMethods>();
const jobBatchBindings = new WeakMap<object, Job<unknown, unknown, string>[]>();

function queueFor(job: object): JobQueueMethods | undefined {
  return jobQueueBindings.get(job);
}

/** Public BullMQ-compatible runtime `Job` class and static helpers. */
export class Job<T = unknown, R = unknown, N extends string = string> {
  /** BullMQ v5 maximum priority limit (`2^21 = 2,097,152`). */
  static readonly PRIORITY_LIMIT = 2_097_152;

  id!: string;
  name!: N;
  data!: T;
  queueName!: string;
  attemptsMade!: number;
  timestamp!: number;
  progress!: number;
  returnvalue?: R;
  failedReason?: string;
  parent?: { id: string; queueQualifiedName: string };
  delay!: number;
  processedOn?: number;
  finishedOn?: number;
  stacktrace!: string[] | null;
  stalledCounter!: number;
  priority!: number;
  parentKey?: string;
  opts!: JobOptions;
  token?: string;
  processedBy?: string;
  deduplicationId?: string;
  repeatJobKey?: string;
  gid?: string;
  attemptsStarted!: number;
  setAsFailed?: (error: Error) => void;

  constructor(queue?: JobQueueMethods, name?: N, data?: T, opts: JobOptions = {}, id = '') {
    if (arguments.length === 0) return;
    if (queue) jobQueueBindings.set(this, queue);
    this.id = id;
    this.name = (name ?? '') as N;
    this.data = data as T;
    this.queueName = queue?.name ?? '';
    this.attemptsMade = 0;
    this.attemptsStarted = 0;
    this.timestamp = opts.timestamp ?? Date.now();
    this.progress = 0;
    this.delay = typeof opts.delay === 'number' && opts.delay > 0 ? opts.delay : 0;
    this.stacktrace = null;
    this.stalledCounter = 0;
    this.priority = typeof opts.priority === 'number' ? opts.priority : 0;
    this.opts = opts;
    this.deduplicationId = opts.jobId ?? opts.deduplication?.id;
    this.gid = opts.group?.id !== undefined ? String(opts.group.id) : undefined;
  }

  static async fromId<T = unknown, R = unknown, N extends string = string>(
    queue: JobQueueLike<T, R, N>,
    jobId: string
  ): Promise<Job<T, R, N> | undefined> {
    if (!jobId) return undefined;
    return (await queue.getJob(jobId)) ?? undefined;
  }

  static fromJSON<T = unknown, R = unknown, N extends string = string>(
    queue: JobQueueMethods,
    json: JobJsonRaw | JobJson<T, R, N> | Record<string, unknown>,
    jobId?: string
  ): Job<T, R, N> {
    const job = new Job<T, R, N>();
    hydrateJobFromJson<T, R, N>(job, queue?.name ?? '', json, jobId);
    if (queue) jobQueueBindings.set(job, queue);
    return job;
  }

  static fromJob<T = unknown, R = unknown, N extends string = string>(
    queue: JobQueueMethods,
    job: Job<T, R, N>
  ): Job<T, R, N> {
    const cloned = new Job<T, R, N>();
    hydrateJobFromJob<T, R, N>(cloned, queue?.name ?? job?.queueName ?? '', job);
    if (queue) jobQueueBindings.set(cloned, queue);
    const batch = typeof job.getBatch === 'function' ? job.getBatch() : [];
    if (batch.length > 0) cloned.setBatch(batch);
    return cloned;
  }

  static create<T = unknown, R = unknown, N extends string = string>(
    queue: JobQueueLike<T, R, N>,
    name: N,
    data: T,
    opts?: JobOptions
  ): Promise<Job<T, R, N>> {
    return queue.add(name, data, opts);
  }

  static createBulk<T = unknown, R = unknown, N extends string = string>(
    queue: JobQueueLike<T, R, N>,
    jobs: Array<{ name: N; data: T; opts?: JobOptions }>
  ): Promise<Job<T, R, N>[]> {
    return queue.addBulk(jobs);
  }

  static addJobLog(
    queue: JobQueueMethods,
    jobId: string,
    logRow: string,
    keepLogs?: number
  ): Promise<number> {
    if (!queue.addJobLog) {
      return Promise.reject(new Error('addJobLog: queue does not support addJobLog'));
    }
    return queue.addJobLog(jobId, logRow, keepLogs);
  }

  async updateProgress(progress: number | object, _message?: string): Promise<void> {
    await queueFor(this)?.updateJobProgress?.(this.id, progress);
    if (typeof progress === 'number') {
      this.progress = Number.isFinite(progress) ? Math.max(0, Math.min(100, progress)) : 0;
    }
  }
  async log(message: string): Promise<void> {
    await queueFor(this)?.addJobLog?.(this.id, message);
  }
  stream(_data: unknown, _opts?: StreamChunkOptions): Promise<JobStreamReceipt> {
    return Promise.reject(new Error('stream: no connection'));
  }
  getState(): Promise<JobStateType> {
    return queueFor(this)?.getJobState?.(this.id) ?? Promise.resolve('unknown');
  }
  remove(_opts?: RemoveJobOpts): Promise<void> {
    return queueFor(this)?.removeAsync?.(this.id) ?? Promise.resolve();
  }
  retry(_state?: 'completed' | 'failed', _opts?: RetryJobOpts): Promise<void> {
    return queueFor(this)?.retryJob?.(this.id) ?? Promise.resolve();
  }
  getChildrenValues<ChildR = unknown>(): Promise<Record<string, ChildR>> {
    const queue = queueFor(this);
    return queue?.getChildrenValues
      ? (queue.getChildrenValues(this.id) as Promise<Record<string, ChildR>>)
      : Promise.resolve({});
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
    await queueFor(this)?.updateJobData?.(this.id, data);
    this.data = data;
  }
  promote(): Promise<void> {
    return queueFor(this)?.promoteJob?.(this.id) ?? Promise.resolve();
  }
  changeDelay(delay: number): Promise<void> {
    return queueFor(this)?.changeJobDelay?.(this.id, delay) ?? Promise.resolve();
  }
  changePriority(opts: ChangePriorityOpts): Promise<void> {
    return queueFor(this)?.changeJobPriority?.(this.id, opts) ?? Promise.resolve();
  }
  extendLock(token: string, duration: number): Promise<number> {
    return queueFor(this)?.extendJobLock?.(this.id, token, duration) ?? Promise.resolve(0);
  }
  clearLogs(keepLogs?: number): Promise<void> {
    return queueFor(this)?.clearJobLogs?.(this.id, keepLogs) ?? Promise.resolve();
  }
  getDependencies(opts?: GetDependenciesOpts): Promise<JobDependencies> {
    return (
      queueFor(this)?.getJobDependencies?.(this.id, opts) ??
      Promise.resolve({ processed: {}, unprocessed: [] })
    );
  }
  getDependenciesCount(opts?: GetDependenciesOpts): Promise<JobDependenciesCount> {
    return (
      queueFor(this)?.getJobDependenciesCount?.(this.id, opts) ??
      Promise.resolve({ processed: 0, unprocessed: 0 })
    );
  }
  toJSON(): JobJson<T, R, N> {
    return buildBaseJobJson(this);
  }
  asJSON(): JobJsonRaw {
    return buildBaseJobJsonRaw(this);
  }
  asJSONSandbox(): JobJsonSandbox<T, R, N> {
    return buildBaseJobJsonSandbox(this, this.toJSON());
  }
  setBatch(jobs: Job<T, R, N>[]): void {
    jobBatchBindings.set(this, [...jobs] as Job<unknown, unknown, string>[]);
  }
  getBatch(): Job<T, R, N>[] {
    const batch = jobBatchBindings.get(this);
    return batch ? ([...batch] as Job<T, R, N>[]) : [];
  }
  moveToCompleted(returnValue: unknown, token?: string, _fetchNext?: boolean): Promise<unknown> {
    return (
      queueFor(this)?.moveJobToCompleted?.(this.id, returnValue, token) ?? Promise.resolve(null)
    );
  }
  moveToFailed(error: Error, token?: string, _fetchNext?: boolean): Promise<void> {
    return queueFor(this)?.moveJobToFailed?.(this.id, error, token) ?? Promise.resolve();
  }
  moveToWait(token?: string): Promise<boolean> {
    return queueFor(this)?.moveJobToWait?.(this.id, token) ?? Promise.resolve(false);
  }
  moveToDelayed(timestamp: number, token?: string): Promise<void> {
    return queueFor(this)?.moveJobToDelayed?.(this.id, timestamp, token) ?? Promise.resolve();
  }
  moveToWaitingChildren(
    token?: string,
    opts?: { child?: { id: string; queue: string } }
  ): Promise<boolean> {
    return (
      queueFor(this)?.moveJobToWaitingChildren?.(this.id, token, opts) ?? Promise.resolve(false)
    );
  }
  waitUntilFinished(queueEvents: unknown, ttl?: number): Promise<R> {
    const queue = queueFor(this);
    if (!queue?.waitJobUntilFinished) {
      return Promise.reject(new Error('waitUntilFinished: no connection'));
    }
    return queue.waitJobUntilFinished(this.id, queueEvents, ttl) as Promise<R>;
  }
  discard(): void {
    // No-op without broker transport context; concrete job proxies override.
  }
  getFailedChildrenValues(): Promise<Record<string, string>> {
    return Promise.resolve({});
  }
  getIgnoredChildrenFailures(): Promise<Record<string, string>> {
    return Promise.resolve({});
  }
  removeChildDependency(): Promise<boolean> {
    return Promise.resolve(false);
  }
  async removeDeduplicationKey(): Promise<boolean> {
    const dedupId = this.deduplicationId ?? this.opts?.deduplication?.id;
    const queue = queueFor(this);
    if (!dedupId || !queue?.removeDeduplicationKey) return false;
    return (await queue.removeDeduplicationKey(dedupId)) > 0;
  }
  removeUnprocessedChildren(): Promise<void> {
    return Promise.resolve();
  }
}
