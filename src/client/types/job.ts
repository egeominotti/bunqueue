import type { JobOptions } from './options';
import type { Job } from '../job';

export type { Job };

export type JobStateType =
  | 'waiting'
  | 'prioritized'
  | 'delayed'
  | 'active'
  | 'completed'
  | 'failed'
  | 'waiting-children'
  | 'unknown';

export interface JobJson<T = unknown, R = unknown, N extends string = string> {
  id: string;
  name: N;
  data: T;
  opts: JobOptions;
  progress: number;
  delay: number;
  timestamp: number;
  attemptsMade: number;
  stacktrace: string[] | null;
  returnvalue?: R;
  failedReason?: string;
  finishedOn?: number;
  processedOn?: number;
  queueQualifiedName: string;
  parentKey?: string;
  gid?: string;
  deferredFailure?: string;
}

export interface JobJsonRaw {
  id: string;
  name: string;
  data: string;
  opts: string;
  progress: string;
  delay: string;
  timestamp: string;
  attemptsMade: string;
  stacktrace: string | null;
  returnvalue?: string;
  failedReason?: string;
  finishedOn?: string;
  processedOn?: string;
  parentKey?: string;
  gid?: string;
  deferredFailure?: string;
}

export interface JobJsonSandbox<
  T = unknown,
  R = unknown,
  N extends string = string,
> extends JobJson<T, R, N> {
  queueName: string;
  prefix: string;
  token?: string;
  attemptsStarted: number;
  stalledCounter: number;
  priority: number;
  parent?: { id: string; queueQualifiedName: string };
  processedBy?: string;
  deduplicationId?: string;
  debounceId?: string;
  repeatJobKey?: string;
}

export interface FlowEntry {
  jobData: JobJsonRaw;
  jobId: string;
  prefix: string;
  queueName: string;
  parentKeyOpts?: Record<string, unknown>;
}

export interface MoveToDelayedOpts {
  fetchNext?: boolean;
  fieldsToUpdate?: Record<string, unknown>;
  skipAttempt?: boolean;
}

export interface ChangePriorityOpts {
  priority?: number;
  lifo?: boolean;
}

export interface RemoveJobOpts {
  removeChildren?: boolean;
}

export interface RetryJobOpts {
  fieldsToUpdate?: Record<string, unknown>;
  resetAttemptsMade?: boolean;
  resetAttemptsStarted?: boolean;
}

export interface DependenciesOpts {
  cursor?: number;
  count?: number;
}

export interface GetDependenciesOpts {
  processed?: DependenciesOpts;
  unprocessed?: DependenciesOpts;
  failed?: DependenciesOpts;
  ignored?: DependenciesOpts;
}

export interface JobDependencies {
  processed: Record<string, unknown>;
  unprocessed: string[];
  failed?: Record<string, string>;
  ignored?: Record<string, string>;
  nextProcessedCursor?: number;
  nextUnprocessedCursor?: number;
  nextFailedCursor?: number;
  nextIgnoredCursor?: number;
}

export interface JobDependenciesCount {
  processed: number;
  unprocessed: number;
  failed?: number;
  ignored?: number;
}

/** Non-generic queue operations bound to `Job` instances (e.g. `Job.fromJSON`, `Job.addJobLog`). */
export interface JobQueueMethods {
  readonly name: string;
  readonly prefix?: string;
  readonly opts?: { readonly prefix?: string; readonly prefixKey?: string };
  add?(name: string, data: unknown, opts?: JobOptions): Promise<Job<any, any, any>>;
  getJobState?(id: string): Promise<JobStateType>;
  removeAsync?(id: string): Promise<void>;
  retryJob?(id: string, state?: 'completed' | 'failed', opts?: RetryJobOpts): Promise<void>;
  getChildrenValues?(id: string): Promise<Record<string, unknown>>;
  updateJobProgress?(id: string, progress: number | object): Promise<void>;
  addJobLog?(id: string, logRow: string, keepLogs?: number): Promise<number>;
  clearJobLogs?(id: string, keepLogs?: number): Promise<void>;
  updateJobData?(id: string, data: unknown): Promise<void>;
  promoteJob?(id: string): Promise<void>;
  changeJobDelay?(id: string, delay: number): Promise<void>;
  changeJobPriority?(id: string, opts: ChangePriorityOpts): Promise<void>;
  extendJobLock?(id: string, token: string, duration: number): Promise<number>;
  getJobDependencies?(id: string, opts?: GetDependenciesOpts): Promise<JobDependencies>;
  getJobDependenciesCount?(id: string, opts?: GetDependenciesOpts): Promise<JobDependenciesCount>;
  moveJobToCompleted?(id: string, returnValue: unknown, token?: string): Promise<unknown>;
  moveJobToFailed?(id: string, error: Error, token?: string): Promise<void>;
  moveJobToWait?(id: string, token?: string): Promise<boolean>;
  moveJobToDelayed?(
    id: string,
    timestamp: number,
    token?: string,
    opts?: MoveToDelayedOpts
  ): Promise<void>;
  moveJobToWaitingChildren?(
    id: string,
    token?: string,
    opts?: { child?: { id: string; queue: string } }
  ): Promise<boolean>;
  waitJobUntilFinished?(id: string, queueEvents: unknown, ttl?: number): Promise<unknown>;
  removeDeduplicationKey?(deduplicationId: string): Promise<number>;
}

/** Structural Queue contract accepted by `Job` static helpers. */
export interface JobQueueLike<
  T = unknown,
  R = unknown,
  N extends string = string,
> extends JobQueueMethods {
  add(name: N, data: T, opts?: JobOptions): Promise<Job<T, R, N>>;
  addBulk(jobs: Array<{ name: N; data: T; opts?: JobOptions }>): Promise<Job<T, R, N>[]>;
  getJob(id: string): Promise<Job<T, R, N> | null>;
}
