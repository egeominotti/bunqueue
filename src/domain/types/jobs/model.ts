import type { KeepJobsPolicy } from './retention';
import type { JobTelemetryOptions } from './telemetry';

export type JobId = string & { readonly __brand: 'JobId' };
export type LockToken = string & { readonly __brand: 'LockToken' };
/** Only the scheduler can attach a cron origin to an admission. */
export const cronSource = Symbol('cronSource');

export const enum JobState {
  Waiting = 'waiting',
  Prioritized = 'prioritized',
  Delayed = 'delayed',
  Active = 'active',
  Completed = 'completed',
  Failed = 'failed',
}

export interface RepeatConfig {
  readonly every?: number;
  readonly limit?: number;
  readonly pattern?: string;
  count: number;
  readonly startDate?: number;
  readonly endDate?: number;
  readonly tz?: string;
  readonly immediately?: boolean;
  prevMillis?: number;
  readonly offset?: number;
  readonly jobId?: string;
}

export interface BackoffConfig {
  readonly type: 'fixed' | 'exponential' | (string & {});
  readonly delay?: number;
  readonly maxDelay?: number;
  readonly jitter?: number;
}

export interface JobTimelineEntry {
  readonly state: string;
  readonly timestamp: number;
  readonly worker?: string;
  readonly error?: string;
  readonly attempt?: number;
}

export interface Job {
  readonly id: JobId;
  readonly queue: string;
  readonly name: string;
  readonly data: unknown;
  readonly priority: number;
  readonly createdAt: number;
  readonly lifo: boolean;
  runAt: number;
  startedAt: number | null;
  completedAt: number | null;
  attempts: number;
  /** Number of times this job has been claimed/started by a worker. */
  attemptsStarted?: number;
  readonly maxAttempts: number;
  readonly backoff: number;
  readonly backoffConfig: BackoffConfig | null;
  readonly ttl: number | null;
  readonly timeout: number | null;
  readonly uniqueKey: string | null;
  readonly cronName?: string;
  readonly customId: string | null;
  readonly dependsOn: JobId[];
  readonly parentId: JobId | null;
  childrenIds: JobId[];
  childrenCompleted: number;
  readonly tags: string[];
  readonly groupId: string | null;
  progress: number;
  progressMessage: string | null;
  stacktrace: string[] | null;
  readonly removeOnComplete: KeepJobsPolicy;
  readonly removeOnFail: KeepJobsPolicy;
  readonly repeat: RepeatConfig | null;
  lastHeartbeat: number;
  readonly stallTimeout: number | null;
  stallCount: number;
  readonly stackTraceLimit: number;
  readonly keepLogs: number | null;
  readonly sizeLimit: number | null;
  readonly failParentOnFailure: boolean;
  readonly removeDependencyOnFailure: boolean;
  readonly continueParentOnFailure: boolean;
  readonly ignoreDependencyOnFailure: boolean;
  readonly deduplicationTtl: number | null;
  readonly deduplicationExtend: boolean;
  readonly deduplicationReplace: boolean;
  readonly deduplicationKeepLastIfActive?: boolean;
  /** Latest deduplicated successor stored while this job is active (`keepLastIfActive`). */
  deduplicationNextJob?: JobInput;
  /** When true, duplicate push reschedules an existing queued owner's runAt. */
  readonly deduplicationReschedule?: boolean;
  readonly debounceId: string | null;
  readonly debounceTtl: number | null;
  /** Optional rate-limit cost/weight (positive safe integer; omitted when default 1). */
  readonly weight?: number;
  /** Whether SQLite admission bypasses its write buffer; PostgreSQL is always transactional. */
  readonly durable?: boolean;
  /** A manual wait can persist even when all previously linked children completed. */
  manuallyParked?: boolean;
  /** Active execution startedAt generation during which a dynamic child was linked. */
  dynamicChildStartedAt?: number;
  /** Worker name or ID that claimed this job on active transition. */
  processedBy?: string;
  /** Incremental checkpointed returnvalue preserved across retries and recovery. */
  checkpointResult?: unknown;
  /** Deferred failure message: when set, the job fails as unrecoverable upon claim. */
  deferredFailure?: string;
  /** Optional serialized OpenTelemetry trace propagation metadata. */
  readonly telemetry?: JobTelemetryOptions;
  timeline: JobTimelineEntry[];
}

export interface JobInput {
  [cronSource]?: string;
  name?: string;
  data: unknown;
  priority?: number;
  delay?: number;
  maxAttempts?: number;
  backoff?: number | BackoffConfig;
  ttl?: number;
  timeout?: number;
  uniqueKey?: string;
  customId?: string;
  dependsOn?: JobId[];
  childrenIds?: JobId[];
  parentId?: JobId;
  tags?: string[];
  groupId?: string;
  groupMaxSize?: number;
  lifo?: boolean;
  removeOnComplete?: KeepJobsPolicy;
  removeOnFail?: KeepJobsPolicy;
  stallTimeout?: number;
  repeat?: {
    every?: number;
    limit?: number;
    pattern?: string;
    count?: number;
    startDate?: number;
    endDate?: number;
    tz?: string;
    immediately?: boolean;
    prevMillis?: number;
    offset?: number;
    jobId?: string;
  };
  dedup?: {
    ttl?: number;
    extend?: boolean;
    replace?: boolean;
    keepLastIfActive?: boolean;
    reschedule?: boolean;
  };
  deferredFailure?: string;
  durable?: boolean;
  stackTraceLimit?: number;
  keepLogs?: number;
  sizeLimit?: number;
  failParentOnFailure?: boolean;
  removeDependencyOnFailure?: boolean;
  continueParentOnFailure?: boolean;
  ignoreDependencyOnFailure?: boolean;
  debounceId?: string;
  debounceTtl?: number;
  weight?: number;
  telemetry?: JobTelemetryOptions;
  timestamp?: number;
}

export interface JobLock {
  readonly jobId: JobId;
  readonly token: LockToken;
  readonly owner: string;
  readonly createdAt: number;
  expiresAt: number;
  lastRenewalAt: number;
  renewalCount: number;
  readonly ttl: number;
}
