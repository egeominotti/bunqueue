import type { TelemetryJobOptions } from '../telemetry';

export interface ParentOpts {
  id: string;
  queue: string;
}

export interface BackoffOptions {
  type: 'fixed' | 'exponential' | (string & {});
  delay?: number;
  /** BullMQ jitter fraction in [0, 1] (`0` = deterministic exact delay; omitted = default bunqueue jitter). */
  jitter?: number;
  /** Upper bound for one retry delay in ms (0 to 86,400,000). Defaults to 1 hour. */
  maxDelay?: number;
}

export interface KeepJobs {
  age?: number;
  count?: number;
  limit?: number;
}

export interface DeduplicationOptions {
  id: string;
  ttl?: number;
  extend?: boolean;
  replace?: boolean;
  /** When true, keep the latest incoming job payload while an owner is active and enqueue it once the active owner finishes. */
  keepLastIfActive?: boolean;
  /** When true, reschedule an existing waiting/prioritized/delayed owner's runAt on duplicate. */
  reschedule?: boolean;
}

export interface DebounceOptions {
  id: string;
  ttl: number;
}

export interface RepeatOptions {
  every?: number;
  limit?: number;
  pattern?: string;
  startDate?: Date | string | number;
  endDate?: Date | string | number;
  tz?: string;
  immediately?: boolean;
  count?: number;
  prevMillis?: number;
  offset?: number;
  jobId?: string;
}

export interface GroupJobOptions {
  id: string | number;
  /** Maximum number of pending jobs admitted for this group. */
  maxSize?: number;
  /** Intra-group priority from 0 to 2,097,151; lower values run first. */
  priority?: number;
}

/** Options accepted when adding a job. */
export interface JobOptions {
  priority?: number;
  /**
   * Ms before the job is ready. A longer value than MAX_JOB_DURATION_MS (about 136,900
   * years) is clamped to it; a negative delay makes the job ready at once with a past
   * run time.
   */
  delay?: number;
  attempts?: number;
  backoff?: number | BackoffOptions;
  timeout?: number;
  jobId?: string;
  /** Retention policy on completion: boolean, max count (0 = immediate), or `{ age?, count?, limit? }`. */
  removeOnComplete?: boolean | number | KeepJobs;
  /** Retention policy on final failure: boolean, max count (0 = immediate), or `{ age?, count?, limit? }`. */
  removeOnFail?: boolean | number | KeepJobs;
  stallTimeout?: number;
  repeat?: RepeatOptions;
  durable?: boolean;
  parent?: ParentOpts;
  lifo?: boolean;
  stackTraceLimit?: number;
  keepLogs?: number;
  sizeLimit?: number;
  failParentOnFailure?: boolean;
  removeDependencyOnFailure?: boolean;
  continueParentOnFailure?: boolean;
  ignoreDependencyOnFailure?: boolean;
  timestamp?: number;
  deduplication?: DeduplicationOptions;
  debounce?: DebounceOptions;
  group?: GroupJobOptions;
  /** Optional positive safe integer rate-limit cost/weight (e.g. estimated LLM tokens; default 1). */
  weight?: number;
  /** Optional capability/routing tags attached to the job (e.g. `['gpu:h100', 'region:eu']`). */
  tags?: string[];
  /** Optional OpenTelemetry trace context propagation options. */
  telemetry?: TelemetryJobOptions;
  /** Deferred failure message: when set, the job fails as unrecoverable upon claim. */
  deferredFailure?: string;
  /** Internal BullMQ-compatible timestamp used by repeatable jobs. */
  prevMillis?: number;
  /** Internal BullMQ-compatible base repeat job key. */
  repeatJobKey?: string;
}
