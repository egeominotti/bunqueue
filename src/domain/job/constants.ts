import type { JobId } from '../types/jobs/model';

export const DEFAULT_MAX_BACKOFF = 3_600_000;
export const MAX_TIMELINE_ENTRIES = 20;
export const DEFAULT_LOCK_TTL = 30_000;

export const JOB_DEFAULTS = {
  priority: 0,
  maxAttempts: 3,
  backoff: 1000,
  lifo: false,
  removeOnComplete: false,
  removeOnFail: false,
  stackTraceLimit: 10,
} as const;

export const EMPTY_JOB_IDS = Object.freeze([]) as unknown as JobId[];
export const EMPTY_TAGS = Object.freeze([]) as unknown as string[];

export const COMPACT_JOB_PROTOTYPE_DEFAULTS = {
  completedAt: null,
  maxAttempts: JOB_DEFAULTS.maxAttempts,
  backoff: JOB_DEFAULTS.backoff,
  backoffConfig: null,
  ttl: null,
  timeout: null,
  uniqueKey: null,
  customId: null,
  dependsOn: EMPTY_JOB_IDS,
  parentId: null,
  childrenIds: EMPTY_JOB_IDS,
  childrenCompleted: 0,
  tags: EMPTY_TAGS,
  groupId: null,
  lifo: JOB_DEFAULTS.lifo,
  progress: 0,
  progressMessage: null,
  stacktrace: null,
  removeOnComplete: JOB_DEFAULTS.removeOnComplete,
  removeOnFail: JOB_DEFAULTS.removeOnFail,
  repeat: null,
  stallTimeout: null,
  stallCount: 0,
  stackTraceLimit: JOB_DEFAULTS.stackTraceLimit,
  keepLogs: null,
  sizeLimit: null,
  failParentOnFailure: false,
  removeDependencyOnFailure: false,
  continueParentOnFailure: false,
  ignoreDependencyOnFailure: false,
  deduplicationTtl: null,
  deduplicationExtend: false,
  deduplicationReplace: false,
  debounceId: null,
  debounceTtl: null,
  durable: false,
} as const;

/** Upper bound accepted for `backoff`, `backoff.delay` and `backoff.maxDelay` (24 hours). */
export const MAX_BACKOFF_DELAY = 86_400_000;
