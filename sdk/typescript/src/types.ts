/** Shared option types + wire mapping, mirroring the official client. */

import { compact } from './frame.js';
import { type KeepJobs, type KeepJobsPolicy, resolveKeepJobsOption } from './keep-jobs.js';

export type { KeepJobs, KeepJobsPolicy };

export interface BackoffOptions {
  type: 'fixed' | 'exponential';
  delay: number;
  maxDelay?: number;
}

export interface DeduplicationOptions {
  id: string;
  ttl?: number;
  extend?: boolean;
  replace?: boolean;
}

export interface RepeatOptions {
  every?: number;
  limit?: number;
  pattern?: string;
  count?: number;
  startDate?: number;
  endDate?: number;
  tz?: string;
  immediately?: boolean;
  offset?: number;
  jobId?: string;
}

export interface JobOptions {
  priority?: number;
  delay?: number;
  /** Max attempts (server name: maxAttempts). */
  attempts?: number;
  backoff?: number | BackoffOptions;
  ttl?: number;
  timeout?: number;
  /** Custom job id (idempotent add). */
  jobId?: string;
  deduplication?: DeduplicationOptions;
  dependsOn?: string[];
  parentId?: string;
  childrenIds?: string[];
  tags?: string[];
  groupId?: string;
  groupMaxSize?: number;
  lifo?: boolean;
  /** Retention policy on completion: boolean, max count (0 = immediate), or `{ age?, count?, limit? }`. */
  removeOnComplete?: KeepJobsPolicy;
  /** Retention policy on final failure: boolean, max count (0 = immediate), or `{ age?, count?, limit? }`. */
  removeOnFail?: KeepJobsPolicy;
  stallTimeout?: number;
  durable?: boolean;
  repeat?: RepeatOptions;
  debounce?: { id: string; ttl?: number };
  stackTraceLimit?: number;
  keepLogs?: number;
  sizeLimit?: number;
  timestamp?: number;
  failParentOnFailure?: boolean;
  removeDependencyOnFailure?: boolean;
  ignoreDependencyOnFailure?: boolean;
  continueParentOnFailure?: boolean;
  /** Optional positive safe integer rate-limit cost/weight (e.g. estimated tokens; default 1). */
  weight?: number;
}

/**
 * Validate an optional per-job rate-limit weight (positive safe integer `1..Number.MAX_SAFE_INTEGER`).
 * Returns the weight when `> 1`, or `undefined` when omitted or default `1` (omitted on wire).
 */
export function normalizeJobWeight(value: unknown, prefix = ''): number | undefined {
  if (value === undefined) return undefined;
  if (typeof value !== 'number') {
    throw new TypeError(`${prefix}weight must be a positive safe integer`);
  }
  if (!Number.isSafeInteger(value) || value < 1) {
    throw new RangeError(`${prefix}weight must be a positive safe integer`);
  }
  return value > 1 ? value : undefined;
}

/** Map SDK JobOptions to the PUSH/PUSHB wire fields (undefined keys dropped). */
export function wireJobOptions(opts: JobOptions = {}, prefix = ''): Record<string, unknown> {
  const weight = normalizeJobWeight(opts.weight, prefix);
  const removeOnComplete = resolveKeepJobsOption(opts.removeOnComplete, 'removeOnComplete', prefix);
  const removeOnFail = resolveKeepJobsOption(opts.removeOnFail, 'removeOnFail', prefix);
  const backoff =
    opts.backoff && typeof opts.backoff === 'object'
      ? compact({ ...(opts.backoff as unknown as Record<string, unknown>) })
      : opts.backoff;
  const repeat = opts.repeat
    ? compact({ ...(opts.repeat as unknown as Record<string, unknown>) })
    : undefined;
  return compact({
    priority: opts.priority,
    delay: opts.delay,
    maxAttempts: opts.attempts,
    backoff,
    ttl: opts.ttl,
    timeout: opts.timeout,
    jobId: opts.jobId,
    uniqueKey: opts.deduplication?.id,
    dedup: opts.deduplication
      ? compact({
          ttl: opts.deduplication.ttl,
          extend: opts.deduplication.extend,
          replace: opts.deduplication.replace,
        })
      : undefined,
    dependsOn: opts.dependsOn,
    parentId: opts.parentId,
    childrenIds: opts.childrenIds,
    tags: opts.tags,
    groupId: opts.groupId,
    groupMaxSize: opts.groupMaxSize,
    lifo: opts.lifo,
    removeOnComplete,
    removeOnFail,
    stallTimeout: opts.stallTimeout,
    durable: opts.durable,
    repeat,
    debounceId: opts.debounce?.id,
    debounceTtl: opts.debounce?.ttl,
    stackTraceLimit: opts.stackTraceLimit,
    keepLogs: opts.keepLogs,
    sizeLimit: opts.sizeLimit,
    timestamp: opts.timestamp,
    failParentOnFailure: opts.failParentOnFailure,
    removeDependencyOnFailure: opts.removeDependencyOnFailure,
    ignoreDependencyOnFailure: opts.ignoreDependencyOnFailure,
    continueParentOnFailure: opts.continueParentOnFailure,
    weight,
  });
}

/** Build the protocol-owned name field without changing user data. */
export function jobPayload(name: string, data: unknown): { name: string; data: unknown } {
  return { name, data };
}

export interface JobCounts {
  waiting: number;
  prioritized: number;
  delayed: number;
  active: number;
  completed: number;
  failed: number;
  'waiting-children': number;
  paused: number;
}

export type JobStateName =
  'waiting' | 'prioritized' | 'delayed' | 'active' | 'completed' | 'failed' | 'waiting-children';
