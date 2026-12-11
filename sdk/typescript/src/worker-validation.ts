/**
 * Worker option boundary validation for the legacy entry (`bunqueue-client/legacy`).
 * Split from `validation.ts` to keep each module focused and within the 250-line cap.
 */

import { type KeepJobsPolicy, resolveKeepJobsOption } from './keep-jobs.js';
import { legacyDelay, numericString } from './legacy-coercion.js';
import { clampBatchSize, clampPollTimeout, heartbeatSeconds } from './sdk-clamps.js';
import { assertDuration, assertInteger, describeValue } from './timing.js';
import type {
  AdvancedWorkerOptions,
  BackoffStrategy,
  WorkerGroupOptions,
  WorkerOptions,
} from './worker-types.js';

/** Maximum batch items accepted by broker batch commands (ACKB, JobHeartbeatB). */
export const MAX_BATCH_COMMAND_ITEMS = 10_000;
const MAX_PULL_FILTER_TAGS = 64;
const MAX_PULL_FILTER_TAG_LENGTH = 256;
const MAX_WORKER_NAME_LENGTH = 256;
const WORKER_NAME_ERROR = 'Worker: name must be a non-empty string (max 256 chars)';

export interface ResolvedWorkerOptions {
  /** Trimmed custom worker name (`undefined` when unnamed). */
  name?: string;
  concurrency: number;
  batchSize: number;
  pollTimeoutMs: number;
  lockTtlMs: number;
  /** Seconds; 0 means heartbeats are disabled. */
  heartbeatIntervalS: number;
  /** Present only when ACK batching is enabled. */
  ackBatch: { maxSize: number; maxDelayMs: number } | null;
  group: WorkerGroupOptions | undefined;
  /** Minimum job age in ms before claiming (0 = disabled). */
  minWaitMs: number;
  /** Minimum ready non-expired queue depth before claiming (0 = disabled). */
  minWaiting: number;
  /** Deduplicated capability tags required on claimed jobs (`undefined` = unfiltered). */
  tags: readonly string[] | undefined;
  /** Worker-level completion retention policy (`undefined` = unset). */
  removeOnComplete: KeepJobsPolicy | undefined;
  /** Worker-level failure retention policy (`undefined` = unset). */
  removeOnFail: KeepJobsPolicy | undefined;
  /** BullMQ-compatible custom backoff strategy (`undefined` = unset). */
  backoffStrategy: BackoffStrategy | undefined;
}

export function resolveWorkerOptions(opts: WorkerOptions): ResolvedWorkerOptions {
  const ack = opts.ackBatch;
  return {
    name: resolveWorkerName(opts.name),
    concurrency: resolveConcurrency(opts.concurrency ?? 4),
    batchSize: clampBatchSize(opts.batchSize ?? 10),
    pollTimeoutMs: clampPollTimeout(opts.pollTimeoutMs ?? 5000),
    lockTtlMs: assertDuration(numericString(opts.lockTtlMs ?? 30_000), 'Worker: lockTtlMs', {
      min: 1,
    }),
    heartbeatIntervalS: heartbeatSeconds(opts.heartbeatIntervalS ?? 10),
    ackBatch: ack?.enabled
      ? {
          maxSize: resolveAckBatchMaxSize(ack.maxSize ?? 50),
          maxDelayMs: legacyDelay(ack.maxDelayMs ?? 5, 'Worker: ackBatch.maxDelayMs'),
        }
      : null,
    group: resolveWorkerGroup(opts.group),
    minWaitMs: resolvePullPredicate(opts.minWaitMs, 'minWaitMs'),
    minWaiting: resolvePullPredicate(opts.minWaiting, 'minWaiting'),
    tags: resolvePullTags(opts.tags),
    removeOnComplete: resolveKeepJobsOption(opts.removeOnComplete, 'removeOnComplete', 'Worker: '),
    removeOnFail: resolveKeepJobsOption(opts.removeOnFail, 'removeOnFail', 'Worker: '),
    backoffStrategy: resolveWorkerSettings(opts.settings, 'Worker: ')?.backoffStrategy,
  };
}

/** Validate BullMQ-compatible `settings` (`{ backoffStrategy? }`) as a plain object. */
export function resolveWorkerSettings(
  value: unknown,
  prefix = 'Worker: '
): AdvancedWorkerOptions | undefined {
  if (value === undefined) return undefined;
  if (typeof value !== 'object' || value === null || Array.isArray(value)) {
    throw new TypeError(`${prefix}settings must be a plain object`);
  }
  const proto = Object.getPrototypeOf(value) as unknown;
  if (proto !== Object.prototype && proto !== null) {
    throw new TypeError(`${prefix}settings must be a plain object`);
  }
  const strategy = (value as Record<string, unknown>).backoffStrategy;
  if (strategy !== undefined && typeof strategy !== 'function') {
    throw new TypeError(`${prefix}settings.backoffStrategy must be a function`);
  }
  return strategy !== undefined ? { backoffStrategy: strategy as BackoffStrategy } : {};
}

function resolveWorkerName(value: unknown): string | undefined {
  if (value === undefined) return undefined;
  if (typeof value !== 'string') {
    throw new TypeError(WORKER_NAME_ERROR);
  }
  const trimmed = value.trim();
  if (trimmed.length === 0 || trimmed.length > MAX_WORKER_NAME_LENGTH || trimmed.includes('\0')) {
    throw new RangeError(WORKER_NAME_ERROR);
  }
  return trimmed;
}

function resolvePullTags(value: unknown): string[] | undefined {
  if (value === undefined) return undefined;
  if (!Array.isArray(value)) {
    throw new TypeError('Worker: tags must be an array of non-empty strings');
  }
  if (value.length > MAX_PULL_FILTER_TAGS) {
    throw new RangeError(`Worker: tags must contain at most ${MAX_PULL_FILTER_TAGS} entries`);
  }
  for (let i = 0; i < value.length; i++) {
    const tag = value[i];
    if (typeof tag !== 'string') {
      throw new TypeError(`Worker: tags[${i}] must be a non-empty string`);
    }
    if (tag.length === 0 || tag.length > MAX_PULL_FILTER_TAG_LENGTH) {
      throw new RangeError(
        `Worker: tags[${i}] must be 1..${MAX_PULL_FILTER_TAG_LENGTH} characters`
      );
    }
    if (tag.includes('\0')) {
      throw new RangeError(`Worker: tags[${i}] must not contain NUL characters`);
    }
  }
  if (value.length === 0) return undefined;
  const deduped: string[] = [];
  for (const tag of value) {
    if (!deduped.includes(tag)) deduped.push(tag);
  }
  return deduped;
}

function resolvePullPredicate(value: unknown, name: 'minWaitMs' | 'minWaiting'): number {
  if (value === undefined) return 0;
  if (typeof value !== 'number') {
    throw new TypeError(`Worker: ${name} must be a non-negative safe integer`);
  }
  if (!Number.isSafeInteger(value) || value < 0) {
    throw new RangeError(`Worker: ${name} must be a non-negative safe integer`);
  }
  return value === 0 ? 0 : value;
}

function resolveWorkerGroup(value: unknown): WorkerGroupOptions | undefined {
  if (value === undefined) return undefined;
  if (typeof value !== 'object' || value === null || Array.isArray(value)) {
    throw new TypeError('Worker: group must be an options object');
  }
  const raw = value as Record<string, unknown>;
  const out: WorkerGroupOptions = {};
  if (raw.concurrency !== undefined) {
    out.concurrency = assertInteger(raw.concurrency, 'Worker: group.concurrency', { min: 1 });
  }
  if (raw.limit !== undefined) {
    if (typeof raw.limit !== 'object' || raw.limit === null || Array.isArray(raw.limit)) {
      throw new TypeError('Worker: group.limit must be an object');
    }
    const lim = raw.limit as Record<string, unknown>;
    out.limit = {
      max: assertInteger(lim.max, 'Worker: group.limit.max', { min: 1 }),
      duration: assertInteger(lim.duration, 'Worker: group.limit.duration', { min: 1 }),
    };
  }
  return out.concurrency !== undefined || out.limit !== undefined ? out : undefined;
}

function resolveAckBatchMaxSize(value: unknown): number {
  const size = numericString(value);
  if (typeof size !== 'number' || size !== size) {
    const ErrorType = typeof size === 'number' ? RangeError : TypeError;
    throw new ErrorType(
      `Worker: ackBatch.maxSize must be a number, 0 or below to flush immediately (got ${describeValue(value)})`
    );
  }
  return Math.min(size, MAX_BATCH_COMMAND_ITEMS);
}

function resolveConcurrency(value: unknown): number {
  const concurrency = numericString(value);
  if (typeof concurrency === 'number' && concurrency < 1) {
    throw new RangeError(`Worker: concurrency must be >= 1 (got ${describeValue(value)})`);
  }
  return assertInteger(concurrency, 'Worker: concurrency', { min: 1 });
}
