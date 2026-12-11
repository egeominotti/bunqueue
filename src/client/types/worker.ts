import type { ConnectionOptions } from './connection';

export interface RateLimiterOptions {
  max: number;
  duration: number;
  groupKey?: string;
}

export interface GroupWorkerOptions {
  concurrency?: number;
  limit?: { max: number; duration: number };
}

export interface BatchWorkerOptions {
  size: number;
  minSize?: number;
  timeout?: number;
  groupAffinity?: boolean;
}

export interface WorkerOptions {
  /** Optional worker display name (trimmed, 1..256 chars; defaults to the queue key). */
  name?: string;
  concurrency?: number;
  autorun?: boolean;
  heartbeatInterval?: number;
  /** BullMQ-compatible alias for `heartbeatInterval` (used when `heartbeatInterval` is omitted). */
  lockRenewTime?: number;
  connection?: ConnectionOptions;
  embedded?: boolean;
  /** Must match the process-wide embedded manager when one is already active. */
  dataPath?: string;
  batchSize?: number;
  pollTimeout?: number;
  useLocks?: boolean;
  limiter?: RateLimiterOptions;
  group?: GroupWorkerOptions;
  batch?: BatchWorkerOptions;
  lockDuration?: number;
  maxStalledCount?: number;
  skipStalledCheck?: boolean;
  skipLockRenewal?: boolean;
  drainDelay?: number;
  removeOnComplete?: boolean | number | { age?: number; count?: number };
  removeOnFail?: boolean | number | { age?: number; count?: number };
  prefixKey?: string;
  /** Only claim ready jobs whose `runAt <= now - minWaitMs` (ms, non-negative safe integer). */
  minWaitMs?: number;
  /** Only claim when ready non-expired queue depth is at least `minWaiting` (non-negative safe integer). */
  minWaiting?: number;
  /** Only claim jobs carrying every specified tag (`job.tags @> tags`, non-empty strings). */
  tags?: readonly string[];
}

export interface StallConfig {
  enabled?: boolean;
  stallInterval?: number;
  maxStalls?: number;
  gracePeriod?: number;
}
