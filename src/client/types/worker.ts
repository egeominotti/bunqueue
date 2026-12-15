import type { ConcurrencyPool } from '../concurrencyPool';
import type { Telemetry } from '../telemetry';
import type { ConnectionOptions } from './connection';
import type { Job } from './job';
import type { KeepJobs } from './options';

/** BullMQ-compatible custom backoff strategy (`-1` cancels retry immediately). */
export type BackoffStrategy = (
  attemptsMade: number,
  type?: string,
  err?: Error,
  job?: Job
) => Promise<number> | number;

/** BullMQ-compatible advanced worker settings (`WorkerOptions.settings`). */
export interface AdvancedWorkerOptions {
  backoffStrategy?: BackoffStrategy;
}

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

/** Per-job-name execution TTL overrides in milliseconds (positive finite numbers). */
export type JobTtlMap = Record<string, number>;

/** BullMQ v6 worker metrics configuration. */
export interface MetricsOptions {
  maxDataPoints: number;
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
  removeOnComplete?: boolean | number | KeepJobs;
  removeOnFail?: boolean | number | KeepJobs;
  prefixKey?: string;
  /** BullMQ-compatible alias for `prefixKey`. */
  prefix?: string;
  /** Maximum number of times a job may be started before failing unrecoverably. */
  maxStartedAttempts?: number;
  /** Maximum rate-limit delay in milliseconds before the worker wakes to re-check. */
  maximumRateLimitDelay?: number;
  /**
   * Validated BullMQ v6 compatibility option (positive finite ms).
   * Broker-side stall detection cadence is configured via `Queue.setStallConfig({ stallInterval })`.
   */
  stalledInterval?: number;
  /** Delay in milliseconds before retrying the worker loop after a pull error (BullMQ v6). */
  runRetryDelay?: number;
  /**
   * Validated BullMQ v6 compatibility option (`maxDataPoints` > 0).
   * Metrics retention is managed broker-side and queried via `Queue.getMetrics()`.
   */
  metrics?: MetricsOptions;
  /** BullMQ sandbox alias: when `false`, file-path processors run in isolated child processes. */
  useWorkerThreads?: boolean;
  /** BullMQ sandbox alias: options forwarded when running child-process processors. */
  workerForkOptions?: Record<string, unknown>;
  /** BullMQ sandbox alias: options forwarded when running worker-thread processors. */
  workerThreadsOptions?: Record<string, unknown>;
  /** Only claim ready jobs whose `runAt <= now - minWaitMs` (ms, non-negative safe integer). */
  minWaitMs?: number;
  /** Only claim when ready non-expired queue depth is at least `minWaiting` (non-negative safe integer). */
  minWaiting?: number;
  /** Only claim jobs carrying every specified tag (`job.tags @> tags`, non-empty strings). */
  tags?: readonly string[];
  /** BullMQ-compatible advanced worker settings (e.g. custom `backoffStrategy`). */
  settings?: AdvancedWorkerOptions;
  /** Optional shared concurrency pool coordinating pre-pull slot limits across workers. */
  concurrencyPool?: ConcurrencyPool;
  /** Optional worker-side per-job execution TTL in ms (scalar or per-job-name map). */
  ttl?: number | JobTtlMap;
  /** Optional pluggable OpenTelemetry-compatible telemetry adapter. */
  telemetry?: Telemetry;
}

export interface StallConfig {
  enabled?: boolean;
  stallInterval?: number;
  maxStalls?: number;
  gracePeriod?: number;
}
