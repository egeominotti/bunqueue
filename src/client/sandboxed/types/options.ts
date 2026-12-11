import type { SharedManager } from '../../manager';
import type { ConnectionOptions, KeepJobs } from '../../types';

/**
 * Duration options are milliseconds, validated by the constructor: an invalid one
 * throws a TypeError or RangeError naming it. Long values, above 2^31 - 1 ms too,
 * are honoured exactly.
 */
export interface SandboxedWorkerOptions {
  /** Optional worker display name (trimmed, 1..256 chars). */
  name?: string;
  processor: string;
  concurrency?: number;
  maxMemory?: number;
  /** Per-job timeout. Default 30000; `0` or `Infinity` disables it. */
  timeout?: number;
  autoRestart?: boolean;
  maxRestarts?: number;
  /** Wait while every thread is busy. Default 10; a finite number >= 1. */
  pollInterval?: number;
  manager?: SharedManager;
  connection?: ConnectionOptions;
  /** Lease renewal period. Default 5000 embedded, 10000 TCP; <= 0 disables, else >= 1. */
  heartbeatInterval?: number;
  /** BullMQ-compatible alias for `heartbeatInterval` when `heartbeatInterval` is omitted. */
  lockRenewTime?: number;
  /** Lock TTL in ms requested from the broker on lock-based pulls (default: broker 30000ms). */
  lockDuration?: number;
  /** Whether to claim jobs with broker leases (default: true). */
  useLocks?: boolean;
  /** Disable automatic lease renewal heartbeats when true (BullMQ v5). */
  skipLockRenewal?: boolean;
  /** Default completion retention policy applied when acknowledging jobs. */
  removeOnComplete?: boolean | number | KeepJobs;
  /** Default failure retention policy applied when failing jobs. */
  removeOnFail?: boolean | number | KeepJobs;
  /** Stop the pool after this long idle. Default 0; `0` or `Infinity` disables it. */
  idleTimeout?: number;
  /** Recycle a spare idle thread after this long. Default 30000; `0` or `Infinity` disables it. */
  idleRecycleMs?: number;
  autoStart?: boolean;
  /** Wait between queue checks while idle-stopped. Default 5000; a finite number >= 1. */
  autoStartPollMs?: number;
  /** Only claim ready jobs whose `runAt <= now - minWaitMs` (ms, non-negative safe integer). */
  minWaitMs?: number;
  /** Only claim when ready non-expired queue depth is at least `minWaiting` (non-negative safe integer). */
  minWaiting?: number;
  /** Only claim jobs carrying every specified tag (`job.tags @> tags`, non-empty strings). */
  tags?: readonly string[];
}

export interface RequiredSandboxedWorkerOptions {
  processor: string;
  concurrency: number;
  maxMemory: number;
  timeout: number;
  autoRestart: boolean;
  maxRestarts: number;
  pollInterval: number;
  lockDuration: number | undefined;
  useLocks: boolean;
  removeOnComplete: boolean | number | KeepJobs | undefined;
  removeOnFail: boolean | number | KeepJobs | undefined;
}
