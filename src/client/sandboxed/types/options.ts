import type { ConcurrencyPool } from '../../concurrencyPool';
import type { Telemetry } from '../../telemetry';
import type { SharedManager } from '../../manager';
import type {
  ConnectionOptions,
  GroupWorkerOptions,
  JobTtlMap,
  KeepJobs,
  RateLimiterOptions,
} from '../../types';

/** Execution isolation backend for SandboxedWorker. */
export type SandboxedIsolationMode = 'thread' | 'process';

/**
 * Duration options are milliseconds, validated by the constructor: an invalid one
 * throws a TypeError or RangeError naming it. Long values, above 2^31 - 1 ms too,
 * are honoured exactly.
 */
export interface SandboxedWorkerOptions {
  /** Optional worker display name (trimmed, 1..256 chars). */
  name?: string;
  /** Path or `file:` URL to the processor module exporting a default function. */
  processor: string | URL;
  /**
   * Execution isolation backend:
   * - `'thread'` (default): lightweight worker thread (fast startup, shared OS process).
   * - `'process'`: isolated OS child process with `SIGTERM`/`SIGKILL` termination and
   *   hard OS RSS `maxMemory` watchdog (immune to native/FFI crashes and thread-termination bugs).
   */
  isolation?: SandboxedIsolationMode;
  concurrency?: number;
  maxMemory?: number;
  /** RSS watchdog poll interval in ms for `isolation: 'process'`. Default 250; <= 0 disables. */
  memoryCheckInterval?: number;
  /** Grace window in ms between `SIGTERM` and `SIGKILL` on graceful stop in `'process'` mode. Default 250. */
  killGraceMs?: number;
  /** Per-job timeout. Default 30000; `0` or `Infinity` disables it. */
  timeout?: number;
  /** Optional worker-side per-job execution TTL in ms (scalar or per-job-name map). */
  ttl?: number | JobTtlMap;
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
  /** Disable queue-scoped `stalled` event subscriptions when true. */
  skipStalledCheck?: boolean;
  /** Sliding-window client rate limiter (BullMQ v5 compatible). */
  limiter?: RateLimiterOptions;
  /** FIFO group pull options (per-group concurrency, rotation, group filtering). */
  group?: GroupWorkerOptions;
  /** Optional key prefix prepended to `queueName` for broker commands (BullMQ parity). */
  prefixKey?: string;
  /** BullMQ-compatible alias for `prefixKey`. */
  prefix?: string;
  /** BullMQ sandbox alias: when `false` and `isolation` is omitted, uses `'process'` isolation. */
  useWorkerThreads?: boolean;
  /** BullMQ sandbox alias: options forwarded for child-process workers. */
  workerForkOptions?: Record<string, unknown>;
  /** BullMQ sandbox alias: options forwarded for worker-thread workers. */
  workerThreadsOptions?: Record<string, unknown>;
  /** Optional SQLite database path validated against `getSharedManager()` in embedded mode. */
  dataPath?: string;
  /** Explicit mode override (`false` forces TCP even without `connection`; default: `!connection`). */
  embedded?: boolean;
  /** Optional shared concurrency pool coordinating pre-pull slot limits across workers. */
  concurrencyPool?: ConcurrencyPool;
  /** Optional pluggable OpenTelemetry-compatible telemetry adapter. */
  telemetry?: Telemetry;
}

export interface RequiredSandboxedWorkerOptions {
  processor: string;
  isolation: SandboxedIsolationMode;
  concurrency: number;
  maxMemory: number;
  memoryCheckInterval: number;
  killGraceMs: number;
  timeout: number;
  ttl: number | JobTtlMap | undefined;
  autoRestart: boolean;
  maxRestarts: number;
  pollInterval: number;
  lockDuration: number | undefined;
  useLocks: boolean;
  skipStalledCheck: boolean;
  removeOnComplete: boolean | number | KeepJobs | undefined;
  removeOnFail: boolean | number | KeepJobs | undefined;
  workerForkOptions: Record<string, unknown> | undefined;
  workerThreadsOptions: Record<string, unknown> | undefined;
}
