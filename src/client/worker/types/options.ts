import type { ConcurrencyPool } from '../../concurrencyPool';
import type { Telemetry } from '../../telemetry';
import type {
  AdvancedWorkerOptions,
  BatchWorkerOptions,
  ConnectionOptions,
  GroupWorkerOptions,
  JobTtlMap,
  KeepJobs,
} from '../../types';
import type { MetricsOptions } from '../../types/worker';
import type { PullFilterOptions } from '../../../domain/types/pullFilter';

export interface ExtendedWorkerOptions {
  name?: string;
  concurrency: number;
  autorun: boolean;
  heartbeatInterval: number;
  batchSize: number;
  pollTimeout: number;
  embedded: boolean;
  dataPath?: string;
  useLocks: boolean;
  skipLockRenewal: boolean;
  skipStalledCheck: boolean;
  drainDelay: number;
  lockDuration: number;
  maxStalledCount: number;
  removeOnComplete?: boolean | number | KeepJobs;
  removeOnFail?: boolean | number | KeepJobs;
  connection?: ConnectionOptions;
  group?: GroupWorkerOptions;
  batch?: Required<BatchWorkerOptions>;
  pullFilter?: PullFilterOptions;
  settings?: AdvancedWorkerOptions;
  concurrencyPool?: ConcurrencyPool;
  ttl?: number | JobTtlMap;
  telemetry?: Telemetry;
  prefix?: string;
  maxStartedAttempts?: number;
  maximumRateLimitDelay?: number;
  stalledInterval?: number;
  runRetryDelay?: number;
  metrics?: MetricsOptions;
  useWorkerThreads?: boolean;
  workerForkOptions?: Record<string, unknown>;
  workerThreadsOptions?: Record<string, unknown>;
}
