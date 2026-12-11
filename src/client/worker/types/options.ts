import type {
  AdvancedWorkerOptions,
  BatchWorkerOptions,
  ConnectionOptions,
  GroupWorkerOptions,
  KeepJobs,
} from '../../types';
import type { PullFilterOptions } from '../../../domain/types/pullFilter';

export interface ExtendedWorkerOptions {
  name?: string;
  concurrency: number;
  autorun: boolean;
  heartbeatInterval: number;
  batchSize: number;
  pollTimeout: number;
  embedded: boolean;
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
}
