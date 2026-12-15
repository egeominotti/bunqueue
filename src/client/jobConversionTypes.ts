/**
 * Job Conversion Types
 * Interfaces for job conversion options
 */

import type { Job as InternalJob } from '../domain/types/job';
import type { JobStreamReceipt, StreamChunkOptions } from '../domain/types/jobStream';
import type {
  JobStateType,
  GetDependenciesOpts,
  JobDependencies,
  JobDependenciesCount,
  MoveToDelayedOpts,
  RetryJobOpts,
} from './types/job';

/** Options for creating a public job */
export interface CreatePublicJobOptions {
  job: InternalJob;
  name: string;
  prefix?: string;
  updateProgress: (id: string, progress: number | object, message?: string) => Promise<void>;
  log: (id: string, message: string) => Promise<void>;
  stream?: (id: string, data: unknown, opts?: StreamChunkOptions) => Promise<JobStreamReceipt>;
  getState?: (id: string) => Promise<JobStateType>;
  remove?: (id: string) => Promise<void>;
  retry?: (id: string, state?: 'completed' | 'failed', opts?: RetryJobOpts) => Promise<void>;
  getChildrenValues?: (id: string) => Promise<Record<string, unknown>>;
  // BullMQ v5 additional callbacks
  updateData?: (id: string, data: unknown) => Promise<void>;
  promote?: (id: string) => Promise<void>;
  changeDelay?: (id: string, delay: number) => Promise<void>;
  changePriority?: (id: string, opts: { priority: number; lifo?: boolean }) => Promise<void>;
  extendLock?: (id: string, token: string, duration: number) => Promise<number>;
  clearLogs?: (id: string, keepLogs?: number) => Promise<void>;
  getDependencies?: (id: string, opts?: GetDependenciesOpts) => Promise<JobDependencies>;
  getDependenciesCount?: (id: string, opts?: GetDependenciesOpts) => Promise<JobDependenciesCount>;
  // BullMQ v5 move method callbacks
  moveToCompleted?: (id: string, returnValue: unknown, token?: string) => Promise<unknown>;
  moveToFailed?: (id: string, error: Error, token?: string) => Promise<void>;
  moveToWait?: (id: string, token?: string) => Promise<boolean>;
  moveToDelayed?: (
    id: string,
    timestamp: number,
    token?: string,
    opts?: MoveToDelayedOpts
  ) => Promise<void>;
  moveToWaitingChildren?: (
    id: string,
    token?: string,
    opts?: { child?: { id: string; queue: string } }
  ) => Promise<boolean>;
  waitUntilFinished?: (id: string, queueEvents: unknown, ttl?: number) => Promise<unknown>;
  // BullMQ v5 additional method callbacks
  discard?: (id: string) => void;
  getFailedChildrenValues?: (id: string) => Promise<Record<string, string>>;
  getIgnoredChildrenFailures?: (id: string) => Promise<Record<string, string>>;
  removeChildDependency?: (id: string) => Promise<boolean>;
  removeDeduplicationKey?: (id: string) => Promise<boolean>;
  removeUnprocessedChildren?: (id: string) => Promise<void>;
  // Additional job metadata
  token?: string;
  processedBy?: string;
  stacktrace?: string[] | null;
  returnvalue?: unknown;
  failedReason?: string;
}

/** Complete operation set required when exposing a live job from another view. */
export type PublicJobMethodContext = Required<
  Omit<
    CreatePublicJobOptions,
    | 'job'
    | 'name'
    | 'prefix'
    | 'token'
    | 'processedBy'
    | 'stacktrace'
    | 'returnvalue'
    | 'failedReason'
  >
>;

/** Options for creating a simple public job */
export interface ToPublicJobOptions {
  job: InternalJob;
  name: string;
  prefix?: string;
  updateProgress?: (id: string, progress: number | object, message?: string) => Promise<void>;
  log?: (id: string, message: string) => Promise<void>;
  stream?: (id: string, data: unknown, opts?: StreamChunkOptions) => Promise<JobStreamReceipt>;
  getState?: (id: string) => Promise<JobStateType>;
  remove?: (id: string) => Promise<void>;
  retry?: (id: string, state?: 'completed' | 'failed', opts?: RetryJobOpts) => Promise<void>;
  getChildrenValues?: (id: string) => Promise<Record<string, unknown>>;
  // BullMQ v5 additional callbacks
  updateData?: (id: string, data: unknown) => Promise<void>;
  promote?: (id: string) => Promise<void>;
  changeDelay?: (id: string, delay: number) => Promise<void>;
  changePriority?: (id: string, opts: { priority: number; lifo?: boolean }) => Promise<void>;
  extendLock?: (id: string, token: string, duration: number) => Promise<number>;
  clearLogs?: (id: string, keepLogs?: number) => Promise<void>;
  getDependencies?: (id: string, opts?: GetDependenciesOpts) => Promise<JobDependencies>;
  getDependenciesCount?: (id: string, opts?: GetDependenciesOpts) => Promise<JobDependenciesCount>;
  // BullMQ v5 move method callbacks
  moveToCompleted?: (id: string, returnValue: unknown, token?: string) => Promise<unknown>;
  moveToFailed?: (id: string, error: Error, token?: string) => Promise<void>;
  moveToWait?: (id: string, token?: string) => Promise<boolean>;
  moveToDelayed?: (
    id: string,
    timestamp: number,
    token?: string,
    opts?: MoveToDelayedOpts
  ) => Promise<void>;
  moveToWaitingChildren?: (
    id: string,
    token?: string,
    opts?: { child?: { id: string; queue: string } }
  ) => Promise<boolean>;
  waitUntilFinished?: (id: string, queueEvents: unknown, ttl?: number) => Promise<unknown>;
  // BullMQ v5 additional method callbacks
  discard?: (id: string) => void;
  getFailedChildrenValues?: (id: string) => Promise<Record<string, string>>;
  getIgnoredChildrenFailures?: (id: string) => Promise<Record<string, string>>;
  removeChildDependency?: (id: string) => Promise<boolean>;
  removeDeduplicationKey?: (id: string) => Promise<boolean>;
  removeUnprocessedChildren?: (id: string) => Promise<void>;
  // Additional job metadata
  stacktrace?: string[] | null;
  returnvalue?: unknown;
  failedReason?: string;
}
