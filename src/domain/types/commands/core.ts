import type { AtomicFlowJobInput } from '../flow';
import type { BackoffConfig, JobInput, JobTelemetryOptions, KeepJobsPolicy } from '../job';
import type { GroupPullOptions } from '../group';
import type { BaseCommand } from './base';

export interface PushCommand extends BaseCommand {
  readonly cmd: 'PUSH';
  readonly queue: string;
  readonly name?: string;
  readonly data: unknown;
  readonly priority?: number;
  readonly delay?: number;
  readonly maxAttempts?: number;
  readonly backoff?: number | BackoffConfig;
  readonly ttl?: number;
  readonly timeout?: number;
  readonly uniqueKey?: string;
  readonly jobId?: string;
  readonly dependsOn?: string[];
  readonly childrenIds?: string[];
  readonly parentId?: string;
  readonly tags?: string[];
  readonly groupId?: string;
  readonly groupMaxSize?: number;
  readonly lifo?: boolean;
  readonly removeOnComplete?: KeepJobsPolicy;
  readonly removeOnFail?: KeepJobsPolicy;
  readonly durable?: boolean;
  readonly repeat?: {
    every?: number;
    limit?: number;
    pattern?: string;
    count?: number;
    startDate?: number;
    endDate?: number;
    tz?: string;
    immediately?: boolean;
    prevMillis?: number;
    offset?: number;
    jobId?: string;
  };
  readonly failParentOnFailure?: boolean;
  readonly removeDependencyOnFailure?: boolean;
  readonly ignoreDependencyOnFailure?: boolean;
  readonly continueParentOnFailure?: boolean;
  readonly stallTimeout?: number;
  readonly stackTraceLimit?: number;
  readonly keepLogs?: number;
  readonly sizeLimit?: number;
  readonly dedup?: {
    ttl?: number;
    extend?: boolean;
    replace?: boolean;
    keepLastIfActive?: boolean;
    reschedule?: boolean;
  };
  readonly deferredFailure?: string;
  readonly debounceId?: string;
  readonly debounceTtl?: number;
  readonly weight?: number;
  readonly telemetry?: JobTelemetryOptions;
  readonly timestamp?: number;
}

export interface PushBatchCommand extends BaseCommand {
  readonly cmd: 'PUSHB';
  readonly queue: string;
  readonly jobs: JobInput[];
}

export interface PushFlowCommand extends BaseCommand {
  readonly cmd: 'PUSHF';
  readonly jobs: AtomicFlowJobInput[];
}

export interface PullCommand extends BaseCommand {
  readonly cmd: 'PULL';
  readonly queue: string;
  readonly timeout?: number;
  readonly owner?: string;
  readonly workerName?: string;
  readonly lockTtl?: number;
  readonly detach?: boolean;
  readonly group?: GroupPullOptions;
  readonly minWaitMs?: number;
  readonly minWaiting?: number;
  readonly tags?: string[];
}

export interface PullBatchCommand extends BaseCommand {
  readonly cmd: 'PULLB';
  readonly queue: string;
  readonly count: number;
  readonly timeout?: number;
  readonly owner?: string;
  readonly workerName?: string;
  readonly lockTtl?: number;
  readonly group?: GroupPullOptions;
  readonly minWaitMs?: number;
  readonly minWaiting?: number;
  readonly tags?: string[];
}

export interface AckCommand extends BaseCommand {
  readonly cmd: 'ACK';
  readonly id: string;
  readonly result?: unknown;
  readonly token?: string;
  readonly removeOnComplete?: KeepJobsPolicy;
}

export interface AckBatchCommand extends BaseCommand {
  readonly cmd: 'ACKB';
  readonly ids: string[];
  readonly results?: unknown[];
  readonly tokens?: string[];
  readonly removeOnCompletes?: Array<KeepJobsPolicy | null>;
}

export interface FailCommand extends BaseCommand {
  readonly cmd: 'FAIL';
  readonly id: string;
  readonly error?: string;
  readonly token?: string;
  readonly unrecoverable?: boolean;
  readonly stack?: string[];
  readonly removeOnFail?: KeepJobsPolicy;
  readonly retryDelay?: number;
}
