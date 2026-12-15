import type { EventEmitter } from 'node:events';
import type { KeepJobsPolicy } from '../../../domain/types/jobs/retention';
import type { BackoffStrategy, FlowJobData, Job, Processor } from '../../types';
import type { AckBatcher } from '../ackBatcher';
import type { TcpConnection } from './transport';

import type { AbortHandleLike } from '../lazyAbort';
import type { Telemetry } from '../../telemetry';

export interface ProcessorConfig<T, R, N extends string = string> {
  name: string;
  prefix?: string;
  maxStartedAttempts?: number;
  processor: Processor<T, R, N>;
  embedded: boolean;
  tcp: TcpConnection | null;
  ackBatcher: AckBatcher;
  emitter: EventEmitter;
  token?: string | null;
  removeOnComplete?: KeepJobsPolicy;
  removeOnFail?: KeepJobsPolicy;
  backoffStrategy?: BackoffStrategy;
  onOutcome?: (succeeded: boolean) => void;
  onAckQueued?: () => void;
  onAckUnavailable?: () => void;
  shouldAbandonOutcome?: () => boolean;
  getTtlError?: () => Error | null;
  onProcessorSettled?: () => void;
  abortController?: AbortController | AbortHandleLike;
  telemetry?: Telemetry;
}

export interface FailureContext<T extends FlowJobData, R = unknown, N extends string = string> {
  job: Job<T, R, N>;
  jobIdStr: string;
  token?: string | null;
}
