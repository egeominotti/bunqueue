import type { EventEmitter } from 'node:events';
import type { KeepJobsPolicy } from '../../../domain/types/jobs/retention';
import type { BackoffStrategy, FlowJobData, Job, Processor } from '../../types';
import type { AckBatcher } from '../ackBatcher';
import type { TcpConnection } from './transport';

export interface ProcessorConfig<T, R> {
  name: string;
  processor: Processor<T, R>;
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
  abortController?: AbortController;
}

export interface FailureContext<T extends FlowJobData> {
  job: Job<T>;
  jobIdStr: string;
  token?: string | null;
}
