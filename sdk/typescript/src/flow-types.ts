/** FlowProducer types. */

import type { TlsOption } from './connection.js';
import type { ConnectionLike } from './connection-types.js';
import type { Job } from './job.js';
import type { Observability } from './observability.js';
import type { JobOptions } from './types.js';

export interface FlowJob<T = unknown> {
  name: string;
  queueName: string;
  data?: T;
  opts?: JobOptions;
  children?: FlowJob<T>[];
}

export interface FlowOptions {
  queuesOptions?: Record<string, Omit<Partial<JobOptions>, 'jobId'>>;
}

export interface JobNode<T = unknown> {
  job: Job<T>;
  children?: JobNode<T>[];
}

export interface FlowStep<T = unknown> {
  name: string;
  queueName: string;
  data?: T;
  opts?: JobOptions;
}

export interface FlowProducerOptions extends Observability {
  host?: string;
  port?: number;
  socketPath?: string;
  token?: string;
  tls?: TlsOption;
  connection?: ConnectionLike;
  connectTimeoutMs?: number;
  commandTimeoutMs?: number;
  maxInFlight?: number;
  maxWriteQueueBytes?: number;
}

export interface GetFlowOptions {
  id: string;
  queueName?: string;
  depth?: number;
  maxChildren?: number;
}
