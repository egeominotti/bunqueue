/**
 * FlowProducer Types
 * Type definitions for job flows and pipelines
 */

import type { Job, JobOptions, ConnectionOptions } from './types';
import type { Telemetry } from './telemetry';

/** FlowProducer options */
export interface FlowProducerOptions {
  /** Use embedded mode (no server) */
  embedded?: boolean;
  /** TCP connection options */
  connection?: ConnectionOptions;
  /** Embedded SQLite path; must match an already-active shared manager. */
  dataPath?: string;
  /** BullMQ-compatible queue prefix (alias of `prefixKey`). */
  prefix?: string;
  /** Namespace prefix applied to queue names. */
  prefixKey?: string;
  /** Default job options applied beneath per-queue and per-node options. */
  defaultJobOptions?: Omit<Partial<JobOptions>, 'jobId'>;
  /** Optional pluggable OpenTelemetry-compatible telemetry adapter. */
  telemetry?: Telemetry;
}

/** Step definition in a flow (legacy bunqueue API) */
export interface FlowStep<T = unknown, N extends string = string> {
  /** Job name */
  name: N;
  /** Queue name */
  queueName: string;
  /** Job data */
  data: T;
  /** Job options */
  opts?: JobOptions;
  /** Child steps (for tree structures) */
  children?: FlowStep<T, N>[];
}

/** Result of adding a flow (legacy bunqueue API) */
export interface FlowResult {
  /** Job IDs in order */
  jobIds: string[];
}

/**
 * FlowJob - BullMQ v5 compatible flow job definition.
 * Children are processed BEFORE the parent.
 */
export interface FlowJob<T = unknown, N extends string = string> {
  /** Job name */
  name: N;
  /** Queue name */
  queueName: string;
  /** Job data */
  data?: T;
  /** Job options */
  opts?: JobOptions;
  /** Child jobs (processed BEFORE this job) */
  children?: FlowJob<T, N>[];
}

/**
 * JobNode - BullMQ v5 compatible result from adding a flow.
 * Contains the job and its children nodes.
 */
export interface JobNode<T = unknown, R = unknown, N extends string = string> {
  /** The job instance */
  job: Job<T, R, N>;
  /** Child nodes (if any) */
  children?: JobNode<T, R, N>[];
}

/**
 * Options for getFlow method (BullMQ v5 compatible).
 */
export interface GetFlowOpts {
  /** Job ID to get the flow for */
  id: string;
  /** Queue name where the job is located */
  queueName: string;
  /** Maximum depth to traverse (default: unlimited) */
  depth?: number;
  /** Maximum number of children to fetch per level (default: unlimited) */
  maxChildren?: number;
}

/**
 * FlowOpts - BullMQ v5 compatible options for flow creation.
 * Allows setting default job options per queue when adding flows.
 */
export interface FlowOpts {
  /** Default job options per queue name. Set `jobId` on the individual flow node. */
  queuesOptions?: Record<string, Omit<Partial<JobOptions>, 'jobId'>>;
}
