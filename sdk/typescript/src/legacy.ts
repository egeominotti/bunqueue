/**
 * bunqueue-client — cross-runtime TypeScript SDK for bunqueue (TCP mode).
 * Works on Node.js ≥20, Bun, Deno ≥2 and Cloudflare Workers (zero runtime dependencies).
 */

// Simple Mode (Bunqueue): all-in-one Queue + Worker, 1:1 with the official client
export { Bunqueue } from './bunqueue/bunqueue.js';
export type { DlqFilter, DlqStats } from './bunqueue/dlq-rate-limit.js';
export type {
  BatchConfig,
  BatchProcessor,
  BunqueueConnection,
  BunqueueDebounceConfig,
  BunqueueDeduplicationConfig,
  BunqueueDlqConfig,
  BunqueueMiddleware,
  BunqueueOptions,
  CircuitBreakerConfig,
  CircuitState,
  JobTtlConfig,
  PriorityAgingConfig,
  RateLimiterOptions,
  RetryConfig,
  RetryStrategy,
  TriggerRule,
} from './bunqueue/types.js';
export { BrokerAdmin } from './admin.js';
export type {
  AddCronDedup,
  AddCronInput,
  AddCronJobOptions,
  AddWebhookInput,
  BrokerAdminConnectionConfig,
  BrokerAdminOptions,
  BrokerMetrics,
  BrokerQueueMetrics,
  BrokerStats,
  CronInfo,
  DashboardDlqPreview,
  DashboardJobSummary,
  DashboardOverview,
  DashboardQueueDetail,
  DashboardQueuesSnapshot,
  DashboardQueueSummary,
  HelloInfo,
  JobLogsResult,
  JobProgress,
  JobSnapshot,
  QueueLimitsInfo,
  StorageStatus,
  WebhookCreated,
  WebhookEventName,
  WebhookInfo,
  WebhooksListResult,
  WebhookStats,
  WorkerInfo,
  WorkersListResult,
  WorkersStats,
} from './admin-types.js';
export type { Command, ConnectionOptions, Response, TlsOption } from './connection.js';
export { Connection } from './connection.js';
export { ConnectionPool } from './connection-pool.js';
export type { ConnectionLike, TlsConfig } from './connection-types.js';
export {
  AuthError,
  BunqueueError,
  CommandError,
  CommandTimeoutError,
  ConnectionClosedError,
  isUnrecoverableError,
  SerializationError,
  UNRECOVERABLE_ERROR_BRAND,
  UnrecoverableError,
} from './errors.js';
export { FlowProducer } from './flow.js';
export type {
  FlowJob,
  FlowOptions,
  FlowProducerOptions,
  FlowStep,
  GetFlowOptions,
  JobNode,
} from './flow-types.js';
export { MAX_FRAME_SIZE, PROTOCOL_VERSION } from './frame.js';
export type { JobRaw } from './job.js';
export { Job } from './job.js';
export type {
  GetJobStreamOptions,
  JobStreamChunk,
  JobStreamEndEvent,
  JobStreamEvent,
  JobStreamReceipt,
  JobStreamResult,
  StreamChunkOptions,
  StreamJobOptions,
} from './job-stream.js';
export type {
  Logger,
  LogLevel,
  Observability,
  TelemetryErrorOperation,
  TelemetryEvent,
  TelemetryHandler,
} from './observability.js';
export { consoleLogger, noopLogger } from './observability.js';
export type { BulkJobEntry, ExtendLockEntry, QueueOptions } from './queue.js';
export { Queue } from './queue.js';
export type { SchedulerOptions } from './queue-admin.js';
export type { QueueGroupsApi } from './queue-groups.js';
export type {
  BatchResponse,
  CountResponse,
  DataResponse,
  JobCountsResponse,
  JobResponse,
  JobsResponse,
  OkResponse,
  PausedResponse,
  ProgressResponse,
  PulledJobResponse,
  PulledJobsResponse,
  ResultResponse,
  StateResponse,
  WaitJobResponse,
} from './responses.js';
export type {
  BackoffOptions,
  DeduplicationOptions,
  JobCounts,
  JobOptions,
  JobStateName,
  KeepJobs,
  KeepJobsPolicy,
  RepeatOptions,
} from './types.js';
export { Worker } from './worker.js';
export type {
  AckBatchOptions,
  AdvancedWorkerOptions,
  BackoffStrategy,
  Processor,
  WorkerEventMap,
  WorkerGroupOptions,
  WorkerOptions,
} from './worker-types.js';

export const __version__ = '0.2.6';
