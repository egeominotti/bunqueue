/**
 * bunqueue Client API
 *
 * @example
 * ```typescript
 * import { Queue, Worker } from 'bunqueue/client';
 *
 * const queue = new Queue('emails');
 * await queue.add('send', { to: 'user@test.com' });
 *
 * const worker = new Worker('emails', async (job) => {
 *   await job.updateProgress(50);
 *   await job.log('Processing...');
 *   return { success: true };
 * });
 *
 * worker.on('completed', (job, result) => console.log(result));
 * worker.on('progress', (job, progress) => console.log(progress));
 * ```
 */

// Bun-only runtime guard — must evaluate before any module touching Bun.* globals.
import '../require-bun';

export { defineConfig } from '../config/types';
export type { BunqueueConfig } from '../config/types';
export { Backoffs } from './backoffs';
export { GroupStatus } from '../domain/types/group';
export type { ConcurrencyOptions, GroupMetaOptions } from '../domain/types/group';
export { MetricsTime } from './types/metricsTime';
export { Job } from './job';
export type { JobQueueLike, JobQueueMethods } from './job';
export { Queue } from './queue';
export type { QueueEventMap } from './queue/types/events';
export type { QueueMeta } from './queue/operations/control';
export type { JobRangeType } from './queue/runtime/queries';
export { JobScheduler, isJobScheduler } from './jobScheduler';
export { AsyncFifoQueue } from './asyncFifoQueue';
export { LockManager } from './lockManager';
export type { LockManagerOptions, LockManagerWorkerContext } from './lockManager';
export * from './relay';
export { Worker } from './worker';
export { ConcurrencyPool } from './concurrencyPool';
export type { ConcurrencyPoolOptions } from './concurrencyPool';
export type { ManualJob, WorkerEventMap } from './worker/types';
export { Bunqueue } from './bunqueue';
export type {
  BunqueueOptions,
  BunqueueMiddleware,
  RetryStrategy,
  RetryConfig,
  CircuitBreakerConfig,
  TriggerRule,
  PriorityAgingConfig,
  BatchProcessor,
  BatchConfig,
  JobTtlConfig,
  BunqueueDeduplicationConfig,
  BunqueueDebounceConfig,
  BunqueueDlqConfig,
} from './bunqueue';
export { SandboxedWorker } from './sandboxedWorker';
export { Forwarder } from './forwarder';
export type { ForwardOptions, ForwardedInfo } from './forwarder';
export { QueueEvents } from './events';
export { QueueEventsProducer } from './queueEventsProducer';
export type { QueueEventsProducerOptions } from './queueEventsProducer';
export { QueuePro, WorkerPro, QueueEventsPro } from './pro';
export type { JobPro } from './pro';
export type {
  ActiveEvent,
  AddedEvent,
  CleanedEvent,
  CompletedEvent,
  DeduplicatedEvent,
  DelayedEvent,
  DrainedEvent,
  DuplicatedEvent,
  FailedEvent,
  GroupsPausedEvent,
  GroupsResumedEvent,
  ProgressEvent,
  QueueEventsOptions,
  QueueEventType,
  RemovedEvent,
  RetriedEvent,
  RetriesExhaustedEvent,
  StalledEvent,
  WaitingChildrenEvent,
  WaitingEvent,
} from './types/events';
export { QueueGroup } from './queueGroup';
export { FlowProducer } from './flow';
export {
  AuthError,
  BunqueueError,
  CommandError,
  CommandTimeoutError,
  ConnectionClosedError,
  DelayedError,
  ErrorCode,
  GroupMaxSizeExceededError,
  isUnrecoverableError,
  RateLimitError,
  SerializationError,
  UNRECOVERABLE_ERROR_BRAND,
  UnrecoverableError,
  WaitingChildrenError,
  WaitingError,
} from './errors';
export type { BunqueueErrorOptions } from './errors';
export { shutdownManager } from './manager';
export { closeSharedTcpClient } from './tcpClient';
export type { ConnectionHealth } from './tcpClient';
export { TcpConnectionPool, getSharedPool, closeAllSharedPools } from './tcpPool';
export type { HelloResponse, PoolHealth } from './tcpPool';
export type {
  AdvancedWorkerOptions,
  BackoffOptions,
  BackoffStrategy,
  DeduplicationOptions,
  DependenciesOpts,
  FlowEntry,
  JobOptions,
  GroupJobOptions,
  GroupWorkerOptions,
  BatchWorkerOptions,
  JobTtlMap,
  JobJson,
  JobJsonRaw,
  JobJsonSandbox,
  MetricsOptions,
  MoveToDelayedOpts,
  QueueOptions,
  QueueSettings,
  QueueStreamOptions,
  RetryJobOpts,
  WorkerOptions,
  Processor,
  ProcessorContext,
  ObservableLike,
  FlowJobData,
  StallConfig,
  DlqConfig,
  DlqEntry,
  DlqStats,
  DlqFilter,
  FailureReason,
  ConnectionOptions,
  ParentOpts,
  RateLimiterOptions,
  ChangePriorityOpts,
  GetDependenciesOpts,
  JobDependencies,
  JobDependenciesCount,
  QueueMetrics,
  QueueMetricsMeta,
  QueueMetricType,
  JobStreamChunk,
  JobStreamReceipt,
  JobStreamResult,
  JobStreamEndEvent,
  JobStreamEvent,
  StreamChunkOptions,
  GetJobStreamOptions,
  StreamJobOptions,
} from './types';
export type { FlowStep, FlowResult, FlowJob, JobNode, FlowProducerOptions, FlowOpts } from './flow';
export type {
  RepeatOpts,
  RepeatStrategy,
  JobTemplate,
  SchedulerInfo,
  JobSchedulerJson,
  JobSchedulerTemplateJson,
} from './queue/scheduler';
export { SpanKind } from './telemetry';
export { MetricNames, TelemetryAttributes } from './telemetryConstants';
export { withDetachedContext, trace } from './telemetryTrace';
export type {
  Attributes,
  AttributeValue,
  ContextManager,
  Counter,
  Exception,
  Gauge,
  Histogram,
  Meter,
  Span,
  SpanOptions,
  Telemetry,
  TelemetryJobOptions,
  TimeInput,
  Tracer,
} from './telemetry';
export type {
  SandboxedIsolationMode,
  SandboxedJob,
  SandboxedWorkerOptions,
} from './sandboxedWorker';
