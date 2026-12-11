/** Public API is sourced from the canonical client; the build supplies portable I/O. */
export * from '../../../src/client/index.js';

// Transport-specific helpers are additive; core client types remain canonical.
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
export { Connection } from './connection.js';
export { ConnectionPool } from './connection-pool.js';
export type {
  ConnectionLike,
  ConnectionOptions as LowLevelConnectionOptions,
  TlsConfig,
} from './connection-types.js';
export {
  AuthError,
  BunqueueError,
  CommandError,
  CommandTimeoutError,
  ConnectionClosedError,
  isUnrecoverableError,
  SerializationError,
  UNRECOVERABLE_ERROR_BRAND,
} from './errors.js';
export { consoleLogger, noopLogger } from './observability.js';
export type {
  Logger,
  LogLevel,
  Observability,
  TelemetryEvent,
  TelemetryHandler,
} from './observability.js';
export type { KeepJobs, KeepJobsPolicy } from './keep-jobs.js';
export { MAX_FRAME_SIZE, PROTOCOL_VERSION } from './frame.js';
export const __version__ = '0.2.6';
