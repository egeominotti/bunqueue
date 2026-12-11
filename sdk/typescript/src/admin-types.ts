/**
 * Core TypeScript interfaces for {@link BrokerAdmin} options, monitoring, cron,
 * queue limits, and job inspection commands.
 */

import type {
  ConnectionOptions as LowLevelConnectionOptions,
  TlsOption,
} from './connection-types.js';
import type { KeepJobsPolicy } from './keep-jobs.js';

export type {
  AddWebhookInput,
  DashboardDlqPreview,
  DashboardJobSummary,
  DashboardOverview,
  DashboardQueueDetail,
  DashboardQueuesSnapshot,
  DashboardQueueSummary,
  WebhookCreated,
  WebhookEventName,
  WebhookInfo,
  WebhooksListResult,
  WebhookStats,
  WorkerInfo,
  WorkersListResult,
  WorkersStats,
} from './admin-dashboard-types.js';

/** Canonical-style connection fields accepted inside `{ connection: ... }`. */
export interface BrokerAdminConnectionConfig {
  host?: string;
  port?: number;
  socketPath?: string;
  token?: string;
  tls?: TlsOption;
  connectTimeout?: number;
  connectTimeoutMs?: number;
  commandTimeout?: number;
  commandTimeoutMs?: number;
  maxInFlight?: number;
  maxWriteQueueBytes?: number;
}

/** Options accepted by `new BrokerAdmin(...)`: canonical `{ connection }` or flat options. */
export type BrokerAdminOptions =
  | LowLevelConnectionOptions
  | {
      connection?: BrokerAdminConnectionConfig;
      embedded?: false;
      logger?: LowLevelConnectionOptions['logger'];
      onTelemetry?: LowLevelConnectionOptions['onTelemetry'];
    };

export interface HelloInfo {
  protocolVersion: number;
  capabilities: string[];
  server: string;
  version: string;
}

export interface BrokerStats {
  waiting: number;
  active: number;
  delayed: number;
  dlq: number;
  completed: number;
  failed: number;
  uptime: number;
  pushPerSec: number;
  pullPerSec: number;
}

export interface BrokerMetrics {
  totalPushed: number;
  totalPulled: number;
  totalCompleted: number;
  totalFailed: number;
  avgLatencyMs: number;
  avgProcessingMs: number;
  memoryUsageMb: number;
  sqliteSizeMb: number;
  activeConnections: number;
}

export interface BrokerQueueMetrics {
  meta: { count: number; prevTS: number; prevCount: number };
  data: number[];
  count: number;
}

export interface StorageStatus {
  diskFull: boolean;
  error: string | null;
  since: number | null;
}

export interface CronInfo {
  name: string;
  jobName?: string;
  queue: string;
  schedule?: string | null;
  repeatEvery?: number | null;
  nextRun: number;
  executions: number;
  maxLimit?: number | null;
  timezone?: string;
  priority?: number;
}

export interface AddCronDedup {
  ttl?: number;
  extend?: boolean;
  replace?: boolean;
}

export interface AddCronJobOptions {
  maxAttempts?: number;
  backoff?: number | { type: 'fixed' | 'exponential'; delay?: number; maxDelay?: number };
  timeout?: number;
  delay?: number;
  stallTimeout?: number;
  removeOnComplete?: KeepJobsPolicy;
  removeOnFail?: KeepJobsPolicy;
}

export interface AddCronInput {
  name: string;
  queue: string;
  data?: unknown;
  jobName?: string;
  schedule?: string;
  repeatEvery?: number;
  priority?: number;
  maxLimit?: number;
  timezone?: string;
  uniqueKey?: string;
  dedup?: AddCronDedup;
  skipMissedOnRestart?: boolean;
  immediately?: boolean;
  skipIfNoWorker?: boolean;
  preventOverlap?: boolean;
  jobOptions?: AddCronJobOptions;
}

export interface QueueLimitsInfo {
  rateLimit: { max: number; duration: number; ttl?: number } | null;
  rateLimitTtl: number;
  concurrencyLimit: number | null;
  maxed: boolean;
}

export interface JobSnapshot {
  id: string;
  name?: string;
  queue: string;
  data: unknown;
  priority: number;
  createdAt: number;
  runAt: number;
  startedAt?: number | null;
  completedAt?: number | null;
  attempts: number;
  maxAttempts: number;
  progress?: number;
  customId?: string | null;
  groupId?: string | null;
  weight?: number;
  [key: string]: unknown;
}

export interface JobLogsResult {
  logs: string[];
  count: number;
}

export interface JobProgress {
  progress: number;
  message?: string;
}
