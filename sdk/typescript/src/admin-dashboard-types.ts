/**
 * Dashboard, worker, webhook, and job snapshot interfaces for {@link BrokerAdmin}.
 */

import type { StorageStatus } from './admin-types.js';

export type WebhookEventName =
  'job.pushed' | 'job.started' | 'job.completed' | 'job.failed' | 'job.progress';

export interface AddWebhookInput {
  url: string;
  events: Array<WebhookEventName | (string & {})>;
  queue?: string;
  secret?: string;
}

export interface WebhookCreated {
  webhookId: string;
  url: string;
  events: string[];
  queue: string | null;
  createdAt: number;
}

export interface WebhookInfo {
  id: string;
  url: string;
  events: string[];
  queue: string | null;
  createdAt: number;
  lastTriggered: number | null;
  successCount: number;
  failureCount: number;
  enabled: boolean;
}

export interface WebhookStats {
  total: number;
  enabled: number;
  totalSuccess?: number;
  totalFailure?: number;
}

export interface WebhooksListResult {
  webhooks: WebhookInfo[];
  stats: WebhookStats;
}

export interface WorkerInfo {
  id: string;
  name: string;
  queues: string[];
  concurrency: number;
  hostname?: string;
  pid?: number;
  status: string;
  registeredAt: number;
  lastSeen: number;
  activeJobs: number;
  processedJobs: number;
  failedJobs: number;
  currentJob?: string | null;
  uptime: number;
}

export interface WorkersStats {
  total: number;
  active: number;
  totalProcessed: number;
  totalFailed: number;
  activeJobs: number;
  concurrencySlots: number;
}

export interface WorkersListResult {
  workers: WorkerInfo[];
  stats: WorkersStats;
}

export interface DashboardJobSummary {
  id: string;
  priority: number;
  createdAt: number;
  runAt: number;
  attempts: number;
  progress: number;
}

export interface DashboardDlqPreview {
  id: string;
  data: unknown;
  attempts: number;
  createdAt: number;
}

export interface DashboardQueueSummary {
  name: string;
  waiting: number;
  prioritized: number;
  delayed: number;
  active: number;
  dlq: number;
  paused: boolean;
}

export interface DashboardQueuesSnapshot {
  queues: DashboardQueueSummary[];
  timestamp: number;
}

export interface DashboardQueueDetail {
  name: string;
  counts: Record<string, number>;
  paused: boolean;
  priorityCounts: Record<number, number>;
  dlqPreview: DashboardDlqPreview[];
  jobs?: {
    waiting: DashboardJobSummary[];
    active: DashboardJobSummary[];
    delayed: DashboardJobSummary[];
    paused: DashboardJobSummary[];
  };
  timestamp: number;
}

export interface DashboardOverview {
  stats: {
    waiting: number;
    active: number;
    delayed: number;
    completed: number;
    dlq: number;
    totalPushed: number;
    totalPulled: number;
    totalCompleted: number;
    totalFailed: number;
    uptime: number;
  };
  throughput: Record<string, unknown>;
  latency: { averages: Record<string, unknown>; percentiles: Record<string, unknown> };
  memory: { heapUsed: number; heapTotal: number; rss: number };
  collections: Record<string, unknown>;
  workers: { total: number; active: number; list: Array<Record<string, unknown>> };
  crons: Array<{
    name: string;
    queue: string;
    schedule: string | null;
    repeatEvery: number | null;
    nextRun: number;
    executions: number;
  }>;
  storage: StorageStatus;
  cluster?: Record<string, unknown>;
  timestamp: number;
}
