/** Core telemetry and view data types for `bunqueue top`. */

import type { TopClusterSummary, TopNodeEndpoint } from './clusterTypes';

export type TopView =
  'queues' | 'workers' | 'crons' | 'dlq' | 'webhooks' | 'activity' | 'workflows' | 'nodes';

export type TopTheme = 'cyber' | 'tokyo' | 'amber' | 'mono';

export type QueueSortField = 'dlq' | 'waiting' | 'active' | 'delayed' | 'name';

export interface TopCliOptions {
  readonly intervalMs: number;
  readonly once: boolean;
  readonly demo: boolean;
  readonly view: TopView;
  readonly theme: TopTheme;
  readonly queue?: string;
  readonly dlqLimit: number;
  readonly nodes?: readonly TopNodeEndpoint[];
  readonly workflowDb?: string;
  readonly workflowPg?: string;
  readonly workflowNs?: string;
  readonly workflowQueue?: string;
}

export interface LatencyPercentiles {
  readonly p50: number;
  readonly p95: number;
  readonly p99: number;
}

export interface TopOverviewStats {
  readonly waiting: number;
  readonly active: number;
  readonly delayed: number;
  readonly completed: number;
  readonly dlq: number;
  readonly totalPushed: number;
  readonly totalPulled: number;
  readonly totalCompleted: number;
  readonly totalFailed: number;
  readonly uptime: number;
}

export interface TopThroughput {
  readonly pushPerSec: number;
  readonly pullPerSec: number;
  readonly completePerSec: number;
  readonly failPerSec: number;
}

export interface TopLatency {
  readonly averages: {
    readonly pushMs: number;
    readonly pullMs: number;
    readonly ackMs: number;
  };
  readonly percentiles: {
    readonly push: LatencyPercentiles;
    readonly pull: LatencyPercentiles;
    readonly ack: LatencyPercentiles;
  };
}

export interface TopMemory {
  readonly heapUsed: number;
  readonly heapTotal: number;
  readonly rss: number;
}

export interface TopStorageStatus {
  readonly diskFull: boolean;
  readonly error: string | null;
  readonly since: number | null;
}

export interface QueueRow {
  readonly name: string;
  readonly waiting: number;
  readonly prioritized: number;
  readonly delayed: number;
  readonly active: number;
  readonly dlq: number;
  readonly paused: boolean;
}

export interface WorkerRow {
  readonly id: string;
  readonly name: string;
  readonly queues: readonly string[];
  readonly lastSeen: number;
  readonly activeJobs: number;
  readonly processedJobs: number;
  readonly failedJobs: number;
}

export interface CronRow {
  readonly name: string;
  readonly queue: string;
  readonly schedule: string | null;
  readonly repeatEvery: number | null;
  readonly nextRun: number;
  readonly executions: number;
}

export interface WebhookRow {
  readonly id: string;
  readonly url: string;
  readonly events: readonly string[];
  readonly queue: string | null;
  readonly enabled: boolean;
  readonly successCount: number;
  readonly failureCount: number;
  readonly lastTriggered: number | null;
}

export interface TopSnapshot {
  readonly connected: boolean;
  readonly host: string;
  readonly port: number;
  readonly serverVersion: string | null;
  readonly timestamp: number;
  readonly stats: TopOverviewStats;
  readonly throughput: TopThroughput;
  readonly latency: TopLatency;
  readonly memory: TopMemory;
  readonly storage: TopStorageStatus;
  readonly queues: readonly QueueRow[];
  readonly workers: {
    readonly total: number;
    readonly active: number;
    readonly list: readonly WorkerRow[];
  };
  readonly crons: readonly CronRow[];
  readonly webhooks: readonly WebhookRow[];
  readonly cluster?: TopClusterSummary;
}

export interface QueueJobPreview {
  readonly id: string;
  readonly priority: number;
  readonly createdAt: number;
  readonly runAt: number;
  readonly attempts: number;
  readonly progress: number;
}

export interface QueueLimitsPreview {
  readonly rateLimit: number | null;
  readonly concurrencyLimit: number | null;
  readonly activeCount: number;
}

export interface QueueInspectData {
  readonly name: string;
  readonly paused: boolean;
  readonly counts: {
    readonly waiting: number;
    readonly prioritized: number;
    readonly delayed: number;
    readonly active: number;
    readonly completed: number;
    readonly failed: number;
    readonly paused: number;
  };
  readonly limits: QueueLimitsPreview | null;
  readonly jobs: {
    readonly active: readonly QueueJobPreview[];
    readonly waiting: readonly QueueJobPreview[];
    readonly delayed: readonly QueueJobPreview[];
    readonly paused: readonly QueueJobPreview[];
  };
  readonly dlqPreview: readonly {
    readonly id: string;
    readonly attempts: number;
    readonly createdAt: number;
  }[];
  readonly loadedAt: number;
}

export interface JobLogEntry {
  readonly timestamp: number;
  readonly level: string;
  readonly message: string;
}

export interface JobInspectData {
  readonly id: string;
  readonly name: string;
  readonly queue: string;
  readonly state: string;
  readonly priority: number;
  readonly attempts: number;
  readonly maxAttempts: number;
  readonly progress: number;
  readonly createdAt: number;
  readonly startedAt: number | null;
  readonly dataPreview: string;
  readonly logs: readonly JobLogEntry[];
  readonly loadedAt: number;
}

export interface RawDlqAttempt {
  readonly attempt: number;
  readonly reason: string;
  readonly error: string | null;
  readonly duration: number;
}

export interface RawDlqRecord {
  readonly jobId: string;
  readonly reason: string;
  readonly error: string | null;
  readonly enteredAt: number;
  readonly retryCount: number;
  readonly attempts: readonly RawDlqAttempt[];
}

export interface DlqClusterRow {
  readonly fingerprint: string;
  readonly normalizedError: string;
  readonly count: number;
  readonly share: number;
  readonly primaryReason: string;
  readonly reasons: Readonly<Record<string, number>>;
  readonly firstSeen: number;
  readonly lastSeen: number;
  readonly sampleJobIds: readonly string[];
  readonly attemptPattern: string;
}

export interface DlqTriageSummary {
  readonly queue: string;
  readonly totalInDlq: number;
  readonly analyzed: number;
  readonly byReason: Readonly<Record<string, number>>;
  readonly oldestEntry: number | null;
  readonly newestEntry: number | null;
  readonly clusters: readonly DlqClusterRow[];
  readonly loadedAt: number;
}

export type {
  ActivityEvent,
  ConfirmPrompt,
  InputPrompt,
  KeyEvent,
  SparklineHistory,
  TopAction,
  TopDataSource,
  TopNotice,
  TopState,
} from './stateTypes';

export type {
  ClusterNodeState,
  TopClusterNodeRow,
  TopClusterSummary,
  TopNodeEndpoint,
} from './clusterTypes';

export type {
  TopWorkflowBackend,
  WorkflowExecutionRow,
  WorkflowInspectData,
  WorkflowSignalResult,
  WorkflowSignalRow,
  WorkflowSnapshot,
  WorkflowStateName,
  WorkflowStepRow,
  WorkflowSummaryCounts,
} from './workflowTypes';
