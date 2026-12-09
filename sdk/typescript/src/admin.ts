/**
 * Typed broker-wide administration client covering bunqueue TCP monitoring,
 * cron, webhook, dashboard, queue limits, and job inspection commands.
 */

import type {
  AddCronInput,
  AddWebhookInput,
  BrokerAdminOptions,
  BrokerMetrics,
  BrokerQueueMetrics,
  BrokerStats,
  CronInfo,
  DashboardOverview,
  DashboardQueueDetail,
  DashboardQueuesSnapshot,
  HelloInfo,
  JobLogsResult,
  JobProgress,
  JobSnapshot,
  QueueLimitsInfo,
  StorageStatus,
  WebhookCreated,
  WebhooksListResult,
  WorkersListResult,
} from './admin-types.js';
import {
  emptyWorkers,
  formatLogEntry,
  isConnectionLike,
  mapNotFound,
  normalizeAdminOptions,
} from './admin-options.js';
import { Connection } from './connection.js';
import type { Command, ConnectionLike, Response } from './connection-types.js';
import { compact, compactDeep, PROTOCOL_VERSION } from './frame.js';

export type * from './admin-types.js';

/** Broker-wide administrative client over a single or pooled connection. */
export class BrokerAdmin {
  readonly connection: ConnectionLike;
  private readonly ownsConnection: boolean;

  constructor(connectionOrOptions: ConnectionLike | BrokerAdminOptions = {}) {
    this.ownsConnection = !isConnectionLike(connectionOrOptions);
    this.connection = isConnectionLike(connectionOrOptions)
      ? connectionOrOptions
      : new Connection(normalizeAdminOptions(connectionOrOptions));
  }

  private call(cmd: Command): Promise<Response> {
    return this.connection.call<Response>(cmd);
  }
  private data<T>(cmd: Command, fallback: T): Promise<T> {
    return this.call(cmd).then((r) => (r.data ?? fallback) as T);
  }

  connect(): Promise<void> {
    return this.connection.connect();
  }
  async waitUntilReady(): Promise<void> {
    await this.connection.connect();
    let response: Response;
    try {
      response = await this.call({ cmd: 'Ping' });
    } catch (cause) {
      throw new Error('Broker ping failed', { cause });
    }
    const data = response.data as Record<string, unknown> | undefined;
    if (data?.pong !== true) throw new Error('Broker ping failed');
  }
  close(): void {
    if (this.ownsConnection) this.connection.close();
  }
  disconnect(): void {
    this.close();
  }
  ping(): Promise<boolean> {
    return this.connection.ping();
  }
  async hello(): Promise<HelloInfo> {
    const r = await this.call({
      cmd: 'Hello',
      protocolVersion: PROTOCOL_VERSION,
      capabilities: ['pipelining', 'separate-job-name'],
    });
    return {
      protocolVersion: Number(r.protocolVersion ?? PROTOCOL_VERSION),
      capabilities: Array.isArray(r.capabilities) ? (r.capabilities as string[]) : [],
      server: String(r.server ?? 'bunqueue'),
      version: String(r.version ?? ''),
    };
  }
  getStats(): Promise<BrokerStats> {
    return this.call({ cmd: 'Stats' }).then((r) => (r.stats ?? {}) as BrokerStats);
  }
  getMetrics(): Promise<BrokerMetrics> {
    return this.call({ cmd: 'Metrics' }).then((r) => (r.metrics ?? {}) as BrokerMetrics);
  }
  getQueueMetrics(
    queue: string,
    type: 'completed' | 'failed' = 'completed',
    start = 0,
    end = -1
  ): Promise<BrokerQueueMetrics> {
    return this.data(
      { cmd: 'Metrics', queue, type, start, end },
      { meta: { count: 0, prevTS: 0, prevCount: 0 }, data: [], count: 0 }
    );
  }
  getPrometheusMetrics(): Promise<string> {
    return this.data<{ metrics?: unknown }>({ cmd: 'Prometheus' }, {}).then((d) =>
      typeof d.metrics === 'string' ? d.metrics : ''
    );
  }
  getStorageStatus(): Promise<StorageStatus> {
    return this.data({ cmd: 'StorageStatus' }, { diskFull: false, error: null, since: null });
  }
  compactMemory(): Promise<void> {
    return this.call({ cmd: 'CompactMemory' }).then(() => undefined);
  }
  listQueues(): Promise<string[]> {
    return this.call({ cmd: 'ListQueues' }).then((r) =>
      Array.isArray(r.queues) ? (r.queues as string[]) : []
    );
  }
  getQueueLimits(queue: string, maxJobs?: number): Promise<QueueLimitsInfo> {
    return this.data<{ limits?: QueueLimitsInfo }>(
      compact({ cmd: 'GetQueueLimits', queue, maxJobs }) as Command,
      {}
    ).then(
      (d) =>
        (d.limits ?? {
          rateLimit: null,
          rateLimitTtl: 0,
          concurrencyLimit: null,
          maxed: false,
        }) as QueueLimitsInfo
    );
  }
  listWorkers(): Promise<WorkersListResult> {
    return this.data({ cmd: 'ListWorkers' }, emptyWorkers());
  }
  listCrons(): Promise<CronInfo[]> {
    return this.call({ cmd: 'CronList' }).then((r) =>
      Array.isArray(r.crons) ? (r.crons as CronInfo[]) : []
    );
  }
  getCron(name: string): Promise<CronInfo | null> {
    return mapNotFound(
      this.call({ cmd: 'CronGet', name }).then((r) => (r.cron as CronInfo) ?? null),
      null
    );
  }
  async addCron(input: AddCronInput): Promise<CronInfo> {
    const dedup = input.dedup ? compactDeep(input.dedup as Record<string, unknown>) : undefined;
    const jobOptions = input.jobOptions
      ? compactDeep(input.jobOptions as Record<string, unknown>)
      : undefined;
    const r = await this.call(
      compact({
        ...input,
        dedup: dedup && Object.keys(dedup).length > 0 ? dedup : undefined,
        jobOptions: jobOptions && Object.keys(jobOptions).length > 0 ? jobOptions : undefined,
        cmd: 'Cron',
      }) as Command
    );
    return r.cron as CronInfo;
  }
  deleteCron(name: string): Promise<boolean> {
    return mapNotFound(
      this.call({ cmd: 'CronDelete', name }).then(() => true),
      false
    );
  }
  addWebhook(input: AddWebhookInput): Promise<WebhookCreated> {
    return this.data(compact({ ...input, cmd: 'AddWebhook' }) as Command, {} as WebhookCreated);
  }
  removeWebhook(webhookId: string): Promise<boolean> {
    return mapNotFound(
      this.data<{ removed?: boolean }>({ cmd: 'RemoveWebhook', webhookId }, {}).then(
        (d) => d.removed !== false
      ),
      false
    );
  }
  listWebhooks(): Promise<WebhooksListResult> {
    return this.data({ cmd: 'ListWebhooks' }, { webhooks: [], stats: { total: 0, enabled: 0 } });
  }
  setWebhookEnabled(id: string, enabled: boolean): Promise<boolean> {
    return mapNotFound(
      this.call({ cmd: 'SetWebhookEnabled', id, enabled }).then(() => true),
      false
    );
  }
  getDashboardOverview(): Promise<DashboardOverview> {
    return this.data({ cmd: 'DashboardOverview' }, {} as DashboardOverview);
  }
  getDashboardQueues(): Promise<DashboardQueuesSnapshot> {
    return this.data({ cmd: 'DashboardQueues' }, { queues: [], timestamp: 0 });
  }
  getDashboardQueue(
    queue: string,
    opts?: { includeJobs?: boolean; jobsLimit?: number }
  ): Promise<DashboardQueueDetail> {
    return this.data(
      compact({ ...opts, queue, cmd: 'DashboardQueue' }) as Command,
      {} as DashboardQueueDetail
    );
  }
  getJob(id: string): Promise<JobSnapshot | null> {
    return mapNotFound(
      this.call({ cmd: 'GetJob', id }).then((r) => (r.job as JobSnapshot) ?? null),
      null
    );
  }
  getJobByCustomId(customId: string): Promise<JobSnapshot | null> {
    return mapNotFound(
      this.call({ cmd: 'GetJobByCustomId', customId }).then((r) => (r.job as JobSnapshot) ?? null),
      null
    );
  }
  getJobState(id: string): Promise<string> {
    return this.call({ cmd: 'GetState', id }).then((r) => String(r.state ?? 'unknown'));
  }
  getJobLogs(id: string, start?: number, end?: number): Promise<JobLogsResult> {
    return this.data<{ logs?: unknown[]; count?: number }>(
      compact({ cmd: 'GetLogs', id, start, end }) as Command,
      {}
    ).then((d) => {
      const logs = Array.isArray(d.logs) ? d.logs.map(formatLogEntry) : [];
      return { logs, count: typeof d.count === 'number' ? d.count : logs.length };
    });
  }
  clearJobLogs(id: string, keepLogs?: number): Promise<void> {
    return this.call(compact({ cmd: 'ClearLogs', id, keepLogs }) as Command).then(() => undefined);
  }
  getProgress(id: string): Promise<JobProgress> {
    return this.call({ cmd: 'GetProgress', id }).then((r) => ({
      progress: Number(r.progress ?? 0),
      ...(typeof r.message === 'string' ? { message: r.message } : {}),
    }));
  }
}
