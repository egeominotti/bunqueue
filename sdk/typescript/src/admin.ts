/**
 * Typed broker-wide administration client covering all v2.9.24 TCP monitoring,
 * cron, webhook, dashboard, and lookup commands.
 */

import { Connection } from './connection.js';
import type { Command, ConnectionLike, ConnectionOptions, Response } from './connection-types.js';
import { CommandError } from './errors.js';
import { compact, PROTOCOL_VERSION } from './frame.js';

type Rec = Record<string, unknown>;
type ListWithStats<K extends string> = Record<K, Rec[]> & { stats: Rec };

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
  dedup?: Rec;
  skipMissedOnRestart?: boolean;
  immediately?: boolean;
  skipIfNoWorker?: boolean;
  preventOverlap?: boolean;
  jobOptions?: Rec;
}

export interface AddWebhookInput {
  url: string;
  events: string[];
  queue?: string;
  secret?: string;
}

export interface WebhookCreated extends AddWebhookInput {
  webhookId: string;
  createdAt: number;
}

export interface JobProgress {
  progress: number;
  message?: string;
}

const isConn = (v: unknown): v is ConnectionLike =>
  typeof v === 'object' &&
  v !== null &&
  typeof (v as ConnectionLike).call === 'function' &&
  typeof (v as ConnectionLike).close === 'function';

const onNotFound = async <T>(p: Promise<T>, fallback: T): Promise<T> => {
  try {
    return await p;
  } catch (err) {
    if (err instanceof CommandError && /not found/i.test(err.message)) return fallback;
    throw err;
  }
};

/** Broker-wide administrative helper over a single or pooled connection. */
export class BrokerAdmin {
  readonly connection: ConnectionLike;
  private readonly ownsConnection: boolean;

  constructor(connectionOrOptions: ConnectionLike | ConnectionOptions = {}) {
    this.ownsConnection = !isConn(connectionOrOptions);
    this.connection = isConn(connectionOrOptions)
      ? connectionOrOptions
      : new Connection(connectionOrOptions);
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
  listWorkers(): Promise<ListWithStats<'workers'>> {
    return this.data({ cmd: 'ListWorkers' }, { workers: [], stats: {} });
  }
  listCrons(): Promise<CronInfo[]> {
    return this.call({ cmd: 'CronList' }).then((r) =>
      Array.isArray(r.crons) ? (r.crons as CronInfo[]) : []
    );
  }
  getCron(name: string): Promise<CronInfo | null> {
    return onNotFound(
      this.call({ cmd: 'CronGet', name }).then((r) => (r.cron as CronInfo) ?? null),
      null
    );
  }
  addCron(input: AddCronInput): Promise<CronInfo> {
    return this.call(compact({ ...input, cmd: 'Cron' }) as Command).then((r) => r.cron as CronInfo);
  }
  deleteCron(name: string): Promise<boolean> {
    return onNotFound(
      this.call({ cmd: 'CronDelete', name }).then(() => true),
      false
    );
  }
  addWebhook(input: AddWebhookInput): Promise<WebhookCreated> {
    return this.data(compact({ ...input, cmd: 'AddWebhook' }) as Command, {} as WebhookCreated);
  }
  removeWebhook(webhookId: string): Promise<boolean> {
    return onNotFound(
      this.data<{ removed?: boolean }>({ cmd: 'RemoveWebhook', webhookId }, {}).then(
        (d) => d.removed !== false
      ),
      false
    );
  }
  listWebhooks(): Promise<ListWithStats<'webhooks'>> {
    return this.data({ cmd: 'ListWebhooks' }, { webhooks: [], stats: {} });
  }
  setWebhookEnabled(id: string, enabled: boolean): Promise<boolean> {
    return onNotFound(
      this.call({ cmd: 'SetWebhookEnabled', id, enabled }).then(() => true),
      false
    );
  }
  getDashboardOverview(): Promise<Rec> {
    return this.data({ cmd: 'DashboardOverview' }, {});
  }
  getDashboardQueues(): Promise<{ queues: Rec[]; timestamp: number }> {
    return this.data({ cmd: 'DashboardQueues' }, { queues: [], timestamp: 0 });
  }
  getDashboardQueue(
    queue: string,
    opts?: { includeJobs?: boolean; jobsLimit?: number }
  ): Promise<Rec> {
    return this.data(compact({ ...opts, queue, cmd: 'DashboardQueue' }) as Command, {});
  }
  getJobByCustomId(customId: string): Promise<Rec | null> {
    return onNotFound(
      this.call({ cmd: 'GetJobByCustomId', customId }).then((r) => (r.job as Rec) ?? null),
      null
    );
  }
  getProgress(id: string): Promise<JobProgress> {
    return this.call({ cmd: 'GetProgress', id }).then((r) => ({
      progress: Number(r.progress ?? 0),
      ...(r.message !== undefined ? { message: String(r.message) } : {}),
    }));
  }
}
