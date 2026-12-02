/**
 * Persistent serialized TCP+TLS+Auth msgpack client for `bunqueue top`.
 * Implements TopDataSource over existing broker wire commands (zero protocol changes).
 */

import type { ClientTlsOptions } from '../../client/tcp/types';
import { clusterDlqForTop } from './dlqCluster';
import {
  parseDlqEntries,
  parseDlqStatsReply,
  parseJobInspect,
  parseOverviewAndQueues,
  parseQueueInspect,
} from './parseReplies';
import { openTopSocket, sendTopFrame, type TopSocketHandle } from './socket';
import type {
  DlqTriageSummary,
  JobInspectData,
  QueueInspectData,
  TopDataSource,
  TopSnapshot,
  TopWorkflowBackend,
} from './types';

export interface TopTcpClientOptions {
  readonly host: string;
  readonly port: number;
  readonly token?: string;
  readonly tls?: boolean | ClientTlsOptions;
  readonly connectTimeoutMs?: number;
  readonly commandTimeoutMs?: number;
}

const DEFAULT_CONNECT_TIMEOUT_MS = 5000;
const DEFAULT_COMMAND_TIMEOUT_MS = 10_000;

export class BrokerCommandError extends Error {
  constructor(message: string) {
    super(message);
    this.name = 'BrokerCommandError';
  }
}

export class TopTcpClient implements TopDataSource {
  private readonly options: TopTcpClientOptions;
  private handle: TopSocketHandle | null = null;
  private serverVersion: string | null = null;
  private chain: Promise<unknown> = Promise.resolve();
  private closed = false;

  fetchWorkflows?: TopWorkflowBackend['fetchWorkflows'];
  fetchWorkflowDetail?: TopWorkflowBackend['fetchWorkflowDetail'];
  signalWorkflow?: TopWorkflowBackend['signalWorkflow'];

  constructor(options: TopTcpClientOptions) {
    this.options = options;
  }

  /** Attach a CLI-only zero-DDL workflow backend to this TCP broker client. */
  setWorkflowBackend(backend: TopWorkflowBackend): void {
    this.fetchWorkflows = (limit) => backend.fetchWorkflows(limit);
    this.fetchWorkflowDetail = (id) => backend.fetchWorkflowDetail(id);
    this.signalWorkflow = (id, event, payload) => backend.signalWorkflow(id, event, payload);
  }

  close(): void {
    this.closed = true;
    this.dropHandle(new Error('Client closed'));
  }

  private dropHandle(reason: Error, target?: TopSocketHandle): void {
    const current = this.handle;
    if (!current || (target && current !== target)) return;
    this.handle = null;
    current.closed = true;
    const reject = current.reject;
    current.resolve = null;
    current.reject = null;
    reject?.(reason);
    try {
      current.close();
    } catch {
      /* Socket already closed. */
    }
  }

  private sendOn(
    handle: TopSocketHandle,
    cmd: Record<string, unknown>
  ): Promise<Record<string, unknown>> {
    const timeoutMs = this.options.commandTimeoutMs ?? DEFAULT_COMMAND_TIMEOUT_MS;
    return sendTopFrame(handle, cmd, timeoutMs, (h, err) => this.dropHandle(err, h));
  }

  private async ensureConnected(): Promise<TopSocketHandle> {
    if (this.closed) throw new Error('Client closed');
    if (this.handle && !this.handle.closed) return this.handle;

    const sock = await openTopSocket({
      host: this.options.host,
      port: this.options.port,
      tls: this.options.tls,
      connectTimeoutMs: this.options.connectTimeoutMs ?? DEFAULT_CONNECT_TIMEOUT_MS,
      onDrop: (h, reason) => this.dropHandle(reason, h),
    });
    if (this.closed) {
      sock.closed = true;
      try {
        sock.close();
      } catch {
        /* Socket already closed. */
      }
      throw new Error('Client closed');
    }
    this.handle = sock;
    try {
      if (this.options.token) {
        const auth = await this.sendOn(sock, { cmd: 'Auth', token: this.options.token });
        if (!auth.ok) {
          const detail = typeof auth.error === 'string' && auth.error ? `: ${auth.error}` : '';
          throw new Error(`Authentication failed${detail}`);
        }
      }
      const hello = await this.sendOn(sock, { cmd: 'Hello', protocolVersion: 2 });
      if (hello.ok && typeof hello.version === 'string') this.serverVersion = hello.version;
      return sock;
    } catch (err) {
      this.dropHandle(err instanceof Error ? err : new Error(String(err)), sock);
      throw err;
    }
  }

  private runSerialized<T>(fn: () => Promise<T>): Promise<T> {
    const next = this.chain.then(fn, fn);
    this.chain = next.then(
      () => undefined,
      () => undefined
    );
    return next;
  }

  private async command(payload: Record<string, unknown>): Promise<Record<string, unknown>> {
    const sock = await this.ensureConnected();
    const reply = await this.sendOn(sock, payload);
    if (!reply.ok) {
      const msg =
        typeof reply.error === 'string' ? reply.error : `Command ${String(payload.cmd)} failed`;
      throw new BrokerCommandError(msg);
    }
    return reply;
  }

  private async optionalCommand(
    payload: Record<string, unknown>
  ): Promise<Record<string, unknown> | null> {
    try {
      return await this.command(payload);
    } catch (err) {
      if (err instanceof BrokerCommandError) return null;
      throw err;
    }
  }

  private execVoid(payload: Record<string, unknown>): Promise<void> {
    return this.runSerialized(async () => {
      await this.command(payload);
    });
  }

  private execCount(payload: Record<string, unknown>): Promise<number> {
    return this.runSerialized(async () => {
      const reply = await this.command(payload);
      return typeof reply.count === 'number' ? reply.count : 0;
    });
  }

  fetchSnapshot(): Promise<TopSnapshot> {
    return this.runSerialized(async () => {
      const overview = await this.command({ cmd: 'DashboardOverview' });
      const queues = await this.command({ cmd: 'DashboardQueues' });
      const webhooks = await this.optionalCommand({ cmd: 'ListWebhooks' });
      return parseOverviewAndQueues(
        this.options.host,
        this.options.port,
        this.serverVersion,
        overview,
        queues,
        webhooks
      );
    });
  }

  fetchQueueDetail(queue: string): Promise<QueueInspectData> {
    return this.runSerialized(async () => {
      const detail = await this.command({
        cmd: 'DashboardQueue',
        queue,
        includeJobs: true,
        jobsLimit: 15,
      });
      const limits = await this.optionalCommand({ cmd: 'GetQueueLimits', queue });
      return parseQueueInspect(queue, detail, limits);
    });
  }

  fetchJobDetail(jobId: string): Promise<JobInspectData> {
    return this.runSerialized(async () => {
      const jobResp = await this.command({ cmd: 'GetJob', id: jobId });
      const logsResp = await this.optionalCommand({ cmd: 'GetLogs', id: jobId });
      return parseJobInspect(jobResp, logsResp);
    });
  }

  fetchDlqTriage(queue: string, limit: number): Promise<DlqTriageSummary> {
    const safeLimit = Number.isFinite(limit) ? Math.max(1, Math.floor(limit)) : 200;
    return this.runSerialized(async () => {
      const stats = parseDlqStatsReply(await this.command({ cmd: 'GetDlqStats', queue }));
      const offset = Math.max(0, stats.total - safeLimit);
      const records =
        stats.total === 0
          ? []
          : parseDlqEntries(
              await this.command({ cmd: 'Dlq', queue, filter: { offset, limit: safeLimit } })
            );
      return {
        queue,
        totalInDlq: stats.total,
        analyzed: records.length,
        byReason: stats.byReason,
        oldestEntry: stats.oldestEntry,
        newestEntry: stats.newestEntry,
        clusters: records.length === 0 ? [] : clusterDlqForTop(records),
        loadedAt: Date.now(),
      };
    });
  }

  togglePause(queue: string, pause: boolean): Promise<void> {
    return this.execVoid({ cmd: pause ? 'Pause' : 'Resume', queue });
  }
  setRateLimit(queue: string, limit: number | null): Promise<void> {
    return this.execVoid(
      limit === null ? { cmd: 'RateLimitClear', queue } : { cmd: 'RateLimit', queue, limit }
    );
  }
  setConcurrency(queue: string, limit: number | null): Promise<void> {
    return this.execVoid(
      limit === null ? { cmd: 'ClearConcurrency', queue } : { cmd: 'SetConcurrency', queue, limit }
    );
  }
  pushJob(queue: string, data: unknown): Promise<string> {
    return this.runSerialized(async () => {
      const reply = await this.command({ cmd: 'PUSH', queue, data });
      return typeof reply.id === 'string' ? reply.id : '';
    });
  }
  pushWorkflowStep(queue: string, name: string, data: Record<string, unknown>): Promise<string> {
    return this.runSerialized(async () => {
      const reply = await this.command({ cmd: 'PUSH', queue, name, data, removeOnComplete: true });
      return typeof reply.id === 'string' ? reply.id : '';
    });
  }
  drainQueue(queue: string): Promise<number> {
    return this.execCount({ cmd: 'Drain', queue });
  }
  cancelJob(jobId: string): Promise<void> {
    return this.execVoid({ cmd: 'Cancel', id: jobId });
  }
  promoteJob(jobId: string): Promise<void> {
    return this.execVoid({ cmd: 'Promote', id: jobId });
  }
  discardJob(jobId: string): Promise<void> {
    return this.execVoid({ cmd: 'Discard', id: jobId });
  }
  retryDlqJob(queue: string, jobId: string): Promise<number> {
    return this.execCount({ cmd: 'RetryDlq', queue, jobId });
  }
  retryDlqAll(queue: string): Promise<number> {
    return this.execCount({ cmd: 'RetryDlq', queue });
  }
  purgeDlq(queue: string): Promise<number> {
    return this.execCount({ cmd: 'PurgeDlq', queue });
  }
  toggleWebhook(id: string, enabled: boolean): Promise<void> {
    return this.execVoid({ cmd: 'SetWebhookEnabled', id, enabled });
  }
  removeWebhook(id: string): Promise<void> {
    return this.execVoid({ cmd: 'RemoveWebhook', webhookId: id });
  }
  deleteCron(name: string): Promise<void> {
    return this.execVoid({ cmd: 'CronDelete', name });
  }
  compactMemory(): Promise<void> {
    return this.execVoid({ cmd: 'CompactMemory' });
  }
}
