/**
 * Queue monitoring, dashboard and webhook methods.
 * Spread into adminMethods by queue-admin.ts so Queue.prototype keeps one flat API.
 */

import { compact } from './frame.js';
import type { Queue } from './queue.js';

type Ctx = Queue<unknown>;
type Raw = Record<string, unknown>;

export const monitoringMethods = {
  // --------------------------------------------------------------- monitoring

  async getWorkers(this: Ctx): Promise<Raw[]> {
    const response = await this.call({ cmd: 'ListWorkers' });
    const data = (response.data ?? {}) as Raw;
    return (data.workers ?? response.workers ?? []) as Raw[];
  },

  async getWorkersCount(this: Ctx): Promise<number> {
    return (await this.getWorkers()).length;
  },

  async getStats(this: Ctx): Promise<Raw> {
    const response = await this.call({ cmd: 'Stats' });
    return (response.stats ?? {}) as Raw;
  },

  async getMetrics(this: Ctx): Promise<Raw> {
    const response = await this.call({ cmd: 'Metrics' });
    return (response.metrics ?? {}) as Raw;
  },

  /** Server returns queue NAMES (strings). */
  async listQueues(this: Ctx): Promise<string[]> {
    const response = await this.call({ cmd: 'ListQueues' });
    const queues = (response.queues ?? []) as unknown[];
    return queues.map((q) => (typeof q === 'string' ? q : String((q as Raw).name)));
  },

  async compactMemory(this: Ctx): Promise<void> {
    await this.call({ cmd: 'CompactMemory' });
  },

  async getStorageStatus(this: Ctx): Promise<Raw> {
    const response = await this.call({ cmd: 'StorageStatus' });
    return (response.data ?? {}) as Raw;
  },

  async getPrometheusMetrics(this: Ctx): Promise<string> {
    const response = await this.call({ cmd: 'Prometheus' });
    const data = (response.data ?? {}) as Raw;
    return String(data.metrics ?? response.metrics ?? '');
  },

  async getDashboardOverview(this: Ctx): Promise<Raw> {
    const response = await this.call({ cmd: 'DashboardOverview' });
    return (response.data ?? {}) as Raw;
  },

  async getDashboardQueues(this: Ctx): Promise<Raw> {
    const response = await this.call({ cmd: 'DashboardQueues' });
    return (response.data ?? {}) as Raw;
  },

  async getDashboardQueue(
    this: Ctx,
    queue?: string,
    opts?: { includeJobs?: boolean; jobsLimit?: number }
  ): Promise<Raw> {
    const response = await this.call(
      compact({
        cmd: 'DashboardQueue',
        queue: queue ?? this.name,
        includeJobs: opts?.includeJobs,
        jobsLimit: opts?.jobsLimit,
      }) as { cmd: string }
    );
    return (response.data ?? {}) as Raw;
  },

  // ----------------------------------------------------------------- webhooks

  async addWebhook(
    this: Ctx,
    opts: { url: string; events: string[]; queue?: string; secret?: string }
  ): Promise<Raw> {
    const response = await this.call(
      compact({
        cmd: 'AddWebhook',
        url: opts.url,
        events: opts.events,
        queue: opts.queue ?? this.name,
        secret: opts.secret,
      }) as { cmd: string }
    );
    const data = (response.data ?? {}) as Raw;
    return (data.webhook ?? data) as Raw;
  },

  async removeWebhook(this: Ctx, webhookId: string): Promise<void> {
    await this.call({ cmd: 'RemoveWebhook', webhookId });
  },

  async listWebhooks(this: Ctx): Promise<Raw[]> {
    const response = await this.call({ cmd: 'ListWebhooks' });
    const data = (response.data ?? {}) as Raw;
    return (data.webhooks ?? response.webhooks ?? []) as Raw[];
  },

  async setWebhookEnabled(this: Ctx, webhookId: string, enabled: boolean): Promise<void> {
    await this.call({ cmd: 'SetWebhookEnabled', id: webhookId, enabled });
  },
};
