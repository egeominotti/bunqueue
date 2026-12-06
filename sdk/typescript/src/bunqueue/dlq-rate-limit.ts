/**
 * Bunqueue Simple Mode — DLQ and rate limit helpers.
 * Delegates to the broker's GetDlqStats and Dlq commands, using structured
 * entries (`response.entries`) when provided.
 */

import { compact } from '../frame.js';
import type { Queue } from '../queue.js';
import type { BunqueueDlqConfig } from './types.js';

type Raw = Record<string, unknown>;

/** Filter for DLQ queries (mirrors the official DlqFilter). */
export interface DlqFilter {
  reason?: string;
  jobName?: string;
  since?: number;
}

/** Aggregate DLQ statistics (mirrors the official DlqStats). */
export interface DlqStats {
  total: number;
  byReason: Record<string, number>;
}

function entryReason(entry: Raw): string {
  return String(entry.reason ?? (entry.entry as Raw | undefined)?.reason ?? 'unknown');
}

function entryName(entry: Raw): string | undefined {
  const job = entry.job as Raw | undefined;
  if (job?.name !== undefined && job.name !== null) return String(job.name);
  if (entry.name !== undefined && entry.name !== null) return String(entry.name);
  const jobData = job?.data as Raw | undefined;
  if (jobData?.name !== undefined && jobData.name !== null) return String(jobData.name);
  const data = (entry.data ?? (entry.entry as Raw | undefined)?.data) as Raw | undefined;
  return data?.name === undefined || data.name === null ? undefined : String(data.name);
}

export class DlqRateLimitManager<T = unknown> {
  constructor(private readonly queue: Queue<T>) {}

  // ------------------------------------------------------------------- dlq

  async setDlqConfig(config: BunqueueDlqConfig): Promise<void> {
    await this.queue.setDlqConfig(config as Raw);
  }

  getDlqConfig(): Promise<Raw> {
    return this.queue.getDlqConfig();
  }

  async getDlq(filter?: DlqFilter): Promise<Raw[]> {
    const wireFilter = filter
      ? compact({
          reason: filter.reason,
          since: filter.since,
        })
      : undefined;
    const response = await this.queue.call(
      compact({
        cmd: 'Dlq',
        queue: this.queue.name,
        filter: wireFilter && Object.keys(wireFilter).length > 0 ? wireFilter : undefined,
      }) as { cmd: string }
    );
    const entries = (response.entries ?? response.jobs ?? response.data ?? []) as Raw[];
    if (!filter) return entries;
    return entries.filter((entry) => {
      if (filter.reason && entryReason(entry) !== filter.reason) return false;
      if (filter.jobName && entryName(entry) !== filter.jobName) return false;
      if (filter.since !== undefined) {
        const at = Number(entry.enteredAt ?? entry.failedAt ?? 0);
        if (at < filter.since) return false;
      }
      return true;
    });
  }

  async getDlqStats(): Promise<DlqStats> {
    const stats = await this.queue.getDlqStats();
    return {
      total: Number(stats.total ?? 0),
      byReason: (stats.byReason ?? {}) as Record<string, number>,
    };
  }

  retryDlq(id?: string): Promise<number> {
    return this.queue.retryDlq(id);
  }

  purgeDlq(): Promise<number> {
    return this.queue.purgeDlq();
  }

  // ----------------------------------------------------------- rate limiting

  async setGlobalRateLimit(max: number, duration?: number, ttl?: number): Promise<void> {
    await this.queue.setGlobalRateLimit(max, duration, ttl);
  }

  async removeGlobalRateLimit(): Promise<void> {
    await this.queue.removeGlobalRateLimit();
  }
}
