/**
 * Queue Job Groups surface (v2.9.24): pause/resume, concurrency, rate limits
 * and counts for FIFO job groups. Merged onto Queue.prototype by queue.ts.
 */

import { compact } from './frame.js';
import type { Queue } from './queue.js';

type Ctx = Queue<unknown>;
type Raw = Record<string, unknown>;

export const groupMethods = {
  async pauseGroup(this: Ctx, groupId: string): Promise<boolean> {
    const response = await this.call({ cmd: 'PauseGroup', queue: this.name, groupId });
    const data = (response.data ?? {}) as Raw;
    return Boolean(data.changed ?? response.changed ?? false);
  },

  async resumeGroup(this: Ctx, groupId: string): Promise<boolean> {
    const response = await this.call({ cmd: 'ResumeGroup', queue: this.name, groupId });
    const data = (response.data ?? {}) as Raw;
    return Boolean(data.changed ?? response.changed ?? false);
  },

  async isGroupPaused(this: Ctx, groupId: string): Promise<boolean> {
    const response = await this.call({ cmd: 'IsGroupPaused', queue: this.name, groupId });
    const data = (response.data ?? {}) as Raw;
    return Boolean(data.paused ?? response.paused ?? false);
  },

  async setGroupConcurrency(this: Ctx, groupId: string, concurrency: number): Promise<void> {
    await this.call({ cmd: 'SetGroupConcurrency', queue: this.name, groupId, concurrency });
  },

  async removeGroupConcurrency(this: Ctx, groupId: string): Promise<boolean> {
    const response = await this.call({ cmd: 'RemoveGroupConcurrency', queue: this.name, groupId });
    const data = (response.data ?? {}) as Raw;
    return Boolean(data.removed ?? response.removed ?? false);
  },

  async getGroupConcurrency(this: Ctx, groupId: string): Promise<number | null> {
    const response = await this.call({ cmd: 'GetGroupConcurrency', queue: this.name, groupId });
    const data = (response.data ?? {}) as Raw;
    const value = data.concurrency ?? response.concurrency;
    return value === undefined || value === null ? null : Number(value);
  },

  async setGroupRateLimit(
    this: Ctx,
    groupId: string,
    max: number,
    duration: number
  ): Promise<void> {
    await this.call({ cmd: 'SetGroupRateLimit', queue: this.name, groupId, max, duration });
  },

  async removeGroupRateLimit(this: Ctx, groupId: string): Promise<boolean> {
    const response = await this.call({ cmd: 'RemoveGroupRateLimit', queue: this.name, groupId });
    const data = (response.data ?? {}) as Raw;
    return Boolean(data.removed ?? response.removed ?? false);
  },

  async getGroupRateLimit(this: Ctx, groupId: string): Promise<Raw | null> {
    const response = await this.call({ cmd: 'GetGroupRateLimit', queue: this.name, groupId });
    const data = (response.data ?? {}) as Raw;
    const value = data.limit ?? response.limit;
    return value === undefined || value === null ? null : (value as Raw);
  },

  async getGroupRateLimitTtl(this: Ctx, groupId: string, maxJobs?: number): Promise<number> {
    const response = await this.call(
      compact({ cmd: 'GetGroupRateLimitTtl', queue: this.name, groupId, maxJobs }) as {
        cmd: string;
      }
    );
    const data = (response.data ?? {}) as Raw;
    return Number(data.ttl ?? response.ttl ?? -2);
  },

  async rateLimitGroup(this: Ctx, groupId: string, duration: number): Promise<void> {
    await this.call({ cmd: 'RateLimitGroup', queue: this.name, groupId, duration });
  },

  async getGroupActiveCount(this: Ctx, groupId: string): Promise<number> {
    const response = await this.call({ cmd: 'GetGroupActiveCount', queue: this.name, groupId });
    const data = (response.data ?? {}) as Raw;
    return Number(data.count ?? response.count ?? 0);
  },

  async getGroupJobsCount(this: Ctx, groupId: string): Promise<number> {
    const response = await this.call({ cmd: 'GetGroupJobsCount', queue: this.name, groupId });
    const data = (response.data ?? {}) as Raw;
    return Number(data.count ?? response.count ?? 0);
  },

  async getGroupsJobsCount(this: Ctx, maxCount?: number): Promise<number> {
    const response = await this.call(
      compact({ cmd: 'GetGroupsJobsCount', queue: this.name, maxCount }) as { cmd: string }
    );
    const data = (response.data ?? {}) as Raw;
    return Number(data.count ?? response.count ?? 0);
  },
};

export type QueueGroupsApi = typeof groupMethods;
