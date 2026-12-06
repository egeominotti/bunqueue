/**
 * Queue control surface: pause/drain/clean, promotion, retry, per-job
 * mutations, deduplication/DLQ controls and limits. Merged onto Queue.prototype.
 */

import { compact } from './frame.js';
import type { Queue } from './queue.js';
import type { CountResponse, PausedResponse } from './responses.js';
import type { JobStateName } from './types.js';
import { isUnrecoverableError, MAX_STACK_LINES } from './worker-types.js';

type Ctx = Queue<unknown>;
type Raw = Record<string, unknown>;

export interface ExtendLockEntry {
  id: string;
  token: string;
  duration: number;
}

export const controlMethods = {
  async pause(this: Ctx): Promise<void> {
    await this.call({ cmd: 'Pause', queue: this.name });
  },

  async resume(this: Ctx): Promise<void> {
    await this.call({ cmd: 'Resume', queue: this.name });
  },

  async isPaused(this: Ctx): Promise<boolean> {
    return (await this.call<PausedResponse>({ cmd: 'IsPaused', queue: this.name })).paused === true;
  },

  /** Remove all waiting/delayed jobs; returns how many were dropped. */
  async drain(this: Ctx): Promise<number> {
    const response = await this.call<{ count?: number }>({ cmd: 'Drain', queue: this.name });
    return response.count ?? 0;
  },

  async obliterate(this: Ctx): Promise<void> {
    await this.call({ cmd: 'Obliterate', queue: this.name });
  },

  /** Remove old jobs; returns how many were removed. */
  async clean(this: Ctx, graceMs: number, limit?: number, state?: JobStateName): Promise<number> {
    const response = await this.call<CountResponse>(
      compact({ cmd: 'Clean', queue: this.name, grace: graceMs, limit, state }) as { cmd: string }
    );
    return response.count ?? 0;
  },

  async remove(this: Ctx, id: string): Promise<void> {
    await this.call({ cmd: 'Cancel', id });
  },

  async discard(this: Ctx, id: string, token?: string): Promise<void> {
    await this.call(compact({ cmd: 'Discard', id, token }) as { cmd: string });
  },

  async promoteJob(this: Ctx, id: string): Promise<void> {
    await this.call({ cmd: 'Promote', id });
  },

  /** Promote delayed jobs to waiting; returns how many were promoted. */
  async promoteJobs(this: Ctx, opts: { count?: number } = {}): Promise<number> {
    const response = await this.call<CountResponse>(
      compact({ cmd: 'PromoteJobs', queue: this.name, count: opts.count }) as { cmd: string }
    );
    return response.count ?? 0;
  },

  /** BullMQ contract: failed → waiting. */
  async retryJob(this: Ctx, id: string): Promise<void> {
    await this.call({ cmd: 'MoveToWait', id });
  },

  async retryJobs(
    this: Ctx,
    opts: { state?: 'failed' | 'completed'; count?: number } = {}
  ): Promise<void> {
    if (opts.state === 'completed') {
      await this.call(
        compact({ cmd: 'RetryCompleted', queue: this.name, count: opts.count }) as { cmd: string }
      );
      return;
    }
    await this.call(
      compact({ cmd: 'RetryDlq', queue: this.name, count: opts.count }) as { cmd: string }
    );
  },

  async retryCompleted(this: Ctx, id?: string): Promise<number> {
    const response = await this.call<CountResponse>(
      compact({ cmd: 'RetryCompleted', queue: this.name, id }) as { cmd: string }
    );
    return Number(response.count ?? 0);
  },

  // ----------------------------------------------------------- job mutations

  async updateJobProgress(
    this: Ctx,
    id: string,
    progress: number | object,
    message?: string
  ): Promise<void> {
    await this.call(compact({ cmd: 'Progress', id, progress, message }) as { cmd: string });
  },

  async updateJobData(this: Ctx, id: string, data: unknown): Promise<void> {
    await this.call({ cmd: 'Update', id, data });
  },

  async changeJobPriority(
    this: Ctx,
    id: string,
    opts: { priority: number; lifo?: boolean }
  ): Promise<void> {
    await this.call(
      compact({ cmd: 'ChangePriority', id, priority: opts.priority, lifo: opts.lifo }) as {
        cmd: string;
      }
    );
  },

  async changeJobDelay(this: Ctx, id: string, delayMs: number, token?: string): Promise<void> {
    await this.call(compact({ cmd: 'ChangeDelay', id, delay: delayMs, token }) as { cmd: string });
  },

  async moveJobToWait(this: Ctx, id: string, token?: string): Promise<void> {
    await this.call(compact({ cmd: 'MoveToWait', id, token }) as { cmd: string });
  },

  async moveJobToDelayed(this: Ctx, id: string, delayMs: number, token?: string): Promise<void> {
    await this.call(
      compact({ cmd: 'MoveToDelayed', id, delay: delayMs, token }) as { cmd: string }
    );
  },

  async moveJobToWaitingChildren(this: Ctx, id: string, token?: string): Promise<void> {
    await this.call(compact({ cmd: 'MoveToWaitingChildren', id, token }) as { cmd: string });
  },

  async extendJobLock(this: Ctx, id: string, token: string, durationMs: number): Promise<void> {
    await this.call({ cmd: 'ExtendLock', id, token, duration: durationMs });
  },

  async extendJobLocks(this: Ctx, entries: ExtendLockEntry[]): Promise<number> {
    if (entries.length === 0) return 0;
    const response = await this.call<CountResponse>({
      cmd: 'ExtendLocks',
      ids: entries.map((e) => e.id),
      tokens: entries.map((e) => e.token),
      durations: entries.map((e) => e.duration),
    });
    return Number(response.count ?? 0);
  },

  async moveJobToCompleted(
    this: Ctx,
    id: string,
    returnValue: unknown,
    token?: string
  ): Promise<void> {
    await this.call(compact({ cmd: 'ACK', id, result: returnValue, token }) as { cmd: string });
  },

  async moveJobToFailed(
    this: Ctx,
    id: string,
    error: Error | string,
    token?: string
  ): Promise<void> {
    const err = typeof error === 'string' ? undefined : error;
    const message = err ? err.message || err.name : (error as string);
    const stack = err
      ? (err.stack ?? err.message).split('\n').slice(0, MAX_STACK_LINES)
      : undefined;
    await this.call(
      compact({
        cmd: 'FAIL',
        id,
        error: message,
        stack,
        unrecoverable: isUnrecoverableError(err) ? true : undefined,
        token,
      }) as { cmd: string }
    );
  },

  // ------------------------------------------------ v2.9.24 queue controls

  async removeDeduplicationKey(this: Ctx, dedupId: string): Promise<number> {
    const response = await this.call({
      cmd: 'RemoveDeduplicationKey',
      queue: this.name,
      deduplicationId: dedupId,
    });
    const data = (response.data ?? {}) as Raw;
    return Number(data.count ?? response.count ?? 0);
  },

  async removeJobDeduplicationKey(this: Ctx, id: string): Promise<boolean> {
    const response = await this.call({ cmd: 'RemoveJobDeduplicationKey', id });
    const data = (response.data ?? {}) as Raw;
    return Boolean(data.removed ?? response.removed ?? false);
  },

  async removeDlqJob(this: Ctx, id: string): Promise<boolean> {
    const response = await this.call({ cmd: 'RemoveDlqJob', queue: this.name, jobId: id });
    const data = (response.data ?? {}) as Raw;
    return Boolean(data.removed ?? response.removed ?? false);
  },

  async getDlqStats(this: Ctx): Promise<Raw> {
    const response = await this.call({ cmd: 'GetDlqStats', queue: this.name });
    const data = (response.data ?? {}) as Raw;
    return (data.stats ?? response.stats ?? data) as Raw;
  },

  async getQueueLimits(this: Ctx, maxJobs?: number): Promise<Raw> {
    const response = await this.call(
      compact({ cmd: 'GetQueueLimits', queue: this.name, maxJobs }) as { cmd: string }
    );
    const data = (response.data ?? {}) as Raw;
    return (data.limits ?? response.limits ?? data) as Raw;
  },

  async trimEvents(this: Ctx, maxLength: number): Promise<number> {
    const response = await this.call({ cmd: 'TrimEvents', queue: this.name, maxLength });
    const data = (response.data ?? {}) as Raw;
    return Number(data.removed ?? response.removed ?? 0);
  },
};

export type QueueControlApi = typeof controlMethods;
