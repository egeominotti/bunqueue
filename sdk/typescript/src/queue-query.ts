/**
 * Queue query surface: job lookup, state, results, progress, children, waiting.
 * Counts and logs live in queue-counts.ts. Methods are merged onto Queue.prototype
 * by queue.ts.
 */

import { CommandError, CommandTimeoutError } from './errors.js';
import { compact } from './frame.js';
import { Job } from './job.js';
import {
  type GetJobStreamOptions,
  getJobStream,
  type JobStreamEvent,
  type JobStreamResult,
  type StreamJobOptions,
} from './job-stream.js';
import { streamJob } from './job-stream-sub.js';
import type { Queue } from './queue.js';
import type {
  DataResponse,
  JobResponse,
  JobsResponse,
  ProgressResponse,
  ResultResponse,
  StateResponse,
  WaitJobResponse,
} from './responses.js';
import { waitJobTtl } from './sdk-clamps.js';

type Ctx = Queue<unknown>;
type Raw = Record<string, unknown>;

function unwrapValues<R>(response: { data?: unknown; values?: unknown }): Record<string, R> {
  const data = (response.data ?? {}) as Raw;
  return (data.values ?? response.values ?? data ?? {}) as Record<string, R>;
}

export const queryMethods = {
  async getJob<T = unknown>(this: Ctx, id: string): Promise<Job<T> | null> {
    try {
      const response = await this.call<JobResponse>({ cmd: 'GetJob', id });
      return response.job ? new Job<T>(response.job, this.connection) : null;
    } catch (err) {
      if (err instanceof CommandError && /not found/i.test(err.message)) return null;
      throw err;
    }
  },

  async getJobByCustomId<T = unknown>(this: Ctx, customId: string): Promise<Job<T> | null> {
    try {
      const response = await this.call<JobResponse>({ cmd: 'GetJobByCustomId', customId });
      return response.job ? new Job<T>(response.job, this.connection) : null;
    } catch (err) {
      if (err instanceof CommandError && /not found/i.test(err.message)) return null;
      throw err;
    }
  },

  /** BullMQ v5: resolve the job id registered under a deduplication id. */
  async getDeduplicationJobId(this: Ctx, deduplicationId: string): Promise<string | null> {
    const response = await this.call<DataResponse<{ jobId?: string | null }>>({
      cmd: 'GetDeduplicationJobId',
      queue: this.name,
      deduplicationId,
    });
    const dedupJobId =
      response.data?.jobId ?? (response.jobId as string | null | undefined) ?? null;
    if (dedupJobId !== null) return String(dedupJobId);
    // Preserve customId fallback for callers that registered via jobId.
    const job = await this.getJobByCustomId(deduplicationId);
    return job && job.queue === this.name ? job.id : null;
  },

  async getJobs<T = unknown>(
    this: Ctx,
    opts: { state?: string | string[]; start?: number; end?: number; asc?: boolean } = {}
  ): Promise<Job<T>[]> {
    const start = Math.max(0, opts.start ?? 0);
    const limit = opts.end === undefined || opts.end < 0 ? 1000 : Math.max(0, opts.end - start);
    const response = await this.call<JobsResponse>(
      compact({
        cmd: 'GetJobs',
        queue: this.name,
        state: opts.state,
        offset: start,
        limit,
        asc: opts.asc,
      }) as { cmd: string }
    );
    return (response.jobs ?? []).map((raw) => new Job<T>(raw, this.connection));
  },

  getWaiting<T = unknown>(this: Ctx, start?: number, end?: number): Promise<Job<T>[]> {
    return this.getJobs({ state: 'waiting', start, end });
  },

  getDelayed<T = unknown>(this: Ctx, start?: number, end?: number): Promise<Job<T>[]> {
    return this.getJobs({ state: 'delayed', start, end });
  },

  getActive<T = unknown>(this: Ctx, start?: number, end?: number): Promise<Job<T>[]> {
    return this.getJobs({ state: 'active', start, end });
  },

  getCompleted<T = unknown>(this: Ctx, start?: number, end?: number): Promise<Job<T>[]> {
    return this.getJobs({ state: 'completed', start, end });
  },

  getFailed<T = unknown>(this: Ctx, start?: number, end?: number): Promise<Job<T>[]> {
    return this.getJobs({ state: 'failed', start, end });
  },

  getPrioritized<T = unknown>(this: Ctx, start?: number, end?: number): Promise<Job<T>[]> {
    return this.getJobs({ state: 'prioritized', start, end });
  },

  getWaitingChildren<T = unknown>(this: Ctx, start?: number, end?: number): Promise<Job<T>[]> {
    return this.getJobs({ state: 'waiting-children', start, end });
  },

  async getJobState(this: Ctx, id: string): Promise<string> {
    return (await this.call<StateResponse>({ cmd: 'GetState', id })).state;
  },

  async getResult<R = unknown>(this: Ctx, id: string): Promise<R> {
    return (await this.call<ResultResponse<R>>({ cmd: 'GetResult', id })).result;
  },

  async getChildrenValues<R = unknown>(this: Ctx, id: string): Promise<Record<string, R>> {
    return unwrapValues<R>(await this.call<DataResponse>({ cmd: 'GetChildrenValues', id }));
  },

  async getFailedChildrenValues(this: Ctx, id: string): Promise<Record<string, string>> {
    return unwrapValues<string>(
      await this.call<DataResponse>({ cmd: 'GetFailedChildrenValues', id })
    );
  },

  async getIgnoredChildrenFailures(this: Ctx, id: string): Promise<Record<string, string>> {
    return unwrapValues<string>(
      await this.call<DataResponse>({ cmd: 'GetIgnoredChildrenFailures', id })
    );
  },

  /** Detach a child job from its parent's dependency list. */
  async removeChildDependency(this: Ctx, id: string): Promise<boolean> {
    const response = await this.call({ cmd: 'RemoveChildDependency', id });
    const data = (response.data ?? {}) as Raw;
    return Boolean(data.removed ?? response.removed ?? false);
  },

  /** Remove all still-unprocessed children of a parent job. */
  async removeUnprocessedChildren(this: Ctx, id: string): Promise<void> {
    await this.call({ cmd: 'RemoveUnprocessedChildren', id });
  },

  /**
   * Block until the job completes; returns its result.
   * On non-completion we probe the state: `completed` fetches the result,
   * `failed` or `unknown` throws CommandError, anything else throws CommandTimeoutError.
   */
  async waitForJob<R = unknown>(this: Ctx, id: string, ttlMs?: number): Promise<R> {
    const ttl = waitJobTtl(ttlMs);
    const response = await this.call<WaitJobResponse<R>>(
      { cmd: 'WaitJob', id, timeout: ttl },
      ttl + 5000
    );
    if (response.completed !== true) {
      let state: string;
      try {
        state = await this.getJobState(id);
      } catch (err) {
        if (err instanceof CommandError && /not found/i.test(err.message)) {
          state = 'unknown';
        } else {
          throw err;
        }
      }
      if (state === 'completed') return this.getResult<R>(id);
      if (state === 'failed') throw new CommandError(`job ${id} failed before completion`);
      if (state === 'unknown') {
        try {
          const probe = await this.call<WaitJobResponse<R>>({ cmd: 'WaitJob', id, timeout: 0 });
          if (probe.completed === true) return probe.result as R;
        } catch (err) {
          if (!(err instanceof CommandError && /not found/i.test(err.message))) throw err;
        }
        throw new CommandError(`job ${id} does not exist`);
      }
      throw new CommandTimeoutError(`waitUntilFinished timed out after ${ttl}ms`);
    }
    return response.result as R;
  },

  /** BullMQ v5 alias for waitForJob (queueEvents param unused over TCP). */
  waitJobUntilFinished<R = unknown>(
    this: Ctx,
    id: string,
    _queueEvents?: unknown,
    ttlMs?: number
  ): Promise<R> {
    return this.waitForJob<R>(id, ttlMs);
  },

  async getProgress(this: Ctx, id: string): Promise<{ progress: number; message: string | null }> {
    const response = await this.call<ProgressResponse>({ cmd: 'GetProgress', id });
    return { progress: response.progress ?? 0, message: response.message ?? null };
  },

  getJobStream(this: Ctx, jobId: string, opts?: GetJobStreamOptions): Promise<JobStreamResult> {
    return getJobStream((cmd) => this.call(cmd), jobId, opts);
  },

  streamJob(this: Ctx, jobId: string, opts?: StreamJobOptions): AsyncIterable<JobStreamEvent> {
    return streamJob(this.connection, jobId, opts);
  },
};

export type QueueQueryApi = typeof queryMethods;
