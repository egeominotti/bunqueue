/**
 * Job wrapper: read view over the server job record + per-job operations.
 * Mirrors the official TS client's Job surface (TCP mode).
 */

import type { ConnectionLike, Response } from './connection-types.js';
import { CommandError } from './errors.js';
import { compact } from './frame.js';
import {
  type JobRaw,
  readJobData,
  readJobName,
  readJobOpts,
  readJobWeight,
  readOptionalNumber,
  readOptionalString,
} from './job-helpers.js';
import {
  type JobStreamReceipt,
  sendJobStreamChunk,
  type StreamChunkOptions,
} from './job-stream.js';
import type { JobOptions } from './types.js';

export type { JobRaw } from './job-helpers.js';

export type ProgressHook = (job: Job, progress: number | object) => void;
export type ExternalTransitionHook = () => void;

export class Job<T = unknown> {
  readonly raw: JobRaw;
  readonly token: string | undefined;
  private readonly conn: ConnectionLike | undefined;
  private readonly onProgress: ProgressHook | undefined;
  private readonly onExternalTransition: ExternalTransitionHook | undefined;

  constructor(
    raw: JobRaw,
    connection?: ConnectionLike,
    token?: string,
    onProgress?: ProgressHook,
    onExternalTransition?: ExternalTransitionHook
  ) {
    this.raw = raw;
    this.conn = connection;
    this.token = token;
    this.onProgress = onProgress;
    this.onExternalTransition = onExternalTransition;
  }

  // ------------------------------------------------------------- properties

  get id(): string {
    return String(this.raw.id);
  }
  get queue(): string {
    return String(this.raw.queue);
  }
  get data(): T {
    return readJobData<T>(this.raw);
  }
  /** Job name, with compatibility for pre-name-field data envelopes. */
  get name(): string | undefined {
    return readJobName(this.raw);
  }
  get priority(): number {
    return Number(this.raw.priority ?? 0);
  }
  get attempts(): number {
    return Number(this.raw.attempts ?? 0);
  }
  get maxAttempts(): number {
    return Number(this.raw.maxAttempts ?? 0);
  }
  get createdAt(): number | undefined {
    return this.raw.createdAt === undefined ? undefined : Number(this.raw.createdAt);
  }
  /** Creation time in epoch ms (BullMQ-parity alias of createdAt). */
  get timestamp(): number {
    return this.createdAt ?? Date.now();
  }
  get startedAt(): number | null {
    return readOptionalNumber(this.raw.startedAt);
  }
  get completedAt(): number | null {
    return readOptionalNumber(this.raw.completedAt);
  }
  get customId(): string | null {
    return readOptionalString(this.raw.customId);
  }
  get tags(): string[] {
    return Array.isArray(this.raw.tags) ? this.raw.tags.map(String) : [];
  }
  get groupId(): string | null {
    return readOptionalString(this.raw.groupId);
  }
  get parentId(): string | null {
    return readOptionalString(this.raw.parentId);
  }
  get childrenIds(): string[] {
    return Array.isArray(this.raw.childrenIds) ? this.raw.childrenIds.map(String) : [];
  }
  get dependsOn(): string[] {
    return Array.isArray(this.raw.dependsOn) ? this.raw.dependsOn.map(String) : [];
  }
  get progress(): number {
    return Number(this.raw.progress ?? 0);
  }
  get stacktrace(): string[] | null {
    return Array.isArray(this.raw.stacktrace) ? this.raw.stacktrace.map(String) : null;
  }
  get state(): string | undefined {
    return this.raw.state === undefined ? undefined : String(this.raw.state);
  }
  /** Name of the worker that claimed/processed this job, when available. */
  get processedBy(): string | undefined {
    return typeof this.raw.processedBy === 'string' && this.raw.processedBy.length > 0
      ? this.raw.processedBy
      : undefined;
  }
  /** Per-job rate-limit cost/weight when > 1; undefined for default weight 1. */
  get weight(): number | undefined {
    return readJobWeight(this.raw);
  }
  /** Effective job options reflected from the job record (includes `weight` when > 1). */
  get opts(): JobOptions {
    return readJobOpts(this.raw);
  }

  // ------------------------------------------------------------- operations

  private call(command: Record<string, unknown> & { cmd: string }): Promise<Response> {
    if (!this.conn) return Promise.reject(new Error('Job is not bound to a connection'));
    return this.conn.call(command);
  }

  /** Report processing progress (0-100 or object) and refresh local raw.progress. */
  async updateProgress(progress: number | object, message?: string): Promise<void> {
    await this.call(
      compact({ cmd: 'Progress', id: this.id, progress, message }) as { cmd: string }
    );
    this.raw.progress = typeof progress === 'number' ? progress : 0;
    this.onProgress?.(this, progress);
  }

  /** Append a log row to the job. */
  async log(message: string, level?: 'info' | 'warn' | 'error'): Promise<void> {
    await this.call(compact({ cmd: 'AddLog', id: this.id, message, level }) as { cmd: string });
  }

  /** Emit an incremental stream chunk for this job (validates before I/O). */
  stream(data: unknown, opts?: StreamChunkOptions): Promise<JobStreamReceipt> {
    return sendJobStreamChunk((cmd) => this.call(cmd), this.id, data, opts, this.token);
  }

  /** Renew this job's lock (stall detection), optionally specifying duration/token. */
  async heartbeat(opts?: { duration?: number; token?: string }): Promise<void> {
    const token = opts?.token ?? this.token;
    await this.call(
      compact({ cmd: 'JobHeartbeat', id: this.id, token, duration: opts?.duration }) as {
        cmd: string;
      }
    );
  }

  async extendLock(durationMs: number, token?: string): Promise<void> {
    const resolvedToken = token ?? this.token;
    if (!resolvedToken) {
      throw new CommandError('Lock token is required to extend lock');
    }
    await this.call({ cmd: 'ExtendLock', id: this.id, token: resolvedToken, duration: durationMs });
  }

  async getState(): Promise<string> {
    const response = await this.call({ cmd: 'GetState', id: this.id });
    return String(response.state);
  }

  async getChildrenValues<R = unknown>(): Promise<Record<string, R>> {
    const response = await this.call({ cmd: 'GetChildrenValues', id: this.id });
    const data = (response.data ?? {}) as Record<string, unknown>;
    return (data.values ?? response.values ?? {}) as Record<string, R>;
  }

  async remove(): Promise<void> {
    await this.call({ cmd: 'Cancel', id: this.id });
  }

  async discard(): Promise<void> {
    await this.call(compact({ cmd: 'Discard', id: this.id, token: this.token }) as { cmd: string });
    this.onExternalTransition?.();
  }

  async promote(): Promise<void> {
    await this.call({ cmd: 'Promote', id: this.id });
  }

  /** Move the job back to waiting, forwarding a Worker-owned lease when present. */
  async retry(): Promise<void> {
    await this.call(
      compact({ cmd: 'MoveToWait', id: this.id, token: this.token }) as { cmd: string }
    );
    this.onExternalTransition?.();
  }

  async updateData(data: unknown): Promise<void> {
    await this.call({ cmd: 'Update', id: this.id, data });
    this.raw.data = data;
  }

  async changePriority(opts: { priority: number; lifo?: boolean }): Promise<void> {
    await this.call(
      compact({ cmd: 'ChangePriority', id: this.id, priority: opts.priority, lifo: opts.lifo }) as {
        cmd: string;
      }
    );
  }

  async changeDelay(delayMs: number): Promise<void> {
    await this.call(
      compact({ cmd: 'ChangeDelay', id: this.id, delay: delayMs, token: this.token }) as {
        cmd: string;
      }
    );
    this.onExternalTransition?.();
  }

  async moveToDelayed(delayMs: number): Promise<void> {
    await this.call(
      compact({ cmd: 'MoveToDelayed', id: this.id, delay: delayMs, token: this.token }) as {
        cmd: string;
      }
    );
    this.onExternalTransition?.();
  }

  async moveToWaitingChildren(token?: string): Promise<void> {
    const resolvedToken = token ?? this.token;
    await this.call(
      compact({ cmd: 'MoveToWaitingChildren', id: this.id, token: resolvedToken }) as {
        cmd: string;
      }
    );
    this.onExternalTransition?.();
  }
}
