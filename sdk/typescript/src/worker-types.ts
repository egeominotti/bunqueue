/** Worker option types, command builders and shared constants. */

import { hostname } from 'node:os';
import type { TlsOption } from './connection.js';
import { isUnrecoverableError } from './errors.js';
import { compact, compactDeep } from './frame.js';
import type { Job } from './job.js';
import { hasActiveKeepJobs, type KeepJobsPolicy } from './keep-jobs.js';
import type { Observability } from './observability.js';

export { isUnrecoverableError };

export type Processor<T = unknown, R = unknown> = (job: Job<T>) => R | Promise<R>;

/** BullMQ-compatible custom backoff strategy (`-1` cancels retry immediately). */
export type BackoffStrategy = (
  attemptsMade: number,
  type?: string,
  err?: Error,
  job?: Job
) => Promise<number> | number;

/** BullMQ-compatible advanced worker settings (`WorkerOptions.settings`). */
export interface AdvancedWorkerOptions {
  backoffStrategy?: BackoffStrategy;
}

/**
 * Typed Worker event map: listeners registered via `on`/`once`/`off` for these
 * names get typed job/result/error parameters in strict mode. Unknown event
 * names fall back to a generic `(...args: unknown[])` overload.
 */
export interface WorkerEventMap<T = unknown, R = unknown> {
  ready: () => void;
  active: (job: Job<T>) => void;
  completed: (job: Job<T>, result: R) => void;
  failed: (job: Job<T>, error: Error) => void;
  progress: (job: Job<T>, progress: number | object) => void;
  error: (error: Error) => void;
  drained: () => void;
  paused: () => void;
  resumed: () => void;
  closing: (msg: string) => void;
  cancelled: (info: { jobId: string; reason: string }) => void;
  lockRenewalFailed: (jobIds: string[]) => void;
  locksRenewed: (data: { count: number; jobIds: string[] }) => void;
  closed: () => void;
}

export interface AckBatchOptions {
  enabled?: boolean;
  maxSize?: number;
  maxDelayMs?: number;
}

export interface WorkerGroupOptions {
  concurrency?: number;
  limit?: { max: number; duration: number };
}

export interface WorkerOptions extends Observability {
  host?: string;
  port?: number;
  socketPath?: string;
  token?: string;
  tls?: TlsOption;
  connectTimeoutMs?: number;
  commandTimeoutMs?: number;
  maxInFlight?: number;
  maxWriteQueueBytes?: number;
  ackBatch?: AckBatchOptions;
  concurrency?: number;
  batchSize?: number;
  pollTimeoutMs?: number;
  lockTtlMs?: number;
  heartbeatIntervalS?: number;
  group?: WorkerGroupOptions;
  /** Only claim ready jobs whose `runAt <= now - minWaitMs` (ms, non-negative safe integer). */
  minWaitMs?: number;
  /** Only claim when ready non-expired queue depth is at least `minWaiting` (non-negative safe integer). */
  minWaiting?: number;
  /** Only claim jobs carrying every specified tag (`job.tags @> tags`, non-empty strings). */
  tags?: readonly string[];
  autorun?: boolean;
  /** Optional custom worker display name (trimmed, 1..256 chars, no NUL). */
  name?: string;
  /** Retention policy on completion: boolean, max count (0 = immediate), or `{ age?, count?, limit? }`. */
  removeOnComplete?: KeepJobsPolicy;
  /** Retention policy on final failure: boolean, max count (0 = immediate), or `{ age?, count?, limit? }`. */
  removeOnFail?: KeepJobsPolicy;
  /** BullMQ-compatible advanced worker settings (e.g. custom `backoffStrategy`). */
  settings?: AdvancedWorkerOptions;
}

export interface ActiveDelivery {
  readonly id: string;
  readonly token: string;
  cancelled: boolean;
  handledExternally: boolean;
  lockLost?: boolean;
  selfClosing?: boolean;
}

/** Normalize any thrown processor value into an Error instance (cross-realm safe). */
export function normalizeProcessorError(processorError: unknown): Error {
  if (processorError instanceof Error) return processorError;
  const isCrossRealmError =
    typeof processorError === 'object' &&
    processorError !== null &&
    Object.prototype.toString.call(processorError) === '[object Error]';
  if (isCrossRealmError) {
    return Object.assign(
      new Error(String((processorError as { message?: unknown }).message ?? '')),
      {
        name: String((processorError as { name?: unknown }).name ?? 'Error'),
        stack:
          typeof (processorError as { stack?: unknown }).stack === 'string'
            ? (processorError as { stack: string }).stack
            : undefined,
      }
    );
  }
  return new Error(String(processorError));
}

/** Build a FAIL command preserving leading stack lines, custom retryDelay, and unrecoverable intent. */
export function buildFailCommand(
  id: string,
  token: string,
  processorError: unknown,
  removeOnFail?: KeepJobsPolicy,
  retryDelay?: number,
  forceUnrecoverable?: boolean
): { error: Error; command: Record<string, unknown> & { cmd: string } } {
  const error = normalizeProcessorError(processorError);
  const stack = (error.stack ?? error.message).split('\n').slice(0, MAX_STACK_LINES);
  const unrecoverable = forceUnrecoverable === true || isUnrecoverableError(processorError);
  const resolvedRetryDelay =
    !unrecoverable &&
    typeof retryDelay === 'number' &&
    Number.isFinite(retryDelay) &&
    retryDelay >= 0
      ? retryDelay === 0
        ? 0
        : Math.round(retryDelay)
      : undefined;
  const command = compact({
    cmd: 'FAIL',
    id,
    token,
    error: error.message || error.name,
    stack,
    unrecoverable: unrecoverable ? true : undefined,
    removeOnFail: hasActiveKeepJobs(removeOnFail) ? removeOnFail : undefined,
    retryDelay: resolvedRetryDelay,
  }) as Record<string, unknown> & { cmd: string };
  return { error, command };
}

let cachedHostname: string | undefined;

/** Resolve a hostname from `provider`, falling back to `'unknown'` when denied or empty. */
export function resolveHostname(provider: () => string = hostname): string {
  try {
    return provider() || 'unknown';
  } catch {
    return 'unknown';
  }
}

/** Cached `os.hostname()` safe under Deno without `--allow-sys`. */
export function safeHostname(): string {
  if (cachedHostname === undefined) cachedHostname = resolveHostname();
  return cachedHostname;
}

/** Build a RegisterWorker command for a worker instance. */
export function buildRegisterCommand(info: {
  name: string;
  queue: string;
  concurrency: number;
  workerId: string;
}): Record<string, unknown> & { cmd: string } {
  return {
    cmd: 'RegisterWorker',
    name: info.name,
    queues: [info.queue],
    concurrency: info.concurrency,
    workerId: info.workerId,
    hostname: safeHostname(),
    pid: process.pid,
    startedAt: Date.now(),
  };
}

/** Build a PULLB command for a worker instance. */
export function buildPullCommand(
  info: {
    queue: string;
    pollTimeoutMs: number;
    workerId: string;
    name?: string;
    customName?: string;
    lockTtlMs: number;
    group?: WorkerGroupOptions;
    minWaitMs?: number;
    minWaiting?: number;
    tags?: readonly string[];
  },
  count: number
): Record<string, unknown> & { cmd: string } {
  const group = info.group ? compactDeep(info.group as Record<string, unknown>) : undefined;
  const workerName =
    info.customName && info.customName.length > 0
      ? info.customName
      : info.name && info.name !== info.workerId
        ? info.name
        : undefined;
  return compact({
    cmd: 'PULLB',
    queue: info.queue,
    count,
    timeout: info.pollTimeoutMs,
    owner: info.workerId,
    workerName,
    lockTtl: info.lockTtlMs,
    group: group && Object.keys(group).length > 0 ? group : undefined,
    minWaitMs: info.minWaitMs && info.minWaitMs > 0 ? info.minWaitMs : undefined,
    minWaiting: info.minWaiting && info.minWaiting > 0 ? info.minWaiting : undefined,
    tags: info.tags && info.tags.length > 0 ? [...info.tags] : undefined,
  }) as Record<string, unknown> & { cmd: string };
}

export const MAX_POLL_TIMEOUT_MS = 30_000;
export const EMPTY_PULL_DELAY_MS = 50;
export const LONG_POLL_REPOLL_MS = 10;
export const MAX_STACK_LINES = 20;
export const RECONNECT_BACKOFF_MS = [500, 1000, 2000, 5000];

/** Apply equal jitter (50%..100%) to a retry/reconnect delay in ms. */
export function jitteredBackoff(baseMs: number): number {
  return Math.max(1, Math.round(baseMs * (0.5 + Math.random() * 0.5)));
}

/** Jittered delay from the worker reconnect schedule for `attemptIdx`. */
export function reconnectDelayMs(attemptIdx: number): number {
  return jitteredBackoff(
    RECONNECT_BACKOFF_MS[Math.min(attemptIdx, RECONNECT_BACKOFF_MS.length - 1)]
  );
}

export const sleep = (ms: number) => new Promise<void>((resolve) => setTimeout(resolve, ms));
