/**
 * Bounded transient retry helpers for legacy Worker settlement commands
 * (ACK, ACKB, FAIL, and MoveToWait). Permanent broker rejections,
 * SerializationError, AuthError, and force-close / stop abort fail fast.
 */

import { randomBytes } from 'node:crypto';
import { hostname } from 'node:os';
import { Connection } from './connection.js';
import type { Command, Response } from './connection-types.js';
import { CommandError, CommandTimeoutError, ConnectionClosedError } from './errors.js';
import { terminalOutcomeWasApplied } from './terminal-outcome.js';
import { safeTimeout } from './timing.js';
import { jitteredBackoff, type WorkerOptions } from './worker-types.js';

export const DEFAULT_SETTLEMENT_MAX_RETRIES = 5;
export const DEFAULT_SETTLEMENT_BASE_DELAY_MS = 50;
export const DEFAULT_SETTLEMENT_MAX_DELAY_MS = 500;

const TRANSIENT_COMMAND_PATTERNS = [
  'PostgreSQL operation queue is saturated',
  'PostgreSQL queue manager is shutting down',
  'Internal server error',
  'Storage unavailable',
  'Rate limit exceeded',
  'Write lock acquisition timed out',
] as const;

export interface SettlementRetryOptions {
  readonly maxRetries?: number;
  readonly baseDelayMs?: number;
  readonly maxDelayMs?: number;
  readonly isAborted?: () => boolean;
  readonly signal?: AbortSignal;
}

/** Classify whether a settlement error is transient and safe to retry. */
export function isTransientSettlementError(err: unknown): boolean {
  if (err instanceof ConnectionClosedError) {
    return err.message !== 'connection closed by client';
  }
  if (err instanceof CommandTimeoutError) return true;
  if (err instanceof CommandError) {
    const msg = err.message;
    for (let i = 0; i < TRANSIENT_COMMAND_PATTERNS.length; i++) {
      if (msg.includes(TRANSIENT_COMMAND_PATTERNS[i])) return true;
    }
  }
  return false;
}

function sleepAbortable(ms: number, signal?: AbortSignal): Promise<void> {
  if (signal?.aborted || ms <= 0) return Promise.resolve();
  return new Promise<void>((resolve) => {
    const onAbort = () => {
      timer.clear();
      resolve();
    };
    const timer = safeTimeout(() => {
      signal?.removeEventListener('abort', onAbort);
      resolve();
    }, ms).unref();
    signal?.addEventListener('abort', onAbort, { once: true });
  });
}

/** Send a command with bounded capped exponential retry on transient failures. */
export async function callWithTransientRetry<R = Response>(
  connection: { call: <T = Response>(command: Command) => Promise<T>; isClosed?: boolean },
  command: Command,
  opts: SettlementRetryOptions = {}
): Promise<R> {
  const maxRetries = opts.maxRetries ?? DEFAULT_SETTLEMENT_MAX_RETRIES;
  const baseDelayMs = opts.baseDelayMs ?? DEFAULT_SETTLEMENT_BASE_DELAY_MS;
  const maxDelayMs = opts.maxDelayMs ?? DEFAULT_SETTLEMENT_MAX_DELAY_MS;
  const isAborted = () =>
    opts.isAborted?.() === true || opts.signal?.aborted === true || connection.isClosed === true;
  let lastError: unknown;
  for (let attempt = 0; attempt <= maxRetries; attempt++) {
    try {
      return await connection.call<R>(command);
    } catch (err) {
      lastError = err;
      if (attempt >= maxRetries || isAborted() || !isTransientSettlementError(err)) {
        throw err;
      }
      const delayMs = jitteredBackoff(Math.min(baseDelayMs * 2 ** attempt, maxDelayMs));
      await sleepAbortable(delayMs, opts.signal);
      if (isAborted()) throw lastError;
    }
  }
  throw lastError;
}

/** Dispatch a worker command (optionally retrying transient errors) and route failures to onError. */
export async function dispatchWorkerCall(
  connection: { call: <T = Response>(command: Command) => Promise<T>; isClosed?: boolean },
  command: Command,
  outcome: (response: Response) => boolean,
  opts: {
    readonly retry: boolean;
    readonly isAborted: () => boolean;
    readonly signal: AbortSignal;
    readonly onError: (err: unknown) => void;
  }
): Promise<boolean> {
  try {
    const response = opts.retry
      ? await callWithTransientRetry(connection, command, {
          isAborted: opts.isAborted,
          signal: opts.signal,
        })
      : await connection.call(command);
    return outcome(response);
  } catch (err) {
    opts.onError(err);
    return false;
  }
}

/** Generate a unique per-instance worker identifier. */
export function createWorkerId(): string {
  return `ts-${hostname()}-${process.pid}-${randomBytes(4).toString('hex')}`;
}

/** Construct a Worker's dedicated TCP Connection from WorkerOptions. */
export function createWorkerConnection(opts: WorkerOptions): Connection {
  return new Connection({
    host: opts.host,
    port: opts.port,
    socketPath: opts.socketPath,
    token: opts.token,
    tls: opts.tls,
    connectTimeoutMs: opts.connectTimeoutMs,
    commandTimeoutMs: opts.commandTimeoutMs,
    maxInFlight: opts.maxInFlight,
    maxWriteQueueBytes: opts.maxWriteQueueBytes,
    logger: opts.logger,
    onTelemetry: opts.onTelemetry,
  });
}

export { terminalOutcomeWasApplied };
