/** Outbound socket drain synchronization and reconnect backoff helpers. */

import type { EventEmitter } from 'node:events';
import type { Socket } from 'node:net';
import type { Backpressure } from './backpressure.js';
import type { Pending, Response } from './connection-types.js';
import { CommandTimeoutError, ConnectionClosedError } from './errors.js';
import { decodeFrame } from './frame.js';
import { dispatchUnsolicitedFrame } from './job-stream-sub.js';
import { safeTimeout } from './timing.js';

interface DrainWaiter {
  promise: Promise<void>;
  waiters: number;
  cleanup: () => void;
}

/** Shares one `'drain'` listener per socket across concurrent backpressured writers. */
export class DrainController {
  private waiter: DrainWaiter | null = null;

  /** Wake all waiting writers (called on socket `'drain'`, write completion, or teardown). */
  notify(): void {
    this.clear();
  }

  clear(): void {
    if (!this.waiter) return;
    const active = this.waiter;
    this.waiter = null;
    active.cleanup();
  }

  wait(socket: Socket, timeoutMs: number, cmd: string): Promise<void> {
    if (!this.waiter) {
      let wake!: () => void;
      const onDrain = () => {
        this.waiter = null;
        wake();
      };
      const promise = new Promise<void>((r) => {
        wake = r;
      });
      socket.once('drain', onDrain);
      this.waiter = {
        promise,
        waiters: 0,
        cleanup: () => {
          socket.off('drain', onDrain);
          wake();
        },
      };
    }
    const entry = this.waiter;
    entry.waiters += 1;
    const release = () => {
      entry.waiters -= 1;
      if (entry.waiters <= 0 && this.waiter === entry) {
        this.waiter = null;
        entry.cleanup();
      }
    };
    if (!Number.isFinite(timeoutMs)) {
      return entry.promise.finally(release);
    }
    return new Promise<void>((resolve, reject) => {
      let done = false;
      const timer = safeTimeout(() => {
        if (!done) {
          done = true;
          release();
          reject(new CommandTimeoutError(`no response for ${cmd} within timeout`));
        }
      }, timeoutMs);
      entry.promise.then(() => {
        if (!done) {
          done = true;
          timer.clear();
          release();
          resolve();
        }
      });
    });
  }
}

/** Normalize socket.writableLength to a finite non-negative byte count. */
export function queuedWriteBytes(socket: Socket): number {
  const len = socket.writableLength;
  return typeof len === 'number' && Number.isFinite(len) && len > 0 ? len : 0;
}

export interface WriteQueueWaitContext {
  readonly drain: DrainController;
  readonly getSocket: () => Socket | null;
  readonly isActive: () => boolean;
  readonly getPendingWrites: () => number;
  readonly maxWriteQueueBytes: number;
  readonly remainingMs: () => number;
  readonly onTimeout: () => void;
}

/** Await write-queue headroom before writing `frameBytes`, throwing typed timeout/closed errors. */
export async function awaitWriteQueueRoom(
  initialSocket: Socket,
  frameBytes: number,
  cmd: string,
  ctx: WriteQueueWaitContext
): Promise<Socket> {
  let socket = initialSocket;
  for (
    let queued = queuedWriteBytes(socket);
    queued + frameBytes > ctx.maxWriteQueueBytes;
    queued = queuedWriteBytes(socket)
  ) {
    if (!socket.writableNeedDrain && ctx.getPendingWrites() === 0) {
      throw new ConnectionClosedError(
        `outbound write queue ${queued} + ${frameBytes} exceeds maxWriteQueueBytes ${ctx.maxWriteQueueBytes}`
      );
    }
    const rem = ctx.remainingMs();
    if (rem <= 0) {
      ctx.onTimeout();
      throw new CommandTimeoutError(`no response for ${cmd} within timeout`);
    }
    try {
      await ctx.drain.wait(socket, rem, cmd);
    } catch (err) {
      if (err instanceof CommandTimeoutError) ctx.onTimeout();
      throw err;
    }
    const next = ctx.getSocket();
    if (!ctx.isActive() || !next) throw new ConnectionClosedError('connection lost');
    socket = next;
  }
  return socket;
}

/** Bounded exponential backoff with jitter for reconnect retries. */
export function computeReconnectBackoff(failedAttempts: number): number {
  const base = Math.min(500 * 2 ** (failedAttempts - 1), 5000);
  return Math.max(1, Math.round(base * (0.5 + Math.random() * 0.5)));
}

/** Validate a decoded frame as a reqId-bearing response object. */
export function parseCorrelatedResponse(msg: unknown): { key: string; response: Response } | null {
  if (typeof msg !== 'object' || msg === null || Array.isArray(msg)) return null;
  const response = msg as Response;
  const rawId = response.reqId;
  if (typeof rawId !== 'string' && typeof rawId !== 'number') return null;
  return { key: typeof rawId === 'string' ? rawId : String(rawId), response };
}

/** Allocate the next unused 31-bit reqId not currently present in `pending`. */
export function allocateReqId(
  pending: ReadonlyMap<string, Pending>,
  currentCounter: number
): { id: string; nextCounter: number } {
  let counter = currentCounter;
  for (let i = 0; i <= pending.size; i++) {
    counter = (counter + 1) & 0x7fffffff || 1;
    const id = String(counter);
    if (!pending.has(id)) return { id, nextCounter: counter };
  }
  throw new ConnectionClosedError('request id space exhausted');
}

/** Reject and clear timers for every entry in a detached pending-command map. */
export function rejectAllPending(pending: Iterable<Pending>, message: string): void {
  for (const entry of pending) {
    entry.timer.clear();
    entry.reject(new ConnectionClosedError(message));
  }
}

/** Decode one inbound frame and route it to its pending request or stream listeners. */
export function dispatchIncomingFrame(
  emitter: EventEmitter,
  payload: Buffer,
  pending: Map<string, Pending>,
  backpressure: Backpressure
): void {
  const decoded = decodeFrame(payload);
  const correlated = parseCorrelatedResponse(decoded);
  if (!correlated) {
    dispatchUnsolicitedFrame(emitter, decoded);
    return;
  }
  const entry = pending.get(correlated.key);
  if (entry && pending.delete(correlated.key)) {
    if (entry.counted) backpressure.release(entry.bpEpoch);
    entry.resolve(correlated.response);
  }
}
