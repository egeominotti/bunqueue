/** Outbound socket drain synchronization and reconnect backoff helpers. */

import type { Socket } from 'node:net';
import type { Pending, Response } from './connection-types.js';
import { CommandTimeoutError, ConnectionClosedError } from './errors.js';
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
