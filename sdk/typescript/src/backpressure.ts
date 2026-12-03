/**
 * Backpressure gate: strict counting semaphore with O(1) head-index FIFO queue
 * that bounds the number of in-flight commands on a connection.
 *
 * When active slots reach `max`, callers park in FIFO order until a slot frees
 * (a pending command settles) or the caller's deadline expires. `release()` hands
 * the freed slot directly to the next non-cancelled waiter so new arrivals cannot
 * barge ahead and bypass `max` or starve parked callers. `max <= 0` or `Infinity`
 * disables the gate (unbounded, the default).
 */

import { CommandTimeoutError, ConnectionClosedError } from './errors.js';
import { safeTimeout } from './timing.js';

interface Waiter {
  resolve: () => void;
  reject: (error: Error) => void;
  cancelled: boolean;
}

export class Backpressure {
  private readonly bounded: boolean;
  private active = 0;
  private waiters: Array<Waiter | undefined> = [];
  private head = 0;
  private waitingCount = 0;
  private currentEpoch = 0;

  constructor(
    private readonly max: number,
    private readonly onWait?: (inFlight: number, maxInFlight: number) => void
  ) {
    this.bounded = max > 0 && Number.isFinite(max);
  }

  /** Monotonic epoch incremented on `clear()` to ignore stale releases across teardown. */
  get epoch(): number {
    return this.currentEpoch;
  }

  /** Number of slots currently held. */
  get inFlight(): number {
    return this.active;
  }

  /** Number of callers currently parked. */
  get waiting(): number {
    return this.waitingCount;
  }

  /**
   * Acquire one semaphore slot.
   *
   * When called with a numeric `inFlightProbe` (0.2.2 compatibility probe),
   * checks `inFlightProbe < max` without mutating active count if admitted.
   * Otherwise operates as a strict counting semaphore with optional `deadlineMs`.
   */
  acquire(inFlightProbe?: number, deadlineMs?: number, cmd = 'command'): Promise<void> | void {
    if (!this.bounded) return;
    if (typeof inFlightProbe === 'number') {
      if (inFlightProbe < this.max) return;
      return this.enqueue(deadlineMs, cmd, inFlightProbe);
    }
    if (this.waitingCount === 0 && this.active < this.max) {
      this.active += 1;
      return;
    }
    return this.enqueue(deadlineMs, cmd, this.active);
  }

  private enqueue(deadlineMs: number | undefined, cmd: string, observed: number): Promise<void> {
    return new Promise<void>((resolve, reject) => {
      const waiter: Waiter = {
        resolve: () => {
          timer?.clear();
          resolve();
        },
        reject: (err) => {
          timer?.clear();
          reject(err);
        },
        cancelled: false,
      };
      const timer =
        deadlineMs !== undefined && Number.isFinite(deadlineMs)
          ? safeTimeout(() => {
              if (waiter.cancelled) return;
              waiter.cancelled = true;
              this.waitingCount -= 1;
              this.compactIfNeeded();
              reject(new CommandTimeoutError(`no response for ${cmd} within timeout`));
            }, deadlineMs)
          : null;
      this.waiters.push(waiter);
      this.waitingCount += 1;
      try {
        this.onWait?.(observed, this.max);
      } catch {
        // Telemetry callback errors must not break backpressure waiter lifecycle.
      }
    });
  }

  /**
   * Release one slot, transferring it directly to the next active FIFO waiter.
   * Pass `expectedEpoch` to guard against stale releases after teardown.
   */
  release(expectedEpoch?: number): void {
    if (!this.bounded) return;
    if (expectedEpoch !== undefined && expectedEpoch !== this.currentEpoch) return;

    while (this.head < this.waiters.length) {
      const waiter = this.waiters[this.head];
      this.waiters[this.head] = undefined;
      this.head += 1;
      if (waiter && !waiter.cancelled) {
        this.waitingCount -= 1;
        this.compactIfNeeded();
        // Direct handoff: `this.active` stays unchanged so cap is never exceeded.
        waiter.resolve();
        return;
      }
    }

    if (this.active > 0) this.active -= 1;
    this.compactIfNeeded();
  }

  /** Reject every parked caller and reset active count (call on teardown). */
  clear(error: Error = new ConnectionClosedError('connection lost')): void {
    this.currentEpoch += 1;
    this.active = 0;
    const queued = this.waiters;
    const start = this.head;
    this.waiters = [];
    this.head = 0;
    this.waitingCount = 0;
    for (let i = start; i < queued.length; i++) {
      const waiter = queued[i];
      if (waiter && !waiter.cancelled) {
        waiter.cancelled = true;
        waiter.reject(error);
      }
    }
  }

  private compactIfNeeded(): void {
    if (this.head === 0) return;
    if (this.head === this.waiters.length) {
      this.waiters = [];
      this.head = 0;
    } else if (this.head >= 64 && this.head * 2 >= this.waiters.length) {
      this.waiters = this.waiters.slice(this.head);
      this.head = 0;
    }
  }
}
