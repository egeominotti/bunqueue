/**
 * Coalesced single-timer deadline scheduler for high-rate in-flight RPCs.
 *
 * Maintains at most ONE active `safeTimeout` per connection armed for the
 * earliest pending deadline using an O(1) intrusive doubly-linked list (zero
 * `Set` hashing or iterator allocations). Under pipelining, steady-state
 * requests perform zero native `setTimeout` or `clearTimeout` calls; when all
 * entries clear, a single deferred microtask clears the timer before the event
 * loop idles so zero idle handles remain.
 */

import { safeTimeout, type SafeTimer } from './timers.js';

const NOOP_TIMER: SafeTimer = Object.freeze({
  clear(): void {},
  ref: (): SafeTimer => NOOP_TIMER,
  unref: (): SafeTimer => NOOP_TIMER,
});

class DeadlineHandle implements SafeTimer {
  active = true;
  prev: DeadlineHandle | null = null;
  next: DeadlineHandle | null = null;

  constructor(
    private readonly pool: CoalescedTimeoutPool,
    readonly fn: () => void,
    readonly deadline: number
  ) {}

  clear(): void {
    this.pool.cancel(this);
  }

  ref(): SafeTimer {
    this.pool.ref();
    return this;
  }

  unref(): SafeTimer {
    this.pool.unref();
    return this;
  }
}

export class CoalescedTimeoutPool {
  private head: DeadlineHandle | null = null;
  private tail: DeadlineHandle | null = null;
  private size = 0;
  private timer: SafeTimer | null = null;
  private armedDeadline = Number.POSITIVE_INFINITY;
  private refed = true;
  private clearScheduled = false;
  private readonly tickBound = (): void => this.onTick();
  private readonly flushClearBound = (): void => {
    this.clearScheduled = false;
    if (this.size === 0) this.clearTimer();
  };

  schedule(fn: () => void, delayMs: number, now?: number): SafeTimer {
    if (delayMs === Number.POSITIVE_INFINITY) return NOOP_TIMER;
    if (typeof delayMs !== 'number' || delayMs !== delayMs) {
      throw new TypeError(
        `safeTimeout delay must be a number of milliseconds (got ${String(delayMs)})`
      );
    }
    const clamped = delayMs > 0 ? delayMs : 0;
    const base = now ?? performance.now();
    const deadline = base + clamped;
    const handle = new DeadlineHandle(this, fn, deadline);
    const prev = this.tail;
    if (prev !== null) {
      prev.next = handle;
      handle.prev = prev;
    } else {
      this.head = handle;
    }
    this.tail = handle;
    this.size++;
    if (this.timer === null || deadline < this.armedDeadline) {
      const armDelay = now !== undefined ? Math.max(0, deadline - performance.now()) : clamped;
      this.arm(deadline, armDelay);
    }
    return handle;
  }

  cancel(handle: DeadlineHandle): void {
    if (!handle.active) return;
    handle.active = false;
    this.unlink(handle);
    if (this.size === 0 && this.timer !== null && !this.clearScheduled) {
      // Defer clearing to the end of the current microtask turn so back-to-back
      // awaits reuse the single timer while idle clients still leave 0 handles.
      this.clearScheduled = true;
      queueMicrotask(this.flushClearBound);
    }
  }

  clearAll(): void {
    this.clearScheduled = false;
    let cur = this.head;
    while (cur !== null) {
      const next = cur.next;
      cur.active = false;
      cur.prev = null;
      cur.next = null;
      cur = next;
    }
    this.head = null;
    this.tail = null;
    this.size = 0;
    this.clearTimer();
  }

  ref(): void {
    this.refed = true;
    this.timer?.ref();
  }

  unref(): void {
    this.refed = false;
    this.timer?.unref();
  }

  private unlink(handle: DeadlineHandle): void {
    const prev = handle.prev;
    const next = handle.next;
    if (prev !== null) prev.next = next;
    else this.head = next;
    if (next !== null) next.prev = prev;
    else this.tail = prev;
    handle.prev = null;
    handle.next = null;
    this.size--;
  }

  private arm(deadline: number, delayMs: number): void {
    if (this.timer !== null) this.timer.clear();
    this.armedDeadline = deadline;
    const timer = safeTimeout(this.tickBound, delayMs);
    if (!this.refed) timer.unref();
    this.timer = timer;
  }

  private clearTimer(): void {
    if (this.timer !== null) {
      this.timer.clear();
      this.timer = null;
    }
    this.armedDeadline = Number.POSITIVE_INFINITY;
  }

  private onTick(): void {
    this.timer = null;
    this.armedDeadline = Number.POSITIVE_INFINITY;
    if (this.size === 0) return;

    const now = performance.now();
    const expired: DeadlineHandle[] = [];
    for (let cur = this.head; cur !== null; cur = cur.next) {
      if (cur.deadline <= now) expired.push(cur);
    }

    try {
      for (let i = 0; i < expired.length; i++) {
        const entry = expired[i];
        if (!entry.active) continue;
        entry.active = false;
        this.unlink(entry);
        entry.fn();
      }
    } finally {
      if (this.size > 0) {
        let earliest = Number.POSITIVE_INFINITY;
        for (let cur = this.head; cur !== null; cur = cur.next) {
          if (cur.deadline < earliest) earliest = cur.deadline;
        }
        if (
          earliest < Number.POSITIVE_INFINITY &&
          (this.timer === null || earliest < this.armedDeadline)
        ) {
          const remaining = earliest - performance.now();
          this.arm(earliest, remaining > 1 ? Math.ceil(remaining) : 1);
        }
      }
    }
  }
}
