/**
 * WaiterManager - Manages queue-scoped job availability notifications.
 * Handles worker polling with timeout-based waiting.
 *
 * The wait timer is a `safeTimeout`: a timeout above 2^31 - 1 ms waits instead of
 * firing after ~1 ms, and Infinity waits for a notification or an abort. A NaN timeout
 * is rejected (TypeError): handed to the runtime it would re-poll every ~1 ms.
 */

import { safeTimeout, type SafeTimer } from '../../shared/timers';

const DEFAULT_QUEUE = '';
const COMPACT_MIN_HEAD = 1024;
const COMPACT_MIN_DEAD = 32;
const NOOP = () => {};

interface Waiter {
  resolve: () => void;
  timer: SafeTimer | undefined;
  cancelled: boolean;
  signal?: AbortSignal;
  onAbort?: () => void;
}

interface QueueWaiters {
  entries: Waiter[];
  head: number;
  active: number;
  pending: boolean;
}

export class WaiterManager {
  private readonly queues = new Map<string, QueueWaiters>();
  private activeWaiters = 0;

  notify(queue?: string): void {
    this.notifyQueue(queue ?? DEFAULT_QUEUE, 1);
  }

  notifyBatch(count: number): void;
  notifyBatch(queue: string, count: number): void;
  notifyBatch(queueOrCount: string | number, maybeCount?: number): void {
    const queue = typeof queueOrCount === 'string' ? queueOrCount : DEFAULT_QUEUE;
    const count = typeof queueOrCount === 'number' ? queueOrCount : (maybeCount ?? 0);
    if (count <= 0) return;
    this.notifyQueue(queue, count);
  }

  waitForJob(timeoutMs: number, signal?: AbortSignal): Promise<void>;
  waitForJob(queue: string, timeoutMs: number, signal?: AbortSignal): Promise<void>;
  waitForJob(
    queueOrTimeout: string | number,
    maybeTimeoutOrSignal?: number | AbortSignal,
    maybeSignal?: AbortSignal
  ): Promise<void> {
    const queue = typeof queueOrTimeout === 'string' ? queueOrTimeout : DEFAULT_QUEUE;
    const timeoutMs =
      typeof queueOrTimeout === 'number'
        ? queueOrTimeout
        : typeof maybeTimeoutOrSignal === 'number'
          ? maybeTimeoutOrSignal
          : 0;
    const signal =
      typeof queueOrTimeout === 'number'
        ? (maybeTimeoutOrSignal as AbortSignal | undefined)
        : maybeSignal;
    if (timeoutMs <= 0 || signal?.aborted) return Promise.resolve();
    if (timeoutMs !== timeoutMs) {
      return Promise.reject(new TypeError('waitForJob timeout must be a number of milliseconds'));
    }

    const state = this.queues.get(queue);
    if (state?.pending) {
      state.pending = false;
      this.deleteIdleQueue(queue, state);
      return Promise.resolve();
    }

    return new Promise<void>((resolve) => {
      const queueState = state ?? this.createQueue(queue);
      const waiter: Waiter = {
        resolve,
        cancelled: false,
        timer: undefined,
        signal,
        onAbort: undefined,
      };
      const settle = () => {
        if (waiter.cancelled) return;
        this.releaseWaiter(waiter);
        queueState.active--;
        this.activeWaiters--;
        this.advanceHead(queueState);
        resolve();
        this.compact(queue, queueState);
      };
      waiter.timer = safeTimeout(settle, timeoutMs);
      waiter.onAbort = settle;
      signal?.addEventListener('abort', settle, { once: true });
      queueState.entries.push(waiter);
      queueState.active++;
      this.activeWaiters++;
      if (signal?.aborted) settle();
    });
  }

  private notifyQueue(queue: string, count: number): void {
    const state = this.queues.get(queue);
    if (!state) {
      this.createQueue(queue).pending = true;
      return;
    }

    let remaining = count;
    while (remaining > 0 && state.active > 0) {
      const waiter = state.entries[state.head++];
      if (!waiter || waiter.cancelled) continue;
      const resolve = waiter.resolve;
      this.releaseWaiter(waiter);
      state.active--;
      this.activeWaiters--;
      remaining--;
      resolve();
    }

    // Availability is edge-triggered: surplus notifications coalesce into one
    // retry hint instead of accumulating an unbounded notification debt.
    if (remaining > 0) state.pending = true;
    this.advanceHead(state);
    this.compact(queue, state);
  }

  private createQueue(queue: string): QueueWaiters {
    const state = { entries: [], head: 0, active: 0, pending: false };
    this.queues.set(queue, state);
    return state;
  }

  private compact(queue: string, state: QueueWaiters): void {
    if (state.active === 0) {
      state.entries = [];
      state.head = 0;
      this.deleteIdleQueue(queue, state);
      return;
    }
    if (state.head >= COMPACT_MIN_HEAD && state.head * 2 >= state.entries.length) {
      state.entries = state.entries.slice(state.head);
      state.head = 0;
    }
    if (state.entries.length - state.head > Math.max(COMPACT_MIN_DEAD, state.active * 2)) {
      const live: Waiter[] = [];
      for (let i = state.head; i < state.entries.length; i++) {
        const entry = state.entries[i];
        if (entry && !entry.cancelled) live.push(entry);
      }
      state.entries = live;
      state.head = 0;
    }
  }

  private advanceHead(state: QueueWaiters): void {
    while (state.head < state.entries.length && state.entries[state.head]?.cancelled) {
      state.head++;
    }
  }

  private releaseWaiter(waiter: Waiter): void {
    waiter.cancelled = true;
    waiter.timer?.clear();
    waiter.timer = undefined;
    if (waiter.signal && waiter.onAbort) {
      waiter.signal.removeEventListener('abort', waiter.onAbort);
    }
    waiter.signal = undefined;
    waiter.onAbort = undefined;
    waiter.resolve = NOOP;
  }

  private drainQueueState(state: QueueWaiters): void {
    state.pending = false;
    for (let i = state.head; i < state.entries.length; i++) {
      const waiter = state.entries[i];
      if (!waiter || waiter.cancelled) continue;
      const resolve = waiter.resolve;
      this.releaseWaiter(waiter);
      state.active--;
      this.activeWaiters--;
      resolve();
    }
    state.entries = [];
    state.head = 0;
  }

  private deleteIdleQueue(queue: string, state: QueueWaiters): void {
    if (state.active === 0 && !state.pending) this.queues.delete(queue);
  }

  hasWaiters(queue: string): boolean {
    return (this.queues.get(queue)?.active ?? 0) > 0;
  }

  clearQueue(queue: string): void {
    const state = this.queues.get(queue);
    if (!state) return;
    this.queues.delete(queue);
    this.drainQueueState(state);
  }

  clear(): void {
    const states = Array.from(this.queues.values());
    this.queues.clear();
    for (const state of states) this.drainQueueState(state);
    this.activeWaiters = 0;
  }

  get length(): number {
    return this.activeWaiters;
  }
}
