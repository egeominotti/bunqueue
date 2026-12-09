/**
 * WaiterManager - Manages queue-scoped job availability notifications.
 * Handles worker polling with timeout-based waiting and immediate-before-deferred priority.
 *
 * The wait timer is a `safeTimeout`: a timeout above 2^31 - 1 ms waits instead of
 * firing after ~1 ms, and Infinity waits for a notification or an abort. A NaN timeout
 * is rejected (TypeError): handed to the runtime it would re-poll every ~1 ms.
 */

import { safeTimeout } from '../../shared/timers';
import {
  advanceWaiterHead,
  compactWaiterLane,
  drainWaiterLane,
  releaseWaiterEntry,
  type Waiter,
  type WaiterLane,
  wakeWaiterLane,
} from './waiterLane';

const DEFAULT_QUEUE = '';

interface QueueWaiters extends WaiterLane {
  pending: boolean;
  deferred: WaiterLane | null;
}

export class WaiterManager {
  private readonly queues = new Map<string, QueueWaiters>();
  private activeWaiters = 0;
  private notifyEpoch = 0;

  /** Monotonic notification epoch captured under the shard lock before parking. */
  getNotifyEpoch(): number {
    return this.notifyEpoch;
  }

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

  waitForJob(timeoutMs: number, signal?: AbortSignal, deferred?: boolean): Promise<void>;
  waitForJob(
    queue: string,
    timeoutMs: number,
    signal?: AbortSignal,
    deferred?: boolean,
    sinceEpoch?: number
  ): Promise<void>;
  waitForJob(
    queueOrTimeout: string | number,
    maybeTimeoutOrSignal?: number | AbortSignal,
    maybeSignalOrDeferred?: AbortSignal | boolean,
    maybeDeferred?: boolean,
    maybeSinceEpoch?: number
  ): Promise<void> {
    const isNamed = typeof queueOrTimeout === 'string';
    const queue = isNamed ? queueOrTimeout : DEFAULT_QUEUE;
    const timeoutMs = isNamed
      ? typeof maybeTimeoutOrSignal === 'number'
        ? maybeTimeoutOrSignal
        : 0
      : queueOrTimeout;
    const signal = isNamed
      ? (maybeSignalOrDeferred as AbortSignal | undefined)
      : (maybeTimeoutOrSignal as AbortSignal | undefined);
    const deferred = isNamed ? Boolean(maybeDeferred) : Boolean(maybeSignalOrDeferred);
    const sinceEpoch = isNamed ? maybeSinceEpoch : undefined;
    if (timeoutMs <= 0 || signal?.aborted) return Promise.resolve();
    if (timeoutMs !== timeoutMs) {
      return Promise.reject(new TypeError('waitForJob timeout must be a number of milliseconds'));
    }

    const state = this.queues.get(queue);
    if (sinceEpoch !== undefined) {
      if (state?.pending) {
        state.pending = false;
        this.deleteIdleQueue(queue, state);
      }
      if (this.notifyEpoch !== sinceEpoch) return Promise.resolve();
    } else if (state?.pending) {
      state.pending = false;
      this.deleteIdleQueue(queue, state);
      return Promise.resolve();
    }

    return new Promise<void>((resolve) => {
      const queueState = this.queues.get(queue) ?? this.createQueue(queue);
      const lane: WaiterLane = deferred
        ? (queueState.deferred ??= { entries: [], head: 0, active: 0 })
        : queueState;
      const waiter: Waiter = {
        resolve,
        cancelled: false,
        timer: undefined,
        signal,
        onAbort: undefined,
      };
      const settle = () => {
        if (waiter.cancelled) return;
        releaseWaiterEntry(waiter);
        lane.active--;
        this.activeWaiters--;
        advanceWaiterHead(lane);
        resolve();
        this.compact(queue, queueState);
      };
      waiter.timer = safeTimeout(settle, timeoutMs);
      waiter.onAbort = settle;
      signal?.addEventListener('abort', settle, { once: true });
      lane.entries.push(waiter);
      lane.active++;
      this.activeWaiters++;
      if (signal?.aborted) settle();
    });
  }

  private notifyQueue(queue: string, count: number): void {
    this.notifyEpoch++;
    const state = this.queues.get(queue);
    if (!state) {
      this.createQueue(queue).pending = true;
      return;
    }

    // Immediate (unfiltered) waiters always take priority over deferred (filtered) waiters.
    const wokenImmediate = wakeWaiterLane(state, count);
    this.activeWaiters -= wokenImmediate;
    const remaining = count - wokenImmediate;

    if (remaining > 0) {
      if (state.deferred && state.deferred.active > 0) {
        this.activeWaiters -= wakeWaiterLane(state.deferred, state.deferred.active);
      } else {
        state.pending = true;
      }
    }
    advanceWaiterHead(state);
    if (state.deferred) advanceWaiterHead(state.deferred);
    this.compact(queue, state);
  }

  private createQueue(queue: string): QueueWaiters {
    const state: QueueWaiters = {
      entries: [],
      head: 0,
      active: 0,
      pending: false,
      deferred: null,
    };
    this.queues.set(queue, state);
    return state;
  }

  private compact(queue: string, state: QueueWaiters): void {
    compactWaiterLane(state);
    if (state.deferred) {
      compactWaiterLane(state.deferred);
      if (state.deferred.active === 0) state.deferred = null;
    }
    this.deleteIdleQueue(queue, state);
  }

  private drainQueueState(state: QueueWaiters): void {
    state.pending = false;
    this.activeWaiters -= drainWaiterLane(state);
    if (state.deferred) {
      this.activeWaiters -= drainWaiterLane(state.deferred);
      state.deferred = null;
    }
  }

  private deleteIdleQueue(queue: string, state: QueueWaiters): void {
    if (
      state.active === 0 &&
      (state.deferred === null || state.deferred.active === 0) &&
      !state.pending
    ) {
      this.queues.delete(queue);
    }
  }

  hasWaiters(queue: string): boolean {
    const state = this.queues.get(queue);
    return state !== undefined && state.active + (state.deferred?.active ?? 0) > 0;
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
