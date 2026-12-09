/**
 * Bunqueue Simple Mode - client-side weighted rate limiter for the worker.
 *
 * Enforces `max` budget units per `duration` rolling window in O(1) space per job,
 * optionally per group (`groupKey`). Oversize jobs (`weight > max`) are admitted once
 * the window is empty so they never wedge the worker. Supports abort signals and
 * `destroy()` so cancel() / close() interrupt sleeping jobs immediately.
 */

import { numericString } from '../legacy-coercion.js';
import { safeTimeout } from '../timing.js';
import type { RateLimiterOptions } from './types.js';

const DEFAULT_MAX_GROUPS = 10_000;
const PRUNE_INTERVAL_OPS = 256;

interface RateWindow {
  timestamps: number[];
  weights: number[];
  head: number;
  activeWeight: number;
}

const monotonicNow = (): number =>
  typeof performance !== 'undefined' && typeof performance.now === 'function'
    ? performance.now()
    : Date.now();

const resolveCost = (weight: number): number =>
  typeof weight === 'number' && Number.isSafeInteger(weight) && weight > 1 ? weight : 1;

export class RateGate {
  private readonly max: number;
  private readonly duration: number;
  private readonly groupKey: string | undefined;
  private readonly maxGroups: number;
  private readonly windows = new Map<string, RateWindow>();
  private readonly destroyController = new AbortController();
  private opsSincePrune = 0;
  private lastPruneAt = monotonicNow();

  constructor(options: RateLimiterOptions, maxGroups = DEFAULT_MAX_GROUPS) {
    const rawMax = numericString(options.max) as number;
    this.max = Number.isFinite(rawMax) ? Math.ceil(rawMax) : rawMax;
    this.duration = numericString(options.duration) as number;
    this.groupKey = options.groupKey;
    this.maxGroups = Math.max(1, maxGroups);
  }

  /** Resolve the rate-limit group for a job's data. */
  groupFor(data: unknown): string {
    if (!this.groupKey) return '';
    if (typeof data === 'object' && data !== null) {
      const value = (data as Record<string, unknown>)[this.groupKey];
      if (value !== undefined && value !== null) {
        try {
          return String(value);
        } catch {
          return '';
        }
      }
    }
    return '';
  }

  /** Wait until the group's window can admit `weight` budget units, then record the start. */
  async acquire(group: string, signal?: AbortSignal, weight = 1): Promise<void> {
    if (this.destroyController.signal.aborted) throw new Error('RateGate destroyed');
    if (signal?.aborted) throw new Error('Job cancelled');
    if (!(this.duration > 0)) return;
    const cost = resolveCost(weight);

    for (;;) {
      if (this.destroyController.signal.aborted) throw new Error('RateGate destroyed');
      if (signal?.aborted) throw new Error('Job cancelled');
      const now = monotonicNow();
      this.maybeAmortizedPrune(now);
      const win = this.windows.get(group) ?? {
        timestamps: [],
        weights: [],
        head: 0,
        activeWeight: 0,
      };
      this.evictExpired(win, now);
      const fits =
        this.max > 0 &&
        (cost > this.max ? win.activeWeight === 0 : win.activeWeight <= this.max - cost);
      if (fits) {
        win.timestamps.push(now);
        win.weights.push(cost);
        win.activeWeight += cost;
        this.recordWindow(group, win, now);
        return;
      }
      this.recordWindow(group, win, now);
      await this.sleepAbortable(this.waitMsFor(win, cost, now), signal);
    }
  }

  /** Drop groups whose window is fully expired. */
  prune(now = monotonicNow()): void {
    if (!(this.duration > 0)) return;
    this.opsSincePrune = 0;
    this.lastPruneAt = now;
    for (const [group, win] of this.windows) {
      if (
        win.head >= win.timestamps.length ||
        now - win.timestamps[win.timestamps.length - 1] >= this.duration
      ) {
        this.windows.delete(group);
      }
    }
  }

  private evictExpired(win: RateWindow, now: number): void {
    while (win.head < win.timestamps.length && now - win.timestamps[win.head] >= this.duration) {
      win.activeWeight -= win.weights[win.head];
      win.head += 1;
    }
    if (win.head >= win.timestamps.length) {
      win.timestamps.length = 0;
      win.weights.length = 0;
      win.head = 0;
      win.activeWeight = 0;
      return;
    }
    if (win.head > 0 && win.head > win.timestamps.length / 2) {
      win.timestamps = win.timestamps.slice(win.head);
      win.weights = win.weights.slice(win.head);
      win.head = 0;
    }
  }

  private waitMsFor(win: RateWindow, cost: number, now: number): number {
    if (!(this.max > 0) || win.head >= win.timestamps.length) {
      return Math.max(this.duration, 10);
    }
    if (cost > this.max) {
      const lastTs = win.timestamps[win.timestamps.length - 1];
      return Math.max(lastTs + this.duration - now, 10);
    }
    const excess = win.activeWeight - (this.max - cost);
    let freed = 0;
    let releaseTs = win.timestamps[win.head];
    for (let i = win.head; i < win.timestamps.length; i++) {
      freed += win.weights[i];
      releaseTs = win.timestamps[i];
      if (freed >= excess) break;
    }
    return Math.max(releaseTs + this.duration - now, 10);
  }

  private maybeAmortizedPrune(now: number): void {
    if (this.windows.size === 0) return;
    this.opsSincePrune += 1;
    if (this.opsSincePrune >= PRUNE_INTERVAL_OPS || now - this.lastPruneAt >= this.duration) {
      this.prune(now);
    }
  }

  private recordWindow(group: string, win: RateWindow, now: number): void {
    const exists = this.windows.delete(group);
    if (!exists && this.windows.size >= this.maxGroups) {
      this.prune(now);
      while (this.windows.size >= this.maxGroups) {
        const oldestKey = this.windows.keys().next().value;
        if (oldestKey === undefined) break;
        this.windows.delete(oldestKey);
      }
    }
    this.windows.set(group, win);
  }

  /** Abort all waiting acquirers and clear tracked windows. */
  destroy(): void {
    if (!this.destroyController.signal.aborted) {
      this.destroyController.abort();
    }
    this.windows.clear();
  }

  private sleepAbortable(ms: number, signal?: AbortSignal): Promise<void> {
    return new Promise<void>((resolve, reject) => {
      if (this.destroyController.signal.aborted) {
        reject(new Error('RateGate destroyed'));
        return;
      }
      if (signal?.aborted) {
        reject(new Error('Job cancelled'));
        return;
      }
      const cleanup = () => {
        this.destroyController.signal.removeEventListener('abort', onDestroy);
        signal?.removeEventListener('abort', onCancel);
      };
      const onDestroy = () => {
        timer.clear();
        cleanup();
        reject(new Error('RateGate destroyed'));
      };
      const onCancel = () => {
        timer.clear();
        cleanup();
        reject(new Error('Job cancelled'));
      };
      const timer = safeTimeout(() => {
        cleanup();
        resolve();
      }, ms).unref();
      this.destroyController.signal.addEventListener('abort', onDestroy, { once: true });
      signal?.addEventListener('abort', onCancel, { once: true });
    });
  }
}
