/**
 * Bunqueue Simple Mode — client-side rate limiter for the worker.
 *
 * Throttles job starts to `max` per `duration` window, optionally per group
 * (`groupKey`). Supports abort signals and `destroy()` so cancel() / close()
 * interrupt sleeping jobs immediately.
 */

import { numericString } from '../legacy-coercion.js';
import { safeTimeout } from '../timing.js';
import type { RateLimiterOptions } from './types.js';

const DEFAULT_MAX_GROUPS = 10_000;
const PRUNE_INTERVAL_OPS = 256;

const monotonicNow = (): number =>
  typeof performance !== 'undefined' && typeof performance.now === 'function'
    ? performance.now()
    : Date.now();

export class RateGate {
  private readonly max: number;
  private readonly duration: number;
  private readonly groupKey: string | undefined;
  private readonly maxGroups: number;
  private readonly windows = new Map<string, number[]>();
  private readonly destroyController = new AbortController();
  private opsSincePrune = 0;
  private lastPruneAt = monotonicNow();

  constructor(options: RateLimiterOptions, maxGroups = DEFAULT_MAX_GROUPS) {
    this.max = options.max;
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

  /** Wait until the group's window has room, then record the start. */
  async acquire(group: string, signal?: AbortSignal): Promise<void> {
    if (this.destroyController.signal.aborted) throw new Error('RateGate destroyed');
    if (signal?.aborted) throw new Error('Job cancelled');
    if (!(this.duration > 0)) return;

    for (;;) {
      if (this.destroyController.signal.aborted) throw new Error('RateGate destroyed');
      if (signal?.aborted) throw new Error('Job cancelled');
      const now = monotonicNow();
      this.maybeAmortizedPrune(now);
      const window = this.windows.get(group);
      const fresh = window ? this.trimExpired(window, now) : [];
      if (fresh.length < this.max) {
        fresh.push(now);
        this.recordWindow(group, fresh, now);
        return;
      }
      this.recordWindow(group, fresh, now);
      const oldest = fresh[0];
      await this.sleepAbortable(Math.max(oldest + this.duration - now, 10), signal);
    }
  }

  /** Drop groups whose window is fully expired. */
  prune(now = monotonicNow()): void {
    if (!(this.duration > 0)) return;
    this.opsSincePrune = 0;
    this.lastPruneAt = now;
    for (const [group, window] of this.windows) {
      if (window.length === 0 || now - window[window.length - 1] >= this.duration) {
        this.windows.delete(group);
      }
    }
  }

  private trimExpired(window: number[], now: number): number[] {
    let firstFresh = 0;
    while (firstFresh < window.length && now - window[firstFresh] >= this.duration) {
      firstFresh += 1;
    }
    return firstFresh > 0 ? window.slice(firstFresh) : window;
  }

  private maybeAmortizedPrune(now: number): void {
    if (this.windows.size === 0) return;
    this.opsSincePrune += 1;
    if (this.opsSincePrune >= PRUNE_INTERVAL_OPS || now - this.lastPruneAt >= this.duration) {
      this.prune(now);
    }
  }

  private recordWindow(group: string, fresh: number[], now: number): void {
    const exists = this.windows.delete(group);
    if (!exists && this.windows.size >= this.maxGroups) {
      this.prune(now);
      while (this.windows.size >= this.maxGroups) {
        const oldestKey = this.windows.keys().next().value;
        if (oldestKey === undefined) break;
        this.windows.delete(oldestKey);
      }
    }
    this.windows.set(group, fresh);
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
