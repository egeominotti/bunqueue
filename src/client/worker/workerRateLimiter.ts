/**
 * WorkerRateLimiter - Rate limiting for worker job processing
 * BullMQ v5 compatible sliding window rate limiter
 *
 * Uses a head-pointer approach instead of Array.filter() for O(1) amortized
 * token expiration. Tokens are always pushed in chronological order, so
 * expired tokens are always at the front — we just advance the head pointer.
 */

import type { RateLimiterOptions } from '../types';

export class WorkerRateLimiter {
  private timestamps: number[] = [];
  private weights: number[] = [];
  private head = 0;
  private activeWeight = 0;
  private rateLimitExpiration = 0;

  constructor(
    private readonly limiter: RateLimiterOptions | null,
    private readonly maximumRateLimitDelay?: number
  ) {
    if (
      limiter &&
      (!Number.isInteger(limiter.max) ||
        limiter.max <= 0 ||
        !Number.isFinite(limiter.duration) ||
        limiter.duration <= 0)
    ) {
      throw new RangeError('Worker limiter max and duration must be positive finite values');
    }
  }

  /**
   * Check if rate limiter allows processing another job.
   * Returns true if we can process, false if rate limited.
   * O(1) amortized — advances head pointer past expired tokens.
   */
  canProcessWithinLimit(): boolean {
    return this.getAvailableSlots() > 0;
  }

  private normalizeCost(value: number): number {
    const safe = Number.isFinite(value) ? Math.floor(value) : 1;
    return safe > 1 ? safe : 1;
  }

  /** Atomically reserve `weight` budget in the current window (O(1) space per job). */
  tryAcquire(count = 1): boolean {
    const now = performance.now();
    if (now < this.rateLimitExpiration) return false;
    if (!this.limiter) return true;

    const windowStart = now - this.limiter.duration;
    this.evictExpired(windowStart);
    const needed = this.normalizeCost(count);
    if (needed > this.limiter.max) {
      if (this.activeWeight > 0) return false;
    } else if (this.activeWeight + needed > this.limiter.max) {
      return false;
    }

    this.timestamps.push(now);
    this.weights.push(needed);
    this.activeWeight += needed;
    return true;
  }

  /** Record a synthetic start, retained for diagnostics and focused unit tests. */
  recordJobForLimiter(weight = 1): void {
    if (!this.limiter) return;
    const cost = this.normalizeCost(weight);
    this.timestamps.push(performance.now());
    this.weights.push(cost);
    this.activeWeight += cost;
  }

  /** Number of budget units that can be admitted without waiting. */
  getAvailableSlots(): number {
    const now = performance.now();
    if (now < this.rateLimitExpiration) return 0;
    if (!this.limiter) return Number.POSITIVE_INFINITY;

    this.evictExpired(now - this.limiter.duration);
    return Math.max(0, this.limiter.max - this.activeWeight);
  }

  /** Maximum budget units permitted per rolling window, or Infinity if unlimited. */
  getMaxLimit(): number {
    return this.limiter ? this.limiter.max : Number.POSITIVE_INFINITY;
  }

  private clampDelay(wait: number): number {
    return this.maximumRateLimitDelay !== undefined
      ? Math.min(wait, this.maximumRateLimitDelay)
      : wait;
  }

  /**
   * Get time until rate limiter allows `required` budget units (ms).
   * Returns 0 if not rate limited.
   */
  getTimeUntilNextSlot(required = 1): number {
    const now = performance.now();
    const overrideWait = Math.max(0, this.rateLimitExpiration - now);
    if (!this.limiter) return this.clampDelay(overrideWait);

    this.evictExpired(now - this.limiter.duration);
    const needed = this.normalizeCost(required);
    if (needed > this.limiter.max) {
      if (this.activeWeight === 0) return this.clampDelay(overrideWait);
      const lastTs = this.timestamps[this.timestamps.length - 1];
      return this.clampDelay(
        Math.max(overrideWait, Math.max(0, lastTs + this.limiter.duration - now))
      );
    }

    const excess = this.activeWeight + needed - this.limiter.max;
    if (excess <= 0) return this.clampDelay(overrideWait);

    let freed = 0;
    let releaseTs = this.timestamps[this.head];
    for (let i = this.head; i < this.timestamps.length; i++) {
      freed += this.weights[i];
      releaseTs = this.timestamps[i];
      if (freed >= excess) break;
    }
    const windowWait = Math.max(0, releaseTs + this.limiter.duration - now);
    return this.clampDelay(Math.max(overrideWait, windowWait));
  }

  /** Get rate limiter info (for debugging/monitoring). */
  getRateLimiterInfo(): { current: number; max: number; duration: number } | null {
    if (!this.limiter) return null;

    const windowStart = performance.now() - this.limiter.duration;
    this.evictExpired(windowStart);

    return {
      current: this.activeWeight,
      max: this.limiter.max,
      duration: this.limiter.duration,
    };
  }

  /**
   * Apply rate limiting (BullMQ v5 compatible).
   * The worker will not process jobs until the rate limit expires.
   */
  rateLimit(expireTimeMs: number): void {
    if (!Number.isFinite(expireTimeMs) || expireTimeMs <= 0) return;
    const effectiveMs = this.clampDelay(expireTimeMs);
    this.rateLimitExpiration = Math.max(this.rateLimitExpiration, performance.now() + effectiveMs);
  }

  /** Check if worker is currently rate limited. */
  isRateLimited(): boolean {
    return performance.now() < this.rateLimitExpiration;
  }

  /** Advance head pointer past expired entries. Compact when head > half the array. */
  private evictExpired(windowStart: number): void {
    while (this.head < this.timestamps.length && this.timestamps[this.head] <= windowStart) {
      this.activeWeight -= this.weights[this.head];
      this.head++;
    }
    if (this.head >= this.timestamps.length) {
      this.activeWeight = 0;
    }

    if (this.head > 0 && this.head > this.timestamps.length / 2) {
      this.timestamps = this.timestamps.slice(this.head);
      this.weights = this.weights.slice(this.head);
      this.head = 0;
    }
  }
}
