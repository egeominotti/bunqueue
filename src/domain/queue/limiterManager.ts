/**
 * LimiterManager - Rate limiting and concurrency control
 */

import type { JobId } from '../types/job';
import { type QueueState, createQueueState, RateLimiter, ConcurrencyLimiter } from '../types/queue';

/**
 * Manages rate limiting and concurrency for queues
 */
export class LimiterManager {
  /** Queue state (pause, rate limit, concurrency) */
  private readonly queueState = new Map<string, QueueState>();

  /** Rate limiters per queue */
  private readonly rateLimiters = new Map<string, RateLimiter>();

  /** Concurrency limiters per queue */
  private readonly concurrencyLimiters = new Map<string, ConcurrencyLimiter>();

  /** Read queue state without creating a default entry. */
  peekState(name: string): QueueState | undefined {
    return this.queueState.get(name);
  }

  /** Get queue state */
  getState(name: string): QueueState {
    let state = this.queueState.get(name);
    if (!state) {
      state = createQueueState(name);
      this.queueState.set(name, state);
    }
    return state;
  }

  /** Check if queue is paused */
  isPaused(name: string): boolean {
    return this.queueState.get(name)?.paused ?? false;
  }

  /** Pause queue */
  pause(name: string): void {
    this.getState(name).paused = true;
  }

  /** Resume queue */
  resume(name: string): void {
    const state = this.queueState.get(name);
    if (!state) return;
    state.paused = false;
    this.pruneDefaultState(name, state);
  }

  // ============ Rate Limiting ============

  /**
   * Set rate limit for queue.
   * @param durationMs window the limit applies to (default 1000ms): `limit`
   *   tokens refill over `durationMs`. Non-finite or non-positive → default.
   * @param ttlMs auto-expiry: the limit clears itself after this many ms
   *   (lazy, checked on acquire/read). Non-finite or non-positive → permanent.
   */
  setRateLimit(queue: string, limit: number, durationMs?: number, ttlMs?: number): void {
    const duration = Number.isFinite(durationMs) && (durationMs as number) > 0 ? durationMs! : null;
    const ttl = Number.isFinite(ttlMs) && (ttlMs as number) > 0 ? ttlMs! : null;
    const windowSeconds = (duration ?? 1000) / 1000;
    this.rateLimiters.set(queue, new RateLimiter(limit, limit / windowSeconds));
    const state = this.getState(queue);
    state.rateLimit = limit;
    state.rateLimitDuration = duration;
    state.rateLimitExpiresAt = ttl === null ? null : Date.now() + ttl;
  }

  /** Clear rate limit */
  clearRateLimit(queue: string): void {
    this.rateLimiters.delete(queue);
    const state = this.queueState.get(queue);
    if (state) {
      state.rateLimit = null;
      state.rateLimitDuration = null;
      state.rateLimitExpiresAt = null;
      this.pruneDefaultState(queue, state);
    }
  }

  /**
   * Drop the rate limit if its TTL has elapsed. Lazy expiry: called from the
   * acquire path and from limit reads, so no timer is needed and an expired
   * limit can never throttle a pull.
   */
  expireRateLimitIfNeeded(queue: string, now = Date.now()): void {
    const expiresAt = this.queueState.get(queue)?.rateLimitExpiresAt;
    if (expiresAt !== null && expiresAt !== undefined && now >= expiresAt) {
      this.clearRateLimit(queue);
    }
  }

  /** Try to acquire rate limit budget (default cost 1). */
  tryAcquireRateLimit(queue: string, cost = 1, now = Date.now()): boolean {
    this.expireRateLimitIfNeeded(queue, now);
    const limiter = this.rateLimiters.get(queue);
    return !limiter || limiter.tryAcquire(cost, now);
  }

  /** Milliseconds until a job of `cost` can pass this queue's rate limiter (0 if ready/unset). */
  getRateLimitRetryAfter(queue: string, cost = 1, now = Date.now()): number {
    this.expireRateLimitIfNeeded(queue, now);
    const state = this.queueState.get(queue);
    if (state?.rateLimit === null || state?.rateLimit === undefined) return 0;
    const refillMs = this.rateLimiters.get(queue)?.getTtl(undefined, cost, now) ?? 0;
    if (state.rateLimitExpiresAt !== null) {
      const expiresIn = Math.max(0, state.rateLimitExpiresAt - now);
      return Math.min(refillMs, expiresIn);
    }
    return refillMs;
  }

  /** Read the active rate-limit configuration after applying lazy expiry. */
  getRateLimit(queue: string): { max: number; duration: number } | null {
    this.expireRateLimitIfNeeded(queue);
    const state = this.queueState.get(queue);
    if (state?.rateLimit === null || state?.rateLimit === undefined) return null;
    return { max: state.rateLimit, duration: state.rateLimitDuration ?? 1000 };
  }

  /** Read the remaining temporary-limit TTL or token-bucket cooldown. */
  getRateLimitTtl(queue: string, maxJobs?: number): number {
    this.expireRateLimitIfNeeded(queue);
    const state = this.queueState.get(queue);
    if (state?.rateLimit === null || state?.rateLimit === undefined) return -2;
    if (state.rateLimitExpiresAt !== null) {
      return Math.max(0, state.rateLimitExpiresAt - Date.now());
    }
    return this.rateLimiters.get(queue)?.getTtl(maxJobs) ?? -2;
  }

  // ============ Concurrency Limiting ============

  /**
   * Set concurrency limit for queue. Changing an existing limit keeps the jobs
   * that hold a slot. A new limiter (first limit, or after a clear) is seeded
   * from `activeJobIds`, the jobs of the queue that are active right now, so
   * they count toward the limit and release their slot when they finish.
   * @param ttlMs optional auto-expiry in ms (null/undefined = permanent).
   */
  setConcurrency(
    queue: string,
    limit: number,
    activeJobIds?: () => Iterable<JobId>,
    ttlMs?: number | null,
    now = Date.now()
  ): void {
    this.expireConcurrencyIfNeeded(queue, now);
    const limiter = this.concurrencyLimiters.get(queue);
    if (limiter) {
      limiter.setLimit(limit);
    } else {
      this.concurrencyLimiters.set(queue, new ConcurrencyLimiter(limit, activeJobIds?.()));
    }
    const state = this.getState(queue);
    state.concurrencyLimit = limit;
    const ttl = typeof ttlMs === 'number' && Number.isFinite(ttlMs) && ttlMs > 0 ? ttlMs : null;
    state.concurrencyExpiresAt = ttl === null ? null : now + ttl;
  }

  /** Clear concurrency limit */
  clearConcurrency(queue: string): void {
    this.concurrencyLimiters.delete(queue);
    const state = this.queueState.get(queue);
    if (state) {
      state.concurrencyLimit = null;
      state.concurrencyExpiresAt = null;
      this.pruneDefaultState(queue, state);
    }
  }

  /** Drop the concurrency limit if its TTL has elapsed. */
  expireConcurrencyIfNeeded(queue: string, now = Date.now()): boolean {
    const expiresAt = this.queueState.get(queue)?.concurrencyExpiresAt;
    if (expiresAt !== null && expiresAt !== undefined && now >= expiresAt) {
      this.clearConcurrency(queue);
      return true;
    }
    return false;
  }

  /** Try to acquire a concurrency slot for the job about to become active. */
  tryAcquireConcurrency(queue: string, jobId: JobId, now = Date.now()): boolean {
    this.expireConcurrencyIfNeeded(queue, now);
    const limiter = this.concurrencyLimiters.get(queue);
    return !limiter || limiter.tryAcquire(jobId);
  }

  /** Release the concurrency slot held by the job (no-op when it holds none). */
  releaseConcurrency(queue: string, jobId: JobId): void {
    this.concurrencyLimiters.get(queue)?.release(jobId);
  }

  /** Read the configured global concurrency limit after lazy expiry. */
  getConcurrency(queue: string, now = Date.now()): number | null {
    this.expireConcurrencyIfNeeded(queue, now);
    return this.queueState.get(queue)?.concurrencyLimit ?? null;
  }

  /** Read the concurrency limit expiry epoch ms (null if permanent or unset). */
  getConcurrencyExpiresAt(queue: string, now = Date.now()): number | null {
    this.expireConcurrencyIfNeeded(queue, now);
    return this.queueState.get(queue)?.concurrencyExpiresAt ?? null;
  }

  /** Whether all configured global concurrency slots are currently occupied. */
  isConcurrencyMaxed(queue: string, now = Date.now()): boolean {
    this.expireConcurrencyIfNeeded(queue, now);
    const limiter = this.concurrencyLimiters.get(queue);
    return limiter ? limiter.getActive() >= limiter.getLimit() : false;
  }

  // ============ Queue Management ============

  /** Get all queue names with state */
  getQueueNames(): string[] {
    return Array.from(this.queueState.keys());
  }

  /** Get queues whose state contains an explicit policy rather than read-created defaults. */
  getConfiguredQueueNames(now = Date.now()): string[] {
    const configured: string[] = [];
    for (const [queue, state] of this.queueState) {
      this.expireRateLimitIfNeeded(queue, now);
      this.expireConcurrencyIfNeeded(queue, now);
      if (state.paused || state.rateLimit !== null || state.concurrencyLimit !== null) {
        configured.push(queue);
      }
    }
    return configured;
  }

  /** Delete queue data */
  deleteQueue(queue: string): void {
    this.queueState.delete(queue);
    this.rateLimiters.delete(queue);
    this.concurrencyLimiters.delete(queue);
  }

  /** Clear all queue states and limiters */
  clear(): void {
    this.queueState.clear();
    this.rateLimiters.clear();
    this.concurrencyLimiters.clear();
  }

  private pruneDefaultState(name: string, state: QueueState): void {
    if (
      !state.paused &&
      state.rateLimit === null &&
      state.concurrencyLimit === null &&
      state.activeCount === 0
    ) {
      this.queueState.delete(name);
    }
  }

  /** Get the underlying state map (for backward compatibility) */
  getStateMap(): Map<string, QueueState> {
    return this.queueState;
  }
}
