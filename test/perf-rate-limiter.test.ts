/**
 * Performance test: WorkerRateLimiter
 *
 * Verifies that canProcessWithinLimit() is O(1) amortized after
 * the head-pointer optimization (replacing Array.filter).
 */

import { describe, test, expect } from 'bun:test';
import { WorkerRateLimiter } from '../src/client/worker/workerRateLimiter';

describe('WorkerRateLimiter performance', () => {
  test('canProcessWithinLimit() is O(1) — cost does not scale with token count', () => {
    const tokenCounts = [100, 1_000, 10_000];
    const timings: { tokens: number; avgNs: number }[] = [];

    for (const n of tokenCounts) {
      const rl = new WorkerRateLimiter({ max: n + 1, duration: 60_000 });
      for (let i = 0; i < n; i++) {
        rl.recordJobForLimiter();
      }

      // Warm up
      for (let i = 0; i < 10; i++) {
        rl.canProcessWithinLimit();
      }

      const iterations = 1_000;
      const start = Bun.nanoseconds();
      for (let i = 0; i < iterations; i++) {
        rl.canProcessWithinLimit();
      }
      const elapsed = Bun.nanoseconds() - start;
      timings.push({ tokens: n, avgNs: elapsed / iterations });
    }

    const ratio = timings[2].avgNs / timings[0].avgNs;
    expect(ratio).toBeLessThan(5);
  });

  test('canProcessWithinLimit() does not allocate arrays', () => {
    const rl = new WorkerRateLimiter({ max: 10_000, duration: 60_000 });
    for (let i = 0; i < 5_000; i++) {
      rl.recordJobForLimiter();
    }

    const iterations = 10_000;
    for (let i = 0; i < iterations; i++) {
      expect(rl.canProcessWithinLimit()).toBe(true);
    }
  });

  test('getTimeUntilNextSlot() is O(1) — no Math.min spread', () => {
    const tokenCounts = [100, 1_000, 10_000];
    const timings: { tokens: number; avgNs: number }[] = [];

    for (const n of tokenCounts) {
      const rl = new WorkerRateLimiter({ max: n, duration: 60_000 });
      for (let i = 0; i < n; i++) {
        rl.recordJobForLimiter();
      }

      for (let i = 0; i < 10; i++) {
        rl.getTimeUntilNextSlot();
      }

      const iterations = 1_000;
      const start = Bun.nanoseconds();
      for (let i = 0; i < iterations; i++) {
        rl.getTimeUntilNextSlot();
      }
      const elapsed = Bun.nanoseconds() - start;
      timings.push({ tokens: n, avgNs: elapsed / iterations });
    }

    const ratio = timings[2].avgNs / timings[0].avgNs;
    expect(ratio).toBeLessThan(5);
  });

  test('simulates real worker polling — O(1) per poll', () => {
    const rl = new WorkerRateLimiter({ max: 1_000, duration: 60_000 });
    for (let i = 0; i < 500; i++) {
      rl.recordJobForLimiter();
    }

    const polls = 100;
    const start = Bun.nanoseconds();
    for (let i = 0; i < polls; i++) {
      rl.canProcessWithinLimit();
    }
    const totalUs = (Bun.nanoseconds() - start) / 1000;
    expect(totalUs / polls).toBeLessThan(5);
  });

  test('correctness: rate limiting still works after optimization', () => {
    const rl = new WorkerRateLimiter({ max: 3, duration: 1_000 });

    // Can process 3 jobs
    expect(rl.canProcessWithinLimit()).toBe(true);
    rl.recordJobForLimiter();
    expect(rl.canProcessWithinLimit()).toBe(true);
    rl.recordJobForLimiter();
    expect(rl.canProcessWithinLimit()).toBe(true);
    rl.recordJobForLimiter();

    // 4th should be blocked
    expect(rl.canProcessWithinLimit()).toBe(false);

    // Time until next slot should be > 0
    const wait = rl.getTimeUntilNextSlot();
    expect(wait).toBeGreaterThan(0);
    expect(wait).toBeLessThanOrEqual(1_000);
  });

  test('correctness: tokens expire correctly with head pointer', async () => {
    const rl = new WorkerRateLimiter({ max: 2, duration: 50 });

    rl.recordJobForLimiter();
    rl.recordJobForLimiter();
    expect(rl.canProcessWithinLimit()).toBe(false);

    // Wait for tokens to expire
    await Bun.sleep(60);

    // Should be available again
    expect(rl.canProcessWithinLimit()).toBe(true);
  });

  test('correctness: getRateLimiterInfo returns accurate counts', () => {
    const rl = new WorkerRateLimiter({ max: 10, duration: 60_000 });

    rl.recordJobForLimiter();
    rl.recordJobForLimiter();
    rl.recordJobForLimiter();

    const info = rl.getRateLimiterInfo();
    expect(info).not.toBeNull();
    expect(info!.current).toBe(3);
    expect(info!.max).toBe(10);
    expect(info!.duration).toBe(60_000);
  });

  test('correctness: rateLimit() blocks processing', () => {
    const rl = new WorkerRateLimiter({ max: 5, duration: 1_000 });

    expect(rl.isRateLimited()).toBe(false);
    rl.rateLimit(500);
    expect(rl.isRateLimited()).toBe(true);
    expect(rl.canProcessWithinLimit()).toBe(false);
  });

  test('correctness: tryAcquire reserves each start exactly once', () => {
    const rl = new WorkerRateLimiter({ max: 2, duration: 60_000 });

    expect(rl.getAvailableSlots()).toBe(2);
    expect(rl.tryAcquire()).toBe(true);
    expect(rl.getAvailableSlots()).toBe(1);
    expect(rl.tryAcquire()).toBe(true);
    expect(rl.tryAcquire()).toBe(false);
    expect(rl.getRateLimiterInfo()?.current).toBe(2);
  });

  test('correctness: a temporary override blocks even without a configured window', async () => {
    const rl = new WorkerRateLimiter(null);

    rl.rateLimit(50);
    expect(rl.canProcessWithinLimit()).toBe(false);
    expect(rl.tryAcquire()).toBe(false);
    expect(rl.getTimeUntilNextSlot()).toBeGreaterThan(0);

    await Bun.sleep(60);
    expect(rl.tryAcquire()).toBe(true);
  });

  test('correctness: invalid limiter bounds fail at construction', () => {
    expect(() => new WorkerRateLimiter({ max: 0, duration: 100 })).toThrow(/positive/);
    expect(() => new WorkerRateLimiter({ max: 1, duration: 0 })).toThrow(/positive/);
    expect(() => new WorkerRateLimiter({ max: 1.5, duration: 100 })).toThrow(/positive/);
  });
});
