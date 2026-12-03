/**
 * Test: Lost Notification TOCTOU Fix Verification
 *
 * Issue: Race condition in pull.ts:185-199
 * Between tryPullFromShard() returning null and waitForJob() being called,
 * a job can be pushed and notify() fired - but no one is waiting yet.
 *
 * Fix: Added pendingNotification flag to Shard:
 * - notify(): if no waiters, set pendingNotification = true
 * - waitForJob(): if pendingNotification, clear it and return immediately
 *
 * This test verifies the fix by:
 * 1. Calling notify() before waitForJob() (simulating the race window)
 * 2. Verifying waitForJob() returns immediately instead of timing out
 */

import { describe, test, expect, beforeEach, afterEach } from 'bun:test';
import { QueueManager } from '../src/application/queueManager';
import { Shard } from '../src/domain/queue/shard';

describe('Fix Verification: Lost Notification TOCTOU (pull.ts:185-199)', () => {
  let qm: QueueManager;

  beforeEach(() => {
    qm = new QueueManager();
  });

  afterEach(() => {
    qm.shutdown();
  });

  test('VERIFIES FIX: notification NOT lost between check and wait', async () => {
    const QUEUE = 'lost-notification-queue';
    const TIMEOUT_MS = 500;

    // Track timing
    let pullStarted = 0;
    let pullReturned = 0;

    // Start pull in background - will check empty queue, then wait
    const pullPromise = (async () => {
      pullStarted = Date.now();
      const job = await qm.pull(QUEUE, TIMEOUT_MS);
      pullReturned = Date.now();
      return job;
    })();

    // Give the pull time to check (finds nothing) and start waiting
    // The race window is very small, so we push immediately
    await Bun.sleep(1); // Minimal delay to let pull start

    // Push a job - this calls notify()
    // With the fix: even if notify() fires before waitForJob() is called,
    // the pendingNotification flag ensures waitForJob() returns immediately
    await qm.push(QUEUE, { data: { test: 'lost-notification' } });

    // Wait for pull to complete
    const job = await pullPromise;
    const pullDuration = pullReturned - pullStarted;

    expect(job).not.toBeNull();
    expect(pullDuration).toBeLessThan(TIMEOUT_MS - 50);
  });

  test('VERIFIES FIX AT SHARD LEVEL: notify before wait returns immediately', async () => {
    // This test verifies the fix at the Shard level
    const shard = new Shard();
    const QUEUE = 'race-demo';

    // Simulate the race scenario:
    // 1. Worker checks queue (empty)
    // 2. Producer pushes and calls notify() - NO WAITER YET
    // 3. Worker calls waitForJob() - should return immediately due to pendingNotification

    // Step 1: Check queue (simulate tryPullFromShard returning null)
    const queue = shard.getQueue(QUEUE);
    expect(queue.size).toBe(0);

    // Step 2: Push happens, notify is called - but no one is waiting!
    // With the fix, this sets pendingNotification = true
    shard.notify();

    // Step 3: Worker starts waiting AFTER notify was called
    const startWait = Date.now();
    const WAIT_TIMEOUT = 100;

    // With the fix, this should return IMMEDIATELY because pendingNotification is set
    await shard.waitForJob(WAIT_TIMEOUT);
    const waitDuration = Date.now() - startWait;

    expect(waitDuration).toBeLessThan(10);
  });

  test('notifications without waiters coalesce into one retry hint', async () => {
    const shard = new Shard();
    const WAIT_TIMEOUT = 50;

    // Repeated edges while no waiter exists must not create notification debt.
    shard.notify();
    shard.notify();

    const start1 = Date.now();
    await shard.waitForJob(WAIT_TIMEOUT);
    const duration1 = Date.now() - start1;

    const start2 = Date.now();
    await shard.waitForJob(WAIT_TIMEOUT);
    const duration2 = Date.now() - start2;

    expect(duration1).toBeLessThan(10);
    expect(duration2).toBeGreaterThanOrEqual(WAIT_TIMEOUT - 10);
  });

  test('STRESS: multiple pulls racing with pushes - all jobs should be consumed', async () => {
    const QUEUE = 'stress-race-queue';
    const WORKERS = 10;
    const JOBS = 10;
    const TIMEOUT_MS = 200;

    // Start workers pulling (will all find empty queue initially)
    const pullPromises = Array.from({ length: WORKERS }, async (_, i) => {
      const start = Date.now();
      const job = await qm.pull(QUEUE, TIMEOUT_MS);
      return {
        worker: i,
        job,
        duration: Date.now() - start,
        timedOut: job === null,
      };
    });

    // Small delay then push jobs
    await Bun.sleep(5);

    for (let i = 0; i < JOBS; i++) {
      await qm.push(QUEUE, { data: { job: i } });
    }

    const results = await Promise.all(pullPromises);

    const received = results.filter((r) => !r.timedOut);

    expect(received.length).toBe(JOBS);
    const stats = qm.getStats();
    expect(stats.waiting).toBe(0);
  });
});
