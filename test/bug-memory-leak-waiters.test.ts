/**
 * Memory Leak Fix Verification Tests
 *
 * Issue: eventsManager.ts:56-82
 * Previously, when waitForJobCompletion() timed out, the waiter was marked as cancelled
 * but never removed from the completionWaiters map. If the job never completed,
 * the cancelled waiter would stay in memory forever.
 *
 * FIX: The timeout handler now removes the waiter from the set and cleans up
 * empty sets from the map.
 *
 * These tests verify the fix works correctly by:
 * 1. Creating multiple waiters that timeout
 * 2. Verifying the waiters are removed from memory after timeout
 * 3. Confirming memory stays stable over time
 */

import { describe, test, expect, beforeEach, afterEach } from 'bun:test';
import { QueueManager } from '../src/application/queueManager';
import { EventsManager } from '../src/application/eventsManager';
import { WebhookManager } from '../src/application/webhookManager';
import type { JobId } from '../src/domain/types/job';

type CompletionWaiterState = { cancelled: boolean };
type CompletionWaiterRegistry = Map<string, Set<CompletionWaiterState>>;

function getCompletionWaiters(target: QueueManager | EventsManager): CompletionWaiterRegistry {
  const state = target as unknown as {
    eventsManager?: EventsManager;
    completionWaiters?: CompletionWaiterRegistry;
  };
  const manager = state.eventsManager ?? target;
  return (manager as unknown as { completionWaiters: CompletionWaiterRegistry }).completionWaiters;
}

describe('Fix Verified: Memory Leak in Waiters (eventsManager.ts:56-82)', () => {
  let qm: QueueManager;

  beforeEach(() => {
    qm = new QueueManager();
  });

  afterEach(() => {
    qm.shutdown();
  });

  test('FIXED: cancelled waiters are removed from map on timeout', async () => {
    // Access internal eventsManager via reflection to check state
    const completionWaiters = getCompletionWaiters(qm);

    // Push jobs but DON'T complete them
    const jobs = [];
    for (let i = 0; i < 5; i++) {
      const job = await qm.push('leak-test', { data: { i } });
      jobs.push(job);
    }

    const TIMEOUT_MS = 50;
    const waitPromises = jobs.map((job) => qm.waitForJobCompletion(job.id, TIMEOUT_MS));
    await Promise.all(waitPromises);

    let cancelledWaiters = 0;
    for (const [, waiters] of completionWaiters) {
      for (const waiter of waiters) {
        if (waiter.cancelled) cancelledWaiters++;
      }
    }

    expect(completionWaiters.size).toBe(0);
    expect(cancelledWaiters).toBe(0);
  });

  test('FIXED: no memory leak with orphaned jobs', async () => {
    const completionWaiters = getCompletionWaiters(qm);

    const ORPHAN_COUNT = 100;
    const TIMEOUT_MS = 10;

    const fakeJobIds: bigint[] = [];
    for (let i = 0; i < ORPHAN_COUNT; i++) {
      fakeJobIds.push(BigInt(999999000 + i));
    }

    const waitPromises = fakeJobIds.map((jobId) =>
      // Foreign value: a bigint id, not the branded string JobId.
      qm.waitForJobCompletion(jobId as unknown as JobId, TIMEOUT_MS)
    );

    await Promise.all(waitPromises);

    const mapSizeAfter = completionWaiters.size;
    let remainingEntries = 0;
    for (const [, waiters] of completionWaiters) {
      remainingEntries += waiters.size;
    }

    expect(remainingEntries).toBe(0);
    expect(mapSizeAfter).toBe(0);
  });

  test('SHOWS CLEANUP ONLY ON COMPLETION: jobs that complete are cleaned', async () => {
    const completionWaiters = getCompletionWaiters(qm);

    // Push a job that WILL complete
    const job = await qm.push('complete-test', { data: {} });

    const waitPromise = qm.waitForJobCompletion(job.id, 5000);

    const pulledJob = await qm.pull('complete-test');
    await qm.ack(pulledJob!.id, { result: 'done' });

    const completed = await waitPromise;
    expect(completed).toBe(true);
    expect(completionWaiters.has(String(job.id))).toBe(false);
  });

  test('FIXED: no memory growth in production simulation', async () => {
    const completionWaiters = getCompletionWaiters(qm);

    const ITERATIONS = 10;
    const WAITERS_PER_ITERATION = 20;
    const TIMEOUT_MS = 5;

    for (let iter = 0; iter < ITERATIONS; iter++) {
      const waitPromises = [];
      for (let i = 0; i < WAITERS_PER_ITERATION; i++) {
        const fakeId = BigInt(iter * 1000000 + i);
        // Foreign value: a bigint id, not the branded string JobId.
        waitPromises.push(qm.waitForJobCompletion(fakeId as unknown as JobId, TIMEOUT_MS));
      }

      await Promise.all(waitPromises);

      let totalEntries = 0;
      for (const [, waiters] of completionWaiters) {
        totalEntries += waiters.size;
      }

      expect(totalEntries).toBe(0);
      expect(completionWaiters.size).toBe(0);
    }

    let finalEntries = 0;
    for (const [, waiters] of completionWaiters) {
      finalEntries += waiters.size;
    }

    expect(finalEntries).toBe(0);
  });
});

describe('EventsManager Isolated Tests', () => {
  test('UNIT: waitForJobCompletion properly cleans up on timeout', async () => {
    const webhookManager = new WebhookManager();
    const eventsManager = new EventsManager(webhookManager);
    const completionWaiters = getCompletionWaiters(eventsManager);

    const fakeJobId = BigInt(123456);
    const TIMEOUT_MS = 10;

    // Wait for non-existent job
    const result = await eventsManager.waitForJobCompletion(
      // Foreign value: a bigint id, not the branded string JobId.
      fakeJobId as unknown as JobId,
      TIMEOUT_MS
    );

    expect(result).toBe(false); // Timed out

    // Check internal state - should be cleaned up
    const waitersSet = completionWaiters.get(String(fakeJobId));
    expect(waitersSet).toBeUndefined();
    expect(completionWaiters.size).toBe(0);

    // Cleanup
    eventsManager.clear();
  });
});
