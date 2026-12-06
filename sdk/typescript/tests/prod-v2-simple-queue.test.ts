/**
 * RED -> GREEN regressions for TypeScript SDK production-grade v2 Findings #9 & #10:
 * - #9: Bunqueue graceful/force close ordering, batch.ts force/null, triggers.ts drain().
 * - #10: RateGate monotonic performance.now(), bounded cardinality, amortized pruning.
 */

import { describe, expect, test } from 'bun:test';
import { BatchAccumulator } from '../src/bunqueue/batch.js';
import { Bunqueue } from '../src/bunqueue/bunqueue.js';
import { RateGate } from '../src/bunqueue/rate-gate.js';
import { TriggerManager } from '../src/bunqueue/triggers.js';
import type { Job } from '../src/job.js';
import type { Queue } from '../src/queue.js';
import type { Worker } from '../src/worker.js';

describe('Prod v2 #9: Bunqueue close ordering, batch null/force, triggers drain', () => {
  test('BatchAccumulator preserves explicit null results and destroy(true) rejects without calling processor', async () => {
    const nullBatch = new BatchAccumulator<unknown, unknown>({
      size: 3,
      timeout: 1000,
      processor: async () => [null, 0, false],
    });
    const proc = nullBatch.buildProcessor();
    const res = await Promise.all([
      proc({ id: '1' } as Job<unknown>),
      proc({ id: '2' } as Job<unknown>),
      proc({ id: '3' } as Job<unknown>),
    ]);
    expect(res).toEqual([null, 0, false]);

    let called = false;
    const forceBatch = new BatchAccumulator<unknown, unknown>({
      size: 5,
      timeout: 60_000,
      processor: async (jobs) => {
        called = true;
        return jobs.map(() => 'ok');
      },
    });
    const pForce = forceBatch.buildProcessor()({ id: 'f1' } as Job<unknown>);
    forceBatch.destroy(true);
    await expect(pForce).rejects.toThrow(/destroyed/i);
    expect(called).toBe(false);
  });

  test('Bunqueue graceful close(false) keeps cb/batchAcc alive during drain and awaits triggers before queue.close()', async () => {
    const order: string[] = [];
    const app = new Bunqueue('graceful-v2', {
      batch: {
        size: 10,
        timeout: 50,
        processor: async (jobs) => {
          order.push(`batch:${jobs.length}`);
          return jobs.map(() => 'ok');
        },
      },
      circuitBreaker: { threshold: 5, resetTimeout: 1000 },
      autorun: false,
    });
    app.trigger({ on: 'step1', create: 'step2', data: () => ({ next: true }) });

    let queueClosed = false;
    (app.queue as unknown as { add: () => Promise<unknown> }).add = async () => {
      await new Promise<void>((r) => setTimeout(r, 25));
      order.push(queueClosed ? 'trigger-after-queue-close' : 'trigger-ok');
      return { id: 't1' };
    };
    (app.queue as unknown as { close: () => void }).close = () => {
      queueClosed = true;
      order.push('queue-close');
    };

    const runJob = (j: Job<unknown>) =>
      (app as unknown as { processJob(job: Job<unknown>): Promise<unknown> }).processJob(j);
    let cbAliveDuringWorkerClose = false;
    let batchResult: unknown;
    (app.worker as unknown as { close: () => Promise<void> }).close = async () => {
      cbAliveDuringWorkerClose = !(app.cb as unknown as { destroyed?: boolean }).destroyed;
      batchResult = await runJob({
        id: 'j1',
        name: 'step1',
        data: {},
        timestamp: Date.now(),
      } as Job<unknown>);
      app.worker.emit('completed', { id: 'j1', name: 'step1', data: {} } as Job<unknown>, 'ok');
    };

    await app.close(false);
    expect(cbAliveDuringWorkerClose).toBe(true);
    expect(batchResult).toBe('ok');
    expect(order).toEqual(['batch:1', 'trigger-ok', 'queue-close']);
  });

  test('TriggerManager.drain() awaits pending async trigger enqueues', async () => {
    const listeners = new Map<string, Array<(...args: unknown[]) => void>>();
    const worker = {
      on: (e: string, fn: (...a: unknown[]) => void) =>
        listeners.set(e, [...(listeners.get(e) ?? []), fn]),
      listenerCount: () => 0,
      emit: (e: string, ...args: unknown[]) => {
        for (const fn of listeners.get(e) ?? []) fn(...args);
      },
    } as unknown as Worker<unknown, unknown>;
    let done = false;
    const mgr = new TriggerManager({} as Queue<unknown>, worker, async () => {
      await new Promise<void>((r) => setTimeout(r, 25));
      done = true;
    });
    mgr.add({ on: 'a', create: 'b', data: () => ({}) });
    worker.emit('completed', { id: '1', name: 'a' } as Job<unknown>, 'r');
    expect(done).toBe(false);
    await mgr.drain();
    expect(done).toBe(true);
  });
});

describe('Prod v2 #10: RateGate monotonic clock, bounded cardinality & amortized pruning', () => {
  test('uses monotonic performance.now(), caps windows cardinality, and amortizes pruning', async () => {
    const gate = new RateGate({ max: 1, duration: 20 });
    await gate.acquire('mono');
    const origDateNow = Date.now;
    Date.now = () => origDateNow() - 3_600_000;
    try {
      const t0 = performance.now();
      await gate.acquire('mono');
      expect(performance.now() - t0).toBeLessThan(200);
    } finally {
      Date.now = origDateNow;
    }

    const bounded = new RateGate({ max: 1, duration: 60_000 });
    for (let i = 0; i < 10_200; i++) await bounded.acquire(`g-${i}`);
    expect(
      (bounded as unknown as { windows: Map<string, number[]> }).windows.size
    ).toBeLessThanOrEqual(10_000);
    bounded.destroy();
    gate.destroy();

    const app = new Bunqueue('rg-amort', {
      processor: async () => 'ok',
      rateLimit: { max: 100, duration: 10_000 },
      autorun: false,
    });
    let pruneCalls = 0;
    const origPrune = app.rateGate!.prune.bind(app.rateGate!);
    app.rateGate!.prune = () => ((pruneCalls += 1), origPrune());
    const runJob = (j: Job<unknown>) =>
      (app as unknown as { processJob(job: Job<unknown>): Promise<unknown> }).processJob(j);
    try {
      for (let i = 0; i < 20; i++) {
        await runJob({ id: `j-${i}`, name: 'op', data: {}, timestamp: Date.now() } as Job<unknown>);
      }
      expect(pruneCalls).toBeLessThan(20);
    } finally {
      await app.close(true);
    }
  });
});
