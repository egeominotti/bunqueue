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
import type { Connection } from '../src/connection.js';
import { Queue } from '../src/queue.js';
import { Worker } from '../src/worker.js';
import { getSharedBrokerPort, startRealTcpProxy, uniqueQueue } from './real-tcp-proxy.js';

const sleep = (ms: number) => new Promise<void>((r) => setTimeout(r, ms));

async function waitUntil(check: () => boolean, timeoutMs = 4000): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (!check()) {
    if (Date.now() >= deadline) throw new Error('waitUntil timed out');
    await sleep(15);
  }
}

describe('Prod v2 #9: Bunqueue close ordering, batch null/force, triggers drain', () => {
  test('BatchAccumulator preserves explicit null results and destroy(true) rejects without calling processor', async () => {
    const brokerPort = await getSharedBrokerPort();
    const queue = new Queue(uniqueQueue('v2-batch'), { host: '127.0.0.1', port: brokerPort });
    try {
      const [j1, j2, j3, f1] = await queue.addBulk([
        { name: 'n1', data: {} },
        { name: 'n2', data: {} },
        { name: 'n3', data: {} },
        { name: 'f1', data: {} },
      ]);
      const nullBatch = new BatchAccumulator<unknown, unknown>({
        size: 3,
        timeout: 1000,
        processor: async () => [null, 0, false],
      });
      const proc = nullBatch.buildProcessor();
      const res = await Promise.all([proc(j1), proc(j2), proc(j3)]);
      expect(res).toEqual([null, 0, false]);
      nullBatch.destroy(true);

      let called = false;
      const forceBatch = new BatchAccumulator<unknown, unknown>({
        size: 5,
        timeout: 60_000,
        processor: async (jobs) => {
          called = true;
          return jobs.map(() => 'ok');
        },
      });
      const pForce = forceBatch.buildProcessor()(f1);
      forceBatch.destroy(true);
      await expect(pForce).rejects.toThrow(/destroyed/i);
      expect(called).toBe(false);
    } finally {
      queue.close();
    }
  });

  test('Bunqueue graceful close(false) keeps cb/batchAcc alive during drain and awaits triggers before queue.close()', async () => {
    const brokerPort = await getSharedBrokerPort();
    const proxy = await startRealTcpProxy({
      upstreamPort: brokerPort,
      onRequest: (cmd, payload) => {
        if (cmd === 'PUSH' && payload.name === 'step2') return { delayMs: 35 };
        return 'forward';
      },
    });
    const qName = uniqueQueue('graceful-v2');
    const observer = new Queue(qName, { host: '127.0.0.1', port: brokerPort });
    const order: string[] = [];
    let cbAliveDuringBatch = false;
    let activeSeen!: () => void;
    const jobActive = new Promise<void>((r) => (activeSeen = r));

    const app = new Bunqueue(qName, {
      batch: {
        size: 10,
        timeout: 50,
        processor: async (jobs) => {
          cbAliveDuringBatch = !(app.cb as unknown as { destroyed?: boolean }).destroyed;
          order.push(`batch:${jobs.length}`);
          return jobs.map(() => 'ok');
        },
      },
      circuitBreaker: { threshold: 5, resetTimeout: 1000 },
      connection: { host: '127.0.0.1', port: proxy.port },
      pollTimeout: 50,
      heartbeatInterval: 0,
    });
    app.trigger({ on: 'step1', create: 'step2', data: () => ({ next: true }) });
    app.on('active', () => activeSeen());

    try {
      await app.worker.waitUntilReady();
      const j1 = await app.add('step1', {});
      await jobActive;

      await app.close(false);
      expect(cbAliveDuringBatch).toBe(true);
      expect(order).toEqual(['batch:1']);
      expect((app.queue.connection as Connection).isClosed).toBe(true);
      expect(await observer.getResult<string>(j1.id)).toBe('ok');
      const waiting = await observer.getWaiting();
      expect(waiting.some((j) => j.name === 'step2')).toBe(true);
    } finally {
      await app.close(true);
      observer.close();
      await proxy.close();
    }
  });

  test('TriggerManager.drain() awaits pending async trigger enqueues', async () => {
    const brokerPort = await getSharedBrokerPort();
    const proxy = await startRealTcpProxy({
      upstreamPort: brokerPort,
      onRequest: (cmd, payload) => {
        if (cmd === 'PUSH' && payload.name === 'b') return { delayMs: 40 };
        return 'forward';
      },
    });
    const qSource = uniqueQueue('trig-src');
    const qDest = uniqueQueue('trig-dest');
    const sourceQueue = new Queue(qSource, { host: '127.0.0.1', port: brokerPort });
    const destQueue = new Queue(qDest, { host: '127.0.0.1', port: proxy.port });
    const destObserver = new Queue(qDest, { host: '127.0.0.1', port: brokerPort });
    let completed = false;
    const worker = new Worker(qSource, async () => 'r', {
      host: '127.0.0.1',
      port: brokerPort,
      pollTimeoutMs: 50,
      heartbeatIntervalS: 0,
    });
    worker.on('completed', () => {
      completed = true;
    });

    try {
      const mgr = new TriggerManager(destQueue, worker);
      mgr.add({ on: 'a', create: 'b', data: () => ({ triggered: true }) });

      await worker.waitUntilReady();
      await sourceQueue.add('a', {});
      await waitUntil(() => completed);
      // Immediately after completion, the delayed trigger PUSH is still in flight.
      expect(await destObserver.count()).toBe(0);
      await mgr.drain();
      const created = await destObserver.getWaiting();
      expect(created.some((j) => j.name === 'b')).toBe(true);
    } finally {
      await worker.close(true);
      sourceQueue.close();
      destQueue.close();
      destObserver.close();
      await proxy.close();
    }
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

    const brokerPort = await getSharedBrokerPort();
    let completed = 0;
    const app = new Bunqueue(uniqueQueue('rg-amort'), {
      processor: async () => 'ok',
      rateLimit: { max: 100, duration: 10_000 },
      concurrency: 5,
      connection: { host: '127.0.0.1', port: brokerPort },
      pollTimeout: 50,
      heartbeatInterval: 0,
    });
    app.on('completed', () => {
      completed += 1;
    });
    const gateInternal = app.rateGate as unknown as { opsSincePrune: number; lastPruneAt: number };
    const initialLastPruneAt = gateInternal.lastPruneAt;
    try {
      await app.worker.waitUntilReady();
      await app.addBulk(Array.from({ length: 20 }, (_, i) => ({ name: 'op', data: { i } })));
      await waitUntil(() => completed === 20);
      expect(gateInternal.opsSincePrune).toBe(19);
      expect(gateInternal.lastPruneAt).toBe(initialLastPruneAt);
    } finally {
      await app.close(true);
    }
  });
});
