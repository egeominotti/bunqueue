import { describe, expect, test } from 'bun:test';
import { BatchAccumulator } from '../src/bunqueue/batch.js';
import { Bunqueue } from '../src/bunqueue/bunqueue.js';
import { DlqRateLimitManager } from '../src/bunqueue/dlq-rate-limit.js';
import { TriggerManager } from '../src/bunqueue/triggers.js';
import { UnrecoverableError } from '../src/errors.js';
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

describe('W3-3: Simple Mode (bunqueue/*) hardening', () => {
  test('dlq-rate-limit uses GetDlqStats and reads response.entries with job.name', async () => {
    const brokerPort = await getSharedBrokerPort();
    const proxy = await startRealTcpProxy({ upstreamPort: brokerPort });
    const qName = uniqueQueue('dlq-mgr');
    const queue = new Queue<{ amount: number }>(qName, { host: '127.0.0.1', port: proxy.port });
    const failedIds = new Set<string>();
    const worker = new Worker<{ amount: number }, void>(
      qName,
      async (job) => {
        if (job.name === 'refund') throw new UnrecoverableError('explicit refund fail');
        throw new Error('charge failed');
      },
      {
        host: '127.0.0.1',
        port: brokerPort,
        pollTimeoutMs: 50,
        heartbeatIntervalS: 0,
      }
    );
    worker.on('failed', (job) => failedIds.add(job.id));

    try {
      await worker.waitUntilReady();
      const since = Date.now() - 1000;
      const chargeJob = await queue.add('charge', { amount: 10 }, { attempts: 1 });
      const refundJob = await queue.add('refund', { amount: 5 }, { attempts: 2 });
      await waitUntil(() => failedIds.has(chargeJob.id) && failedIds.has(refundJob.id));
      await worker.close(false);

      const mark = proxy.commands.length;
      const mgr = new DlqRateLimitManager(queue);
      const stats = await mgr.getDlqStats();
      expect(stats.total).toBe(2);
      expect(proxy.commands.slice(mark)[0].payload).toMatchObject({
        cmd: 'GetDlqStats',
        queue: qName,
      });

      const filtered = await mgr.getDlq({
        jobName: 'charge',
        reason: 'max_attempts_exceeded',
        since,
      });
      expect(filtered).toHaveLength(1);
      expect((filtered[0].job as Record<string, unknown>).id).toBe(chargeJob.id);
    } finally {
      await worker.close(true);
      queue.close();
      await proxy.close();
    }
  });

  test('BatchAccumulator catches sync throw, checks Array.isArray, and rejects post-destroy', async () => {
    const brokerPort = await getSharedBrokerPort();
    const queue = new Queue(uniqueQueue('batch-acc'), { host: '127.0.0.1', port: brokerPort });
    try {
      const [j1, j2, j3, j4] = await queue.addBulk([
        { name: 'b1', data: {} },
        { name: 'b2', data: {} },
        { name: 'b3', data: {} },
        { name: 'b4', data: {} },
      ]);
      const syncThrow = new BatchAccumulator<unknown, number>({
        size: 2,
        timeout: 50,
        processor: () => {
          throw new Error('sync batch boom');
        },
      });
      const proc = syncThrow.buildProcessor();
      const settled = await Promise.allSettled([proc(j1), proc(j2)]);
      expect(
        settled.every((s) => s.status === 'rejected' && s.reason.message === 'sync batch boom')
      ).toBe(true);
      syncThrow.destroy(true);

      const nonArray = new BatchAccumulator<unknown, number>({
        size: 1,
        timeout: 50,
        processor: (async () => 'not-an-array') as unknown as () => Promise<number[]>,
      });
      await expect(nonArray.buildProcessor()(j3)).rejects.toThrow();
      nonArray.destroy();
      await expect(nonArray.buildProcessor()(j4)).rejects.toThrow();
    } finally {
      queue.close();
    }
  });

  test('TriggerManager isolates condition/data throws and catches queue.add rejections', async () => {
    const brokerPort = await getSharedBrokerPort();
    const proxy = await startRealTcpProxy({
      upstreamPort: brokerPort,
      onRequest: (cmd, payload) => {
        if (cmd === 'PUSH' && payload.name === 'c') {
          return { reply: { ok: false, error: 'enqueue failed' } };
        }
        return 'forward';
      },
    });
    const qName = uniqueQueue('trigger-iso');
    const triggerQueue = new Queue(qName, { host: '127.0.0.1', port: proxy.port });
    const worker = new Worker(qName, async () => 'res', {
      host: '127.0.0.1',
      port: brokerPort,
      pollTimeoutMs: 50,
      heartbeatIntervalS: 0,
    });
    const unhandled: unknown[] = [];
    const onUnhandled = (reason: unknown) => unhandled.push(reason);
    process.on('unhandledRejection', onUnhandled);

    const emittedErrors: Error[] = [];
    let completed = false;
    worker.on('error', (err) => emittedErrors.push(err));
    worker.on('completed', () => {
      completed = true;
    });

    try {
      const mgr = new TriggerManager(triggerQueue, worker);
      mgr.add({
        on: 'a',
        create: 'b',
        condition: () => {
          throw new Error('bad');
        },
        data: () => ({}),
      });
      mgr.add({ on: 'a', create: 'c', data: () => ({ ok: 1 }) });

      await worker.waitUntilReady();
      await triggerQueue.add('a', { start: true });
      await waitUntil(() => completed);
      await mgr.drain();
      await sleep(20);
      expect(unhandled).toEqual([]);
      expect(emittedErrors.length).toBeGreaterThanOrEqual(2);
    } finally {
      await worker.close(true);
      triggerQueue.close();
      await proxy.close();
      process.off('unhandledRejection', onUnhandled);
    }
  });

  test('Bunqueue middleware rejects double next() and snapshots array against mid-flight use()', async () => {
    const brokerPort = await getSharedBrokerPort();
    const app = new Bunqueue(uniqueQueue('mw'), {
      processor: async () => 'ok',
      connection: { host: '127.0.0.1', port: brokerPort },
      pollTimeout: 50,
      heartbeatInterval: 0,
    });
    const app2 = new Bunqueue(uniqueQueue('mw2'), {
      processor: async () => 'ok',
      connection: { host: '127.0.0.1', port: brokerPort },
      pollTimeout: 50,
      heartbeatInterval: 0,
    });
    let app2Err: Error | undefined;
    app2.on('failed', (_job, err) => {
      app2Err = err;
    });

    try {
      let registeredLate = false;
      app.use(async (_j, next) => {
        if (!registeredLate) {
          registeredLate = true;
          app.use(async (_j2, n2) => `${await n2()}-late`);
        }
        return next();
      });
      app2.use(async (_j, next) => (await next(), next()));

      await Promise.all([app.worker.waitUntilReady(), app2.worker.waitUntilReady()]);

      const j1 = await app.add('op', {});
      expect(await app.queue.waitForJob<string>(j1.id, 3000)).toBe('ok');
      const j1b = await app.add('op', {});
      expect(await app.queue.waitForJob<string>(j1b.id, 3000)).toBe('ok-late');

      const j2 = await app2.add('op', {}, { attempts: 1 });
      await waitUntil(() => app2Err !== undefined);
      expect(app2Err?.message).toMatch(/next\(\) called multiple times/i);
      expect(await app2.queue.getJobState(j2.id)).toBe('failed');
    } finally {
      await app.close(true);
      await app2.close(true);
    }
  });
});
