import { describe, expect, test } from 'bun:test';
import { BatchAccumulator } from '../src/bunqueue/batch.js';
import { Bunqueue } from '../src/bunqueue/bunqueue.js';
import { DlqRateLimitManager } from '../src/bunqueue/dlq-rate-limit.js';
import { TriggerManager } from '../src/bunqueue/triggers.js';
import type { Job } from '../src/job.js';
import type { Queue } from '../src/queue.js';
import type { Worker } from '../src/worker.js';

const sleep = (ms: number) => new Promise<void>((r) => setTimeout(r, ms));
const runJob = (app: Bunqueue, j: Job<unknown>) =>
  (app as unknown as { processJob(job: Job<unknown>): Promise<unknown> }).processJob(j);

describe('W3-3: Simple Mode (bunqueue/*) hardening', () => {
  test('dlq-rate-limit uses GetDlqStats and reads response.entries with job.name', async () => {
    const calls: Array<Record<string, unknown>> = [];
    const queue = {
      name: 'orders',
      async call(cmd: Record<string, unknown>) {
        calls.push(cmd);
        return {
          ok: true,
          jobs: [{ id: 'j1', name: 'charge', data: { amount: 10 } }],
          entries: [
            {
              job: { id: 'j1', name: 'charge', data: { amount: 10 } },
              reason: 'max_attempts',
              enteredAt: 1000,
            },
            {
              job: { id: 'j2', name: 'refund', data: { amount: 5 } },
              reason: 'timeout',
              enteredAt: 500,
            },
          ],
        };
      },
      async getDlqStats() {
        calls.push({ cmd: 'GetDlqStats', queue: 'orders' });
        return { total: 2, byReason: { max_attempts: 2 } };
      },
    } as unknown as Queue<unknown>;
    const mgr = new DlqRateLimitManager(queue);
    expect(await mgr.getDlqStats()).toEqual({ total: 2, byReason: { max_attempts: 2 } });
    expect(calls[0]).toEqual({ cmd: 'GetDlqStats', queue: 'orders' });
    const filtered = await mgr.getDlq({ jobName: 'charge', reason: 'max_attempts', since: 900 });
    expect(filtered).toHaveLength(1);
    expect((filtered[0].job as Record<string, unknown>).id).toBe('j1');
  });

  test('BatchAccumulator catches sync throw, checks Array.isArray, and rejects post-destroy', async () => {
    const syncThrow = new BatchAccumulator<unknown, number>({
      size: 2,
      timeout: 50,
      processor: () => {
        throw new Error('sync batch boom');
      },
    });
    const proc = syncThrow.buildProcessor();
    const settled = await Promise.allSettled([
      proc({ id: '1' } as Job<unknown>),
      proc({ id: '2' } as Job<unknown>),
    ]);
    expect(
      settled.every((s) => s.status === 'rejected' && s.reason.message === 'sync batch boom')
    ).toBe(true);

    const nonArray = new BatchAccumulator<unknown, number>({
      size: 1,
      timeout: 50,
      processor: (async () => 'not-an-array') as unknown as () => Promise<number[]>,
    });
    await expect(nonArray.buildProcessor()({ id: '3' } as Job<unknown>)).rejects.toThrow();
    nonArray.destroy();
    await expect(nonArray.buildProcessor()({ id: '4' } as Job<unknown>)).rejects.toThrow();
  });

  test('TriggerManager isolates condition/data throws and catches queue.add rejections', async () => {
    const unhandled: unknown[] = [];
    const onUnhandled = (reason: unknown) => unhandled.push(reason);
    process.on('unhandledRejection', onUnhandled);
    try {
      const listeners = new Map<string, Array<(...args: unknown[]) => void>>();
      const emittedErrors: Error[] = [];
      const worker = {
        on: (e: string, fn: (...a: unknown[]) => void) =>
          listeners.set(e, [...(listeners.get(e) ?? []), fn]),
        listenerCount: (e: string) => (listeners.get(e) ?? []).length,
        emit(e: string, ...args: unknown[]) {
          if (e === 'error') emittedErrors.push(args[0] as Error);
          for (const fn of listeners.get(e) ?? []) fn(...args);
        },
      } as unknown as Worker<unknown, unknown>;
      worker.on('error', () => {});
      const queue = {
        add: async () => Promise.reject(new Error('enqueue failed')),
      } as unknown as Queue<unknown>;
      const mgr = new TriggerManager(queue, worker);
      mgr.add({
        on: 'a',
        create: 'b',
        condition: () => {
          throw new Error('bad');
        },
        data: () => ({}),
      });
      mgr.add({ on: 'a', create: 'c', data: () => ({ ok: 1 }) });
      expect(() =>
        worker.emit('completed', { id: 'j1', name: 'a' } as Job<unknown>, 'res')
      ).not.toThrow();
      await sleep(20);
      expect(unhandled).toEqual([]);
      expect(emittedErrors.length).toBeGreaterThanOrEqual(2);
    } finally {
      process.off('unhandledRejection', onUnhandled);
    }
  });

  test('Bunqueue middleware rejects double next() and snapshots array against mid-flight use()', async () => {
    const job = {
      id: 'm1',
      name: 'op',
      data: {},
      timestamp: Date.now(),
    } as unknown as Job<unknown>;
    const app = new Bunqueue('mw', { processor: async () => 'ok', autorun: false });
    const app2 = new Bunqueue('mw2', { processor: async () => 'ok', autorun: false });
    try {
      app.use(async (_j, next) => (app.use(async (_j2, n2) => `${await n2()}-late`), next()));
      expect(await runJob(app, job)).toBe('ok');
      app2.use(async (_j, next) => (await next(), next()));
      await expect(runJob(app2, job)).rejects.toThrow(/next\(\) called multiple times/i);
    } finally {
      await app.close(true);
      await app2.close(true);
    }
  });
});
