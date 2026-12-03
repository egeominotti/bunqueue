import { describe, expect, test } from 'bun:test';
import { PriorityAger } from '../src/bunqueue/aging.js';
import { BatchAccumulator } from '../src/bunqueue/batch.js';
import { Bunqueue } from '../src/bunqueue/bunqueue.js';
import { CancellationManager } from '../src/bunqueue/cancellation.js';
import { WorkerCircuitBreaker } from '../src/bunqueue/circuit-breaker.js';
import { DedupDebounceMerger } from '../src/bunqueue/dedup-debounce.js';
import { DlqRateLimitManager } from '../src/bunqueue/dlq-rate-limit.js';
import { RateGate } from '../src/bunqueue/rate-gate.js';
import { TriggerManager } from '../src/bunqueue/triggers.js';
import { TtlChecker } from '../src/bunqueue/ttl.js';
import { UnrecoverableError } from '../src/errors.js';
import type { Job } from '../src/job.js';
import type { Queue } from '../src/queue.js';
import type { Worker } from '../src/worker.js';
import type { WorkerBase } from '../src/worker-base.js';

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

  test('WorkerCircuitBreaker guards open onFailure, isolates hooks, and single-probe gates half-open', async () => {
    const events: string[] = [];
    const worker = {
      paused: false,
      pause() {
        this.paused = true;
        events.push('pause');
      },
      resume() {
        this.paused = false;
        events.push('resume');
      },
      isPaused() {
        return this.paused;
      },
    } as unknown as WorkerBase;
    let openCalls = 0;
    const cb = new WorkerCircuitBreaker(
      {
        threshold: 1,
        resetTimeout: 25,
        onOpen: () => {
          openCalls += 1;
          throw new Error('hook boom');
        },
        onHalfOpen: () => {
          throw new Error('half-open hook boom');
        },
      },
      worker
    );
    cb.onFailure();
    cb.onFailure();
    expect([cb.currentState, openCalls, events]).toEqual(['open', 1, ['pause']]);
    await sleep(45);
    expect([cb.currentState, events]).toEqual(['half-open', ['pause', 'resume']]);
    expect([cb.tryAcquire(), cb.tryAcquire()]).toEqual([true, false]);
    cb.onSuccess();
    expect(cb.currentState).toBe('closed');
    cb.destroy();
  });

  test('RateGate abort signal and destroy interrupt sleeping jobs immediately', async () => {
    const gate = new RateGate({ max: 1, duration: 60_000 });
    await gate.acquire('g1');
    const ac = new AbortController();
    const t0 = performance.now();
    const waitAbort = gate.acquire('g1', ac.signal);
    setTimeout(() => ac.abort(), 15);
    await expect(waitAbort).rejects.toThrow();
    expect(performance.now() - t0).toBeLessThan(300);

    const t1 = performance.now();
    const waitDestroy = gate.acquire('g1');
    setTimeout(() => gate.destroy(), 15);
    await expect(waitDestroy).rejects.toThrow();
    expect(performance.now() - t1).toBeLessThan(300);
  });

  test('TTL immutability + UnrecoverableError, Dedup Map/Uint8Array, Cancellation overwrite', async () => {
    const cfg = { defaultTtl: 100, perName: { a: 50 } };
    const checker = new TtlChecker(cfg);
    checker.setDefaultTtl(999);
    checker.setNameTtl('b', 123);
    expect(cfg).toEqual({ defaultTtl: 100, perName: { a: 50 } });

    const app = new Bunqueue('ttl', {
      processor: async () => 'ok',
      ttl: { defaultTtl: 10 },
      autorun: false,
    });
    try {
      const oldJob = {
        id: 'old',
        name: 'x',
        data: {},
        timestamp: Date.now() - 1000,
      } as Job<unknown>;
      expect(await runJob(app, oldJob).catch((e: unknown) => e)).toBeInstanceOf(UnrecoverableError);
    } finally {
      await app.close(true);
    }

    const merger = new DedupDebounceMerger({ ttl: 1000 }, null);
    expect(merger.merge('op', {}, new Map([['a', 1]]))?.deduplication?.id).not.toBe(
      merger.merge('op', {}, new Map([['b', 2]]))?.deduplication?.id
    );
    expect(merger.merge('op', {}, new Uint8Array([1, 2]))?.deduplication?.id).not.toBe(
      merger.merge('op', {}, new Uint8Array([3, 4]))?.deduplication?.id
    );

    const cm = new CancellationManager();
    const first = cm.register('j1');
    cm.cancel('j1', 50);
    const second = cm.register('j1');
    expect([first.signal.aborted, second.signal.aborted]).toEqual([false, false]);
    cm.destroyAll();
  });

  test('PriorityAger maxScan cap, graceful close ordering, and single-call cron()', async () => {
    const boosted: string[] = [];
    const fakeQueue = {
      getJobs: async ({ state }: { state: string }) =>
        state === 'waiting'
          ? [
              { id: 'w1', timestamp: 0, priority: 0 },
              { id: 'w2', timestamp: 0, priority: 0 },
            ]
          : [
              { id: 'p1', timestamp: 0, priority: 1 },
              { id: 'p2', timestamp: 0, priority: 1 },
            ],
      changeJobPriority: async (id: string) => void boosted.push(id),
    } as unknown as Queue<unknown>;
    const ager = new PriorityAger(
      { interval: 5, minAge: 0, boost: 1, maxPriority: 10, maxScan: 2 },
      fakeQueue
    );
    ager.start();
    await sleep(20);
    ager.destroy();
    expect(new Set(boosted)).toEqual(new Set(['w1', 'w2']));

    let abortedDuringClose = false;
    let queueClosed = false;
    const app = new Bunqueue('close-order', { processor: async () => 'ok', autorun: false });
    const ac = app.cancellation.register('live-job');
    (app.worker as unknown as { close: () => Promise<void> }).close = async () => {
      abortedDuringClose = ac.signal.aborted;
      throw new Error('worker close boom');
    };
    (app.queue as unknown as { close: () => void }).close = () => (queueClosed = true);
    await expect(app.close(false)).rejects.toThrow('worker close boom');
    expect([abortedDuringClose, queueClosed]).toEqual([false, true]);

    const calls: string[] = [];
    const appCron = new Bunqueue('cron-one', { processor: async () => 'ok', autorun: false });
    (
      appCron.queue as unknown as { call: (c: { cmd: string }) => Promise<Record<string, unknown>> }
    ).call = async (cmd) => (
      calls.push(cmd.cmd),
      { ok: true, cron: { name: 'c1', schedule: '0 * * * *' } }
    );
    try {
      expect(await appCron.cron('c1', '0 * * * *', { x: 1 })).toEqual({
        name: 'c1',
        schedule: '0 * * * *',
      });
      expect(calls).toEqual(['Cron']);
    } finally {
      await appCron.close(true);
    }
  });
});
