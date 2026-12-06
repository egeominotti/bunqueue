import { describe, expect, test } from 'bun:test';
import { PriorityAger } from '../src/bunqueue/aging.js';
import { Bunqueue } from '../src/bunqueue/bunqueue.js';
import { CancellationManager } from '../src/bunqueue/cancellation.js';
import { WorkerCircuitBreaker } from '../src/bunqueue/circuit-breaker.js';
import { DedupDebounceMerger } from '../src/bunqueue/dedup-debounce.js';
import { RateGate } from '../src/bunqueue/rate-gate.js';
import { TtlChecker } from '../src/bunqueue/ttl.js';
import { UnrecoverableError } from '../src/errors.js';
import type { Job } from '../src/job.js';
import type { Queue } from '../src/queue.js';
import type { WorkerBase } from '../src/worker-base.js';

const sleep = (ms: number) => new Promise<void>((r) => setTimeout(r, ms));
const runJob = (app: Bunqueue, j: Job<unknown>) =>
  (app as unknown as { processJob(job: Job<unknown>): Promise<unknown> }).processJob(j);

describe('W3-3b: Simple Mode circuit breaker, rate gate, TTL, dedup, cancel & aging', () => {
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
