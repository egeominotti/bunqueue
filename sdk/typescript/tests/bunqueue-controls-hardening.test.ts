import { describe, expect, test } from 'bun:test';
import { PriorityAger } from '../src/bunqueue/aging.js';
import { Bunqueue } from '../src/bunqueue/bunqueue.js';
import { CancellationManager } from '../src/bunqueue/cancellation.js';
import { WorkerCircuitBreaker } from '../src/bunqueue/circuit-breaker.js';
import { DedupDebounceMerger } from '../src/bunqueue/dedup-debounce.js';
import { RateGate } from '../src/bunqueue/rate-gate.js';
import { TtlChecker } from '../src/bunqueue/ttl.js';
import type { Connection } from '../src/connection.js';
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

describe('W3-3b: Simple Mode circuit breaker, rate gate, TTL, dedup, cancel & aging', () => {
  test('WorkerCircuitBreaker guards open onFailure, isolates hooks, and single-probe gates half-open', async () => {
    const events: string[] = [];
    const worker = new Worker(uniqueQueue('cb-ctrl'), async () => 'ok', { autorun: false });
    worker.on('paused', () => events.push('pause'));
    worker.on('resumed', () => events.push('resume'));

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
    try {
      cb.onFailure();
      cb.onFailure();
      expect([cb.currentState, openCalls, events, worker.isPaused()]).toEqual([
        'open',
        1,
        ['pause'],
        true,
      ]);
      await sleep(45);
      expect([cb.currentState, events, worker.isPaused()]).toEqual([
        'half-open',
        ['pause', 'resume'],
        false,
      ]);
      expect([cb.tryAcquire(), cb.tryAcquire()]).toEqual([true, false]);
      cb.onSuccess();
      expect(cb.currentState).toBe('closed');
    } finally {
      cb.destroy();
      await worker.close(true);
    }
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

    const brokerPort = await getSharedBrokerPort();
    const app = new Bunqueue(uniqueQueue('ttl'), {
      processor: async () => 'ok',
      ttl: { defaultTtl: 20 },
      autorun: false,
      connection: { host: '127.0.0.1', port: brokerPort },
      pollTimeout: 50,
      heartbeatInterval: 0,
    });
    let failedErr: unknown;
    app.on('failed', (_job, err) => {
      failedErr = err;
    });
    try {
      const oldJob = await app.add('x', {}, { attempts: 3 });
      await sleep(35);
      app.worker.run();
      await app.worker.waitUntilReady();
      await waitUntil(() => failedErr !== undefined);
      expect(failedErr).toBeInstanceOf(UnrecoverableError);
      expect(await app.queue.getJobState(oldJob.id)).toBe('failed');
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
    const brokerPort = await getSharedBrokerPort();

    // 1. PriorityAger maxScan cap against the real broker
    const agerProxy = await startRealTcpProxy({ upstreamPort: brokerPort });
    const agerQueue = new Queue(uniqueQueue('ager-cap'), {
      host: '127.0.0.1',
      port: agerProxy.port,
    });
    const ager = new PriorityAger(
      { interval: 40, minAge: 0, boost: 1, maxPriority: 10, maxScan: 2 },
      agerQueue
    );
    try {
      const w1 = await agerQueue.add('w1', {}, { priority: 0 });
      const w2 = await agerQueue.add('w2', {}, { priority: 0 });
      const p1 = await agerQueue.add('p1', {}, { priority: 1 });
      const p2 = await agerQueue.add('p2', {}, { priority: 1 });
      ager.start();
      await waitUntil(
        () => agerProxy.commands.filter((c) => c.cmd === 'ChangePriority').length >= 2
      );
      ager.destroy();
      const boosted = agerProxy.commands
        .filter((c) => c.cmd === 'ChangePriority')
        .map((c) => String(c.payload.id));
      expect(new Set(boosted)).toEqual(new Set([w1.id, w2.id]));
      expect((await agerQueue.getJob(p1.id))?.priority).toBe(1);
      expect((await agerQueue.getJob(p2.id))?.priority).toBe(1);
    } finally {
      ager.destroy();
      agerQueue.close();
      await agerProxy.close();
    }

    // 2. Graceful close keeps cancellation alive until worker drains, then closes queue
    const closeQName = uniqueQueue('close-order');
    let entered!: () => void;
    const jobEntered = new Promise<void>((r) => (entered = r));
    let releaseJob!: () => void;
    const jobHold = new Promise<void>((r) => (releaseJob = r));
    let abortedDuringClose = true;
    let activeJobId = '';

    const app = new Bunqueue(closeQName, {
      processor: async (job) => {
        activeJobId = job.id;
        entered();
        await jobHold;
        abortedDuringClose = Boolean(app.getSignal(job.id)?.aborted);
        return 'drained';
      },
      connection: { host: '127.0.0.1', port: brokerPort },
      pollTimeout: 50,
      heartbeatInterval: 0,
    });
    const observer = new Queue(closeQName, { host: '127.0.0.1', port: brokerPort });
    try {
      await app.worker.waitUntilReady();
      const added = await app.add('live-job', {});
      await jobEntered;
      const closePromise = app.close(false);
      await sleep(30);
      expect(app.getSignal(activeJobId)?.aborted).toBe(false);
      releaseJob();
      await closePromise;
      expect(abortedDuringClose).toBe(false);
      expect((app.queue.connection as Connection).isClosed).toBe(true);
      expect(await observer.getJobState(added.id)).toBe('completed');
    } finally {
      releaseJob();
      await app.close(true);
      observer.close();
    }

    // 3. Single-call cron() issues exactly one Cron command without a follow-up CronGet
    const cronProxy = await startRealTcpProxy({ upstreamPort: brokerPort });
    const cronName = `c1-${Date.now().toString(36)}`;
    const appCron = new Bunqueue(uniqueQueue('cron-one'), {
      processor: async () => 'ok',
      autorun: false,
      connection: { host: '127.0.0.1', port: cronProxy.port },
    });
    try {
      const created = await appCron.cron(cronName, '0 * * * *', { x: 1 });
      expect(created).toMatchObject({ name: cronName, schedule: '0 * * * *' });
      expect(cronProxy.commands.map((c) => c.cmd)).toEqual(['Cron']);
      await appCron.removeCron(cronName);
    } finally {
      await appCron.close(true);
      await cronProxy.close();
    }
  });
});
