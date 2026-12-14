/**
 * Repro: Simple Mode timers whose delay lies outside the runtime's timer range.
 *
 * Bun and Node arm a timer whose delay is NaN, Infinity, negative or above 2^31 - 1 ms
 * after about 1 ms. The fake runtime (test/shared-timers-support.ts) records every such
 * delay in `invalid` and, like the real runtime, fires it after 1 ms. Each case asserts
 * that no native timer receives an out-of-range delay and that the feature waits
 * exactly as long as configured: a 30-day wait is neither early nor late.
 */
import { afterEach, describe, expect, test } from 'bun:test';
import { QueueManager } from '../src/application/queueManager';
import { shutdownManager } from '../src/client';
import { PriorityAger } from '../src/client/bunqueue/aging';
import { BatchAccumulator } from '../src/client/bunqueue/batch';
import { CancellationManager } from '../src/client/bunqueue/cancellation';
import { WorkerCircuitBreaker } from '../src/client/bunqueue/circuitBreaker';
import { Queue } from '../src/client/queue/queue';
import type { FlowJobData } from '../src/client/types';
import { Worker } from '../src/client/worker/worker';
import { createTcpServer } from '../src/infrastructure/server/tcp';
import { installFakeTimers, restoreTimers } from './shared-timers-support';
import { RealTcpFaultProxy, type ProxyAction } from './support/real-tcp-fault-proxy';

const realSetTimeout = globalThis.setTimeout;
const realNow = performance.now.bind(performance);
const DAY = 86_400_000;
const LONG = 30 * DAY; // above the 2^31 - 1 ms (about 24.8 days) native limit

const cleanups: Array<() => Promise<void> | void> = [];

afterEach(async () => {
  restoreTimers();
  while (cleanups.length > 0) await cleanups.pop()!();
  shutdownManager();
});

async function until(check: () => boolean, label: string, timeoutMs = 3_000): Promise<void> {
  const deadline = realNow() + timeoutMs;
  while (!check()) {
    if (realNow() > deadline) throw new Error(`timed out waiting for ${label}`);
    await new Promise((resolve) => realSetTimeout(resolve, 2));
  }
}

async function realPause(ms: number): Promise<void> {
  await new Promise((resolve) => realSetTimeout(resolve, ms));
}

async function createRealJob(queueName: string) {
  const queue = new Queue<FlowJobData>(queueName, { embedded: true });
  cleanups.push(() => queue.close());
  return await queue.add('row', {});
}

function createRunningRealWorker(queueName: string): Worker {
  const worker = new Worker(queueName, async () => 'ok', {
    embedded: true,
    autorun: false,
    heartbeatInterval: 0,
    skipStalledCheck: true,
    drainDelay: 60_000,
  });
  cleanups.push(() => worker.close(true));
  worker.run();
  return worker;
}

async function createTcpAgingQueue(
  queueName: string,
  onRequest: (cmd: string, payload: Record<string, unknown>) => ProxyAction
) {
  const manager = new QueueManager();
  cleanups.push(() => manager.shutdown());
  const server = createTcpServer(manager, { hostname: '127.0.0.1', port: 0 });
  cleanups.push(() => server.stop());
  const proxy = new RealTcpFaultProxy({
    upstreamPort: server.server.port,
    onRequest: (cmd, payload) => onRequest(cmd, payload),
  });
  cleanups.push(() => proxy.stop());
  const queue = new Queue(queueName, {
    embedded: false,
    connection: {
      host: '127.0.0.1',
      port: proxy.port,
      poolSize: 1,
      pingInterval: 0,
      commandTimeout: Infinity,
    },
  });
  cleanups.push(() => queue.close());
  await queue.getWaitingAsync(0, 1);
  return queue;
}

describe('batch.timeout', () => {
  test('a partial batch waits its whole timeout beyond the timer limit', async () => {
    const realJob = await createRealJob('timer-overflow-batch-long');
    const fake = installFakeTimers();
    const flushed: number[] = [];
    const batch = new BatchAccumulator<FlowJobData, null>({
      size: 10,
      timeout: LONG,
      processor: async (jobs) => {
        flushed.push(jobs.length);
        return jobs.map(() => null);
      },
    });
    void batch.buildProcessor()(realJob);

    expect(fake.invalid).toEqual([]);
    fake.advance(10);
    expect(flushed).toEqual([]);
    fake.advance(LONG - 11);
    expect(flushed).toEqual([]);
    fake.advance(1);
    expect(flushed).toEqual([1]);
    expect(fake.invalid).toEqual([]);
  });

  test('destroy() flushes a long partial batch and leaves no timer armed', async () => {
    const realJob = await createRealJob('timer-overflow-batch-destroy');
    const fake = installFakeTimers();
    const flushed: number[] = [];
    const batch = new BatchAccumulator<FlowJobData, null>({
      size: 10,
      timeout: LONG,
      processor: async (jobs) => {
        flushed.push(jobs.length);
        return jobs.map(() => null);
      },
    });
    void batch.buildProcessor()(realJob);
    fake.advance(DAY);
    batch.destroy();
    expect(flushed).toEqual([1]);
    expect(fake.pending.size).toBe(0);
    expect(fake.invalid).toEqual([]);
  });
});

describe('cancel(jobId, gracePeriodMs)', () => {
  test('a grace period beyond the timer limit aborts at its deadline', () => {
    const fake = installFakeTimers();
    const manager = new CancellationManager();
    const controller = manager.register('job');
    manager.cancel('job', LONG);

    expect(fake.invalid).toEqual([]);
    fake.advance(10);
    expect(controller.signal.aborted).toBe(false);
    fake.advance(LONG - 11);
    expect(controller.signal.aborted).toBe(false);
    fake.advance(1);
    expect(controller.signal.aborted).toBe(true);
  });

  test('a shorter grace still advances a long one, and unregister clears it', () => {
    const fake = installFakeTimers();
    const manager = new CancellationManager();
    const first = manager.register('first');
    manager.cancel('first', LONG);
    manager.cancel('first', 1_000);
    fake.advance(1_000);
    expect(first.signal.aborted).toBe(true);

    const second = manager.register('second');
    manager.cancel('second', LONG);
    manager.unregister('second', second);
    expect(fake.pending.size).toBe(0);
    expect(fake.invalid).toEqual([]);
  });
});

describe('circuitBreaker.resetTimeout', () => {
  test('a reset timeout beyond the timer limit keeps the circuit open until it elapses', () => {
    const worker = createRunningRealWorker('timer-overflow-cb-long');
    const fake = installFakeTimers();
    const breaker = new WorkerCircuitBreaker({ threshold: 1, resetTimeout: LONG }, worker);
    cleanups.push(() => breaker.destroy());
    breaker.onFailure();
    expect(breaker.currentState).toBe('open');
    expect(worker.isPaused()).toBe(true);

    expect(fake.invalid).toEqual([]);
    fake.advance(10);
    expect(breaker.currentState).toBe('open');
    fake.advance(LONG - 11);
    expect(breaker.currentState).toBe('open');
    expect(worker.isPaused()).toBe(true);
    fake.advance(1);
    expect(breaker.currentState).toBe('half-open');
    expect(worker.isPaused()).toBe(false);
  });

  test('resetTimeout: Infinity stays open until resetCircuit()', () => {
    const worker = createRunningRealWorker('timer-overflow-cb-inf');
    const fake = installFakeTimers();
    const breaker = new WorkerCircuitBreaker({ threshold: 1, resetTimeout: Infinity }, worker);
    cleanups.push(() => breaker.destroy());
    breaker.onFailure();

    expect(fake.invalid).toEqual([]);
    fake.advance(365 * DAY);
    expect(breaker.currentState).toBe('open');
    expect(worker.isPaused()).toBe(true);
    expect(fake.pending.size).toBe(0);

    breaker.reset();
    expect(breaker.currentState).toBe('closed');
    expect(worker.isPaused()).toBe(false);
  });

  test('destroy() clears a long reset timer', () => {
    const worker = createRunningRealWorker('timer-overflow-cb-destroy');
    const fake = installFakeTimers();
    const breaker = new WorkerCircuitBreaker({ threshold: 1, resetTimeout: LONG }, worker);
    breaker.onFailure();
    fake.advance(DAY);
    breaker.destroy();
    expect(fake.pending.size).toBe(0);
    fake.advance(LONG);
    expect(breaker.currentState).toBe('open');
  });
});

describe('priorityAging.interval', () => {
  test('an interval beyond the timer limit ticks once per interval', async () => {
    let warmup = true;
    let waitingQueries = 0;
    const queue = await createTcpAgingQueue('timer-overflow-aging-long', (cmd, payload) => {
      if (!warmup && cmd === 'GetJobs' && payload.state === 'waiting') waitingQueries++;
      return 'forward';
    });
    warmup = false;

    const fake = installFakeTimers();
    const ager = new PriorityAger({ interval: LONG }, queue);
    ager.start();
    try {
      expect(fake.invalid).toEqual([]);
      fake.advance(10);
      await realPause(10);
      expect(waitingQueries).toBe(0);
      fake.advance(LONG - 11);
      await realPause(10);
      expect(waitingQueries).toBe(0);
      fake.advance(1);
      await until(() => waitingQueries === 1, 'first aging tick waiting query');
      // Let both GetJobs TCP responses settle so inFlight clears before the next tick.
      await realPause(25);
      fake.advance(LONG);
      await until(() => waitingQueries === 2, 'second aging tick waiting query');
    } finally {
      ager.destroy();
    }
    expect(fake.pending.size).toBe(0);
    expect(fake.invalid).toEqual([]);
  });

  test('a tick whose job query fails is skipped without an unhandled rejection', async () => {
    let warmup = true;
    let waitingQueries = 0;
    const queue = await createTcpAgingQueue('timer-overflow-aging-fail', (cmd, payload) => {
      if (!warmup && cmd === 'GetJobs') {
        if (payload.state === 'waiting') waitingQueries++;
        return { reply: { ok: false, error: 'transient query failure' } };
      }
      return 'forward';
    });
    warmup = false;

    const fake = installFakeTimers();
    const ager = new PriorityAger({ interval: 1_000 }, queue);
    ager.start();
    try {
      fake.advance(1_000);
      await until(() => waitingQueries === 1, 'first failing aging tick');
      await realPause(20);
      fake.advance(1_000);
      await until(() => waitingQueries === 2, 'second failing aging tick');
      // A rejected tick surfaces here as an unhandled error that fails this test.
      await realPause(20);
      expect(waitingQueries).toBe(2);
    } finally {
      ager.destroy();
    }
  });
});
