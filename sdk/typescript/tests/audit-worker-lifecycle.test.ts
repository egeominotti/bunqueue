/**
 * Focused RED -> GREEN regressions for TypeScript SDK audit bugs #1, #2, #3, #5:
 * - #1: Graceful Worker.close(false) keeps heartbeats alive during drain; close(true) stops immediately.
 * - #2: Cross-entry UNRECOVERABLE_ERROR_BRAND matches Symbol.for('bunqueue.unrecoverable') + legacy fallback.
 * - #3: Simple Mode executeWithRetry does not retry UnrecoverableError.
 * - #5: Legacy Bunqueue.close(false) defers rateGate.destroy() until worker drains.
 */

import { describe, expect, test } from 'bun:test';
import { Bunqueue } from '../src/bunqueue/bunqueue.js';
import { executeWithRetry } from '../src/bunqueue/retry.js';
import {
  isUnrecoverableError,
  UNRECOVERABLE_ERROR_BRAND,
  UnrecoverableError,
} from '../src/errors.js';
import type { Job } from '../src/job.js';
import { Queue } from '../src/queue.js';
import { Worker } from '../src/worker.js';
import { getSharedBrokerPort, startRealTcpProxy, uniqueQueue } from './real-tcp-proxy.js';

const sleep = (ms: number) => new Promise<void>((r) => setTimeout(r, ms));
type Cmd = Record<string, unknown>;

async function waitFor(check: () => boolean, timeoutMs = 5000): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (!check()) {
    if (Date.now() >= deadline) throw new Error('waitFor timed out');
    await sleep(10);
  }
}

describe('Audit #1: Worker graceful vs force close heartbeat lifecycle', () => {
  test('graceful close(false) keeps renewing active leases until delivery finishes', async () => {
    const brokerPort = await getSharedBrokerPort();
    const queueName = uniqueQueue('hb-drain');
    const hbsDuringClose: Cmd[] = [];
    let closing = false;
    const proxy = await startRealTcpProxy({
      upstreamPort: brokerPort,
      onRequest: (cmd, payload) => {
        if (closing && (cmd === 'Heartbeat' || cmd === 'JobHeartbeatB')) {
          hbsDuringClose.push(payload);
        }
        return 'forward';
      },
    });
    const q = new Queue(queueName, { host: '127.0.0.1', port: brokerPort });
    let releaseJob!: () => void;
    let startedJob!: () => void;
    const jobStarted = new Promise<void>((r) => (startedJob = r));
    let deliveredToken = '';
    let deliveredId = '';

    const w = new Worker(
      queueName,
      async (job) => {
        deliveredId = job.id;
        deliveredToken = job.token ?? '';
        startedJob();
        await new Promise<void>((r) => (releaseJob = r));
        return 'ok';
      },
      {
        host: '127.0.0.1',
        port: proxy.port,
        autorun: false,
        heartbeatIntervalS: 0.02,
        pollTimeoutMs: 50,
      }
    );

    try {
      await q.add('drain-job', { ok: true });
      w.run();
      await w.waitUntilReady();
      await jobStarted;

      closing = true;
      const closePromise = w.close(false);
      await sleep(100);
      releaseJob();
      await closePromise;

      expect(hbsDuringClose.some((c) => c.cmd === 'Heartbeat')).toBe(true);
      expect(
        hbsDuringClose.some(
          (c) =>
            c.cmd === 'JobHeartbeatB' &&
            Array.isArray(c.tokens) &&
            c.tokens.includes(deliveredToken)
        )
      ).toBe(true);

      const countAfterClose = hbsDuringClose.length;
      await sleep(60);
      expect(hbsDuringClose.length).toBe(countAfterClose);
      expect(await q.getJobState(deliveredId)).toBe('completed');
    } finally {
      await w.close(true);
      q.close();
      await proxy.close();
    }
  });

  test('force close(true) stops heartbeats immediately', async () => {
    const brokerPort = await getSharedBrokerPort();
    const queueName = uniqueQueue('hb-force');
    const proxy = await startRealTcpProxy({ upstreamPort: brokerPort });
    const q = new Queue(queueName, { host: '127.0.0.1', port: brokerPort });
    let startedJob!: () => void;
    const jobStarted = new Promise<void>((r) => (startedJob = r));

    const w = new Worker(
      queueName,
      async () => {
        startedJob();
        await sleep(500);
        return 'ok';
      },
      {
        host: '127.0.0.1',
        port: proxy.port,
        autorun: false,
        heartbeatIntervalS: 0.02,
        pollTimeoutMs: 50,
      }
    );

    try {
      await q.add('force-job', { ok: true });
      w.run();
      await w.waitUntilReady();
      await jobStarted;

      const t0 = performance.now();
      await w.close(true);
      expect(performance.now() - t0).toBeLessThan(200);
      const countAtClose = proxy.commands.filter(
        (c) => c.cmd === 'Heartbeat' || c.cmd === 'JobHeartbeatB'
      ).length;
      await sleep(80);
      const countAfter = proxy.commands.filter(
        (c) => c.cmd === 'Heartbeat' || c.cmd === 'JobHeartbeatB'
      ).length;
      expect(countAfter).toBe(countAtClose);
    } finally {
      await w.close(true);
      q.close();
      await proxy.close();
    }
  });
});

describe('Audit #2 & #3: UnrecoverableError brand & Simple Mode executeWithRetry', () => {
  test('#2: UNRECOVERABLE_ERROR_BRAND aligns with canonical Symbol.for("bunqueue.unrecoverable")', () => {
    expect(UNRECOVERABLE_ERROR_BRAND as symbol).toBe(Symbol.for('bunqueue.unrecoverable'));
    const sdkErr = new UnrecoverableError('fatal');
    expect(sdkErr[Symbol.for('bunqueue.unrecoverable') as keyof typeof sdkErr]).toBe(true);

    const canonicalBranded = Object.assign(new Error('from-canonical'), {
      [Symbol.for('bunqueue.unrecoverable')]: true,
    });
    expect(isUnrecoverableError(canonicalBranded)).toBe(true);

    const legacyBranded = Object.assign(new Error('from-legacy'), {
      [Symbol.for('bunqueue.UnrecoverableError')]: true,
    });
    expect(isUnrecoverableError(legacyBranded)).toBe(true);

    const suppressed = Object.assign(new Error('not-unrec'), {
      name: 'UnrecoverableError',
      [Symbol.for('bunqueue.unrecoverable')]: false,
    });
    expect(isUnrecoverableError(suppressed)).toBe(false);
  });

  test('#3: executeWithRetry does not retry UnrecoverableError even with retryIf: () => true', async () => {
    let attempts = 0;
    const fatal = new UnrecoverableError('permanent failure');
    await expect(
      executeWithRetry(
        async () => {
          attempts += 1;
          throw fatal;
        },
        { maxAttempts: 5, delay: 1, strategy: 'fixed', retryIf: () => true }
      )
    ).rejects.toBe(fatal);
    expect(attempts).toBe(1);
  });
});

describe('Audit #5: Bunqueue graceful close defers rateGate.destroy()', () => {
  test('in-flight job awaiting rateGate drains cleanly on close(false)', async () => {
    const brokerPort = await getSharedBrokerPort();
    const queueName = uniqueQueue('rg-drain');
    const completed: number[] = [];
    let activeCount = 0;

    const app = new Bunqueue<{ n: number }, number>(queueName, {
      connection: { host: '127.0.0.1', port: brokerPort },
      processor: async (j: Job<{ n: number }>) => j.data.n,
      concurrency: 2,
      rateLimit: { max: 1, duration: 80 },
      autorun: false,
    });
    app.on('active', () => {
      activeCount += 1;
    });
    app.on('completed', (_job: Job<{ n: number }>, result: number) => {
      completed.push(result);
    });

    try {
      const [j1, j2] = await app.addBulk([
        { name: 'op', data: { n: 1 } },
        { name: 'op', data: { n: 2 } },
      ]);
      app.worker.run();
      await app.worker.waitUntilReady();
      // Both jobs are pulled concurrently; job 1 completes immediately while job 2 awaits rateGate.
      await waitFor(() => activeCount === 2 && completed.length === 1);

      await app.close(false);
      expect(completed.sort((a, b) => a - b)).toEqual([1, 2]);
      await expect(app.rateGate!.acquire('')).rejects.toThrow(/destroyed/i);

      const inspect = new Queue(queueName, { host: '127.0.0.1', port: brokerPort });
      try {
        expect(await inspect.getJobState(j1.id)).toBe('completed');
        expect(await inspect.getJobState(j2.id)).toBe('completed');
      } finally {
        inspect.close();
      }
    } finally {
      await app.close(true);
    }
  });

  test('force close(true) immediately aborts in-flight rateGate wait', async () => {
    const brokerPort = await getSharedBrokerPort();
    const queueName = uniqueQueue('rg-force');
    const completed: number[] = [];
    let activeCount = 0;

    const app = new Bunqueue<{ n: number }, number>(queueName, {
      connection: { host: '127.0.0.1', port: brokerPort },
      processor: async (j: Job<{ n: number }>) => j.data.n,
      concurrency: 2,
      rateLimit: { max: 1, duration: 60_000 },
      autorun: false,
    });
    app.on('error', () => {});
    app.on('active', () => {
      activeCount += 1;
    });
    app.on('completed', (_job: Job<{ n: number }>, result: number) => {
      completed.push(result);
    });

    try {
      await app.addBulk([
        { name: 'op', data: { n: 1 } },
        { name: 'op', data: { n: 2 } },
      ]);
      app.worker.run();
      await app.worker.waitUntilReady();
      await waitFor(() => activeCount === 2 && completed.length === 1);

      const t0 = performance.now();
      await app.close(true);
      expect(performance.now() - t0).toBeLessThan(300);
      expect(completed).toHaveLength(1);
      await expect(app.rateGate!.acquire('')).rejects.toThrow(/destroyed/i);
    } finally {
      await app.close(true);
    }
  });
});
