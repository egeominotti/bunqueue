/**
 * Legacy entry: Simple Mode cleanup when a processor (or a breaker hook) throws.
 *
 * Mirrors test/repro-bunqueue-sync-throw-cancellation.test.ts of the main client. A
 * processor that threw before returning a Promise skipped the pipeline's settle
 * handlers: the circuit breaker never counted the failure and the job's cancellation
 * registration was never released. A throwing breaker hook skipped the release too.
 */

import { describe, expect, test } from 'bun:test';
import { Bunqueue } from '../src/bunqueue/bunqueue.js';
import type { BunqueueOptions } from '../src/bunqueue/types.js';
import { getSharedBrokerPort, uniqueQueue } from './real-tcp-proxy.js';

const sleep = (ms: number) => new Promise<void>((r) => setTimeout(r, ms));

async function waitUntil(check: () => boolean, timeoutMs = 4000): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (!check()) {
    if (Date.now() >= deadline) throw new Error('waitUntil timed out');
    await sleep(15);
  }
}

interface CancellationInternals {
  cancellation: {
    currentByJob: Map<string, unknown>;
    registrations: Map<AbortController, unknown>;
  };
}

function expectReleased(app: Bunqueue, jobId: string): void {
  const internals = app as unknown as CancellationInternals;
  expect(app.getSignal(jobId)).toBeNull();
  expect(internals.cancellation.currentByJob.size).toBe(0);
  expect(internals.cancellation.registrations.size).toBe(0);
}

async function withApp(options: BunqueueOptions, run: (app: Bunqueue) => Promise<void>) {
  const brokerPort = await getSharedBrokerPort();
  const app = new Bunqueue(uniqueQueue('sync-throw'), {
    connection: { host: '127.0.0.1', port: brokerPort },
    pollTimeout: 50,
    heartbeatInterval: 0,
    ...options,
  });
  try {
    await app.worker.waitUntilReady();
    await run(app);
  } finally {
    await app.close(true);
  }
}

describe('Simple Mode synchronous throw cleanup', () => {
  test('without retry: the breaker counts it and the cancellation is released', async () => {
    const processor = () => {
      throw new Error('synchronous processor failure');
    };
    await withApp({ processor, circuitBreaker: { threshold: 1 } }, async (app) => {
      let failedErr: Error | undefined;
      app.on('failed', (_job, err) => {
        failedErr = err;
      });
      const j = await app.add('fail', {}, { attempts: 1 });
      await waitUntil(() => failedErr !== undefined);
      expect(failedErr?.message).toContain('synchronous processor failure');
      expect(app.getCircuitState()).toBe('open');
      expectReleased(app, j.id);
    });
  });

  test('a synchronous throw from a middleware is handled the same way', async () => {
    await withApp(
      { processor: async () => 'ok', circuitBreaker: { threshold: 1 } },
      async (app) => {
        let failedErr: Error | undefined;
        app.on('failed', (_job, err) => {
          failedErr = err;
        });
        app.use(() => {
          throw new Error('synchronous middleware failure');
        });
        const j = await app.add('fail', {}, { attempts: 1 });
        await waitUntil(() => failedErr !== undefined);
        expect(failedErr?.message).toContain('synchronous middleware failure');
        expect(app.getCircuitState()).toBe('open');
        expectReleased(app, j.id);
      }
    );
  });

  test('a throwing circuit-breaker hook cannot bypass the cancellation release', async () => {
    const options: BunqueueOptions = {
      processor: async () => {
        throw new Error('processor failure');
      },
      circuitBreaker: {
        threshold: 1,
        onOpen: () => {
          throw new Error('user circuit-breaker hook failure');
        },
      },
    };
    await withApp(options, async (app) => {
      let failedErr: Error | undefined;
      app.on('failed', (_job, err) => {
        failedErr = err;
      });
      const j = await app.add('fail', {}, { attempts: 1 });
      await waitUntil(() => failedErr !== undefined);
      expect(app.getCircuitState()).toBe('open');
      expectReleased(app, j.id);
    });
  });

  test('with retry: synchronous throws are retried and the generation released', async () => {
    let calls = 0;
    const processor = () => {
      calls += 1;
      if (calls < 3) throw new Error('retry this synchronous failure');
      return { ok: true };
    };
    const retry = { maxAttempts: 3, delay: 0, strategy: 'fixed' as const };
    await withApp({ processor, retry }, async (app) => {
      const j = await app.add('retry-sync', {});
      expect(await app.queue.waitForJob<{ ok: boolean }>(j.id, 3000)).toEqual({ ok: true });
      expect(calls).toBe(3);
      expectReleased(app, j.id);
    });
  });
});
