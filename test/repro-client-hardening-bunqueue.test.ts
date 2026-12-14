/**
 * Wave 8B RED -> GREEN regressions: Bunqueue Simple Mode & FlowProducer safety.
 * - Item #8a: `executeWithRetry` never retries UnrecoverableError or control-flow errors
 * - Item #8b: Expired TTL jobs fail with `UnrecoverableError` so `attempts > 1` is not retried
 * - Item #8c: Graceful `Bunqueue.close(false)` drains active jobs before destroying cancellation/cb/batchAcc;
 *             force `close(true)` aborts immediately and calls `batchAcc.destroy(true)`
 * - Item #8d: `BatchAccumulator` preserves `null` results and supports `destroy(force)`
 * - Item #13: `planFlows` guards `options.queuesOptions` with `Object.hasOwn` against prototype keys
 */

import { afterEach, describe, expect, test } from 'bun:test';
import {
  Bunqueue,
  DelayedError,
  Queue,
  RateLimitError,
  UNRECOVERABLE_ERROR_BRAND,
  UnrecoverableError,
  WaitingChildrenError,
  WaitingError,
  shutdownManager,
} from '../src/client';
import { BatchAccumulator } from '../src/client/bunqueue/batch';
import { executeWithRetry } from '../src/client/bunqueue/retry';
import { planFlows } from '../src/client/flowPlan';
import type { FlowJobData } from '../src/client/types';

const cleanups: Array<() => void | Promise<void>> = [];

function track(fn: () => void | Promise<void>): void {
  cleanups.push(fn);
}

afterEach(async () => {
  while (cleanups.length > 0) {
    await cleanups.pop()?.();
  }
  shutdownManager();
});

async function waitFor(condition: () => boolean, timeoutMs = 4_000): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (!condition()) {
    if (Date.now() > deadline) throw new Error('Timed out waiting for condition');
    await Bun.sleep(10);
  }
}

describe('Item #8a: executeWithRetry never retries UnrecoverableError or control-flow errors', () => {
  const crossRealmUnrecoverable = Object.assign(new Error('cross-realm fatal'), {
    name: 'UnrecoverableError',
    [UNRECOVERABLE_ERROR_BRAND]: true,
  });

  const nonRetryables: Array<[string, Error]> = [
    ['UnrecoverableError', new UnrecoverableError('permanent')],
    ['branded cross-realm UnrecoverableError', crossRealmUnrecoverable],
    ['DelayedError', new DelayedError('delay-me')],
    ['RateLimitError', new RateLimitError('rate-limited')],
    ['WaitingError', new WaitingError('back-to-wait')],
    ['WaitingChildrenError', new WaitingChildrenError('wait-children')],
  ];

  for (const [label, err] of nonRetryables) {
    test(`rethrows ${label} immediately on attempt 1 without waiting`, async () => {
      let attempts = 0;
      const started = performance.now();
      let caught: unknown;
      try {
        await executeWithRetry(
          async () => {
            attempts++;
            throw err;
          },
          { maxAttempts: 5, delay: 5_000, strategy: 'fixed' }
        );
      } catch (e) {
        caught = e;
      }
      expect(attempts).toBe(1);
      expect(caught).toBe(err);
      expect(performance.now() - started).toBeLessThan(500);
    });
  }
});

describe('Item #8b: Bunqueue TTL expiration fails with UnrecoverableError (no retry)', () => {
  test('expired job with attempts > 1 goes straight to failed without retrying', async () => {
    const app = new Bunqueue<{ v: number }, string>('bq-ttl-unrecoverable', {
      embedded: true,
      autorun: false,
      ttl: { defaultTtl: 40 },
      processor: async () => 'should-not-run',
    });
    track(() => app.close(true));
    await app.queue.obliterateAsync();

    const failedEvents: Array<{ id: string; err: Error }> = [];
    app.on('failed', (job, err) => {
      if (job) failedEvents.push({ id: job.id, err });
    });

    const job = await app.add('expire-me', { v: 1 }, { attempts: 3, backoff: 10 });
    await Bun.sleep(80);

    app.worker.run();
    await waitFor(() => failedEvents.length > 0);
    await Bun.sleep(80);

    expect(failedEvents).toHaveLength(1);
    expect(failedEvents[0].err).toBeInstanceOf(UnrecoverableError);
    expect(failedEvents[0].err.message).toContain('Job expired');
    expect(await app.queue.getJobState(job.id)).toBe('failed');
  });
});

describe('Item #8c: Bunqueue.close(false) drains active jobs vs close(true) aborts immediately', () => {
  test('graceful close(false) does not abort in-flight job signal before worker drains', async () => {
    let enteredResolve!: () => void;
    const entered = new Promise<void>((r) => {
      enteredResolve = r;
    });
    let releaseJob!: () => void;
    const gate = new Promise<void>((r) => {
      releaseJob = r;
    });

    let abortedDuringRun = false;
    const completed: string[] = [];

    const app = new Bunqueue<{ n: number }, string>('bq-graceful-close', {
      embedded: true,
      processor: async (job, ctx) => {
        enteredResolve();
        await gate;
        abortedDuringRun = ctx?.signal.aborted === true || app.isCancelled(job.id);
        return 'finished-cleanly';
      },
    });
    track(() => app.close(true));
    app.on('completed', (job) => completed.push(job.id));

    const job = await app.add('work', { n: 1 });
    await entered;

    const closing = app.close(false);
    // Give close() a tick so any premature cancellation.destroyAll() would have fired
    await Bun.sleep(30);
    expect(app.isCancelled(job.id)).toBe(false);

    releaseJob();
    await closing;

    expect(abortedDuringRun).toBe(false);
    expect(completed).toEqual([job.id]);
    expect(await app.queue.getJobState(job.id)).toBe('completed');
  });

  test('force close(true) aborts in-flight job signal immediately and drops buffered batch without running processor', async () => {
    let processorCalled = 0;
    const app = new Bunqueue<{ n: number }, string>('bq-force-close-batch', {
      embedded: true,
      concurrency: 4,
      batch: {
        size: 10,
        timeout: 60_000,
        processor: async (jobs) => {
          processorCalled++;
          return jobs.map(() => 'ok');
        },
      },
    });
    track(() => app.close(true));

    await app.add('b1', { n: 1 });
    await app.add('b2', { n: 2 });
    // Wait until jobs are pulled and buffered in batchAcc
    await waitFor(() => {
      const acc = (app as unknown as { batchAcc: { buffer: unknown[] } }).batchAcc;
      return acc.buffer.length >= 1;
    });

    await app.close(true);
    await Bun.sleep(40);
    expect(processorCalled).toBe(0);
  });

  test('graceful close(false) drains active batch job arriving from async middleware without waiting for batch.timeout', async () => {
    let enteredMiddleware!: () => void;
    const inMiddleware = new Promise<void>((r) => {
      enteredMiddleware = r;
    });
    let releaseMiddleware!: () => void;
    const middlewareGate = new Promise<void>((r) => {
      releaseMiddleware = r;
    });

    const completed: Array<{ id: string; result: string }> = [];
    const app = new Bunqueue<{ n: number }, string>('bq-graceful-close-batch-middleware', {
      embedded: true,
      concurrency: 2,
      batch: {
        size: 10,
        timeout: 60_000,
        processor: async (jobs) => jobs.map((j) => `batched:${j.data.n}`),
      },
    });
    track(() => app.close(true));
    app.use(async (_job, next) => {
      enteredMiddleware();
      await middlewareGate;
      return next();
    });
    app.on('completed', (job, result) => {
      if (job) completed.push({ id: job.id, result });
    });

    const job = await app.add('delayed-in-mw', { n: 42 });
    await inMiddleware;

    const startedAt = performance.now();
    const closing = app.close(false);
    // Let closeRuntime(false) initiate worker.close(false) + batchAcc.drain() before job enters batchAcc
    await Bun.sleep(25);
    releaseMiddleware();

    const outcome = await Promise.race([
      closing.then(() => 'closed' as const),
      Bun.sleep(1_000).then(() => 'timed-out' as const),
    ]);
    expect(outcome).toBe('closed');
    expect(performance.now() - startedAt).toBeLessThan(1_000);
    expect(completed).toEqual([{ id: job.id, result: 'batched:42' }]);
    expect(await app.queue.getJobState(job.id)).toBe('completed');
  });
});

describe('Item #8d: BatchAccumulator preserves null results and supports destroy(force)', () => {
  type BatchPayload = { tag: string } & FlowJobData;

  test('preserves valid null return values while still mapping missing slots to undefined', async () => {
    const queue = new Queue<BatchPayload>('bq-batch-acc-null', { embedded: true });
    track(() => queue.close());
    await queue.obliterateAsync();
    const [j1, j2, j3, j4] = await Promise.all([
      queue.add('j', { tag: '1' }),
      queue.add('j', { tag: '2' }),
      queue.add('j', { tag: '3' }),
      queue.add('j', { tag: '4' }),
    ]);

    const acc = new BatchAccumulator<{ tag: string }, unknown>({
      size: 4,
      timeout: 5_000,
      processor: async () => [null, 0, false],
    });
    const run = acc.buildProcessor();
    const signal = new AbortController().signal;
    const results = await Promise.all([
      run(j1, { signal }),
      run(j2, { signal }),
      run(j3, { signal }),
      run(j4, { signal }),
    ]);
    expect(results).toEqual([null, 0, false, undefined]);
    expect(results[0]).toBeNull();
  });

  test('destroy(true) rejects buffered items immediately without invoking processor; destroy(false) flushes', async () => {
    const queue = new Queue<BatchPayload>('bq-batch-acc-destroy', { embedded: true });
    track(() => queue.close());
    await queue.obliterateAsync();
    const [f1, f2, g1Job, g2Job] = await Promise.all([
      queue.add('j', { tag: 'f1' }),
      queue.add('j', { tag: 'f2' }),
      queue.add('j', { tag: 'g1' }),
      queue.add('j', { tag: 'g2' }),
    ]);

    let forceProcessorCalls = 0;
    const forceAcc = new BatchAccumulator<{ tag: string }, string>({
      size: 5,
      timeout: 60_000,
      processor: async (jobs) => {
        forceProcessorCalls++;
        return jobs.map(() => 'ok');
      },
    });
    const forceRun = forceAcc.buildProcessor();
    const signal = new AbortController().signal;
    const p1 = Promise.resolve(forceRun(f1, { signal }));
    const p2 = Promise.resolve(forceRun(f2, { signal }));

    forceAcc.destroy(true);

    await expect(p1).rejects.toThrow('BatchAccumulator destroyed');
    await expect(p2).rejects.toThrow('BatchAccumulator destroyed');
    expect(forceProcessorCalls).toBe(0);

    let gracefulProcessorCalls = 0;
    const gracefulAcc = new BatchAccumulator<{ tag: string }, string>({
      size: 5,
      timeout: 60_000,
      processor: async (jobs) => {
        gracefulProcessorCalls++;
        return jobs.map((j) => `done:${j.id}`);
      },
    });
    const gracefulRun = gracefulAcc.buildProcessor();
    const g1 = Promise.resolve(gracefulRun(g1Job, { signal }));
    const g2 = Promise.resolve(gracefulRun(g2Job, { signal }));

    gracefulAcc.destroy(false);

    expect(await Promise.all([g1, g2])).toEqual([`done:${g1Job.id}`, `done:${g2Job.id}`]);
    expect(gracefulProcessorCalls).toBe(1);
  });
});

describe('Item #13: planFlows guards queuesOptions lookup with Object.hasOwn', () => {
  test('ignores prototype properties (constructor, toString, __proto__, custom proto) on queuesOptions', () => {
    const inheritedProto = {
      toString: { priority: 99, attempts: 9 },
      constructor: { priority: 88 },
      poisoned: { priority: 77, delay: 5_000 },
    };
    const queuesOptions = Object.assign(Object.create(inheritedProto) as Record<string, unknown>, {
      legit: { priority: 5 },
    });

    const plan = planFlows(
      [
        { name: 'j1', queueName: 'constructor', data: { a: 1 } },
        { name: 'j2', queueName: 'toString', data: { a: 2 } },
        { name: 'j3', queueName: '__proto__', data: { a: 3 } },
        { name: 'j4', queueName: 'poisoned', data: { a: 4 } },
        { name: 'j5', queueName: 'legit', data: { a: 5 } },
      ],
      { queuesOptions: queuesOptions as Record<string, { priority?: number }> }
    );

    const byName = new Map(plan.batch.jobs.map((j) => [j.queue, j.input]));
    expect(byName.get('constructor')?.priority).toBeUndefined();
    expect(byName.get('toString')?.priority).toBeUndefined();
    expect(byName.get('toString')?.maxAttempts).toBeUndefined();
    expect(byName.get('__proto__')?.priority).toBeUndefined();
    expect(byName.get('poisoned')?.priority).toBeUndefined();
    expect(byName.get('poisoned')?.delay).toBeUndefined();
    expect(byName.get('legit')?.priority).toBe(5);
  });
});
