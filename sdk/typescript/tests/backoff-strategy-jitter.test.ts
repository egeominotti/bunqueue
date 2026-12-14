/**
 * Unit and wire-encoding tests for BullMQ Parity Block 3:
 * `BackoffOptions.jitter`, custom `BackoffOptions.type`, `FAIL.retryDelay`,
 * `WorkerOptions.settings.backoffStrategy`, `Bunqueue` forwarding, and validation.
 */

import { describe, expect, test } from 'bun:test';
import { BrokerAdmin } from '../src/admin.js';
import { Bunqueue } from '../src/bunqueue/bunqueue.js';
import { Connection } from '../src/connection.js';
import { UnrecoverableError } from '../src/errors.js';
import { planFlows } from '../src/flow-plan.js';
import { Job } from '../src/job.js';
import { Queue } from '../src/queue.js';
import type { PulledJobsResponse } from '../src/responses.js';
import {
  type BackoffOptions,
  type JobOptions,
  normalizeBackoffOption,
  wireJobOptions,
} from '../src/types.js';
import { Worker } from '../src/worker.js';
import {
  type AdvancedWorkerOptions,
  type BackoffStrategy,
  buildFailCommand,
  type WorkerOptions,
} from '../src/worker-types.js';
import { getSharedBrokerPort, startRealTcpProxy, uniqueQueue } from './real-tcp-proxy.js';

const sleep = (ms: number) => new Promise<void>((r) => setTimeout(r, ms));
const noop = async () => 'ok';

async function waitFor(check: () => boolean, timeoutMs = 5000): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (!check()) {
    if (Date.now() >= deadline) throw new Error('waitFor timed out');
    await sleep(15);
  }
}

async function runFailedJob(opts: {
  queuePrefix: string;
  jobOpts?: JobOptions;
  seedFailures?: number;
  workerOpts?: WorkerOptions;
  processor: () => Promise<unknown>;
}): Promise<{
  jobId: string;
  sent: Array<Record<string, unknown>>;
  errors: Error[];
  failedEvents: Array<{ job: Job; error: Error }>;
}> {
  const brokerPort = await getSharedBrokerPort();
  const queueName = uniqueQueue(opts.queuePrefix);
  const proxy = await startRealTcpProxy({ upstreamPort: brokerPort });
  const queue = new Queue(queueName, { host: '127.0.0.1', port: brokerPort });
  const seedConn = new Connection({ host: '127.0.0.1', port: brokerPort });
  const errors: Error[] = [];
  const failedEvents: Array<{ job: Job; error: Error }> = [];

  const worker = new Worker(queueName, opts.processor, {
    host: '127.0.0.1',
    port: proxy.port,
    autorun: false,
    pollTimeoutMs: 50,
    heartbeatIntervalS: 0,
    ...opts.workerOpts,
  });
  worker.on('error', (err) => errors.push(err));
  worker.on('failed', (job, error) => {
    failedEvents.push({ job, error });
    worker.pause();
  });

  try {
    const job = await queue.add('fail-job', { v: 1 }, opts.jobOpts);
    for (let i = 0; i < (opts.seedFailures ?? 0); i++) {
      const pulled = await seedConn.call<PulledJobsResponse>({
        cmd: 'PULLB',
        queue: queueName,
        count: 1,
        owner: `seed-${i}`,
        timeout: 2000,
      });
      const token = pulled.tokens?.[0];
      if (!pulled.jobs?.[0] || !token) throw new Error('expected seeded job from PULLB');
      await seedConn.call({
        cmd: 'FAIL',
        id: String(pulled.jobs[0].id),
        token,
        error: `seed-fail-${i}`,
        retryDelay: 0,
      });
    }

    worker.run();
    await waitFor(() => proxy.commands.some((c) => c.cmd === 'FAIL') && failedEvents.length > 0);
    return {
      jobId: job.id,
      sent: proxy.commands.map((c) => c.payload),
      errors,
      failedEvents,
    };
  } finally {
    await worker.close(true);
    seedConn.close();
    queue.close();
    await proxy.close();
  }
}

describe('BackoffOptions.jitter and custom type wire serialization', () => {
  test('normalizes valid backoff options without mutating caller input', () => {
    const input: BackoffOptions = {
      type: 'custom-linear',
      delay: 250,
      jitter: -0,
      maxDelay: 10_000,
    };
    const out = normalizeBackoffOption(input) as Record<string, unknown>;
    expect(out).toEqual({
      type: 'custom-linear',
      delay: 250,
      jitter: 0,
      maxDelay: 10_000,
    });
    expect(Object.is(out.jitter, 0)).toBe(true);
    expect(out).not.toBe(input);

    expect(normalizeBackoffOption({ type: 'my-policy' })).toEqual({ type: 'my-policy' });
    expect(normalizeBackoffOption({ type: 'exponential', delay: 100, jitter: 0.5 })).toEqual({
      type: 'exponential',
      delay: 100,
      jitter: 0.5,
    });
    expect(normalizeBackoffOption({ type: 'fixed', delay: 100, jitter: 1 })).toEqual({
      type: 'fixed',
      delay: 100,
      jitter: 1,
    });
    expect(normalizeBackoffOption(500)).toBe(500);
    expect(normalizeBackoffOption(undefined)).toBeUndefined();
  });

  test('rejects invalid backoff.jitter before sending any command', async () => {
    const brokerPort = await getSharedBrokerPort();
    const proxy = await startRealTcpProxy({ upstreamPort: brokerPort });
    const conn = new Connection({ host: '127.0.0.1', port: proxy.port });
    const queueName = uniqueQueue('backoff-invalid');
    const queue = new Queue(queueName, { connection: conn });
    const admin = new BrokerAdmin(conn);

    try {
      for (const badType of ['0.5', null, true, {}, []]) {
        const backoff = { type: 'fixed', delay: 100, jitter: badType as unknown as number };
        expect(() => wireJobOptions({ backoff })).toThrow(TypeError);
        await expect(queue.add('a', 1, { backoff })).rejects.toThrow(TypeError);
      }

      for (const badRange of [
        -0.01,
        -1,
        1.01,
        2,
        Number.NaN,
        Number.POSITIVE_INFINITY,
        Number.NEGATIVE_INFINITY,
      ]) {
        const backoff = { type: 'exponential', delay: 100, jitter: badRange };
        expect(() => wireJobOptions({ backoff })).toThrow(RangeError);
        await expect(queue.addBulk([{ name: 'a', data: 1, opts: { backoff } }])).rejects.toThrow(
          /jobs\[0\]: backoff\.jitter/
        );
        expect(() => planFlows([{ name: 'p', queueName, opts: { backoff } }])).toThrow(RangeError);
        await expect(
          admin.addCron({
            name: uniqueQueue('bad-cron'),
            queue: queueName,
            repeatEvery: 1000,
            jobOptions: { backoff },
          })
        ).rejects.toThrow(/jobOptions\.backoff\.jitter/);
      }
      expect(proxy.commands).toHaveLength(0);
    } finally {
      conn.close();
      await proxy.close();
    }
  });

  test('forwards jitter and custom backoff type on add, addBulk, flows, scheduler, and addCron', async () => {
    const brokerPort = await getSharedBrokerPort();
    const proxy = await startRealTcpProxy({ upstreamPort: brokerPort });
    const conn = new Connection({ host: '127.0.0.1', port: proxy.port });
    const queueName = uniqueQueue('backoff-wire');
    const schedName = uniqueQueue('sched-backoff');
    const cronName = uniqueQueue('cron-backoff');
    const queue = new Queue(queueName, { connection: conn });
    const admin = new BrokerAdmin(conn);
    let seq = 0;

    try {
      await queue.add('j1', { x: 1 }, { attempts: 3, backoff: { type: 'linear', jitter: 0 } });
      await queue.add(
        'j2',
        { x: 2 },
        { attempts: 4, backoff: { type: 'exponential', delay: 200, jitter: 0.25, maxDelay: 5000 } }
      );
      expect(proxy.commands[0]?.payload.backoff).toEqual({ type: 'linear', jitter: 0 });
      expect(proxy.commands[1]?.payload.backoff).toEqual({
        type: 'exponential',
        delay: 200,
        jitter: 0.25,
        maxDelay: 5000,
      });

      await queue.addBulk([
        { name: 'b1', data: 1, opts: { backoff: { type: 'custom-a', delay: 100, jitter: 0.5 } } },
      ]);
      const bulkJobs = proxy.commands[2]?.payload.jobs as Array<Record<string, unknown>>;
      expect(bulkJobs[0].backoff).toEqual({ type: 'custom-a', delay: 100, jitter: 0.5 });

      const plan = planFlows(
        [
          {
            name: 'parent',
            queueName,
            opts: { backoff: { type: 'custom-flow', jitter: 0 } },
          },
        ],
        undefined,
        () => `fid-${++seq}`
      );
      expect(plan.jobs[0].input.backoff).toEqual({ type: 'custom-flow', jitter: 0 });

      await queue.upsertJobScheduler(
        schedName,
        { every: 60_000 },
        { name: 'tick', opts: { backoff: { type: 'custom-sched', delay: 50, jitter: 0.1 } } }
      );
      expect((proxy.commands[3]?.payload.jobOptions as Record<string, unknown>).backoff).toEqual({
        type: 'custom-sched',
        delay: 50,
        jitter: 0.1,
      });

      await admin.addCron({
        name: cronName,
        queue: queueName,
        repeatEvery: 60_000,
        jobOptions: {
          backoff: { type: 'custom-cron', delay: 300, jitter: 0.75, maxDelay: 3000 },
        },
      });
      expect((proxy.commands[4]?.payload.jobOptions as Record<string, unknown>).backoff).toEqual({
        type: 'custom-cron',
        delay: 300,
        jitter: 0.75,
        maxDelay: 3000,
      });
    } finally {
      await admin.deleteCron(schedName).catch(() => {});
      await admin.deleteCron(cronName).catch(() => {});
      conn.close();
      await proxy.close();
    }
  });

  test('Job.opts.backoff reflects raw.backoffConfig with fallback to raw.backoff', () => {
    const withConfig = new Job({
      id: '1',
      queue: 'q',
      data: {},
      backoff: 1000,
      backoffConfig: { type: 'custom-x', delay: 200, jitter: 0.25, maxDelay: 4000 },
    });
    expect(withConfig.opts.backoff).toEqual({
      type: 'custom-x',
      delay: 200,
      jitter: 0.25,
      maxDelay: 4000,
    });

    const withNumeric = new Job({
      id: '2',
      queue: 'q',
      data: {},
      backoff: 750,
      backoffConfig: null,
    });
    expect(withNumeric.opts.backoff).toBe(750);

    const withObjectBackoff = new Job({
      id: '3',
      queue: 'q',
      data: {},
      backoff: { type: 'fixed', delay: 100, jitter: 0 },
    });
    expect(withObjectBackoff.opts.backoff).toEqual({ type: 'fixed', delay: 100, jitter: 0 });

    const withoutBackoff = new Job({ id: '4', queue: 'q', data: {} });
    expect('backoff' in withoutBackoff.opts).toBe(false);
  });
});

describe('buildFailCommand retryDelay and forceUnrecoverable', () => {
  test('includes finite non-negative retryDelay and omits it when unrecoverable', () => {
    const c1 = buildFailCommand('j1', 't1', new Error('boom'), undefined, 150.6);
    expect(c1.command.retryDelay).toBe(151);
    expect('unrecoverable' in c1.command).toBe(false);

    const cZero = buildFailCommand('j1', 't1', new Error('boom'), undefined, -0);
    expect(Object.is(cZero.command.retryDelay, 0)).toBe(true);

    const cForced = buildFailCommand('j1', 't1', new Error('boom'), undefined, 500, true);
    expect(cForced.command.unrecoverable).toBe(true);
    expect('retryDelay' in cForced.command).toBe(false);

    const cUnrec = buildFailCommand('j1', 't1', new UnrecoverableError('poison'), undefined, 500);
    expect(cUnrec.command.unrecoverable).toBe(true);
    expect('retryDelay' in cUnrec.command).toBe(false);

    const cInvalid = buildFailCommand('j1', 't1', new Error('boom'), undefined, -1);
    expect('retryDelay' in cInvalid.command).toBe(false);
  });
});

describe('WorkerOptions.settings.backoffStrategy', () => {
  test('evaluates sync strategy, passes exact args, and sends rounded FAIL.retryDelay', async () => {
    const calls: Array<{ attemptsMade: number; type?: string; msg?: string; jobId?: string }> = [];
    const strategy: BackoffStrategy = (attemptsMade, type, err, job) => {
      calls.push({ attemptsMade, type, msg: err?.message, jobId: job?.id });
      return attemptsMade * 150 + 0.4;
    };

    const { jobId, sent, errors } = await runFailedJob({
      queuePrefix: 'backoff-sync',
      jobOpts: { attempts: 4, backoff: { type: 'linear150', delay: 100 } },
      seedFailures: 1,
      workerOpts: { settings: { backoffStrategy: strategy } },
      processor: async () => {
        throw new Error('transient-sync');
      },
    });

    expect(errors).toHaveLength(0);
    expect(calls).toEqual([{ attemptsMade: 2, type: 'linear150', msg: 'transient-sync', jobId }]);
    const failCmd = sent.find((c) => c.cmd === 'FAIL');
    expect(failCmd?.retryDelay).toBe(300);
    expect('unrecoverable' in (failCmd ?? {})).toBe(false);
  });

  test('evaluates async strategy and supports 0ms immediate retryDelay', async () => {
    const { sent: asyncSent, errors: asyncErrors } = await runFailedJob({
      queuePrefix: 'backoff-async',
      jobOpts: { attempts: 3, backoff: { type: 'custom-async', delay: 500 } },
      workerOpts: {
        settings: {
          backoffStrategy: async (attemptsMade) => {
            await sleep(5);
            return attemptsMade * 250;
          },
        },
      },
      processor: async () => {
        throw new Error('transient-async');
      },
    });
    expect(asyncErrors).toHaveLength(0);
    expect(asyncSent.find((c) => c.cmd === 'FAIL')?.retryDelay).toBe(250);

    const { sent: zeroSent, errors: zeroErrors } = await runFailedJob({
      queuePrefix: 'backoff-zero',
      jobOpts: { attempts: 3, backoff: { type: 'custom-zero', delay: 500 } },
      workerOpts: { settings: { backoffStrategy: () => 0 } },
      processor: async () => {
        throw new Error('retry-now');
      },
    });
    expect(zeroErrors).toHaveLength(0);
    expect(zeroSent.find((c) => c.cmd === 'FAIL')?.retryDelay).toBe(0);
  });

  test('returning -1 sets unrecoverable: true and omits retryDelay', async () => {
    const { sent, errors } = await runFailedJob({
      queuePrefix: 'backoff-abort',
      jobOpts: { attempts: 5, backoff: { type: 'custom-abort', delay: 100 } },
      workerOpts: { settings: { backoffStrategy: () => -1 } },
      processor: async () => {
        throw new Error('abort-retry');
      },
    });

    expect(errors).toHaveLength(0);
    const failCmd = sent.find((c) => c.cmd === 'FAIL');
    expect(failCmd?.unrecoverable).toBe(true);
    expect('retryDelay' in (failCmd ?? {})).toBe(false);
  });

  test('throwing, rejecting, or returning invalid values emits worker error and falls back to broker backoff', async () => {
    const cases: Array<{ name: string; strategy: BackoffStrategy }> = [
      {
        name: 'sync-throw',
        strategy: () => {
          throw new Error('strategy blew up');
        },
      },
      {
        name: 'frozen-throw',
        strategy: () => {
          throw Object.freeze(new Error('frozen error'));
        },
      },
      {
        name: 'async-reject',
        strategy: async () => {
          throw 'string-rejection';
        },
      },
      { name: 'nan', strategy: () => Number.NaN },
      { name: 'infinity', strategy: () => Number.POSITIVE_INFINITY },
      { name: 'neg-two', strategy: () => -2 },
      { name: 'non-number', strategy: () => '100' as unknown as number },
    ];

    for (const tc of cases) {
      const { jobId, sent, errors } = await runFailedJob({
        queuePrefix: `backoff-err-${tc.name}`,
        jobOpts: { attempts: 3, backoff: { type: 'custom-fallback', delay: 100 } },
        workerOpts: { settings: { backoffStrategy: tc.strategy } },
        processor: async () => {
          throw new Error('processor-fail');
        },
      });

      const failCmd = sent.find((c) => c.cmd === 'FAIL');
      expect(failCmd).toBeDefined();
      expect('retryDelay' in (failCmd ?? {})).toBe(false);
      expect('unrecoverable' in (failCmd ?? {})).toBe(false);
      expect(errors).toHaveLength(1);
      const err = errors[0] as Error & { context?: string; jobId?: string };
      expect(err.context).toBe('backoff-strategy');
      expect(err.jobId).toBe(jobId);
    }
  });

  test('bypasses backoffStrategy for built-in types, exhausted attempts, and UnrecoverableError', async () => {
    let invoked = 0;
    const strategy: BackoffStrategy = () => {
      invoked++;
      return 999;
    };

    const bypassJobs: Array<{
      name: string;
      jobOpts: JobOptions;
      seedFailures?: number;
      processor?: () => Promise<unknown>;
    }> = [
      {
        name: 'fixed',
        jobOpts: { attempts: 3, backoff: { type: 'fixed', delay: 100 } },
      },
      {
        name: 'exp',
        jobOpts: { attempts: 3, backoff: { type: 'exponential', delay: 100 } },
      },
      {
        name: 'none',
        jobOpts: { attempts: 3, backoff: 100 },
      },
      {
        name: 'exhausted',
        jobOpts: { attempts: 3, backoff: { type: 'custom-type', delay: 100 } },
        seedFailures: 2,
      },
      {
        name: 'unrec',
        jobOpts: { attempts: 3, backoff: { type: 'custom-type', delay: 100 } },
        processor: async () => {
          throw new UnrecoverableError('permanent');
        },
      },
    ];

    for (const tc of bypassJobs) {
      const { sent, errors } = await runFailedJob({
        queuePrefix: `backoff-bypass-${tc.name}`,
        jobOpts: tc.jobOpts,
        seedFailures: tc.seedFailures,
        workerOpts: { settings: { backoffStrategy: strategy } },
        processor:
          tc.processor ??
          (async () => {
            throw new Error('fail');
          }),
      });
      expect(errors).toHaveLength(0);
      const failCmd = sent.find((c) => c.cmd === 'FAIL');
      expect('retryDelay' in (failCmd ?? {})).toBe(false);
    }

    expect(invoked).toBe(0);
  });
});

describe('Worker and Bunqueue settings validation and forwarding', () => {
  test('validates settings as plain object and settings.backoffStrategy as function', async () => {
    const strategy: BackoffStrategy = (attemptsMade) => attemptsMade * 100;
    const settings: AdvancedWorkerOptions = { backoffStrategy: strategy };

    const w = new Worker('val-ok', noop, { autorun: false, settings });
    const wNullProto = new Worker('val-null-proto', noop, {
      autorun: false,
      settings: Object.assign(Object.create(null) as AdvancedWorkerOptions, {
        backoffStrategy: strategy,
      }),
    });
    const wEmpty = new Worker('val-empty', noop, { autorun: false, settings: {} });
    try {
      expect(w.backoffStrategy).toBe(strategy);
      expect(wNullProto.backoffStrategy).toBe(strategy);
      expect(wEmpty.backoffStrategy).toBeUndefined();
    } finally {
      await w.close(true);
      await wNullProto.close(true);
      await wEmpty.close(true);
    }

    for (const badSettings of [null, [], 'str', 42, true, new Date(), new Map()]) {
      expect(
        () =>
          new Worker('val-bad-obj', noop, {
            autorun: false,
            settings: badSettings as unknown as AdvancedWorkerOptions,
          })
      ).toThrow(TypeError);
    }

    for (const badFn of [null, 123, 'linear', {}, []]) {
      expect(
        () =>
          new Worker('val-bad-fn', noop, {
            autorun: false,
            settings: { backoffStrategy: badFn as unknown as BackoffStrategy },
          })
      ).toThrow(TypeError);
    }
  });

  test('Bunqueue validates and forwards settings.backoffStrategy to its Worker', async () => {
    const strategy: BackoffStrategy = (attemptsMade) => attemptsMade * 50;
    const app = new Bunqueue('simple-backoff', {
      processor: noop,
      autorun: false,
      settings: { backoffStrategy: strategy },
    });
    try {
      expect(app.worker.backoffStrategy).toBe(strategy);
    } finally {
      await app.close(true);
    }

    expect(
      () =>
        new Bunqueue('simple-bad-settings', {
          processor: noop,
          autorun: false,
          settings: 'invalid' as unknown as AdvancedWorkerOptions,
        })
    ).toThrow(TypeError);

    expect(
      () =>
        new Bunqueue('simple-bad-strategy', {
          processor: noop,
          autorun: false,
          settings: { backoffStrategy: 42 as unknown as BackoffStrategy },
        })
    ).toThrow(TypeError);
  });
});
