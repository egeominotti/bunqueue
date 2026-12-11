/**
 * Unit and wire-encoding tests for BullMQ Parity Block 3:
 * `BackoffOptions.jitter`, custom `BackoffOptions.type`, `FAIL.retryDelay`,
 * `WorkerOptions.settings.backoffStrategy`, `Bunqueue` forwarding, and validation.
 */

import { describe, expect, test } from 'bun:test';
import { BrokerAdmin } from '../src/admin.js';
import { Bunqueue } from '../src/bunqueue/bunqueue.js';
import type { Connection } from '../src/connection.js';
import type { ConnectionLike, Response } from '../src/connection-types.js';
import { UnrecoverableError } from '../src/errors.js';
import { planFlows } from '../src/flow-plan.js';
import { Job } from '../src/job.js';
import { Queue } from '../src/queue.js';
import { type BackoffOptions, normalizeBackoffOption, wireJobOptions } from '../src/types.js';
import { Worker } from '../src/worker.js';
import {
  type AdvancedWorkerOptions,
  type BackoffStrategy,
  buildFailCommand,
  type WorkerOptions,
} from '../src/worker-types.js';

const sleep = (ms: number) => new Promise<void>((r) => setTimeout(r, ms));
const noop = async () => 'ok';

async function waitFor(check: () => boolean, timeoutMs = 3000): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (!check()) {
    if (Date.now() >= deadline) throw new Error('waitFor timed out');
    await sleep(15);
  }
}

function mockConnection(responder: (cmd: Record<string, unknown>) => Response) {
  const sent: Array<Record<string, unknown>> = [];
  const conn: ConnectionLike = {
    isConnected: true,
    generation: 1,
    connect: async () => {},
    ping: async () => true,
    close: () => {},
    call: async <R = Response>(cmd: Record<string, unknown> & { cmd: string }) => {
      sent.push(cmd);
      return responder(cmd) as R;
    },
  };
  return { conn, sent };
}

async function runFailedJob(opts: {
  rawJob: Record<string, unknown>;
  workerOpts?: WorkerOptions;
  processor: () => Promise<unknown>;
}): Promise<{
  sent: Array<Record<string, unknown>>;
  errors: Error[];
  failedEvents: Array<{ job: Job; error: Error }>;
}> {
  const worker = new Worker('backoff-live', opts.processor, {
    autorun: false,
    pollTimeoutMs: 0,
    heartbeatIntervalS: 0,
    ...opts.workerOpts,
  });
  const sent: Array<Record<string, unknown>> = [];
  const errors: Error[] = [];
  const failedEvents: Array<{ job: Job; error: Error }> = [];
  worker.on('error', (err) => errors.push(err));
  worker.on('failed', (job, error) => failedEvents.push({ job, error }));

  let pulled = false;
  (worker.connection as unknown as { call: Connection['call'] }).call = (async (
    cmd: Record<string, unknown>
  ) => {
    sent.push(cmd);
    if (cmd.cmd === 'PULLB') {
      if (!pulled) {
        pulled = true;
        return { ok: true, jobs: [opts.rawJob], tokens: ['tok-1'] };
      }
      return { ok: true, jobs: [], tokens: [] };
    }
    return { ok: true };
  }) as Connection['call'];

  worker.run();
  try {
    await waitFor(() => sent.some((c) => c.cmd === 'FAIL'));
    await waitFor(() => failedEvents.length > 0);
    return { sent, errors, failedEvents };
  } finally {
    await worker.close(true);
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
    const { conn, sent } = mockConnection(() => ({ ok: true, id: '1', ids: ['1'] }));
    const queue = new Queue('backoff-invalid', { connection: conn });
    const admin = new BrokerAdmin(conn);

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
      expect(() =>
        planFlows([{ name: 'p', queueName: 'backoff-invalid', opts: { backoff } }])
      ).toThrow(RangeError);
      await expect(
        admin.addCron({
          name: 'c',
          queue: 'backoff-invalid',
          repeatEvery: 1000,
          jobOptions: { backoff },
        })
      ).rejects.toThrow(/jobOptions\.backoff\.jitter/);
    }
    expect(sent).toHaveLength(0);
  });

  test('forwards jitter and custom backoff type on add, addBulk, flows, scheduler, and addCron', async () => {
    let seq = 0;
    const { conn, sent } = mockConnection((cmd) => {
      if (cmd.cmd === 'PUSH') return { ok: true, id: `j-${++seq}` };
      if (cmd.cmd === 'PUSHB') {
        return {
          ok: true,
          ids: Array.from({ length: (cmd.jobs as unknown[]).length }, () => `j-${++seq}`),
        };
      }
      if (cmd.cmd === 'Cron') return { ok: true, cron: { name: cmd.name, queue: cmd.queue } };
      return { ok: true };
    });
    const queue = new Queue('backoff-wire', { connection: conn });
    const admin = new BrokerAdmin(conn);

    await queue.add('j1', { x: 1 }, { attempts: 3, backoff: { type: 'linear', jitter: 0 } });
    await queue.add(
      'j2',
      { x: 2 },
      { attempts: 4, backoff: { type: 'exponential', delay: 200, jitter: 0.25, maxDelay: 5000 } }
    );
    expect(sent[0].backoff).toEqual({ type: 'linear', jitter: 0 });
    expect(sent[1].backoff).toEqual({
      type: 'exponential',
      delay: 200,
      jitter: 0.25,
      maxDelay: 5000,
    });

    await queue.addBulk([
      { name: 'b1', data: 1, opts: { backoff: { type: 'custom-a', delay: 100, jitter: 0.5 } } },
    ]);
    const bulkJobs = sent[2].jobs as Array<Record<string, unknown>>;
    expect(bulkJobs[0].backoff).toEqual({ type: 'custom-a', delay: 100, jitter: 0.5 });

    const plan = planFlows(
      [
        {
          name: 'parent',
          queueName: 'backoff-wire',
          opts: { backoff: { type: 'custom-flow', jitter: 0 } },
        },
      ],
      undefined,
      () => `fid-${++seq}`
    );
    expect(plan.jobs[0].input.backoff).toEqual({ type: 'custom-flow', jitter: 0 });

    await queue.upsertJobScheduler(
      'sched-backoff',
      { every: 60_000 },
      { name: 'tick', opts: { backoff: { type: 'custom-sched', delay: 50, jitter: 0.1 } } }
    );
    expect((sent[3].jobOptions as Record<string, unknown>).backoff).toEqual({
      type: 'custom-sched',
      delay: 50,
      jitter: 0.1,
    });

    await admin.addCron({
      name: 'cron-backoff',
      queue: 'backoff-wire',
      repeatEvery: 60_000,
      jobOptions: { backoff: { type: 'custom-cron', delay: 300, jitter: 0.75, maxDelay: 3000 } },
    });
    expect((sent[4].jobOptions as Record<string, unknown>).backoff).toEqual({
      type: 'custom-cron',
      delay: 300,
      jitter: 0.75,
      maxDelay: 3000,
    });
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

    const { sent, errors } = await runFailedJob({
      rawJob: {
        id: 'j-sync',
        queue: 'backoff-live',
        data: { v: 1 },
        attempts: 1,
        maxAttempts: 4,
        backoffConfig: { type: 'linear150', delay: 100 },
      },
      workerOpts: { settings: { backoffStrategy: strategy } },
      processor: async () => {
        throw new Error('transient-sync');
      },
    });

    expect(errors).toHaveLength(0);
    expect(calls).toEqual([
      { attemptsMade: 2, type: 'linear150', msg: 'transient-sync', jobId: 'j-sync' },
    ]);
    const failCmd = sent.find((c) => c.cmd === 'FAIL');
    expect(failCmd?.retryDelay).toBe(300);
    expect('unrecoverable' in (failCmd ?? {})).toBe(false);
  });

  test('evaluates async strategy and supports 0ms immediate retryDelay', async () => {
    const { sent: asyncSent, errors: asyncErrors } = await runFailedJob({
      rawJob: {
        id: 'j-async',
        queue: 'backoff-live',
        data: {},
        attempts: 0,
        maxAttempts: 3,
        backoffConfig: { type: 'custom-async', delay: 500 },
      },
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
      rawJob: {
        id: 'j-zero',
        queue: 'backoff-live',
        data: {},
        attempts: 0,
        maxAttempts: 3,
        backoffConfig: { type: 'custom-zero', delay: 500 },
      },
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
      rawJob: {
        id: 'j-abort',
        queue: 'backoff-live',
        data: {},
        attempts: 0,
        maxAttempts: 5,
        backoffConfig: { type: 'custom-abort', delay: 100 },
      },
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
      const { sent, errors } = await runFailedJob({
        rawJob: {
          id: `j-${tc.name}`,
          queue: 'backoff-live',
          data: {},
          attempts: 0,
          maxAttempts: 3,
          backoffConfig: { type: 'custom-fallback', delay: 100 },
        },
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
      expect(err.jobId).toBe(`j-${tc.name}`);
    }
  });

  test('bypasses backoffStrategy for built-in types, exhausted attempts, and UnrecoverableError', async () => {
    let invoked = 0;
    const strategy: BackoffStrategy = () => {
      invoked++;
      return 999;
    };

    const bypassJobs: Array<{
      rawJob: Record<string, unknown>;
      processor?: () => Promise<unknown>;
    }> = [
      {
        rawJob: {
          id: 'b-fixed',
          queue: 'backoff-live',
          data: {},
          attempts: 0,
          maxAttempts: 3,
          backoffConfig: { type: 'fixed', delay: 100 },
        },
      },
      {
        rawJob: {
          id: 'b-exp',
          queue: 'backoff-live',
          data: {},
          attempts: 0,
          maxAttempts: 3,
          backoffConfig: { type: 'exponential', delay: 100 },
        },
      },
      {
        rawJob: {
          id: 'b-none',
          queue: 'backoff-live',
          data: {},
          attempts: 0,
          maxAttempts: 3,
          backoff: 100,
        },
      },
      {
        rawJob: {
          id: 'b-exhausted',
          queue: 'backoff-live',
          data: {},
          attempts: 2,
          maxAttempts: 3,
          backoffConfig: { type: 'custom-type', delay: 100 },
        },
      },
      {
        rawJob: {
          id: 'b-unrec',
          queue: 'backoff-live',
          data: {},
          attempts: 0,
          maxAttempts: 3,
          backoffConfig: { type: 'custom-type', delay: 100 },
        },
        processor: async () => {
          throw new UnrecoverableError('permanent');
        },
      },
    ];

    for (const tc of bypassJobs) {
      const { sent, errors } = await runFailedJob({
        rawJob: tc.rawJob,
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
  test('validates settings as plain object and settings.backoffStrategy as function', () => {
    const strategy: BackoffStrategy = (attemptsMade) => attemptsMade * 100;
    const settings: AdvancedWorkerOptions = { backoffStrategy: strategy };

    const w = new Worker('val-ok', noop, { autorun: false, settings });
    expect(w.backoffStrategy).toBe(strategy);

    const wNullProto = new Worker('val-null-proto', noop, {
      autorun: false,
      settings: Object.assign(Object.create(null) as AdvancedWorkerOptions, {
        backoffStrategy: strategy,
      }),
    });
    expect(wNullProto.backoffStrategy).toBe(strategy);

    const wEmpty = new Worker('val-empty', noop, { autorun: false, settings: {} });
    expect(wEmpty.backoffStrategy).toBeUndefined();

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

  test('Bunqueue validates and forwards settings.backoffStrategy to its Worker', () => {
    const strategy: BackoffStrategy = (attemptsMade) => attemptsMade * 50;
    const app = new Bunqueue('simple-backoff', {
      processor: noop,
      autorun: false,
      settings: { backoffStrategy: strategy },
    });
    try {
      expect(app.worker.backoffStrategy).toBe(strategy);
    } finally {
      void app.close(true);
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
