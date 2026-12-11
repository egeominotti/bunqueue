/**
 * Unit and wire-encoding tests for BullMQ Parity Block 2 (`KeepJobs` retention):
 * validation, normalization, PUSH/PUSHB/PUSHF/Cron/ACK/ACKB/FAIL framing,
 * Worker retention options, and Simple Mode (Bunqueue) forwarding.
 */

import { describe, expect, test } from 'bun:test';
import { AckBatcher } from '../src/ack-batcher.js';
import { BrokerAdmin } from '../src/admin.js';
import { Bunqueue } from '../src/bunqueue/bunqueue.js';
import type { Connection } from '../src/connection.js';
import type { ConnectionLike, Response } from '../src/connection-types.js';
import { CommandError } from '../src/errors.js';
import { planFlows } from '../src/flow-plan.js';
import { Job } from '../src/job.js';
import {
  hasActiveKeepJobs,
  type KeepJobs,
  type KeepJobsPolicy,
  normalizeKeepJobs,
  resolveKeepJobsOption,
  validateKeepJobs,
} from '../src/keep-jobs.js';
import { Queue } from '../src/queue.js';
import { wireJobOptions } from '../src/types.js';
import { Worker } from '../src/worker.js';
import { buildAckCommand } from '../src/worker-heartbeat.js';
import { buildFailCommand, type WorkerOptions } from '../src/worker-types.js';

const sleep = (ms: number) => new Promise<void>((r) => setTimeout(r, ms));
const noop = async () => 'ok';

const INVALID_POLICIES: unknown[] = [
  'true',
  '10',
  Number.NaN,
  Number.POSITIVE_INFINITY,
  Number.NEGATIVE_INFINITY,
  1.5,
  -2,
  Number.MAX_SAFE_INTEGER + 1,
  [],
  [1],
  { age: -1 },
  { age: Number.NaN },
  { age: Number.POSITIVE_INFINITY },
  { age: '60' },
  { count: -2 },
  { count: 1.5 },
  { count: Number.NaN },
  { count: '5' },
  { limit: 0 },
  { limit: -1 },
  { limit: 1.5 },
  { limit: Number.NaN },
  { limit: '100' },
];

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

describe('KeepJobs validation and normalization', () => {
  test('accepts booleans, safe integers >= -1, and valid KeepJobs objects', () => {
    const valid: unknown[] = [
      undefined,
      null,
      true,
      false,
      -1,
      0,
      1,
      50,
      Number.MAX_SAFE_INTEGER,
      {},
      { age: 0 },
      { age: 3600.5 },
      { count: -1 },
      { count: 0 },
      { count: 100 },
      { limit: 1 },
      { age: 60, count: 100, limit: 500 },
    ];
    for (const value of valid) {
      expect(validateKeepJobs(value, 'removeOnComplete')).toBeNull();
    }
    expect(resolveKeepJobsOption(undefined, 'removeOnComplete')).toBeUndefined();
    expect(resolveKeepJobsOption(null, 'removeOnComplete')).toBe(false);
    expect(resolveKeepJobsOption(-1, 'removeOnComplete')).toBe(false);
    expect(resolveKeepJobsOption(0, 'removeOnComplete')).toBe(0);
    expect(resolveKeepJobsOption(25, 'removeOnComplete')).toBe(25);
    expect(hasActiveKeepJobs(undefined)).toBe(false);
    expect(hasActiveKeepJobs(false)).toBe(false);
    expect(hasActiveKeepJobs(true)).toBe(true);
    expect(hasActiveKeepJobs(0)).toBe(true);
    expect(hasActiveKeepJobs({ count: 0 })).toBe(true);
  });

  test('normalizes objects without mutating caller input and strips unknown/undefined keys', () => {
    const input = { age: 120, count: 50, limit: undefined, extra: 'drop' } as KeepJobs & {
      extra: string;
    };
    const normalized = normalizeKeepJobs(input);
    expect(normalized).toEqual({ age: 120, count: 50 });
    expect(normalized).not.toBe(input);
    expect(input.extra).toBe('drop');
  });

  test('rejects invalid KeepJobs values with descriptive Error messages', () => {
    for (const bad of INVALID_POLICIES) {
      expect(validateKeepJobs(bad, 'removeOnComplete', 'Worker: ')).toMatch(
        /^Worker: removeOnComplete/
      );
      expect(() => resolveKeepJobsOption(bad, 'removeOnFail')).toThrow(/^removeOnFail/);
    }
  });
});

describe('KeepJobs wire encoding for PUSH, PUSHB, PUSHF, and Cron', () => {
  test('forwards normalized policies on Queue.add, addBulk, FlowProducer, scheduler, and BrokerAdmin.addCron', async () => {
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
    const queue = new Queue('keep-wire', { connection: conn });
    const admin = new BrokerAdmin(conn);

    await queue.add('zero', { a: 1 }, { removeOnComplete: 0, removeOnFail: -1 });
    await queue.add(
      'obj',
      { a: 2 },
      {
        removeOnComplete: { age: 3600, count: 100, limit: 250 },
        removeOnFail: { count: 20 },
      }
    );
    expect(sent[0].removeOnComplete).toBe(0);
    expect(sent[0].removeOnFail).toBe(false);
    expect(sent[1].removeOnComplete).toEqual({ age: 3600, count: 100, limit: 250 });
    expect(sent[1].removeOnFail).toEqual({ count: 20 });

    await queue.addBulk([
      { name: 'b1', data: 1, opts: { removeOnComplete: 5 } },
      { name: 'b2', data: 2, opts: { removeOnFail: { age: 60, limit: 10 } } },
    ]);
    const bulkJobs = sent[2].jobs as Array<Record<string, unknown>>;
    expect(bulkJobs[0].removeOnComplete).toBe(5);
    expect(bulkJobs[1].removeOnFail).toEqual({ age: 60, limit: 10 });

    const plan = planFlows(
      [
        {
          name: 'parent',
          queueName: 'keep-wire',
          opts: { removeOnComplete: { count: 10 } },
          children: [{ name: 'child', queueName: 'keep-wire', opts: { removeOnFail: 3 } }],
        },
      ],
      undefined,
      () => `fid-${++seq}`
    );
    expect(plan.jobs[0].input.removeOnFail).toBe(3);
    expect(plan.jobs[1].input.removeOnComplete).toEqual({ count: 10 });

    await queue.upsertJobScheduler(
      'sched-1',
      { every: 60_000 },
      { name: 'tick', opts: { removeOnComplete: { count: 5 }, removeOnFail: 2 } }
    );
    expect((sent[3].jobOptions as Record<string, unknown>).removeOnComplete).toEqual({ count: 5 });
    expect((sent[3].jobOptions as Record<string, unknown>).removeOnFail).toBe(2);

    await admin.addCron({
      name: 'cron-1',
      queue: 'keep-wire',
      repeatEvery: 60_000,
      jobOptions: { removeOnComplete: 0, removeOnFail: { age: 300, count: 10 } },
    });
    expect((sent[4].jobOptions as Record<string, unknown>).removeOnComplete).toBe(0);
    expect((sent[4].jobOptions as Record<string, unknown>).removeOnFail).toEqual({
      age: 300,
      count: 10,
    });

    const reflected = new Job({
      id: '99',
      queue: 'keep-wire',
      data: {},
      removeOnComplete: { count: 7 },
      removeOnFail: 0,
    });
    expect(reflected.opts.removeOnComplete).toEqual({ count: 7 });
    expect(reflected.opts.removeOnFail).toBe(0);
  });

  test('rejects invalid retention policies before sending any command', async () => {
    const { conn, sent } = mockConnection(() => ({ ok: true, id: '1', ids: ['1'] }));
    const queue = new Queue('keep-invalid', { connection: conn });
    const admin = new BrokerAdmin(conn);

    for (const bad of INVALID_POLICIES) {
      const policy = bad as KeepJobsPolicy;
      expect(() => wireJobOptions({ removeOnComplete: policy })).toThrow(/removeOnComplete/);
      await expect(queue.add('a', 1, { removeOnComplete: policy })).rejects.toThrow(
        /removeOnComplete/
      );
      await expect(
        queue.addBulk([{ name: 'a', data: 1, opts: { removeOnFail: policy } }])
      ).rejects.toThrow(/jobs\[0\]: removeOnFail/);
      expect(() =>
        planFlows([{ name: 'p', queueName: 'keep-invalid', opts: { removeOnFail: policy } }])
      ).toThrow(/removeOnFail/);
      await expect(
        admin.addCron({
          name: 'c',
          queue: 'keep-invalid',
          repeatEvery: 1000,
          jobOptions: { removeOnComplete: policy },
        })
      ).rejects.toThrow(/jobOptions\.removeOnComplete/);
    }
    expect(sent).toHaveLength(0);
  });
});

describe('KeepJobs wire encoding for ACK, ACKB, and FAIL', () => {
  test('buildAckCommand and buildFailCommand include active policies and omit false/undefined', () => {
    expect('removeOnComplete' in buildAckCommand('j1', 't1', 'ok')).toBe(false);
    expect('removeOnComplete' in buildAckCommand('j1', 't1', 'ok', false)).toBe(false);
    expect(buildAckCommand('j1', 't1', 'ok', true).removeOnComplete).toBe(true);
    expect(buildAckCommand('j1', 't1', 'ok', 0).removeOnComplete).toBe(0);
    expect(buildAckCommand('j1', 't1', 'ok', { count: 5, age: 60 }).removeOnComplete).toEqual({
      count: 5,
      age: 60,
    });

    expect('removeOnFail' in buildFailCommand('j1', 't1', new Error('boom')).command).toBe(false);
    expect('removeOnFail' in buildFailCommand('j1', 't1', new Error('boom'), false).command).toBe(
      false
    );
    expect(buildFailCommand('j1', 't1', new Error('boom'), 0).command.removeOnFail).toBe(0);
    expect(
      buildFailCommand('j1', 't1', new Error('boom'), { count: 3, limit: 100 }).command.removeOnFail
    ).toEqual({ count: 3, limit: 100 });
  });

  test('AckBatcher sends aligned removeOnCompletes when active and preserves policy on ACK fallback', async () => {
    const sent: Array<Record<string, unknown>> = [];
    let failBatchOnce = false;
    const fakeConn = {
      call: async (cmd: Record<string, unknown>) => {
        sent.push(cmd);
        if (cmd.cmd === 'ACKB' && failBatchOnce) {
          failBatchOnce = false;
          throw new CommandError('Job not found');
        }
        return { ok: true };
      },
    } as unknown as Connection;

    const batcher = new AckBatcher(fakeConn, 10, 5000);
    const noopSettled = () => {};

    // Inactive policies omit removeOnCompletes
    batcher.add({ id: 'a1', token: 't1', result: undefined, onSettled: noopSettled });
    batcher.add({
      id: 'a2',
      token: 't2',
      result: undefined,
      removeOnComplete: false,
      onSettled: noopSettled,
    });
    await batcher.flush();
    expect(sent[0].cmd).toBe('ACKB');
    expect('removeOnCompletes' in sent[0]).toBe(false);

    // Mixed active + inactive policies send aligned array with null for inactive slots
    batcher.add({
      id: 'b1',
      token: 't1',
      result: 'r1',
      removeOnComplete: 0,
      onSettled: noopSettled,
    });
    batcher.add({
      id: 'b2',
      token: 't2',
      result: 'r2',
      removeOnComplete: false,
      onSettled: noopSettled,
    });
    batcher.add({
      id: 'b3',
      token: 't3',
      result: 'r3',
      removeOnComplete: { count: 2 },
      onSettled: noopSettled,
    });
    await batcher.flush();
    expect(sent[1].cmd).toBe('ACKB');
    expect(sent[1].removeOnCompletes).toEqual([0, null, { count: 2 }]);

    // Fallback to individual ACK preserves per-item removeOnComplete
    failBatchOnce = true;
    batcher.add({
      id: 'c1',
      token: 't1',
      result: undefined,
      removeOnComplete: { age: 30 },
      onSettled: noopSettled,
    });
    batcher.add({ id: 'c2', token: 't2', result: undefined, onSettled: noopSettled });
    await batcher.flush();
    expect(sent[2].cmd).toBe('ACKB');
    expect(sent[2].removeOnCompletes).toEqual([{ age: 30 }, null]);
    expect(sent[3]).toMatchObject({ cmd: 'ACK', id: 'c1', removeOnComplete: { age: 30 } });
    expect(sent[4].cmd).toBe('ACK');
    expect('removeOnComplete' in sent[4]).toBe(false);
  });
});

describe('Worker and Bunqueue retention options', () => {
  const make = (opts: WorkerOptions) => new Worker('ret-unit', noop, { autorun: false, ...opts });

  test('Worker validates removeOnComplete/removeOnFail and normalizes -1 to false', () => {
    expect(make({ removeOnComplete: 0 }).removeOnComplete).toBe(0);
    expect(make({ removeOnComplete: -1 }).removeOnComplete).toBe(false);
    expect(make({ removeOnFail: { age: 60, count: 10, limit: 50 } }).removeOnFail).toEqual({
      age: 60,
      count: 10,
      limit: 50,
    });

    for (const bad of INVALID_POLICIES) {
      expect(() => make({ removeOnComplete: bad as KeepJobsPolicy })).toThrow(
        /^Worker: removeOnComplete/
      );
      expect(() => make({ removeOnFail: bad as KeepJobsPolicy })).toThrow(/^Worker: removeOnFail/);
    }
  });

  test('live Worker sends removeOnComplete on ACK/ACKB and removeOnFail on FAIL', async () => {
    const runOne = async (
      opts: WorkerOptions,
      processor: () => Promise<unknown>
    ): Promise<Array<Record<string, unknown>>> => {
      const worker = new Worker('ret-live', processor, {
        autorun: false,
        pollTimeoutMs: 0,
        heartbeatIntervalS: 0,
        ...opts,
      });
      const sent: Array<Record<string, unknown>> = [];
      let pulled = false;
      (worker.connection as unknown as { call: Connection['call'] }).call = (async (
        cmd: Record<string, unknown>
      ) => {
        sent.push(cmd);
        if (cmd.cmd === 'PULLB') {
          if (!pulled) {
            pulled = true;
            return {
              ok: true,
              jobs: [{ id: 'j-live', queue: 'ret-live', data: {} }],
              tokens: ['tok-1'],
            };
          }
          return { ok: true, jobs: [], tokens: [] };
        }
        return { ok: true };
      }) as Connection['call'];
      worker.run();
      try {
        await waitFor(() =>
          sent.some((c) => c.cmd === 'ACK' || c.cmd === 'ACKB' || c.cmd === 'FAIL')
        );
        return sent;
      } finally {
        await worker.close(true);
      }
    };

    const ackSent = await runOne({ removeOnComplete: { count: 2 } }, async () => 'done');
    const ackCmd = ackSent.find((c) => c.cmd === 'ACK');
    expect(ackCmd?.removeOnComplete).toEqual({ count: 2 });

    const ackbSent = await runOne(
      { removeOnComplete: 0, ackBatch: { enabled: true, maxSize: 1, maxDelayMs: 5 } },
      async () => 'done'
    );
    const ackbCmd = ackbSent.find((c) => c.cmd === 'ACKB');
    expect(ackbCmd?.removeOnCompletes).toEqual([0]);

    const failSent = await runOne({ removeOnFail: { age: 120, count: 5 } }, async () => {
      throw new Error('fail-live');
    });
    const failCmd = failSent.find((c) => c.cmd === 'FAIL');
    expect(failCmd?.removeOnFail).toEqual({ age: 120, count: 5 });
  });

  test('Bunqueue validates and forwards KeepJobs retention to worker and add()', () => {
    const app = new Bunqueue('simple-keep', {
      processor: noop,
      autorun: false,
      removeOnComplete: { count: 5, age: 60 },
      removeOnFail: 0,
    });
    try {
      expect(app.worker.removeOnComplete).toEqual({ count: 5, age: 60 });
      expect(app.worker.removeOnFail).toBe(0);
    } finally {
      void app.close(true);
    }

    expect(
      () =>
        new Bunqueue('simple-bad', {
          processor: noop,
          autorun: false,
          removeOnComplete: { limit: 0 },
        })
    ).toThrow(/removeOnComplete\.limit/);
  });
});
