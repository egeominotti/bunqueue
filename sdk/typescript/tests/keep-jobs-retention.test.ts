/**
 * Unit and wire-encoding tests for BullMQ Parity Block 2 (`KeepJobs` retention):
 * validation, normalization, PUSH/PUSHB/PUSHF/Cron/ACK/ACKB/FAIL framing,
 * Worker retention options, and Simple Mode (Bunqueue) forwarding.
 */

import { describe, expect, test } from 'bun:test';
import { AckBatcher } from '../src/ack-batcher.js';
import { BrokerAdmin } from '../src/admin.js';
import { Bunqueue } from '../src/bunqueue/bunqueue.js';
import { Connection } from '../src/connection.js';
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
import type { PulledJobsResponse } from '../src/responses.js';
import { wireJobOptions } from '../src/types.js';
import { Worker } from '../src/worker.js';
import { buildAckCommand } from '../src/worker-heartbeat.js';
import { buildFailCommand, type WorkerOptions } from '../src/worker-types.js';
import { getSharedBrokerPort, startRealTcpProxy, uniqueQueue } from './real-tcp-proxy.js';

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

async function waitFor(check: () => boolean, timeoutMs = 5000): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (!check()) {
    if (Date.now() >= deadline) throw new Error('waitFor timed out');
    await sleep(15);
  }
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
    const brokerPort = await getSharedBrokerPort();
    const proxy = await startRealTcpProxy({ upstreamPort: brokerPort });
    const conn = new Connection({ host: '127.0.0.1', port: proxy.port });
    const queueName = uniqueQueue('keep-wire');
    const schedName = uniqueQueue('keep-sched');
    const cronName = uniqueQueue('keep-cron');
    const queue = new Queue(queueName, { connection: conn });
    const admin = new BrokerAdmin(conn);
    let seq = 0;

    try {
      await queue.add('zero', { a: 1 }, { removeOnComplete: 0, removeOnFail: -1 });
      await queue.add(
        'obj',
        { a: 2 },
        {
          removeOnComplete: { age: 3600, count: 100, limit: 250 },
          removeOnFail: { count: 20 },
        }
      );
      expect(proxy.commands[0]?.payload.removeOnComplete).toBe(0);
      expect(proxy.commands[0]?.payload.removeOnFail).toBe(false);
      expect(proxy.commands[1]?.payload.removeOnComplete).toEqual({
        age: 3600,
        count: 100,
        limit: 250,
      });
      expect(proxy.commands[1]?.payload.removeOnFail).toEqual({ count: 20 });

      await queue.addBulk([
        { name: 'b1', data: 1, opts: { removeOnComplete: 5 } },
        { name: 'b2', data: 2, opts: { removeOnFail: { age: 60, limit: 10 } } },
      ]);
      const bulkJobs = proxy.commands[2]?.payload.jobs as Array<Record<string, unknown>>;
      expect(bulkJobs[0].removeOnComplete).toBe(5);
      expect(bulkJobs[1].removeOnFail).toEqual({ age: 60, limit: 10 });

      const plan = planFlows(
        [
          {
            name: 'parent',
            queueName,
            opts: { removeOnComplete: { count: 10 } },
            children: [{ name: 'child', queueName, opts: { removeOnFail: 3 } }],
          },
        ],
        undefined,
        () => `fid-${++seq}`
      );
      expect(plan.jobs[0].input.removeOnFail).toBe(3);
      expect(plan.jobs[1].input.removeOnComplete).toEqual({ count: 10 });

      await queue.upsertJobScheduler(
        schedName,
        { every: 60_000 },
        { name: 'tick', opts: { removeOnComplete: { count: 5 }, removeOnFail: 2 } }
      );
      expect(
        (proxy.commands[3]?.payload.jobOptions as Record<string, unknown>).removeOnComplete
      ).toEqual({ count: 5 });
      expect((proxy.commands[3]?.payload.jobOptions as Record<string, unknown>).removeOnFail).toBe(
        2
      );

      await admin.addCron({
        name: cronName,
        queue: queueName,
        repeatEvery: 60_000,
        jobOptions: { removeOnComplete: 0, removeOnFail: { age: 300, count: 10 } },
      });
      expect(
        (proxy.commands[4]?.payload.jobOptions as Record<string, unknown>).removeOnComplete
      ).toBe(0);
      expect(
        (proxy.commands[4]?.payload.jobOptions as Record<string, unknown>).removeOnFail
      ).toEqual({
        age: 300,
        count: 10,
      });

      const reflected = new Job({
        id: '99',
        queue: queueName,
        data: {},
        removeOnComplete: { count: 7 },
        removeOnFail: 0,
      });
      expect(reflected.opts.removeOnComplete).toEqual({ count: 7 });
      expect(reflected.opts.removeOnFail).toBe(0);
    } finally {
      await admin.deleteCron(schedName).catch(() => {});
      await admin.deleteCron(cronName).catch(() => {});
      conn.close();
      await proxy.close();
    }
  });

  test('rejects invalid retention policies before sending any command', async () => {
    const brokerPort = await getSharedBrokerPort();
    const proxy = await startRealTcpProxy({ upstreamPort: brokerPort });
    const conn = new Connection({ host: '127.0.0.1', port: proxy.port });
    const queueName = uniqueQueue('keep-invalid');
    const queue = new Queue(queueName, { connection: conn });
    const admin = new BrokerAdmin(conn);

    try {
      for (const bad of INVALID_POLICIES) {
        const policy = bad as KeepJobsPolicy;
        expect(() => wireJobOptions({ removeOnComplete: policy })).toThrow(/removeOnComplete/);
        await expect(queue.add('a', 1, { removeOnComplete: policy })).rejects.toThrow(
          /removeOnComplete/
        );
        await expect(
          queue.addBulk([{ name: 'a', data: 1, opts: { removeOnFail: policy } }])
        ).rejects.toThrow(/jobs\[0\]: removeOnFail/);
        expect(() => planFlows([{ name: 'p', queueName, opts: { removeOnFail: policy } }])).toThrow(
          /removeOnFail/
        );
        await expect(
          admin.addCron({
            name: uniqueQueue('bad-keep-cron'),
            queue: queueName,
            repeatEvery: 1000,
            jobOptions: { removeOnComplete: policy },
          })
        ).rejects.toThrow(/jobOptions\.removeOnComplete/);
      }
      expect(proxy.commands).toHaveLength(0);
    } finally {
      conn.close();
      await proxy.close();
    }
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
    const brokerPort = await getSharedBrokerPort();
    const queueName = uniqueQueue('keep-ackb');
    let failBatchOnce = false;
    const proxy = await startRealTcpProxy({
      upstreamPort: brokerPort,
      onRequest: (cmd) => {
        if (cmd === 'ACKB' && failBatchOnce) {
          failBatchOnce = false;
          return { reply: { ok: false, error: 'Job not found' } };
        }
        return 'forward';
      },
    });
    const setupQueue = new Queue(queueName, { host: '127.0.0.1', port: brokerPort });
    const pullConn = new Connection({ host: '127.0.0.1', port: brokerPort });
    const ackConn = new Connection({ host: '127.0.0.1', port: proxy.port });

    const leaseJobs = async (count: number) => {
      await setupQueue.addBulk(
        Array.from({ length: count }, (_, i) => ({ name: `j-${i}`, data: { i } }))
      );
      const pulled = await pullConn.call<PulledJobsResponse>({
        cmd: 'PULLB',
        queue: queueName,
        count,
        owner: 'keep-ackb-owner',
        timeout: 2000,
      });
      const jobs = pulled.jobs ?? [];
      const tokens = pulled.tokens ?? [];
      expect(jobs).toHaveLength(count);
      return jobs.map((j, i) => ({ id: String(j.id), token: tokens[i] }));
    };

    try {
      const batcher = new AckBatcher(ackConn, 10, 5000);
      const noopSettled = () => {};

      // Inactive policies omit removeOnCompletes
      const [a1, a2] = await leaseJobs(2);
      batcher.add({ id: a1.id, token: a1.token, result: undefined, onSettled: noopSettled });
      batcher.add({
        id: a2.id,
        token: a2.token,
        result: undefined,
        removeOnComplete: false,
        onSettled: noopSettled,
      });
      await batcher.flush();
      expect(proxy.commands[0]?.cmd).toBe('ACKB');
      expect('removeOnCompletes' in (proxy.commands[0]?.payload ?? {})).toBe(false);

      // Mixed active + inactive policies send aligned array with null for inactive slots
      const [b1, b2, b3] = await leaseJobs(3);
      batcher.add({
        id: b1.id,
        token: b1.token,
        result: 'r1',
        removeOnComplete: 0,
        onSettled: noopSettled,
      });
      batcher.add({
        id: b2.id,
        token: b2.token,
        result: 'r2',
        removeOnComplete: false,
        onSettled: noopSettled,
      });
      batcher.add({
        id: b3.id,
        token: b3.token,
        result: 'r3',
        removeOnComplete: { count: 2 },
        onSettled: noopSettled,
      });
      await batcher.flush();
      expect(proxy.commands[1]?.cmd).toBe('ACKB');
      expect(proxy.commands[1]?.payload.removeOnCompletes).toEqual([0, null, { count: 2 }]);

      // Fallback to individual ACK preserves per-item removeOnComplete
      const [c1, c2] = await leaseJobs(2);
      failBatchOnce = true;
      batcher.add({
        id: c1.id,
        token: c1.token,
        result: undefined,
        removeOnComplete: { age: 30 },
        onSettled: noopSettled,
      });
      batcher.add({ id: c2.id, token: c2.token, result: undefined, onSettled: noopSettled });
      await batcher.flush();
      expect(proxy.commands[2]?.cmd).toBe('ACKB');
      expect(proxy.commands[2]?.payload.removeOnCompletes).toEqual([{ age: 30 }, null]);
      expect(proxy.commands[3]?.payload).toMatchObject({
        cmd: 'ACK',
        id: c1.id,
        removeOnComplete: { age: 30 },
      });
      expect(proxy.commands[4]?.cmd).toBe('ACK');
      expect('removeOnComplete' in (proxy.commands[4]?.payload ?? {})).toBe(false);
    } finally {
      ackConn.close();
      pullConn.close();
      setupQueue.close();
      await proxy.close();
    }
  });
});

describe('Worker and Bunqueue retention options', () => {
  const make = (opts: WorkerOptions) => new Worker('ret-unit', noop, { autorun: false, ...opts });

  test('Worker validates removeOnComplete/removeOnFail and normalizes -1 to false', async () => {
    const w0 = make({ removeOnComplete: 0 });
    const wNeg = make({ removeOnComplete: -1 });
    const wObj = make({ removeOnFail: { age: 60, count: 10, limit: 50 } });
    try {
      expect(w0.removeOnComplete).toBe(0);
      expect(wNeg.removeOnComplete).toBe(false);
      expect(wObj.removeOnFail).toEqual({
        age: 60,
        count: 10,
        limit: 50,
      });
    } finally {
      await w0.close(true);
      await wNeg.close(true);
      await wObj.close(true);
    }

    for (const bad of INVALID_POLICIES) {
      expect(() => make({ removeOnComplete: bad as KeepJobsPolicy })).toThrow(
        /^Worker: removeOnComplete/
      );
      expect(() => make({ removeOnFail: bad as KeepJobsPolicy })).toThrow(/^Worker: removeOnFail/);
    }
  });

  test('live Worker sends removeOnComplete on ACK/ACKB and removeOnFail on FAIL', async () => {
    const brokerPort = await getSharedBrokerPort();
    const runOne = async (
      prefix: string,
      opts: WorkerOptions,
      processor: () => Promise<unknown>
    ): Promise<Array<Record<string, unknown>>> => {
      const queueName = uniqueQueue(prefix);
      const proxy = await startRealTcpProxy({ upstreamPort: brokerPort });
      const queue = new Queue(queueName, { host: '127.0.0.1', port: brokerPort });
      const worker = new Worker(queueName, processor, {
        host: '127.0.0.1',
        port: proxy.port,
        autorun: false,
        pollTimeoutMs: 50,
        heartbeatIntervalS: 0,
        ...opts,
      });
      try {
        await queue.add('ret-job', { ok: true }, { attempts: 1 });
        worker.run();
        await waitFor(() =>
          proxy.commands.some((c) => c.cmd === 'ACK' || c.cmd === 'ACKB' || c.cmd === 'FAIL')
        );
        return proxy.commands.map((c) => c.payload);
      } finally {
        await worker.close(true);
        queue.close();
        await proxy.close();
      }
    };

    const ackSent = await runOne('ret-ack', { removeOnComplete: { count: 2 } }, async () => 'done');
    const ackCmd = ackSent.find((c) => c.cmd === 'ACK');
    expect(ackCmd?.removeOnComplete).toEqual({ count: 2 });

    const ackbSent = await runOne(
      'ret-ackb',
      { removeOnComplete: 0, ackBatch: { enabled: true, maxSize: 1, maxDelayMs: 5 } },
      async () => 'done'
    );
    const ackbCmd = ackbSent.find((c) => c.cmd === 'ACKB');
    expect(ackbCmd?.removeOnCompletes).toEqual([0]);

    const failSent = await runOne(
      'ret-fail',
      { removeOnFail: { age: 120, count: 5 } },
      async () => {
        throw new Error('fail-live');
      }
    );
    const failCmd = failSent.find((c) => c.cmd === 'FAIL');
    expect(failCmd?.removeOnFail).toEqual({ age: 120, count: 5 });
  });

  test('Bunqueue validates and forwards KeepJobs retention to worker and add()', async () => {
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
      await app.close(true);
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
