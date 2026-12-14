/**
 * RED -> GREEN regressions for TypeScript SDK production-grade v2 Findings #13 & #14:
 * - #13: Wire validation (add/addBulk/getJobCounts), addCron/every default data, option forwarding,
 *        retryCompleted/removeChildDependency return values.
 * - #14: ExtendLockEntry export, zero `any`, LEGACY.md links.
 */

import { describe, expect, test } from 'bun:test';
import { readFileSync } from 'node:fs';
import { join } from 'node:path';
import { Connection } from '../src/connection.js';
import { CommandError } from '../src/errors.js';
import { FlowProducer } from '../src/flow.js';
import type { ExtendLockEntry as LegacyExtendLockEntry } from '../src/legacy.js';
import { type ExtendLockEntry, Queue } from '../src/queue.js';
import type { PulledJobsResponse } from '../src/responses.js';
import { Worker } from '../src/worker.js';
import { getSharedBrokerPort, startRealTcpProxy, uniqueQueue } from './real-tcp-proxy.js';

const lockEntryParity: LegacyExtendLockEntry = {
  id: 'j',
  token: 't',
  duration: 1000,
} satisfies ExtendLockEntry;

describe('Prod v2 #13 & #14: Wire validation, cron default data, option forwarding, return values & LEGACY.md', () => {
  test('#13a/b/d: validates add/addBulk/getJobCounts, defaults cron/every data to {}, returns retryCompleted/removeChildDependency', async () => {
    const brokerPort = await getSharedBrokerPort();

    const badProxy = await startRealTcpProxy({
      upstreamPort: brokerPort,
      onRequest: (cmd) => {
        if (cmd === 'PUSH') return { reply: { ok: true } };
        if (cmd === 'PUSHB') return { reply: { ok: true, ids: ['valid', ''] } };
        if (cmd === 'GetJobCounts') return { reply: { ok: true, counts: null } };
        return 'forward';
      },
    });
    const badQueue = new Queue(uniqueQueue('val-bad'), {
      host: '127.0.0.1',
      port: badProxy.port,
    });
    try {
      await expect(badQueue.add('j', {})).rejects.toBeInstanceOf(CommandError);
      await expect(
        badQueue.addBulk([
          { name: 'a', data: {} },
          { name: 'b', data: {} },
        ])
      ).rejects.toBeInstanceOf(CommandError);
      await expect(badQueue.getJobCounts()).rejects.toBeInstanceOf(CommandError);
    } finally {
      badQueue.close();
      await badProxy.close();
    }

    const proxy = await startRealTcpProxy({ upstreamPort: brokerPort });
    const queueName = uniqueQueue('val-real');
    const cronUndef = uniqueQueue('c-undef');
    const everyUndef = uniqueQueue('e-undef');
    const cronNull = uniqueQueue('c-null');
    const q = new Queue(queueName, { host: '127.0.0.1', port: proxy.port });
    const helperConn = new Connection({ host: '127.0.0.1', port: brokerPort });
    const fp = new FlowProducer({ host: '127.0.0.1', port: brokerPort });

    try {
      await q.addCron(cronUndef, '0 * * * *');
      await q.every(everyUndef, 1000);
      await q.addCron(cronNull, '0 * * * *', null);
      const crons = proxy.commands.filter((c) => c.cmd === 'Cron').map((c) => c.payload);
      expect(crons[0]?.data).toEqual({});
      expect(crons[1]?.data).toEqual({});
      expect(crons[2]?.data).toBeNull();

      // Complete a real job so retryCompleted returns 1 from the real broker
      const job = await q.add('retry-me', { ok: true });
      const pulled = await helperConn.call<PulledJobsResponse>({
        cmd: 'PULLB',
        queue: queueName,
        count: 1,
        owner: 'retry-completed-owner',
        timeout: 2000,
      });
      await helperConn.call({
        cmd: 'ACK',
        id: job.id,
        token: pulled.tokens?.[0],
        result: 'done',
      });
      expect(await q.retryCompleted(job.id)).toBe(1);

      // Create a real parent-child flow so removeChildDependency returns true from the real broker
      const flowQueue = uniqueQueue('val-flow');
      const tree = await fp.add({
        name: 'parent',
        queueName: flowQueue,
        data: {},
        children: [{ name: 'child', queueName: flowQueue, data: {} }],
      });
      expect(await q.removeChildDependency(tree.children![0].job.id)).toBe(true);
    } finally {
      await q.removeJobScheduler(cronUndef).catch(() => {});
      await q.removeJobScheduler(everyUndef).catch(() => {});
      await q.removeJobScheduler(cronNull).catch(() => {});
      fp.close();
      helperConn.close();
      q.close();
      await proxy.close();
    }
  });

  test('#13c & #14: option forwarding, ExtendLockEntry & LEGACY.md links', async () => {
    const netOpts = {
      connectTimeoutMs: 1234,
      commandTimeoutMs: 4321,
      maxInFlight: 7,
      maxWriteQueueBytes: 99_999,
    };
    const q = new Queue('fwd-q', netOpts);
    const w = new Worker('fwd-w', async () => 'ok', { ...netOpts, autorun: false });
    const fp = new FlowProducer(netOpts);
    try {
      for (const c of [q.connection as Connection, w.connection, fp.connection as Connection]) {
        expect(c.connectTimeoutMs).toBe(1234);
        expect(c.commandTimeoutMs).toBe(4321);
        expect(c.maxWriteQueueBytes).toBe(99_999);
      }
    } finally {
      q.close();
      await w.close(true);
      fp.close();
    }
    expect(lockEntryParity.duration).toBe(1000);
    const legacyMd = readFileSync(join(import.meta.dir, '..', 'LEGACY.md'), 'utf8');
    expect(legacyMd).not.toMatch(/\]\(\.?\/?(?:INVARIANTS|CLAUDE|AGENTS)\.md\)/);
  });
});
