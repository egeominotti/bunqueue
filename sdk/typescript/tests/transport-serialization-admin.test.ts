/** Hardening tests for serialization, errors, observability, terminal-outcome & BrokerAdmin. */

import { describe, expect, test } from 'bun:test';
import { runInNewContext } from 'node:vm';
import { BrokerAdmin } from '../src/admin.js';
import { Connection } from '../src/connection.js';
import {
  CommandError,
  ConnectionClosedError,
  isUnrecoverableError,
  SerializationError,
  UNRECOVERABLE_ERROR_BRAND,
  UnrecoverableError,
} from '../src/errors.js';
import { consoleLogger } from '../src/observability.js';
import { Queue } from '../src/queue.js';
import { serializeCommand } from '../src/serialization.js';
import { ignoredAckIndices, terminalOutcomeWasApplied } from '../src/terminal-outcome.js';
import { getSharedBrokerPort, startRealTcpProxy, uniqueQueue } from './real-tcp-proxy.js';

describe('W2-8 serialization, errors, observability, terminal-outcome & BrokerAdmin', () => {
  test('array getters, DAG DoS, cross-realm, cause/brand, safe logger & outcomes', () => {
    let called = false;
    const arr: unknown[] = [];
    Object.defineProperty(arr, 0, { enumerable: true, get: () => ((called = true), 'x') });
    expect(() => serializeCommand({ cmd: 'PUSH', arr }, '1')).toThrow(SerializationError);
    expect(called).toBe(false);

    let dag: unknown = { leaf: 1 };
    for (let i = 0; i < 22; i++) dag = [dag, dag];
    expect(() => serializeCommand({ cmd: 'PUSH', dag }, '1')).toThrow(SerializationError);
    const foreign = runInNewContext('({ ok: true, d: new Date(1000) })');
    expect(() => serializeCommand({ cmd: 'PUSH', v: foreign }, '1')).not.toThrow();

    const root = new Error('root');
    expect(new ConnectionClosedError('wrap', { cause: root }).cause).toBe(root);
    const unrec = new UnrecoverableError('stop');
    const canonical = Object.assign(new Error('x'), { name: 'UnrecoverableError' });
    expect(unrec[UNRECOVERABLE_ERROR_BRAND]).toBe(true);
    expect(isUnrecoverableError(unrec) && isUnrecoverableError(canonical)).toBe(true);

    const cyc: Record<string, unknown> = { big: 123n };
    cyc.self = cyc;
    const orig = console.error;
    console.error = () => {};
    try {
      expect(() => consoleLogger('error').error('boom', cyc)).not.toThrow();
    } finally {
      console.error = orig;
    }

    expect(terminalOutcomeWasApplied({ applied: true })).toBe(true);
    expect(() => terminalOutcomeWasApplied({ bogus: 1 })).toThrow(CommandError);
    expect(ignoredAckIndices({}, [{ id: '1' }]).size).toBe(0);
    const sparse = { ignoredIndices: [0], ignoredIds: new Array<string>(1) };
    expect(() => ignoredAckIndices(sparse, [{ id: '1' }])).toThrow(CommandError);
  });

  test('BrokerAdmin dispatches all 22 v2.9.24 commands and respects ownership', async () => {
    const brokerPort = await getSharedBrokerPort();
    const proxy = await startRealTcpProxy({ upstreamPort: brokerPort });
    const conn = new Connection({ host: '127.0.0.1', port: proxy.port });
    const setupConn = new Connection({ host: '127.0.0.1', port: brokerPort });
    const qName = uniqueQueue('admin-22');
    const cronName = `cron-${Date.now().toString(36)}`;
    const customId = `cid-${Date.now().toString(36)}`;
    const setupQueue = new Queue(qName, { connection: setupConn });

    try {
      // Seed a real active job with customId and progress=50 on the real broker.
      const seeded = await setupQueue.add('track', { x: 1 }, { jobId: customId });
      const pulled = await setupConn.call<{ job: { id: string } | null; token?: string }>({
        cmd: 'PULL',
        queue: qName,
        owner: 'admin-test',
        timeout: 2000,
      });
      expect(pulled.job?.id).toBe(seeded.id);
      await setupQueue.updateJobProgress(seeded.id, 50);

      const a = new BrokerAdmin(conn);
      const noArg =
        'ping hello getStats getMetrics getPrometheusMetrics getStorageStatus compactMemory listQueues listWorkers listCrons listWebhooks getDashboardOverview getDashboardQueues'.split(
          ' '
        ) as Array<keyof BrokerAdmin>;
      for (const m of noArg) await (a[m] as () => Promise<unknown>)();

      await a.addCron({ name: cronName, queue: qName, schedule: '0 * * * *' });
      expect((await a.getCron(cronName))?.name).toBe(cronName);
      expect(await a.deleteCron(cronName)).toBe(true);

      const createdHook = await a.addWebhook({
        url: 'https://example.com/bunqueue-test-hook',
        events: ['job.completed'],
      });
      const hookId = String(createdHook.webhookId);
      expect(await a.setWebhookEnabled(hookId, false)).toBe(true);
      expect(await a.removeWebhook(hookId)).toBe(true);

      await a.getDashboardQueue(qName, { includeJobs: true });
      expect((await a.getJobByCustomId(customId))?.id).toBe(seeded.id);
      expect((await a.getProgress(seeded.id)).progress).toBe(50);

      // Borrowed connection must remain open after BrokerAdmin.disconnect().
      a.disconnect();
      expect(conn.isClosed).toBe(false);
      expect(proxy.commands.length).toBe(22);
      expect(await conn.ping()).toBe(true);

      await setupConn.call({ cmd: 'ACK', id: seeded.id, token: pulled.token });
    } finally {
      setupQueue.close();
      setupConn.close();
      conn.close();
      await proxy.close();
    }
  });
});
