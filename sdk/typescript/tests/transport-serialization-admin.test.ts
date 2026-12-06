/** Hardening tests for serialization, errors, observability, terminal-outcome & BrokerAdmin. */

import { describe, expect, test } from 'bun:test';
import { runInNewContext } from 'node:vm';
import { BrokerAdmin } from '../src/admin.js';
import type { ConnectionLike } from '../src/connection-types.js';
import {
  CommandError,
  ConnectionClosedError,
  isUnrecoverableError,
  SerializationError,
  UNRECOVERABLE_ERROR_BRAND,
  UnrecoverableError,
} from '../src/errors.js';
import { consoleLogger } from '../src/observability.js';
import { serializeCommand } from '../src/serialization.js';
import { ignoredAckIndices, terminalOutcomeWasApplied } from '../src/terminal-outcome.js';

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
    const cmds: string[] = [];
    let closedBorrowed = false;
    const mockRes = Object.assign(
      { ok: true, data: { metrics: 'm', removed: true }, stats: {}, metrics: {}, queues: [] },
      { crons: [], cron: { name: 'c' }, job: { id: '1' }, progress: 50 }
    );
    const mockConn: ConnectionLike = {
      isConnected: true,
      generation: 1,
      connect: async () => {},
      close: () => void (closedBorrowed = true),
      ping: async () => (cmds.push('Ping'), true),
      on: () => mockConn,
      call: async <R = Record<string, unknown>>(c: { cmd: string }) => (
        cmds.push(c.cmd),
        mockRes as R
      ),
    };
    const a = new BrokerAdmin(mockConn);
    const noArg =
      'ping hello getStats getMetrics getPrometheusMetrics getStorageStatus compactMemory listQueues listWorkers listCrons listWebhooks getDashboardOverview getDashboardQueues'.split(
        ' '
      ) as Array<keyof BrokerAdmin>;
    for (const m of noArg) await (a[m] as () => Promise<unknown>)();
    await Promise.all([
      a.getCron('c'),
      a.addCron({ name: 'c', queue: 'q', schedule: '* * * * *' }),
      a.deleteCron('c'),
      a.addWebhook({ url: 'https://example.com', events: ['job.completed'] }),
      a.removeWebhook('w1'),
      a.setWebhookEnabled('w1', false),
      a.getDashboardQueue('q', { includeJobs: true }),
      a.getJobByCustomId('cid'),
    ]);
    expect((await a.getProgress('1')).progress).toBe(50);
    a.disconnect();
    expect([closedBorrowed, cmds.length]).toEqual([false, 22]);
  });
});
