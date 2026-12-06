/**
 * Focused RED -> GREEN regressions for TypeScript SDK audit bugs #9, #10, #11:
 * - #9: Queue.rateLimitGroup, Worker group pull options, Queue/Bunqueue setGlobalRateLimit ttl.
 * - #10: Queue.waitForJob propagates non-not-found GetState errors and probes WaitJob(0) on unknown.
 * - #11: BrokerAdmin.waitUntilReady preserves cause; DashboardOverview.cluster? type.
 */

import { describe, expect, test } from 'bun:test';
import { BrokerAdmin, type DashboardOverview } from '../src/admin.js';
import { Bunqueue } from '../src/bunqueue/bunqueue.js';
import type { ConnectionLike } from '../src/connection-types.js';
import { AuthError, CommandError, ConnectionClosedError } from '../src/errors.js';
import { Queue } from '../src/queue.js';
import { serializeCommand } from '../src/serialization.js';
import { Worker } from '../src/worker.js';
import { buildPullCommand } from '../src/worker-types.js';

type Cmd = Record<string, unknown>;

function mockConn(fn: (cmd: Cmd) => Promise<Cmd>) {
  const cmds: Cmd[] = [];
  const conn: ConnectionLike = {
    isConnected: true,
    generation: 1,
    connect: async () => {},
    ping: async () => true,
    close: () => {},
    on() {
      return this;
    },
    async call<R = Cmd>(cmd: Cmd) {
      serializeCommand(cmd as { cmd: string }, '1');
      cmds.push(cmd);
      return (await fn(cmd)) as R;
    },
  };
  return { conn, cmds };
}

describe('Audit #9: rateLimitGroup, Worker group pull option, setGlobalRateLimit ttl', () => {
  test('wires RateLimitGroup, PULLB.group, and RateLimit.ttl', async () => {
    const { conn, cmds } = mockConn(async () => ({ ok: true }));
    const q = new Queue('grp', { connection: conn });
    await q.rateLimitGroup('tenant-a', 5000);
    await q.setGlobalRateLimit(10, 1000, 60_000);
    expect(cmds[0]).toEqual({
      cmd: 'RateLimitGroup',
      queue: 'grp',
      groupId: 'tenant-a',
      duration: 5000,
    });
    expect(cmds[1]).toEqual({
      cmd: 'RateLimit',
      queue: 'grp',
      limit: 10,
      duration: 1000,
      ttl: 60_000,
    });

    const w = new Worker('grp', async () => 'ok', {
      autorun: false,
      group: { concurrency: 2, limit: { max: 5, duration: 1000 } },
    });
    const pull = buildPullCommand(w, 4);
    expect(pull.group).toEqual({ concurrency: 2, limit: { max: 5, duration: 1000 } });
    await w.close(true);

    const emptyGroupWorker = new Worker('grp', async () => 'ok', {
      autorun: false,
      group: {},
    });
    expect(emptyGroupWorker.group).toBeUndefined();
    expect('group' in buildPullCommand(emptyGroupWorker, 4)).toBe(false);
    await emptyGroupWorker.close(true);

    const undefGroupWorker = new Worker('grp', async () => 'ok', {
      autorun: false,
      group: { concurrency: undefined, limit: undefined },
    });
    expect(undefGroupWorker.group).toBeUndefined();
    expect('group' in buildPullCommand(undefGroupWorker, 4)).toBe(false);
    await undefGroupWorker.close(true);

    for (const bad of ['bad', null, [], { limit: 'bad' }, { limit: null }]) {
      expect(
        () => new Worker('grp', async () => 'ok', { autorun: false, group: bad as never })
      ).toThrow(TypeError);
    }
    for (const bad of [
      { concurrency: 0 },
      { concurrency: -1 },
      { concurrency: 1.5 },
      { concurrency: Number.NaN },
      { limit: { max: 0, duration: 1000 } },
      { limit: { max: 5, duration: 0 } },
    ]) {
      expect(() => new Worker('grp', async () => 'ok', { autorun: false, group: bad })).toThrow(
        RangeError
      );
    }

    const app = new Bunqueue('rl-ttl', { processor: async () => 'ok', autorun: false });
    const appCmds: Cmd[] = [];
    (app.queue as unknown as { call: (c: Cmd) => Promise<Cmd> }).call = async (c) => {
      appCmds.push(c);
      return { ok: true };
    };
    await app.setGlobalRateLimit(20, 2000, 30_000);
    expect(appCmds[0]).toEqual({
      cmd: 'RateLimit',
      queue: 'rl-ttl',
      limit: 20,
      duration: 2000,
      ttl: 30_000,
    });
    await app.close(true);
  });
});

describe('Audit #10 & #11: Queue.waitForJob & BrokerAdmin.waitUntilReady / DashboardOverview', () => {
  test('#10: waitForJob propagates non-not-found GetState errors and probes WaitJob(0) on unknown', async () => {
    const connErr = mockConn(async (c) => {
      if (c.cmd === 'WaitJob') return { ok: true, completed: false };
      if (c.cmd === 'GetState') throw new ConnectionClosedError('socket reset');
      return { ok: true };
    }).conn;
    await expect(
      new Queue('q', { connection: connErr }).waitForJob('j1', 50)
    ).rejects.toBeInstanceOf(ConnectionClosedError);

    const authErr = mockConn(async (c) => {
      if (c.cmd === 'WaitJob') return { ok: true, completed: false };
      if (c.cmd === 'GetState') throw new AuthError('bad token');
      return { ok: true };
    }).conn;
    await expect(
      new Queue('q', { connection: authErr }).waitForJob('j1', 50)
    ).rejects.toBeInstanceOf(AuthError);

    const race = mockConn(async (c) => {
      if (c.cmd === 'WaitJob' && c.timeout === 50) return { ok: true, completed: false };
      if (c.cmd === 'GetState') return { ok: true, state: 'unknown' };
      if (c.cmd === 'WaitJob' && c.timeout === 0) {
        return { ok: true, completed: true, result: { removed: true } };
      }
      return { ok: true };
    });
    expect(await new Queue('q', { connection: race.conn }).waitForJob('j-rem', 50)).toEqual({
      removed: true,
    });
    expect(race.cmds.map((c) => [c.cmd, c.timeout])).toEqual([
      ['WaitJob', 50],
      ['GetState', undefined],
      ['WaitJob', 0],
    ]);

    const missing = mockConn(async (c) => {
      if (c.cmd === 'WaitJob' && c.timeout === 50) return { ok: true, completed: false };
      if (c.cmd === 'GetState') return { ok: true, state: 'unknown' };
      if (c.cmd === 'WaitJob' && c.timeout === 0) throw new CommandError('Job not found');
      return { ok: true };
    }).conn;
    await expect(new Queue('q', { connection: missing }).waitForJob('j-gone', 50)).rejects.toThrow(
      'job j-gone does not exist'
    );
  });

  test('#11: BrokerAdmin.waitUntilReady preserves cause and getDashboardOverview preserves/omits cluster', async () => {
    const rootCause = new ConnectionClosedError('broker unreachable');
    const conn: ConnectionLike = {
      isConnected: true,
      generation: 1,
      connect: async () => {},
      ping: async () => false,
      close: () => {},
      on() {
        return this;
      },
      async call() {
        throw rootCause;
      },
    };
    const admin = new BrokerAdmin(conn);
    const err = await admin.waitUntilReady().catch((e: unknown) => e);
    expect(err).toBeInstanceOf(Error);
    expect((err as Error).cause).toBe(rootCause);

    const baseOverview = {
      stats: {
        waiting: 1,
        active: 0,
        delayed: 0,
        completed: 2,
        dlq: 0,
        totalPushed: 3,
        totalPulled: 2,
        totalCompleted: 2,
        totalFailed: 0,
        uptime: 100,
      },
      throughput: {},
      latency: { averages: {}, percentiles: {} },
      memory: { heapUsed: 1, heapTotal: 2, rss: 3 },
      collections: {},
      workers: { total: 0, active: 0, list: [] },
      crons: [],
      storage: { diskFull: false, error: null, since: null },
      timestamp: 1_700_000_000_000,
    };
    const clusterPayload = {
      mode: 'postgres',
      namespace: 'default',
      brokerId: 'b1',
      nodes: [{ brokerId: 'b1', status: 'online', isSelf: true }],
    };
    let includeCluster = true;
    const overviewConn = mockConn(async () => ({
      ok: true,
      data: includeCluster ? { ...baseOverview, cluster: clusterPayload } : { ...baseOverview },
    })).conn;
    const overviewAdmin = new BrokerAdmin(overviewConn);
    const withCluster: DashboardOverview = await overviewAdmin.getDashboardOverview();
    expect(withCluster.cluster).toEqual(clusterPayload);

    includeCluster = false;
    const withoutCluster: DashboardOverview = await overviewAdmin.getDashboardOverview();
    expect(withoutCluster.cluster).toBeUndefined();
    expect('cluster' in withoutCluster).toBe(false);
  });
});
