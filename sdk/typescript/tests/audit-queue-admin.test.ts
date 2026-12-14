/**
 * Focused RED -> GREEN regressions for TypeScript SDK audit bugs #9, #10, #11:
 * - #9: Queue.rateLimitGroup, Worker group pull options, Queue/Bunqueue setGlobalRateLimit ttl.
 * - #10: Queue.waitForJob propagates non-not-found GetState errors and probes WaitJob(0) on unknown.
 * - #11: BrokerAdmin.waitUntilReady preserves cause; DashboardOverview.cluster? type.
 */

import { describe, expect, test } from 'bun:test';
import { BrokerAdmin, type DashboardOverview } from '../src/admin.js';
import { Bunqueue } from '../src/bunqueue/bunqueue.js';
import { Connection } from '../src/connection.js';
import { AuthError, ConnectionClosedError } from '../src/errors.js';
import { Queue } from '../src/queue.js';
import { Worker } from '../src/worker.js';
import { buildPullCommand } from '../src/worker-types.js';
import { getSharedBrokerPort, startRealTcpProxy, uniqueQueue } from './real-tcp-proxy.js';

describe('Audit #9: rateLimitGroup, Worker group pull option, setGlobalRateLimit ttl', () => {
  test('wires RateLimitGroup, PULLB.group, and RateLimit.ttl', async () => {
    const brokerPort = await getSharedBrokerPort();
    const proxy = await startRealTcpProxy({ upstreamPort: brokerPort });
    const appProxy = await startRealTcpProxy({ upstreamPort: brokerPort });
    const grpQueue = uniqueQueue('grp');
    const rlQueue = uniqueQueue('rl-ttl');
    const q = new Queue(grpQueue, { host: '127.0.0.1', port: proxy.port });
    const app = new Bunqueue(rlQueue, {
      processor: async () => 'ok',
      autorun: false,
      connection: { host: '127.0.0.1', port: appProxy.port },
    });

    try {
      await q.rateLimitGroup('tenant-a', 5000);
      await q.setGlobalRateLimit(10, 1000, 60_000);
      expect(proxy.commands[0]?.payload).toMatchObject({
        cmd: 'RateLimitGroup',
        queue: grpQueue,
        groupId: 'tenant-a',
        duration: 5000,
      });
      expect(proxy.commands[1]?.payload).toMatchObject({
        cmd: 'RateLimit',
        queue: grpQueue,
        limit: 10,
        duration: 1000,
        ttl: 60_000,
      });

      const w = new Worker(grpQueue, async () => 'ok', {
        autorun: false,
        group: { concurrency: 2, limit: { max: 5, duration: 1000 } },
      });
      try {
        const pull = buildPullCommand(w, 4);
        expect(pull.group).toEqual({ concurrency: 2, limit: { max: 5, duration: 1000 } });
      } finally {
        await w.close(true);
      }

      const emptyGroupWorker = new Worker(grpQueue, async () => 'ok', {
        autorun: false,
        group: {},
      });
      try {
        expect(emptyGroupWorker.group).toBeUndefined();
        expect('group' in buildPullCommand(emptyGroupWorker, 4)).toBe(false);
      } finally {
        await emptyGroupWorker.close(true);
      }

      const undefGroupWorker = new Worker(grpQueue, async () => 'ok', {
        autorun: false,
        group: { concurrency: undefined, limit: undefined },
      });
      try {
        expect(undefGroupWorker.group).toBeUndefined();
        expect('group' in buildPullCommand(undefGroupWorker, 4)).toBe(false);
      } finally {
        await undefGroupWorker.close(true);
      }

      for (const bad of ['bad', null, [], { limit: 'bad' }, { limit: null }]) {
        expect(
          () => new Worker(grpQueue, async () => 'ok', { autorun: false, group: bad as never })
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
        expect(
          () => new Worker(grpQueue, async () => 'ok', { autorun: false, group: bad })
        ).toThrow(RangeError);
      }

      await app.setGlobalRateLimit(20, 2000, 30_000);
      expect(appProxy.commands[0]?.payload).toMatchObject({
        cmd: 'RateLimit',
        queue: rlQueue,
        limit: 20,
        duration: 2000,
        ttl: 30_000,
      });
    } finally {
      await app.close(true);
      q.close();
      await appProxy.close();
      await proxy.close();
    }
  });
});

describe('Audit #10 & #11: Queue.waitForJob & BrokerAdmin.waitUntilReady / DashboardOverview', () => {
  test('#10: waitForJob propagates non-not-found GetState errors and probes WaitJob(0) on unknown', async () => {
    const brokerPort = await getSharedBrokerPort();
    const queueName = uniqueQueue('wait-err');
    const setupQueue = new Queue(queueName, { host: '127.0.0.1', port: brokerPort });

    try {
      const pendingJob = await setupQueue.add('pending', { x: 1 });

      // 1. Socket drop on GetState propagates ConnectionClosedError
      const dropProxy = await startRealTcpProxy({
        upstreamPort: brokerPort,
        onRequest: (cmd) => (cmd === 'GetState' ? 'drop' : 'forward'),
      });
      const dropQueue = new Queue(queueName, { host: '127.0.0.1', port: dropProxy.port });
      try {
        await expect(dropQueue.waitForJob(pendingJob.id, 50)).rejects.toBeInstanceOf(
          ConnectionClosedError
        );
      } finally {
        dropQueue.close();
        await dropProxy.close();
      }

      // 2. Auth failure on reconnect for GetState propagates AuthError
      let authCount = 0;
      const authProxy = await startRealTcpProxy({
        upstreamPort: brokerPort,
        onRequest: (cmd) => {
          if (cmd === 'Auth') {
            authCount += 1;
            return authCount === 1
              ? { reply: { ok: true } }
              : { reply: { ok: false, error: 'bad token' } };
          }
          return 'forward';
        },
      });
      const authConn = new Connection({
        host: '127.0.0.1',
        port: authProxy.port,
        token: 'secret-token',
        onTelemetry: (e) => {
          if (e.type === 'command' && e.cmd === 'WaitJob') authConn.disconnect();
        },
      });
      const authQueue = new Queue(queueName, { connection: authConn });
      try {
        await expect(authQueue.waitForJob(pendingJob.id, 50)).rejects.toBeInstanceOf(AuthError);
      } finally {
        authConn.close();
        await authProxy.close();
      }

      // 3. Race: WaitJob(50) times out on real broker, GetState returns unknown, WaitJob(0) returns result
      const raceProxy = await startRealTcpProxy({
        upstreamPort: brokerPort,
        onRequest: (cmd, payload) => {
          if (cmd === 'GetState') return { reply: { ok: true, state: 'unknown' } };
          if (cmd === 'WaitJob' && payload.timeout === 0) {
            return { reply: { ok: true, completed: true, result: { removed: true } } };
          }
          return 'forward';
        },
      });
      const raceQueue = new Queue(queueName, { host: '127.0.0.1', port: raceProxy.port });
      try {
        expect(await raceQueue.waitForJob<{ removed: boolean }>(pendingJob.id, 50)).toEqual({
          removed: true,
        });
        expect(raceProxy.commands.map((c) => [c.cmd, c.payload.timeout])).toEqual([
          ['WaitJob', 50],
          ['GetState', undefined],
          ['WaitJob', 0],
        ]);
      } finally {
        raceQueue.close();
        await raceProxy.close();
      }

      // 4. Job vanishes between WaitJob(50) and GetState: real broker answers GetState(unknown) + WaitJob(0) not found
      const missingProxy = await startRealTcpProxy({
        upstreamPort: brokerPort,
        onRequest: (cmd, payload) => {
          if (cmd === 'WaitJob' && payload.timeout === 50) {
            return { reply: { ok: true, completed: false } };
          }
          return 'forward';
        },
      });
      const missingQueue = new Queue(queueName, { host: '127.0.0.1', port: missingProxy.port });
      try {
        await expect(missingQueue.waitForJob('j-gone', 50)).rejects.toThrow(
          'job j-gone does not exist'
        );
      } finally {
        missingQueue.close();
        await missingProxy.close();
      }
    } finally {
      setupQueue.close();
    }
  });

  test('#11: BrokerAdmin.waitUntilReady preserves cause and getDashboardOverview preserves/omits cluster', async () => {
    const brokerPort = await getSharedBrokerPort();

    const pingDropProxy = await startRealTcpProxy({
      upstreamPort: brokerPort,
      onRequest: (cmd) => (cmd === 'Ping' ? 'drop' : 'forward'),
    });
    const dropConn = new Connection({ host: '127.0.0.1', port: pingDropProxy.port });
    const admin = new BrokerAdmin(dropConn);
    try {
      const err = await admin.waitUntilReady().catch((e: unknown) => e);
      expect(err).toBeInstanceOf(Error);
      expect((err as Error).cause).toBeInstanceOf(ConnectionClosedError);
    } finally {
      dropConn.close();
      await pingDropProxy.close();
    }

    const clusterPayload = {
      mode: 'postgres',
      namespace: 'default',
      brokerId: 'b1',
      nodes: [{ brokerId: 'b1', status: 'online', isSelf: true }],
    };
    let includeCluster = true;
    const overviewProxy = await startRealTcpProxy({
      upstreamPort: brokerPort,
      onResponse: (payload) => {
        if (
          includeCluster &&
          payload.ok === true &&
          payload.data &&
          typeof payload.data === 'object'
        ) {
          return {
            reply: {
              ...payload,
              data: { ...(payload.data as Record<string, unknown>), cluster: clusterPayload },
            },
          };
        }
        return 'forward';
      },
    });
    const overviewAdmin = new BrokerAdmin({ host: '127.0.0.1', port: overviewProxy.port });
    try {
      const withCluster: DashboardOverview = await overviewAdmin.getDashboardOverview();
      expect(withCluster.cluster).toEqual(clusterPayload);
      expect(withCluster.stats).toBeDefined();

      includeCluster = false;
      const withoutCluster: DashboardOverview = await overviewAdmin.getDashboardOverview();
      expect(withoutCluster.cluster).toBeUndefined();
      expect('cluster' in withoutCluster).toBe(false);
      expect(withoutCluster.stats).toBeDefined();
    } finally {
      overviewAdmin.close();
      await overviewProxy.close();
    }
  });
});
