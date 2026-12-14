/**
 * RED -> GREEN regressions for TypeScript SDK production-grade v2 Findings #11 & #12:
 * - #11: Job.changeDelay() suppresses auto-ACK when bound to a worker token.
 * - #12: AckBatcher evidence/auth fallback guards, 10k maxSize/JobHeartbeatB chunking,
 *        Heartbeat Worker-not-found reregister.
 */

import { describe, expect, test } from 'bun:test';
import { AckBatcher } from '../src/ack-batcher.js';
import { Connection } from '../src/connection.js';
import { AuthError, CommandError } from '../src/errors.js';
import { Queue } from '../src/queue.js';
import type { PulledJobsResponse } from '../src/responses.js';
import { resolveWorkerOptions } from '../src/validation.js';
import { Worker } from '../src/worker.js';
import { sendWorkerHeartbeat } from '../src/worker-heartbeat.js';
import { dispatchWorkerCall } from '../src/worker-retry.js';
import type { ActiveDelivery } from '../src/worker-types.js';
import { getSharedBrokerPort, startRealTcpProxy, uniqueQueue } from './real-tcp-proxy.js';

const sleep = (ms: number) => new Promise<void>((r) => setTimeout(r, ms));

describe('Prod v2 #11 & #12: Job.changeDelay, AckBatcher & JobHeartbeatB hardening', () => {
  test('#11: Job.changeDelay() suppresses auto-ACK on worker-bound job', async () => {
    const brokerPort = await getSharedBrokerPort();
    const queueName = uniqueQueue('chg-delay');
    const proxy = await startRealTcpProxy({ upstreamPort: brokerPort });
    const q = new Queue(queueName, { host: '127.0.0.1', port: brokerPort });
    let deliveredId = '';
    let deliveredToken = '';
    let doneResolve!: () => void;
    const processed = new Promise<void>((r) => (doneResolve = r));

    const w = new Worker(
      queueName,
      async (job) => {
        deliveredId = job.id;
        deliveredToken = job.token ?? '';
        await job.changeDelay(5000);
        doneResolve();
        return 'should-not-ack';
      },
      {
        host: '127.0.0.1',
        port: proxy.port,
        autorun: false,
        heartbeatIntervalS: 0,
        pollTimeoutMs: 50,
      }
    );

    try {
      await q.add('delay-me', { ok: true });
      w.run();
      await w.waitUntilReady();
      await processed;
      await sleep(40);
      await w.close(false);

      expect(
        proxy.commands.some(
          (c) =>
            c.cmd === 'ChangeDelay' &&
            c.payload.id === deliveredId &&
            c.payload.token === deliveredToken
        )
      ).toBe(true);
      expect(proxy.commands.filter((c) => c.cmd === 'ACK')).toHaveLength(0);
      expect(await q.getJobState(deliveredId)).toBe('delayed');
    } finally {
      await w.close(true);
      q.close();
      await proxy.close();
    }
  });

  test('#12a/b: AckBatcher skips fallback on malformed evidence & auth errors, keeps fallback on per-job lock token error', async () => {
    const brokerPort = await getSharedBrokerPort();

    // 1. Malformed ignoredIndices skips fallback and settles with CommandError
    const proxy1 = await startRealTcpProxy({
      upstreamPort: brokerPort,
      onRequest: (cmd) =>
        cmd === 'ACKB' ? { reply: { ok: true, data: { ignoredIndices: [999] } } } : 'forward',
    });
    const c1 = new Connection({ host: '127.0.0.1', port: proxy1.port });
    try {
      const b1 = new AckBatcher(c1, 10, 50);
      const errs1: unknown[] = [];
      b1.add({ id: 'a', token: 'ta', result: 1, onSettled: (e) => errs1.push(e) });
      b1.add({ id: 'b', token: 'tb', result: 2, onSettled: (e) => errs1.push(e) });
      await b1.flushAll();
      expect(proxy1.commands.map((c) => c.cmd)).toEqual(['ACKB']);
      expect(errs1.every((e) => e instanceof CommandError)).toBe(true);
    } finally {
      c1.close();
      await proxy1.close();
    }

    // 2a. Connection-wide AuthError skips individual ACK fallback
    const proxyAuth = await startRealTcpProxy({
      upstreamPort: brokerPort,
      onRequest: (cmd) => (cmd === 'Auth' ? { reply: { ok: false, error: 'denied' } } : 'forward'),
    });
    const cAuth = new Connection({ host: '127.0.0.1', port: proxyAuth.port, token: 'bad-token' });
    try {
      const bAuth = new AckBatcher(cAuth, 10, 50);
      const errsAuth: unknown[] = [];
      bAuth.add({ id: 'a', token: 'ta', result: 1, onSettled: (e) => errsAuth.push(e) });
      bAuth.add({ id: 'b', token: 'tb', result: 2, onSettled: (e) => errsAuth.push(e) });
      await bAuth.flushAll();
      expect(proxyAuth.commands.filter((c) => c.cmd === 'ACK')).toHaveLength(0);
      expect(errsAuth.every((e) => e instanceof AuthError)).toBe(true);
    } finally {
      cAuth.close();
      await proxyAuth.close();
    }

    // 2b. CommandError('Not authenticated') skips individual ACK fallback
    const proxyNotAuth = await startRealTcpProxy({
      upstreamPort: brokerPort,
      onRequest: (cmd) =>
        cmd === 'ACKB' ? { reply: { ok: false, error: 'Not authenticated' } } : 'forward',
    });
    const cNotAuth = new Connection({ host: '127.0.0.1', port: proxyNotAuth.port });
    try {
      const bNotAuth = new AckBatcher(cNotAuth, 10, 50);
      const errsNotAuth: unknown[] = [];
      bNotAuth.add({ id: 'a', token: 'ta', result: 1, onSettled: (e) => errsNotAuth.push(e) });
      bNotAuth.add({ id: 'b', token: 'tb', result: 2, onSettled: (e) => errsNotAuth.push(e) });
      await bNotAuth.flushAll();
      expect(proxyNotAuth.commands.map((c) => c.cmd)).toEqual(['ACKB']);
      expect(errsNotAuth.every((e) => e instanceof CommandError)).toBe(true);
    } finally {
      cNotAuth.close();
      await proxyNotAuth.close();
    }

    // 3. Per-job Invalid lock token MUST still isolate siblings via individual ACK fallback on real broker
    const queueName = uniqueQueue('ackb-isolate');
    const setupQueue = new Queue(queueName, { host: '127.0.0.1', port: brokerPort });
    const pullConn = new Connection({ host: '127.0.0.1', port: brokerPort });
    const proxy3 = await startRealTcpProxy({
      upstreamPort: brokerPort,
      onRequest: (cmd) =>
        cmd === 'ACKB' ? { reply: { ok: false, error: 'Invalid lock token' } } : 'forward',
    });
    const c3 = new Connection({ host: '127.0.0.1', port: proxy3.port });
    try {
      await setupQueue.addBulk([
        { name: 'ok', data: { n: 1 } },
        { name: 'bad', data: { n: 2 } },
      ]);
      const pulled = await pullConn.call<PulledJobsResponse>({
        cmd: 'PULLB',
        queue: queueName,
        count: 2,
        owner: 'isolate-owner',
        timeout: 2000,
      });
      const okId = String(pulled.jobs?.[0]?.id ?? '');
      const okToken = pulled.tokens?.[0] ?? '';
      const badId = String(pulled.jobs?.[1]?.id ?? '');

      const b3 = new AckBatcher(c3, 10, 50);
      const results3: Record<string, boolean | undefined> = {};
      b3.add({ id: okId, token: okToken, result: 1, onSettled: (_e, a) => (results3.ok = a) });
      b3.add({
        id: badId,
        token: 'wrong-lock-token',
        result: 2,
        onSettled: (_e, a) => (results3.bad = a),
      });
      await b3.flushAll();

      expect(proxy3.commands.map((c) => `${c.cmd}:${c.payload.id ?? ''}`)).toEqual([
        'ACKB:',
        `ACK:${okId}`,
        `ACK:${badId}`,
      ]);
      expect(results3).toEqual({ ok: true, bad: undefined });
      expect(await setupQueue.getJobState(okId)).toBe('completed');
      expect(await setupQueue.getJobState(badId)).toBe('active');
    } finally {
      c3.close();
      pullConn.close();
      setupQueue.close();
      await proxy3.close();
    }
  });

  test('#12c/d: clamps ackBatch.maxSize to 10k, chunks JobHeartbeatB, and flags reregister on Heartbeat Worker not found', async () => {
    expect(
      resolveWorkerOptions({ ackBatch: { enabled: true, maxSize: 25_000 } }).ackBatch?.maxSize
    ).toBe(10_000);

    const brokerPort = await getSharedBrokerPort();
    const proxy = await startRealTcpProxy({ upstreamPort: brokerPort });
    const conn = new Connection({ host: '127.0.0.1', port: proxy.port });
    const ac = new AbortController();
    const deliveries = new Set<ActiveDelivery>();
    for (let i = 0; i < 10_005; i++) {
      deliveries.add({ id: `j-${i}`, token: `t-${i}`, cancelled: false, handledExternally: false });
    }
    let reregistered = false;

    try {
      await sendWorkerHeartbeat({
        workerId: uniqueQueue('w-chunk-missing'),
        activeDeliveries: deliveries,
        isStopped: () => false,
        getProcessed: () => 0,
        getFailed: () => 0,
        safeCall: (cmd, onError) =>
          dispatchWorkerCall(conn, cmd, () => true, {
            retry: false,
            isAborted: () => false,
            signal: ac.signal,
            onError: (err) => onError?.(err),
          }),
        onWorkerNotFound: () => {
          reregistered = true;
        },
      });

      const hbBatches = proxy.commands
        .filter((c) => c.cmd === 'JobHeartbeatB')
        .map((c) => (c.payload.ids as string[]).length);
      expect(hbBatches).toEqual([10_000, 5]);
      expect(reregistered).toBe(true);
    } finally {
      conn.close();
      await proxy.close();
    }
  });
});
