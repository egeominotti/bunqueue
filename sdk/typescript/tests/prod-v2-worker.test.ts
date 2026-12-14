/**
 * RED -> GREEN regressions for TypeScript SDK production-grade v2 Findings #2 & #8:
 * - #2: Post-startup Worker.register() failure backoff & AuthError storm prevention.
 * - #8: Worker.close(false) idle long-poll hang, dead-broker UnregisterWorker, self-close deadlock, run() race.
 */

import { describe, expect, test } from 'bun:test';
import { AuthError } from '../src/errors.js';
import { Queue } from '../src/queue.js';
import { Worker } from '../src/worker.js';
import { nextPollErrorBackoff } from '../src/worker-heartbeat.js';
import { getSharedBrokerPort, startRealTcpProxy, uniqueQueue } from './real-tcp-proxy.js';

const sleep = (ms: number) => new Promise<void>((r) => setTimeout(r, ms));

async function waitFor(check: () => boolean, timeoutMs = 5000): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (!check()) {
    if (Date.now() >= deadline) throw new Error('waitFor timed out');
    await sleep(10);
  }
}

describe('Prod v2 #2: Post-startup register failure & AuthError backoff', () => {
  test('post-startup register() failures apply exponential backoff instead of 50ms storm', async () => {
    const brokerPort = await getSharedBrokerPort();
    let authCalls = 0;
    const proxy = await startRealTcpProxy({
      upstreamPort: brokerPort,
      onRequest: (cmd) => {
        if (cmd === 'Auth') {
          authCalls += 1;
          return authCalls === 1
            ? { reply: { ok: true } }
            : { reply: { ok: false, error: 'invalid token' } };
        }
        return 'forward';
      },
    });
    const w = new Worker(uniqueQueue('storm-q'), async () => 'ok', {
      host: '127.0.0.1',
      port: proxy.port,
      token: 'secret-token',
      autorun: false,
      heartbeatIntervalS: 0,
      pollTimeoutMs: 0,
    });
    w.on('error', () => {});

    try {
      w.run();
      await w.waitUntilReady();
      w.connection.disconnect();
      await waitFor(() => authCalls >= 2, 1500);
      await sleep(360);
      await w.close(true);
      expect(authCalls).toBeGreaterThanOrEqual(2);
      expect(authCalls).toBeLessThanOrEqual(3);
    } finally {
      await w.close(true);
      await proxy.close();
    }
  });

  test('nextPollErrorBackoff treats AuthError with escalating backoff and needsReregister', () => {
    const b0 = nextPollErrorBackoff(new AuthError('bad token'), 0);
    const b1 = nextPollErrorBackoff(new AuthError('bad token'), b0.nextIdx);
    expect(b0.nextIdx).toBe(1);
    expect(b0.needsReregister).toBe(true);
    expect(b0.delayMs).toBeGreaterThanOrEqual(250);
    expect(b1.nextIdx).toBe(2);
    expect(b1.delayMs).toBeGreaterThanOrEqual(500);
  });
});

describe('Prod v2 #8: Worker close(false) idle long-poll, dead-broker unregister, self-close, run() race', () => {
  test('8a: run() is ignored once close() has started', async () => {
    const brokerPort = await getSharedBrokerPort();
    const proxy = await startRealTcpProxy({ upstreamPort: brokerPort });
    const w = new Worker(uniqueQueue('run-race'), async () => 'ok', {
      host: '127.0.0.1',
      port: proxy.port,
      autorun: false,
      heartbeatIntervalS: 0,
    });
    try {
      const closing = w.close(false);
      w.run();
      expect(w.isRunning()).toBe(false);
      await closing;
      expect(proxy.commands).toHaveLength(0);
    } finally {
      await w.close(true);
      await proxy.close();
    }
  });

  test('8b & 8d: close(false) aborts idle 30s long-poll promptly and skips UnregisterWorker on dead broker', async () => {
    const brokerPort = await getSharedBrokerPort();

    const idleProxy = await startRealTcpProxy({
      upstreamPort: brokerPort,
      onRequest: (cmd) => (cmd === 'PULLB' ? 'hold' : 'forward'),
    });
    const wIdle = new Worker(uniqueQueue('idle-poll'), async () => 'ok', {
      host: '127.0.0.1',
      port: idleProxy.port,
      pollTimeoutMs: 30_000,
      heartbeatIntervalS: 0,
    });
    try {
      await wIdle.waitUntilReady();
      await waitFor(() => idleProxy.commands.some((c) => c.cmd === 'PULLB'));
      const t0 = performance.now();
      await wIdle.close(false);
      expect(performance.now() - t0).toBeLessThan(600);
      expect(idleProxy.commands.some((c) => c.cmd === 'UnregisterWorker')).toBe(true);
    } finally {
      await wIdle.close(true);
      await idleProxy.close();
    }

    const deadProxy = await startRealTcpProxy({
      upstreamPort: brokerPort,
      onRequest: (cmd) => (cmd === 'PULLB' ? 'hold' : 'forward'),
    });
    let connectAttempts = 0;
    const wDead = new Worker(uniqueQueue('dead-broker'), async () => 'ok', {
      host: '127.0.0.1',
      port: deadProxy.port,
      pollTimeoutMs: 30_000,
      heartbeatIntervalS: 0,
      onTelemetry: (e) => {
        if (e.type === 'connect' || (e.type === 'error' && e.operation === 'connect')) {
          connectAttempts += 1;
        }
      },
    });
    wDead.on('error', () => {});
    try {
      await wDead.waitUntilReady();
      await waitFor(() => deadProxy.commands.some((c) => c.cmd === 'PULLB'));
      await deadProxy.close();
      await waitFor(() => !wDead.connection.isConnected);
      const attemptsBeforeClose = connectAttempts;
      await wDead.close(false);
      expect(connectAttempts).toBe(attemptsBeforeClose);
      expect(deadProxy.commands.filter((c) => c.cmd === 'UnregisterWorker')).toHaveLength(0);
    } finally {
      await wDead.close(true);
      await deadProxy.close().catch(() => {});
    }
  });

  test('8c: awaiting worker.close(false) inside processor (incl. concurrency=2 mutual self-close) never deadlocks', async () => {
    const brokerPort = await getSharedBrokerPort();
    const queueName = uniqueQueue('self-close');
    const proxy = await startRealTcpProxy({ upstreamPort: brokerPort });
    const q = new Queue(queueName, { host: '127.0.0.1', port: brokerPort });

    const w = new Worker(
      queueName,
      async (job) => {
        await w.close(false);
        return `ok:${job.id}`;
      },
      {
        host: '127.0.0.1',
        port: proxy.port,
        autorun: false,
        concurrency: 2,
        heartbeatIntervalS: 0,
        pollTimeoutMs: 50,
      }
    );

    try {
      const [j1, j2] = await q.addBulk([
        { name: 's1', data: { i: 1 } },
        { name: 's2', data: { i: 2 } },
      ]);
      w.run();
      await w.waitUntilReady();
      const closed = new Promise<void>((r) => w.once('closed', r));
      const outcome = await Promise.race([
        closed.then(() => 'closed'),
        sleep(2000).then(() => 'deadlocked'),
      ]);
      expect(outcome).toBe('closed');
      const acked = proxy.commands
        .filter((c) => c.cmd === 'ACK')
        .map((c) => `${c.payload.id}=${c.payload.result}`);
      expect(acked.sort()).toEqual([`${j1.id}=ok:${j1.id}`, `${j2.id}=ok:${j2.id}`].sort());
      expect(w.isClosed()).toBe(true);
      expect(await q.getResult<string>(j1.id)).toBe(`ok:${j1.id}`);
      expect(await q.getResult<string>(j2.id)).toBe(`ok:${j2.id}`);
    } finally {
      await w.close(true);
      q.close();
      await proxy.close();
    }
  });
});
