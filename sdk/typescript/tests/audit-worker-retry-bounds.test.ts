/**
 * Focused boundary tests for legacy Worker settlement retries:
 * - 5-retry bound exhaustion on persistent transient ACK refusal (6 total calls).
 * - Immediate fail-fast without retry on SerializationError and AuthError.
 * - Worker.close(true) aborting an in-flight retry backoff immediately.
 */

import { describe, expect, test } from 'bun:test';
import { Connection } from '../src/connection.js';
import { AuthError, CommandError, SerializationError } from '../src/errors.js';
import { Queue } from '../src/queue.js';
import { Worker } from '../src/worker.js';
import { callWithTransientRetry, DEFAULT_SETTLEMENT_MAX_RETRIES } from '../src/worker-retry.js';
import { getSharedBrokerPort, startRealTcpProxy, uniqueQueue } from './real-tcp-proxy.js';

describe('Audit #6 bounds: exhaustion, permanent fail-fast, and force-close abort', () => {
  test('exhausts default 5-retry bound (6 total ACK attempts) and emits error without completing', async () => {
    const brokerPort = await getSharedBrokerPort();
    const queueName = uniqueQueue('exhaust-q');
    let ackCalls = 0;
    const proxy = await startRealTcpProxy({
      upstreamPort: brokerPort,
      onRequest: (cmd) => {
        if (cmd === 'ACK') {
          ackCalls += 1;
          return { reply: { ok: false, error: 'PostgreSQL operation queue is saturated' } };
        }
        return 'forward';
      },
    });
    const q = new Queue(queueName, { host: '127.0.0.1', port: brokerPort });
    const completed: string[] = [];
    const errors: Error[] = [];
    let errored!: () => void;
    const errorSeen = new Promise<void>((r) => (errored = r));

    const w = new Worker(queueName, async () => 'ok', {
      host: '127.0.0.1',
      port: proxy.port,
      autorun: false,
      heartbeatIntervalS: 0,
      pollTimeoutMs: 50,
    });
    w.on('completed', (j) => completed.push(j.id));
    w.on('error', (err) => {
      errors.push(err);
      errored();
    });

    try {
      await q.add('exhaust', { x: 1 });
      w.run();
      await w.waitUntilReady();
      await errorSeen;
      await w.close();

      expect(ackCalls).toBe(DEFAULT_SETTLEMENT_MAX_RETRIES + 1);
      expect(completed).toEqual([]);
      expect(errors).toHaveLength(1);
      expect(errors[0]).toBeInstanceOf(CommandError);
    } finally {
      await w.close(true);
      q.close();
      await proxy.close();
    }
  });

  test('fails fast with zero retries on SerializationError and AuthError', async () => {
    const brokerPort = await getSharedBrokerPort();
    const proxy = await startRealTcpProxy({ upstreamPort: brokerPort });
    let serCalls = 0;
    const conn = new Connection({
      host: '127.0.0.1',
      port: proxy.port,
      onTelemetry: (e) => {
        if (e.type === 'error' && e.operation === 'serialization') serCalls += 1;
      },
    });
    try {
      await conn.connect();
      await expect(
        callWithTransientRetry(conn, { cmd: 'ACK', id: 'j1', token: 't1', result: 1n })
      ).rejects.toBeInstanceOf(SerializationError);
      expect(serCalls).toBe(1);
      expect(proxy.commands.filter((c) => c.cmd === 'ACK')).toHaveLength(0);
    } finally {
      conn.close();
      await proxy.close();
    }

    let authCalls = 0;
    const authProxy = await startRealTcpProxy({
      upstreamPort: brokerPort,
      onRequest: (cmd) => {
        if (cmd === 'Auth') {
          authCalls += 1;
          return { reply: { ok: false, error: 'invalid token' } };
        }
        return 'forward';
      },
    });
    const authConn = new Connection({
      host: '127.0.0.1',
      port: authProxy.port,
      token: 'bad-token',
    });
    try {
      await expect(
        callWithTransientRetry(authConn, { cmd: 'ACK', id: 'j1', token: 't1' })
      ).rejects.toBeInstanceOf(AuthError);
      expect(authCalls).toBe(1);
    } finally {
      authConn.close();
      await authProxy.close();
    }
  });

  test('Worker.close(true) aborts an in-flight ACK retry backoff immediately', async () => {
    const brokerPort = await getSharedBrokerPort();
    const queueName = uniqueQueue('force-retry');
    let ackCalls = 0;
    let ackFailed!: () => void;
    const firstAckFailed = new Promise<void>((r) => (ackFailed = r));

    const proxy = await startRealTcpProxy({
      upstreamPort: brokerPort,
      onRequest: (cmd) => {
        if (cmd === 'ACK') {
          ackCalls += 1;
          return 'drop';
        }
        return 'forward';
      },
    });
    const q = new Queue(queueName, { host: '127.0.0.1', port: brokerPort });
    const w = new Worker(queueName, async () => 'ok', {
      host: '127.0.0.1',
      port: proxy.port,
      autorun: false,
      heartbeatIntervalS: 0,
      pollTimeoutMs: 50,
      onTelemetry: (e) => {
        if (e.type === 'disconnect' && ackCalls >= 1) ackFailed();
      },
    });
    w.on('error', () => {});

    try {
      await q.add('abort-me', { ok: true });
      w.run();
      await w.waitUntilReady();
      await firstAckFailed;
      const t0 = performance.now();
      await w.close(true);
      expect(performance.now() - t0).toBeLessThan(150);
      expect(ackCalls).toBe(1);
    } finally {
      await w.close(true);
      q.close();
      await proxy.close();
    }
  });
});
