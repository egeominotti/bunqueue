import { describe, expect, test } from 'bun:test';
import { createServer, type Socket } from 'node:net';
import { AckBatcher } from '../src/ack-batcher.js';
import { Bunqueue } from '../src/bunqueue/bunqueue.js';
import { RateGate } from '../src/bunqueue/rate-gate.js';
import { Connection } from '../src/connection.js';
import { getSharedBrokerPort, startRealTcpProxy } from './real-tcp-proxy.js';

describe('sdk/typescript production stability regressions', () => {
  test('S1: Connection does not crash or stay connected when peer resets immediately after TCP accept', async () => {
    const server = createServer((socket) => {
      // Immediately RST/destroy right after TCP accept, hitting the openSocket -> doConnect microtask gap
      socket.resetAndDestroy();
    });
    await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', resolve));
    const addr = server.address();
    const port = typeof addr === 'object' && addr ? addr.port : 0;

    let uncaught: unknown = null;
    const onUncaught = (err: unknown) => {
      uncaught = err;
    };
    process.on('uncaughtException', onUncaught);

    try {
      for (let i = 0; i < 10; i++) {
        const conn = new Connection({ host: '127.0.0.1', port, connectTimeoutMs: 500 });
        try {
          await conn.connect();
          // If connect resolved before RST arrived, wait a tick and verify it transitions cleanly
          await Bun.sleep(20);
          expect(conn.isConnected).toBe(false);
        } catch {
          expect(conn.isConnected).toBe(false);
        } finally {
          conn.close();
        }
      }
      expect(uncaught).toBeNull();
    } finally {
      process.off('uncaughtException', onUncaught);
      await new Promise<void>((resolve) => server.close(() => resolve()));
    }
  });

  test('S1b: disconnect() during connect handoff aborts connect and leaves no live socket', async () => {
    const accepted: Socket[] = [];
    const server = createServer((socket) => {
      accepted.push(socket);
      socket.on('error', () => {});
    });
    await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', resolve));
    const addr = server.address();
    const port = typeof addr === 'object' && addr ? addr.port : 0;

    const conn = new Connection({ host: '127.0.0.1', port, connectTimeoutMs: 1000 });
    try {
      const connectPromise = conn.connect();
      // Abort right away (during openSocket or microtask handoff)
      queueMicrotask(() => conn.disconnect());
      await expect(connectPromise).rejects.toThrow();
      expect(conn.isConnected).toBe(false);
    } finally {
      conn.close();
      for (const s of accepted) s.destroy();
      await new Promise<void>((resolve) => server.close(() => resolve()));
    }
  });

  test('S2: Legacy Bunqueue constructor rolls back Queue if Worker/later init throws', () => {
    expect(
      () =>
        new Bunqueue('q-rollback', {
          processor: async () => true,
          concurrency: 0, // passes validateBunqueueOptions? Worker rejects concurrency < 1
        })
    ).toThrow();
  });

  test('S3: Legacy AckBatcher.stop() clears armed timer and settles pending items with error', async () => {
    const brokerPort = await getSharedBrokerPort();
    const proxy = await startRealTcpProxy({ upstreamPort: brokerPort });
    const conn = new Connection({ host: '127.0.0.1', port: proxy.port });
    try {
      const batcher = new AckBatcher(conn, 100, 40);
      let settledErr: unknown = null;
      batcher.add({
        id: 'j1',
        token: 'tok1',
        result: { ok: true },
        onSettled: (err) => {
          settledErr = err;
        },
      });
      expect(typeof batcher.stop).toBe('function');
      batcher.stop();
      expect(settledErr).toBeInstanceOf(Error);
      await Bun.sleep(70);
      expect(proxy.commands).toHaveLength(0);
    } finally {
      conn.close();
      await proxy.close();
    }
  });

  test('S4: Legacy RateGate.groupFor handles null-prototype objects without throwing', () => {
    const gate = new RateGate({ max: 5, duration: 1000, groupKey: 'tenant' });
    const nullProtoVal = Object.create(null);
    expect(() => gate.groupFor({ tenant: nullProtoVal })).not.toThrow();
    expect(gate.groupFor({ tenant: nullProtoVal })).toBe('');
  });
});
