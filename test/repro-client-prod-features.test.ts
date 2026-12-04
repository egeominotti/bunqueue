import { afterAll, beforeAll, describe, expect, test } from 'bun:test';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { QueueManager } from '../src/application/queueManager';
import { createTcpServer, type TcpServer } from '../src/infrastructure/server/tcp';
import {
  Bunqueue,
  FlowProducer,
  Queue,
  QueueEvents,
  TcpConnectionPool,
  UnrecoverableError,
  Worker,
} from '../src/client';
import { isUnrecoverableError } from '../sdk/typescript/src/errors';

describe('production features (canonical client)', () => {
  let dir: string;
  let manager: QueueManager;
  let server: TcpServer;
  let port: number;

  beforeAll(() => {
    dir = mkdtempSync(join(tmpdir(), 'bq-prod-features-'));
    manager = new QueueManager({ dataPath: join(dir, 'test.db') });
    server = createTcpServer(manager, { hostname: '127.0.0.1', port: 0 });
    port = server.server.port;
  });

  afterAll(() => {
    server.stop();
    manager.shutdown();
    rmSync(dir, { recursive: true, force: true });
  });

  test('TcpConnectionPool.hello negotiates protocol version and capabilities', async () => {
    const pool = new TcpConnectionPool({ host: '127.0.0.1', port, poolSize: 1 });
    try {
      const info = await pool.hello();
      expect(info.ok).toBe(true);
      expect(info.protocolVersion).toBeGreaterThanOrEqual(3);
      expect(Array.isArray(info.capabilities)).toBe(true);
    } finally {
      pool.close();
    }
  });

  test('Queue, Worker, FlowProducer, and Bunqueue expose getHealth() and waitUntilReady()', async () => {
    const connection = { host: '127.0.0.1', port, poolSize: 1 };
    const queue = new Queue('q-health', { embedded: false, connection });
    const worker = new Worker('q-health', async () => ({ ok: true }), {
      embedded: false,
      autorun: false,
      connection,
    });
    const flow = new FlowProducer({ embedded: false, connection });
    const app = new Bunqueue('q-health-simple', {
      embedded: false,
      connection,
      autorun: false,
      processor: async () => true,
    });

    try {
      await Promise.all([
        queue.waitUntilReady(),
        worker.waitUntilReady(),
        flow.waitUntilReady(),
        app.waitUntilReady(),
      ]);
      expect(queue.getHealth()?.healthy).toBe(true);
      expect(worker.getHealth()?.healthy).toBe(true);
      expect(flow.getHealth()?.healthy).toBe(true);
      expect(app.getHealth()?.healthy).toBe(true);
    } finally {
      await app.close(true);
      await flow.close();
      await worker.close(true);
      await queue.disconnect();
    }
  });

  test('QueueEvents eventTypes filters delivered lifecycle events in TCP mode', async () => {
    const connection = { host: '127.0.0.1', port, poolSize: 1 };
    const queue = new Queue('q-event-filter', { embedded: false, connection });
    const events = new QueueEvents('q-event-filter', {
      embedded: false,
      connection,
      eventTypes: ['completed'],
    });
    const worker = new Worker('q-event-filter', async () => ({ done: 1 }), {
      embedded: false,
      connection,
    });

    const seenWaiting: string[] = [];
    const seenCompleted: string[] = [];
    events.on('waiting', ({ jobId }) => seenWaiting.push(jobId));
    events.on('completed', ({ jobId }) => seenCompleted.push(jobId));

    try {
      await events.waitUntilReady();
      const job = await queue.add('task', { x: 1 });
      const deadline = Date.now() + 3000;
      while (seenCompleted.length === 0 && Date.now() < deadline) {
        await Bun.sleep(20);
      }
      expect(seenCompleted).toContain(job.id);
      expect(seenWaiting).toHaveLength(0);
    } finally {
      events.close();
      await worker.close(true);
      await queue.disconnect();
    }
  });

  test('Worker.getNextJob honors block: true option in TCP mode', async () => {
    const connection = { host: '127.0.0.1', port, poolSize: 1 };
    const queue = new Queue('q-manual-block', { embedded: false, connection });
    const worker = new Worker('q-manual-block', async () => 'ok', {
      embedded: false,
      autorun: false,
      pollTimeout: 1_500,
      connection,
    });

    try {
      await worker.waitUntilReady();
      const pending = worker.getNextJob(undefined, { block: true });
      await Bun.sleep(60);
      const added = await queue.add('delayed-push', { hello: 'world' });
      const pulled = await pending;
      expect(pulled).toBeDefined();
      expect(String(pulled?.id)).toBe(added.id);
    } finally {
      await worker.close(true);
      await queue.disconnect();
    }
  });

  test('Canonical UnrecoverableError carries cross-entry brand recognized by isUnrecoverableError', () => {
    const err = new UnrecoverableError('permanent validation error');
    expect(isUnrecoverableError(err)).toBe(true);
    expect(Object.getOwnPropertySymbols(err)).toContain(Symbol.for('bunqueue.unrecoverable'));
  });
});
