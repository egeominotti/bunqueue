/**
 * Reproduce-first regressions for Pre-Commit Skeptic Round 1 findings:
 * 1. [SEVERE] DrainController deadlock when writableLength < writableHighWaterMark.
 * 2. [MEDIUM] Cross-realm & falsy-brand isUnrecoverableError in worker-types.ts.
 * 3. [MEDIUM] Worker.waitUntilReady() hangs when closed before registration.
 * 4. [MEDIUM] Bunqueue TTL expiry trips/probe-burns WorkerCircuitBreaker.
 * 5. [MINOR]  Legacy socketPath forwarding, Buffer/Uint8Array dedup parity, frame(0) message.
 */

import { describe, expect, test } from 'bun:test';
import type { Socket } from 'node:net';
import { runInNewContext } from 'node:vm';
import { Bunqueue } from '../src/bunqueue/bunqueue.js';
import { DedupDebounceMerger } from '../src/bunqueue/dedup-debounce.js';
import { Connection } from '../src/connection.js';
import {
  ConnectionClosedError,
  SerializationError,
  UNRECOVERABLE_ERROR_BRAND,
  UnrecoverableError,
} from '../src/errors.js';
import { FlowProducer } from '../src/flow.js';
import { frame } from '../src/frame.js';
import type { Job } from '../src/job.js';
import { Queue } from '../src/queue.js';
import { Worker } from '../src/worker.js';
import { buildFailCommand } from '../src/worker-types.js';
import { getSharedBrokerPort, uniqueQueue } from './real-tcp-proxy.js';

const sleep = (ms: number) => new Promise<void>((r) => setTimeout(r, ms));

async function waitUntil(check: () => boolean, timeoutMs = 4000): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (!check()) {
    if (Date.now() >= deadline) throw new Error('waitUntil timed out');
    await sleep(15);
  }
}

describe('Skeptic Round 1 regressions', () => {
  test('1. [SEVERE] Connection write-queue resumes below writableHighWaterMark without drain deadlock', async () => {
    const brokerPort = await getSharedBrokerPort();
    const qName = uniqueQueue('cork-drain');
    const conn = new Connection({
      host: '127.0.0.1',
      port: brokerPort,
      maxWriteQueueBytes: 4096,
      commandTimeoutMs: 2000,
    });
    try {
      await conn.connect();
      const rawSocket = (conn as unknown as { socket: Socket }).socket;
      rawSocket.cork();
      const body = 'x'.repeat(2400);
      const p1 = conn.call({ cmd: 'PUSH', queue: qName, data: body });
      const p2 = conn.call({ cmd: 'PUSH', queue: qName, data: body });
      setTimeout(() => rawSocket.uncork(), 25);
      const [r1, r2] = await Promise.all([p1, p2]);
      expect(r1.ok).toBe(true);
      expect(r2.ok).toBe(true);
      expect(typeof r1.id).toBe('string');
      expect(typeof r2.id).toBe('string');
    } finally {
      conn.close();
    }
    expect(() => frame(Buffer.alloc(0))).toThrow(SerializationError);
    expect(() => frame(Buffer.alloc(0))).toThrow(/non-empty|zero/i);
  });

  test('2. [MEDIUM] buildFailCommand uses errors.ts isUnrecoverableError for cross-realm & falsy brand', () => {
    const crossRealm = runInNewContext(
      `(() => { const e = new Error('xrealm'); e.name = 'UnrecoverableError'; e[Symbol.for('bunqueue.UnrecoverableError')] = true; return e; })()`
    );
    expect(buildFailCommand('j1', 'tok', crossRealm).command.unrecoverable).toBe(true);

    const falsyBrand = Object.assign(new Error('ordinary'), {
      [UNRECOVERABLE_ERROR_BRAND]: false,
    });
    expect(buildFailCommand('j2', 'tok', falsyBrand).command.unrecoverable).toBeUndefined();
  });

  test('3. [MEDIUM] Worker.waitUntilReady() rejects promptly if closed before registration', async () => {
    const w1 = new Worker('never-ready-1', async () => 'ok', {
      host: '127.0.0.1',
      port: 1,
      autorun: true,
    });
    w1.on('error', () => {});
    const ready1 = w1.waitUntilReady();
    await sleep(15);
    await w1.close(true);
    const outcome1 = await Promise.race([
      ready1.then(
        () => 'resolved',
        (err: unknown) => (err instanceof ConnectionClosedError ? 'closed-err' : String(err))
      ),
      sleep(300).then(() => 'hung'),
    ]);
    expect(outcome1).toBe('closed-err');

    const w2 = new Worker('never-ready-2', async () => 'ok', { autorun: false });
    const ready2 = w2.waitUntilReady();
    await w2.close();
    const outcome2 = await Promise.race([
      ready2.then(
        () => 'resolved',
        (err: unknown) => (err instanceof ConnectionClosedError ? 'closed-err' : String(err))
      ),
      sleep(300).then(() => 'hung'),
    ]);
    expect(outcome2).toBe('closed-err');
  });

  test('4. [MEDIUM] Bunqueue TTL expiry does not trip circuit breaker or burn half-open probe', async () => {
    const brokerPort = await getSharedBrokerPort();
    const failedEvents: Array<{ id: string; err: unknown }> = [];
    const app = new Bunqueue<{ kind: string }, string>(uniqueQueue('ttl-cb'), {
      processor: async (job) => {
        if (job.data.kind === 'trip') throw new Error('trip-boom');
        return 'ok';
      },
      ttl: { defaultTtl: 40 },
      circuitBreaker: { threshold: 1, resetTimeout: 120 },
      autorun: false,
      connection: { host: '127.0.0.1', port: brokerPort },
      pollTimeout: 30,
      heartbeatInterval: 0,
    });
    app.on('failed', (job: Job<{ kind: string }>, err: unknown) => {
      failedEvents.push({ id: job.id, err });
    });

    try {
      // 1. Expired job processed while closed must NOT trip the circuit breaker.
      const exp1 = await app.add('work', { kind: 'ok' }, { attempts: 1 });
      await sleep(60);
      app.worker.run();
      await app.worker.waitUntilReady();
      await waitUntil(() => failedEvents.some((e) => e.id === exp1.id));
      expect(failedEvents.find((e) => e.id === exp1.id)?.err).toBeInstanceOf(UnrecoverableError);
      expect(app.getCircuitState()).toBe('closed');

      // 2. Real processor failure trips the breaker to 'open' (pausing worker).
      const trip = await app.add('work', { kind: 'trip' }, { attempts: 1 });
      await waitUntil(() => failedEvents.some((e) => e.id === trip.id));
      expect(app.getCircuitState()).toBe('open');

      // 3. Enqueue a job while breaker is open; by the time resetTimeout (120ms) half-opens the
      // breaker, this job is already TTL-expired (> 40ms) and must NOT consume the half-open probe.
      const exp2 = await app.add('work', { kind: 'ok' }, { attempts: 1 });
      await waitUntil(() => failedEvents.some((e) => e.id === exp2.id));
      expect(failedEvents.find((e) => e.id === exp2.id)?.err).toBeInstanceOf(UnrecoverableError);
      expect(app.getCircuitState()).toBe('half-open');

      // 4. Fresh job consumes the intact half-open probe slot and closes the breaker.
      const fresh = await app.add('work', { kind: 'ok' });
      expect(await app.queue.waitForJob<string>(fresh.id, 3000)).toBe('ok');
      expect(app.getCircuitState()).toBe('closed');
    } finally {
      await app.close(true);
    }
  });

  test('5. [MINOR] Dedup Buffer/Uint8Array parity and legacy socketPath forwarding', async () => {
    const merger = new DedupDebounceMerger({ ttl: 1000 }, null);
    const bufId = merger.merge('op', {}, Buffer.from([1, 2, 3]))?.deduplication?.id;
    const u8Id = merger.merge('op', {}, new Uint8Array([1, 2, 3]))?.deduplication?.id;
    expect(bufId).toBe(u8Id);

    const q = new Queue('q-unix', { socketPath: '/tmp/bq-test.sock' });
    const w = new Worker('w-unix', async () => 'ok', {
      socketPath: '/tmp/bq-test.sock',
      autorun: false,
    });
    const fp = new FlowProducer({ socketPath: '/tmp/bq-test.sock' });
    try {
      expect((q.connection as Connection).socketPath).toBe('/tmp/bq-test.sock');
      expect(w.connection.socketPath).toBe('/tmp/bq-test.sock');
      expect((fp.connection as Connection).socketPath).toBe('/tmp/bq-test.sock');
    } finally {
      q.close();
      await w.close(true);
      fp.close();
    }
  });
});
