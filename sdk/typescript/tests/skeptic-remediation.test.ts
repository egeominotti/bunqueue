/**
 * Reproduce-first regressions for Pre-Commit Skeptic Round 1 findings:
 * 1. [SEVERE] DrainController deadlock when writableLength < writableHighWaterMark.
 * 2. [MEDIUM] Cross-realm & falsy-brand isUnrecoverableError in worker-types.ts.
 * 3. [MEDIUM] Worker.waitUntilReady() hangs when closed before registration.
 * 4. [MEDIUM] Bunqueue TTL expiry trips/probe-burns WorkerCircuitBreaker.
 * 5. [MINOR]  Legacy socketPath forwarding, Buffer/Uint8Array dedup parity, frame(0) message.
 */

import { describe, expect, test } from 'bun:test';
import { createServer, type Socket } from 'node:net';
import { runInNewContext } from 'node:vm';
import { decodeMessagePackFrame } from '../src/msgpack-decode.js';
import { encodeMessagePack as pack } from '../src/msgpack-encode.js';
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
import { FrameParser, frame } from '../src/frame.js';
import type { Job } from '../src/job.js';
import { Queue } from '../src/queue.js';
import { Worker } from '../src/worker.js';
import { buildFailCommand } from '../src/worker-types.js';

const sleep = (ms: number) => new Promise<void>((r) => setTimeout(r, ms));

describe('Skeptic Round 1 regressions', () => {
  test('1. [SEVERE] Connection write-queue resumes below writableHighWaterMark without drain deadlock', async () => {
    const server = createServer((sock) => {
      const parser = new FrameParser();
      sock.on('data', (chunk: Buffer) => {
        for (const payload of parser.addData(chunk)) {
          const msg = decodeMessagePackFrame(payload) as {
            reqId: string;
          };
          sock.write(frame(pack({ ok: true, reqId: msg.reqId, echo: true })));
        }
      });
    });
    await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', resolve));
    const port = (server.address() as { port: number }).port;
    const conn = new Connection({
      host: '127.0.0.1',
      port,
      maxWriteQueueBytes: 4096,
      commandTimeoutMs: 450,
    });
    try {
      await conn.connect();
      const rawSocket = (conn as unknown as { socket: Socket }).socket;
      rawSocket.cork();
      const body = 'x'.repeat(2400);
      const p1 = conn.call({ cmd: 'PUSH', queue: 'q', data: body });
      const p2 = conn.call({ cmd: 'PUSH', queue: 'q', data: body });
      setTimeout(() => rawSocket.uncork(), 25);
      const [r1, r2] = await Promise.all([p1, p2]);
      expect(r1.ok).toBe(true);
      expect(r2.ok).toBe(true);
    } finally {
      conn.close();
      await new Promise<void>((resolve) => server.close(() => resolve()));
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
    const app = new Bunqueue('ttl-cb', {
      processor: async () => 'ok',
      ttl: { defaultTtl: 10 },
      circuitBreaker: { threshold: 1, resetTimeout: 20 },
      autorun: false,
    });
    const runJob = (job: Job<unknown>) =>
      (app as unknown as { processJob: (j: Job<unknown>) => Promise<unknown> }).processJob(job);
    try {
      const expired = {
        id: 'exp-1',
        name: 'work',
        data: {},
        timestamp: Date.now() - 5000,
      } as Job<unknown>;
      await expect(runJob(expired)).rejects.toBeInstanceOf(UnrecoverableError);
      expect(app.getCircuitState()).toBe('closed');

      // Trip the breaker via real failure, wait for half-open, then confirm an expired job
      // does NOT consume the single half-open probe slot or re-open the breaker.
      app.cb?.onFailure();
      expect(app.getCircuitState()).toBe('open');
      await sleep(35);
      expect(app.getCircuitState()).toBe('half-open');
      await expect(runJob(expired)).rejects.toBeInstanceOf(UnrecoverableError);
      expect(app.getCircuitState()).toBe('half-open');

      const fresh = { id: 'ok-1', name: 'work', data: {}, timestamp: Date.now() } as Job<unknown>;
      expect(await runJob(fresh)).toBe('ok');
      expect(app.getCircuitState()).toBe('closed');
    } finally {
      await app.close(true);
    }
  });

  test('5. [MINOR] Dedup Buffer/Uint8Array parity and legacy socketPath forwarding', () => {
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
      void w.close(true);
      fp.close();
    }
  });
});
