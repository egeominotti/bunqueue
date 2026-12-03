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
import { pack, Unpackr } from 'msgpackr';
import { AckBatcher } from '../src/ack-batcher.js';
import { BrokerAdmin } from '../src/admin.js';
import { Backpressure } from '../src/backpressure.js';
import { Bunqueue } from '../src/bunqueue/bunqueue.js';
import { DedupDebounceMerger } from '../src/bunqueue/dedup-debounce.js';
import { TtlChecker } from '../src/bunqueue/ttl.js';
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
import { serializeCommand } from '../src/serialization.js';
import { Worker } from '../src/worker.js';
import { buildFailCommand } from '../src/worker-types.js';

const sleep = (ms: number) => new Promise<void>((r) => setTimeout(r, ms));

describe('Skeptic Round 1 regressions', () => {
  test('1. [SEVERE] Connection write-queue resumes below writableHighWaterMark without drain deadlock', async () => {
    const server = createServer((sock) => {
      const parser = new FrameParser();
      sock.on('data', (chunk: Buffer) => {
        for (const payload of parser.addData(chunk)) {
          const msg = new Unpackr({ useRecords: false }).unpack(payload) as {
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

describe('Skeptic Round 2 regressions', () => {
  test('2. [MEDIUM] serializeCommand preserves cycle/budget state across re-entrant Date/Proxy traps', () => {
    const badDate = new Date(1_700_000_000_000);
    Object.defineProperty(badDate, 'getTime', {
      value: () => {
        serializeCommand({ cmd: 'Ping' }, 'inner');
        return 1_700_000_000_000;
      },
    });
    const cyclicDate: Record<string, unknown> = { d: badDate };
    cyclicDate.self = cyclicDate;
    expect(() => serializeCommand({ cmd: 'PUSH', data: cyclicDate }, 'outer')).toThrow(
      /cyclic structures are unsupported/
    );

    const proxyTarget: Record<string, unknown> = { a: 1 };
    const cyclicProxy: Record<string, unknown> = {};
    const reentrantProxy = new Proxy(proxyTarget, {
      ownKeys(target) {
        serializeCommand({ cmd: 'Ping' }, 'proxy-inner');
        return Reflect.ownKeys(target);
      },
    });
    cyclicProxy.p = reentrantProxy;
    cyclicProxy.self = cyclicProxy;
    expect(() => serializeCommand({ cmd: 'PUSH', data: cyclicProxy }, 'proxy-outer')).toThrow(
      /cyclic structures are unsupported/
    );
  });

  test('3a. [MEDIUM] Backpressure.enqueue rejects immediately when onWait triggers clear()', async () => {
    const bp = new Backpressure(1, () => {
      bp.clear(new ConnectionClosedError('closed inside onWait'));
    });
    expect(bp.acquire()).toBeUndefined();
    const pending = bp.acquire(undefined, 2000, 'PUSH');
    await expect(pending).rejects.toBeInstanceOf(ConnectionClosedError);
  });

  test('3b. [MEDIUM] ConnectionBase.doConnect does not mark connected if onTelemetry(auth) closes connection', async () => {
    const server = createServer((sock) => {
      const parser = new FrameParser();
      sock.on('data', (chunk: Buffer) => {
        for (const payload of parser.addData(chunk)) {
          const msg = new Unpackr({ useRecords: false }).unpack(payload) as { reqId: string };
          sock.write(frame(pack({ ok: true, reqId: msg.reqId })));
        }
      });
    });
    await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', resolve));
    const port = (server.address() as { port: number }).port;
    let conn!: Connection;
    conn = new Connection({
      host: '127.0.0.1',
      port,
      token: 'secret-token',
      onTelemetry: (ev) => {
        if (ev.type === 'auth' && ev.ok) conn.close();
      },
    });
    try {
      await expect(conn.connect()).rejects.toBeInstanceOf(ConnectionClosedError);
      expect(conn.isConnected).toBe(false);
      expect(conn.isClosed).toBe(true);
    } finally {
      conn.close();
      await new Promise<void>((resolve) => server.close(() => resolve()));
    }
  });

  test('4. [MEDIUM] Simple Mode routes and TtlChecker ignore Object.prototype keys like toString', async () => {
    const ttl = new TtlChecker({ defaultTtl: 1, perName: { other: 5000 } });
    expect(ttl.getTtl('toString')).toBe(1);
    expect(ttl.isExpired('toString', 0)).toBe(true);

    const app = new Bunqueue('proto-routes-test', {
      routes: { work: () => 'ok' },
      autorun: false,
    });
    const runJob = (job: Job<unknown>) =>
      (app as unknown as { processJob: (j: Job<unknown>) => Promise<unknown> }).processJob(job);
    try {
      const protoJob = {
        id: 'proto-1',
        name: 'toString',
        data: {},
        timestamp: Date.now(),
      } as Job<unknown>;
      await expect(runJob(protoJob)).rejects.toThrow(/No route for job "toString"/);
    } finally {
      await app.close(true);
    }
  });

  test('5. [MEDIUM] AckBatcher falls back to individual ACKs on SerializationError without poisoning siblings', async () => {
    const sent: Array<{ cmd: string; id?: string }> = [];
    const fakeConn = {
      async call(cmd: Record<string, unknown>) {
        // Validate via real serializeCommand so BigInt throws SerializationError
        serializeCommand(cmd as { cmd: string }, 'req-1');
        sent.push({ cmd: String(cmd.cmd), id: cmd.id as string | undefined });
        return { ok: true };
      },
    };
    const batcher = new AckBatcher(fakeConn as unknown as Connection, 10, 1000);
    const settled = new Map<string, { err?: unknown; applied?: boolean }>();
    const add = (id: string, token: string, result: unknown) =>
      batcher.add({
        id,
        token,
        result,
        onSettled: (err, applied) => {
          settled.set(id, { err, applied });
        },
      });
    add('j1', 't1', { ok: true });
    add('j2', 't2', { bad: BigInt(1) });
    add('j3', 't3', { ok: 3 });
    await batcher.flushAll();
    expect(settled.get('j1')).toEqual({ err: undefined, applied: true });
    expect(settled.get('j2')?.err).toBeInstanceOf(SerializationError);
    expect(settled.get('j3')).toEqual({ err: undefined, applied: true });
    expect(sent).toEqual([
      { cmd: 'ACK', id: 'j1' },
      { cmd: 'ACK', id: 'j3' },
    ]);
  });

  test('8 & 9. [MINOR] BrokerAdmin keeps cmd last and FrameParser shrinks oversized slab with trailing tail', async () => {
    const seenCmds: string[] = [];
    const fakeConn = {
      async call(cmd: Record<string, unknown>) {
        seenCmds.push(String(cmd.cmd));
        return { ok: true, cron: { name: 'c' }, data: {} };
      },
      close() {},
    };
    const admin = new BrokerAdmin(fakeConn as unknown as Connection);
    await admin.addCron({ name: 'c', queue: 'q', cmd: 'Evil' } as unknown as Parameters<
      BrokerAdmin['addCron']
    >[0]);
    await admin.addWebhook({
      url: 'https://x.test',
      events: [],
      cmd: 'Evil',
    } as unknown as Parameters<BrokerAdmin['addWebhook']>[0]);
    await admin.getDashboardQueue('q', { cmd: 'Evil' } as unknown as Parameters<
      BrokerAdmin['getDashboardQueue']
    >[1]);
    expect(seenCmds).toEqual(['Cron', 'AddWebhook', 'DashboardQueue']);

    const parser = new FrameParser();
    const bigPayload = Buffer.alloc(100 * 1024, 0x41);
    const bigFrame = frame(bigPayload);
    const smallFrame = frame(Buffer.from('tiny'));
    const frames: number[] = [];
    // Feed first 100KB of big frame, then rest of big frame + partial 2-byte header of next small frame
    parser.forEachFrame(bigFrame.subarray(0, 100 * 1024), (p) => frames.push(p.length));
    parser.forEachFrame(
      Buffer.concat([bigFrame.subarray(100 * 1024), smallFrame.subarray(0, 2)]),
      (p) => frames.push(p.length)
    );
    expect(frames).toEqual([100 * 1024]);
    const internalBuf = (parser as unknown as { buf: Buffer }).buf;
    expect(internalBuf.length).toBeLessThanOrEqual(64 * 1024);
  });
});
