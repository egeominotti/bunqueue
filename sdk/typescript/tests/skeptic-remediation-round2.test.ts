/**
 * Reproduce-first regressions for Pre-Commit Skeptic Round 2 findings.
 */

import { describe, expect, test } from 'bun:test';
import { createServer } from 'node:net';
import { decodeMessagePackFrame } from '../src/msgpack-decode.js';
import { encodeMessagePack as pack } from '../src/msgpack-encode.js';
import { AckBatcher } from '../src/ack-batcher.js';
import { BrokerAdmin } from '../src/admin.js';
import { Backpressure } from '../src/backpressure.js';
import { Bunqueue } from '../src/bunqueue/bunqueue.js';
import { TtlChecker } from '../src/bunqueue/ttl.js';
import { Connection } from '../src/connection.js';
import { ConnectionClosedError, SerializationError } from '../src/errors.js';
import { FrameParser, frame } from '../src/frame.js';
import type { Job } from '../src/job.js';
import { serializeCommand } from '../src/serialization.js';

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
          const msg = decodeMessagePackFrame(payload) as { reqId: string };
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
