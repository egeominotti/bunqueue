/** Hardening tests for Wave 2 transport, framing, backpressure, errors & BrokerAdmin. */

import { describe, expect, test } from 'bun:test';
import { createServer, type Socket } from 'node:net';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { inspect } from 'node:util';
import { runInNewContext } from 'node:vm';
import { pack, Unpackr } from 'msgpackr';
import { BrokerAdmin } from '../src/admin.js';
import { Backpressure } from '../src/backpressure.js';
import { Connection } from '../src/connection.js';
import { ConnectionPool } from '../src/connection-pool.js';
import type { ConnectionLike } from '../src/connection-types.js';
import {
  AuthError,
  CommandError,
  CommandTimeoutError,
  ConnectionClosedError,
  isUnrecoverableError,
  SerializationError,
  UNRECOVERABLE_ERROR_BRAND,
  UnrecoverableError,
} from '../src/errors.js';
import { compact, FrameParser, frame, MAX_FRAME_SIZE } from '../src/frame.js';
import { consoleLogger, type TelemetryEvent } from '../src/observability.js';
import { serializeCommand } from '../src/serialization.js';
import { openSocket } from '../src/socket-factory.js';
import { ignoredAckIndices, terminalOutcomeWasApplied } from '../src/terminal-outcome.js';
import { resolveWorkerOptions } from '../src/validation.js';

const unpackr = new Unpackr({ useRecords: false, mapsAsObjects: true });
const reply = (o: Record<string, unknown>): Buffer => frame(pack(o));

async function rpcServer(onMsg: (m: Record<string, unknown>, s: Socket) => void, path?: string) {
  const sockets: Socket[] = [];
  const srv = createServer((s) => {
    sockets.push(s);
    s.on('error', () => {});
    const p = new FrameParser();
    s.on('data', (c) => {
      for (const f of p.addData(c)) onMsg(unpackr.unpack(f) as Record<string, unknown>, s);
    });
  });
  await new Promise<void>((r) => (path ? srv.listen(path, r) : srv.listen(0, '127.0.0.1', r)));
  const port = path ? 0 : (srv.address() as { port: number }).port;
  return {
    port,
    close: async () => {
      for (const s of sockets) s.destroy();
      await new Promise<void>((r) => srv.close(() => r()));
    },
  };
}

describe('W2-1..W2-2 socket-factory and connection-base', () => {
  test('caFile cause, TLS EOF close, AbortSignal & Unix socketPath', async () => {
    const err = await openSocket('127.0.0.1', 6789, { caFile: '/no/ca.pem' }, 500).catch((e) => e);
    expect(err).toBeInstanceOf(ConnectionClosedError);
    expect((err as Error).cause).toBeDefined();

    const rst = createServer((s) => s.destroy());
    await new Promise<void>((r) => rst.listen(0, '127.0.0.1', r));
    const t0 = performance.now();
    const p = (rst.address() as { port: number }).port;
    await expect(openSocket('127.0.0.1', p, true, 4000)).rejects.toBeInstanceOf(
      ConnectionClosedError
    );
    expect(performance.now() - t0).toBeLessThan(1000);
    await new Promise<void>((r) => rst.close(() => r()));

    const abort = new AbortController();
    abort.abort();
    await expect(
      openSocket('127.0.0.1', 6789, false, 4000, { signal: abort.signal })
    ).rejects.toBeInstanceOf(ConnectionClosedError);

    const socketPath = join(tmpdir(), `bq-uds-${process.pid}-${Date.now()}.sock`);
    const uds = await rpcServer(
      (m, s) => s.write(reply({ ok: true, reqId: m.reqId, data: { pong: true } })),
      socketPath
    );
    const conn = new Connection({ socketPath });
    expect(await conn.ping()).toBe(true);
    conn.close();
    await uds.close();
  });

  test('private #token, validation, Auth race/timeout/no-backoff & close during Auth', async () => {
    const secret = 'super-secret-token-xyz';
    const c0 = new Connection({ host: '127.0.0.1', port: 6789, token: secret });
    expect(c0.hasToken).toBe(true);
    expect(Object.keys(c0)).not.toContain('token');
    expect(inspect(c0) + JSON.stringify(c0)).not.toContain(secret);
    const bads = [
      { host: '' },
      { port: 0 },
      { port: 70_000 },
      { port: 1.5 },
      { token: 123 },
      { tls: 'y' },
    ];
    for (const bad of bads) expect(() => new Connection(bad as never)).toThrow();

    const srv = await rpcServer((m, s) => {
      if (m.cmd !== 'Auth')
        return void s.write(reply({ ok: true, reqId: m.reqId, data: { pong: true } }));
      const r = m.token === 'good' ? { ok: true } : { ok: false, error: 'bad' };
      setTimeout(() => s.write(reply({ ...r, reqId: m.reqId })), 25);
    });
    const silent = await rpcServer(() => {});
    try {
      const bad = new Connection({ host: '127.0.0.1', port: srv.port, token: 'wrong' });
      let fired = false;
      bad.on('connect', () => void (fired = true));
      await expect(bad.connect()).rejects.toBeInstanceOf(AuthError);
      expect([fired, bad.isBackedOff]).toEqual([false, false]);
      await expect(bad.connect()).rejects.toBeInstanceOf(AuthError);
      bad.close();

      const inf = new Connection({
        host: '127.0.0.1',
        port: silent.port,
        token: 'good',
        connectTimeoutMs: 40,
        commandTimeoutMs: Number.POSITIVE_INFINITY,
      });
      await expect(inf.connect()).rejects.toBeInstanceOf(CommandTimeoutError);
      inf.close();

      const closing = new Connection({ host: '127.0.0.1', port: srv.port, token: 'good' });
      let evt = false;
      closing.on('connect', () => void (evt = true));
      const p = closing.connect();
      setTimeout(() => closing.close(), 5);
      await expect(p).rejects.toBeInstanceOf(ConnectionClosedError);
      expect([closing.isConnected, evt]).toEqual([false, false]);
    } finally {
      await srv.close();
      await silent.close();
    }
  });
});

describe('W2-3..W2-7 decoding, framing, backpressure, pool & validation', () => {
  test('poison reqId, strict ok, corrupt teardown, copyBuffers & write-queue cap', async () => {
    const events: TelemetryEvent[] = [];
    const srv = await rpcServer((m, s) => {
      if (m.cmd === 'PoisonReqId') {
        s.write(reply({ ok: true, reqId: { toString: null, valueOf: null } }));
        s.write(reply({ ok: true, reqId: m.reqId, bin: new Uint8Array([7, 8, 9]) }));
      } else if (m.cmd === 'TruthyOk') {
        s.write(reply({ ok: 'yes' as never, error: 123 as never, reqId: m.reqId }));
      } else if (m.cmd === 'Corrupt') s.write(frame(Buffer.from([0xc1, 0xc1, 0xc1])));
    });
    const base = { host: '127.0.0.1', port: srv.port };
    const conn = new Connection({ ...base, onTelemetry: (e) => events.push(e) });
    const capped = new Connection({ ...base, maxWriteQueueBytes: 64 });
    try {
      const r1 = await conn.call<{ ok: true; bin: Uint8Array }>({ cmd: 'PoisonReqId' });
      expect(r1.bin.buffer.byteLength).toBe(3);
      await expect(conn.call({ cmd: 'TruthyOk' })).rejects.toThrow('unknown server error');
      await expect(conn.call({ cmd: 'Corrupt' })).rejects.toBeInstanceOf(ConnectionClosedError);
      expect(events.some((e) => e.type === 'error' && e.operation === 'socket')).toBe(true);
      await expect(capped.call({ cmd: 'PUSH', data: 'x'.repeat(200) })).rejects.toBeInstanceOf(
        ConnectionClosedError
      );
    } finally {
      conn.close();
      capped.close();
      await srv.close();
    }
  });

  test('FrameParser, compact, Backpressure semaphore, pool health & ackBatch validation', async () => {
    const parser = new FrameParser();
    expect(() => parser.addData(Buffer.from([0, 0, 0, 0]))).toThrow(ConnectionClosedError);
    const big = Buffer.alloc(4);
    big.writeUInt32BE(MAX_FRAME_SIZE + 1, 0);
    expect(() => parser.addData(big)).toThrow(ConnectionClosedError);
    const wire = frame(Buffer.from([1, 2, 3, 4]));
    expect(parser.addData(wire.subarray(0, 2))).toHaveLength(0);
    expect(parser.addData(wire.subarray(2, 5))).toHaveLength(0);
    expect(Array.from(parser.addData(wire.subarray(5))[0])).toEqual([1, 2, 3, 4]);

    const out = compact(Object.assign(Object.create({ inherited: 1 }), { a: 1, b: undefined }));
    expect([Object.getPrototypeOf(out), 'inherited' in out, out.a]).toEqual([null, false, 1]);

    const bp = new Backpressure(2);
    expect([bp.acquire(), bp.acquire()]).toEqual([undefined, undefined]);
    const p3 = bp.acquire();
    await expect(bp.acquire(undefined, 20, 'PUSH')).rejects.toBeInstanceOf(CommandTimeoutError);
    bp.release();
    await p3;
    const p4 = bp.acquire();
    bp.clear();
    await expect(p4).rejects.toBeInstanceOf(ConnectionClosedError);

    const srv = await rpcServer((m, s) =>
      s.write(reply({ ok: true, reqId: m.reqId, data: { pong: true } }))
    );
    const pool = new ConnectionPool(2, { host: '127.0.0.1', port: srv.port });
    let secondRan = false;
    pool.on('connect', () => {
      throw new Error('boom');
    });
    pool.on('connect', () => void (secondRan = true));
    await pool.connect();
    expect(secondRan).toBe(true);
    const members = (pool as unknown as { connections: Connection[] }).connections;
    members[0].close();
    expect(await pool.ping()).toBe(true);
    pool.close();
    expect(members[0].listenerCount('connect')).toBe(0);
    await srv.close();
    const mk = (v: unknown) =>
      resolveWorkerOptions({ ackBatch: { enabled: true, maxSize: v as number } });
    expect(() => mk(Number.NaN)).toThrow(RangeError);
    expect(() => mk('bad')).toThrow(TypeError);
  });
});

describe('W2-8 serialization, errors, observability, terminal-outcome & BrokerAdmin', () => {
  test('array getters, DAG DoS, cross-realm, cause/brand, safe logger & outcomes', () => {
    let called = false;
    const arr: unknown[] = [];
    Object.defineProperty(arr, 0, { enumerable: true, get: () => ((called = true), 'x') });
    expect(() => serializeCommand({ cmd: 'PUSH', arr }, '1')).toThrow(SerializationError);
    expect(called).toBe(false);

    let dag: unknown = { leaf: 1 };
    for (let i = 0; i < 22; i++) dag = [dag, dag];
    expect(() => serializeCommand({ cmd: 'PUSH', dag }, '1')).toThrow(SerializationError);
    const foreign = runInNewContext('({ ok: true, d: new Date(1000) })');
    expect(() => serializeCommand({ cmd: 'PUSH', v: foreign }, '1')).not.toThrow();

    const root = new Error('root');
    expect(new ConnectionClosedError('wrap', { cause: root }).cause).toBe(root);
    const unrec = new UnrecoverableError('stop');
    const canonical = Object.assign(new Error('x'), { name: 'UnrecoverableError' });
    expect(unrec[UNRECOVERABLE_ERROR_BRAND]).toBe(true);
    expect(isUnrecoverableError(unrec) && isUnrecoverableError(canonical)).toBe(true);

    const cyc: Record<string, unknown> = { big: 123n };
    cyc.self = cyc;
    const orig = console.error;
    console.error = () => {};
    try {
      expect(() => consoleLogger('error').error('boom', cyc)).not.toThrow();
    } finally {
      console.error = orig;
    }

    expect(terminalOutcomeWasApplied({ applied: true })).toBe(true);
    expect(() => terminalOutcomeWasApplied({ bogus: 1 })).toThrow(CommandError);
    expect(ignoredAckIndices({}, [{ id: '1' }]).size).toBe(0);
    const sparse = { ignoredIndices: [0], ignoredIds: new Array<string>(1) };
    expect(() => ignoredAckIndices(sparse, [{ id: '1' }])).toThrow(CommandError);
  });

  test('BrokerAdmin dispatches all 22 v2.9.24 commands and respects ownership', async () => {
    const cmds: string[] = [];
    let closedBorrowed = false;
    const mockRes = Object.assign(
      { ok: true, data: { metrics: 'm', removed: true }, stats: {}, metrics: {}, queues: [] },
      { crons: [], cron: { name: 'c' }, job: { id: '1' }, progress: 50 }
    );
    const mockConn: ConnectionLike = {
      isConnected: true,
      generation: 1,
      connect: async () => {},
      close: () => void (closedBorrowed = true),
      ping: async () => (cmds.push('Ping'), true),
      on: () => mockConn,
      call: async <R = Record<string, unknown>>(c: { cmd: string }) => (
        cmds.push(c.cmd),
        mockRes as R
      ),
    };
    const a = new BrokerAdmin(mockConn);
    const noArg =
      'ping hello getStats getMetrics getPrometheusMetrics getStorageStatus compactMemory listQueues listWorkers listCrons listWebhooks getDashboardOverview getDashboardQueues'.split(
        ' '
      ) as Array<keyof BrokerAdmin>;
    for (const m of noArg) await (a[m] as () => Promise<unknown>)();
    await Promise.all([
      a.getCron('c'),
      a.addCron({ name: 'c', queue: 'q', schedule: '* * * * *' }),
      a.deleteCron('c'),
      a.addWebhook({ url: 'https://example.com', events: ['job.completed'] }),
      a.removeWebhook('w1'),
      a.setWebhookEnabled('w1', false),
      a.getDashboardQueue('q', { includeJobs: true }),
      a.getJobByCustomId('cid'),
    ]);
    expect((await a.getProgress('1')).progress).toBe(50);
    a.disconnect();
    expect([closedBorrowed, cmds.length]).toEqual([false, 22]);
  });
});
