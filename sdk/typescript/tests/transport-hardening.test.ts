/** Hardening tests for Wave 2 transport, framing, backpressure, errors & BrokerAdmin. */

import { describe, expect, test } from 'bun:test';
import { rmSync } from 'node:fs';
import { connect, createServer, type Socket } from 'node:net';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { inspect } from 'node:util';
import { encodeMessagePack as pack } from '../src/msgpack-encode.js';
import { Backpressure } from '../src/backpressure.js';
import { Connection } from '../src/connection.js';
import { ConnectionPool } from '../src/connection-pool.js';
import { AuthError, CommandTimeoutError, ConnectionClosedError } from '../src/errors.js';
import { compact, FrameParser, frame, MAX_FRAME_SIZE } from '../src/frame.js';
import type { TelemetryEvent } from '../src/observability.js';
import { openSocket } from '../src/socket-factory.js';
import { resolveWorkerOptions } from '../src/validation.js';
import { startServer } from './harness.js';
import { getSharedBrokerPort, startRealTcpProxy, uniqueQueue } from './real-tcp-proxy.js';

const reply = (o: Record<string, unknown>): Buffer => frame(pack(o));

/** Byte-transparent Unix domain socket bridge forwarding raw frames to a real TCP broker. */
async function startUdsBridge(upstreamPort: number, socketPath: string) {
  const sockets = new Set<Socket>();
  const srv = createServer((client) => {
    sockets.add(client);
    const upstream = connect({ host: '127.0.0.1', port: upstreamPort });
    sockets.add(upstream);
    const cleanup = () => {
      sockets.delete(client);
      sockets.delete(upstream);
      if (!client.destroyed) client.destroy();
      if (!upstream.destroyed) upstream.destroy();
    };
    client.on('error', cleanup);
    upstream.on('error', cleanup);
    client.on('close', cleanup);
    upstream.on('close', cleanup);
    client.pipe(upstream);
    upstream.pipe(client);
  });
  await new Promise<void>((r) => srv.listen(socketPath, r));
  return {
    close: async () => {
      for (const s of sockets) s.destroy();
      sockets.clear();
      await new Promise<void>((r) => srv.close(() => r()));
      rmSync(socketPath, { force: true });
    },
  };
}

/** Silent blackhole TCP listener (Category C wire-timeout probe; never sends bytes). */
async function startSilentBlackhole() {
  const sockets = new Set<Socket>();
  const srv = createServer((s) => {
    sockets.add(s);
    s.on('error', () => {});
    s.on('close', () => sockets.delete(s));
    s.resume();
  });
  await new Promise<void>((r) => srv.listen(0, '127.0.0.1', r));
  const port = (srv.address() as { port: number }).port;
  return {
    port,
    close: async () => {
      for (const s of sockets) s.destroy();
      sockets.clear();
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

    const brokerPort = await getSharedBrokerPort();
    const socketPath = join(tmpdir(), `bq-uds-${process.pid}-${Date.now()}.sock`);
    const uds = await startUdsBridge(brokerPort, socketPath);
    const conn = new Connection({ socketPath });
    try {
      expect(await conn.ping()).toBe(true);
    } finally {
      conn.close();
      await uds.close();
    }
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

    const authServer = await startServer({ AUTH_TOKENS: 'good' });
    const srv = await startRealTcpProxy({
      upstreamPort: authServer.port,
      onRequest: (cmd) => (cmd === 'Auth' ? { delayMs: 25 } : 'forward'),
    });
    const silent = await startSilentBlackhole();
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
      authServer.proc.kill();
    }
  });
});

describe('W2-3..W2-7 decoding, framing, backpressure, pool & validation', () => {
  test('poison reqId, strict ok, corrupt teardown, copyBuffers & write-queue cap', async () => {
    const events: TelemetryEvent[] = [];
    const brokerPort = await getSharedBrokerPort();
    let faultStep = 0;
    const srv = await startRealTcpProxy({
      upstreamPort: brokerPort,
      onResponse: (payload) => {
        faultStep += 1;
        if (faultStep === 1) {
          return {
            rawBytes: Buffer.concat([
              reply({ ok: true, reqId: { toString: null, valueOf: null } }),
              reply({ ok: true, reqId: payload.reqId, bin: new Uint8Array([7, 8, 9]) }),
            ]),
          };
        }
        if (faultStep === 2) {
          return {
            reply: { ok: 'yes' as never, error: 123 as never, reqId: payload.reqId },
          };
        }
        return { rawBytes: frame(Buffer.from([0xc1, 0xc1, 0xc1])) };
      },
    });
    const base = { host: '127.0.0.1', port: srv.port };
    const conn = new Connection({ ...base, onTelemetry: (e) => events.push(e) });
    const capped = new Connection({ ...base, maxWriteQueueBytes: 64 });
    try {
      const r1 = await conn.call<{ ok: true; bin: Uint8Array }>({ cmd: 'Ping' });
      expect(r1.bin.buffer.byteLength).toBe(3);
      await expect(conn.call({ cmd: 'Ping' })).rejects.toThrow('unknown server error');
      await expect(conn.call({ cmd: 'Ping' })).rejects.toBeInstanceOf(ConnectionClosedError);
      expect(events.some((e) => e.type === 'error' && e.operation === 'socket')).toBe(true);
      await expect(
        capped.call({ cmd: 'PUSH', queue: uniqueQueue('cap'), data: 'x'.repeat(200) })
      ).rejects.toBeInstanceOf(ConnectionClosedError);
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

    const brokerPort = await getSharedBrokerPort();
    const pool = new ConnectionPool(2, { host: '127.0.0.1', port: brokerPort });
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
    const mk = (v: unknown) =>
      resolveWorkerOptions({ ackBatch: { enabled: true, maxSize: v as number } });
    expect(() => mk(Number.NaN)).toThrow(RangeError);
    expect(() => mk('bad')).toThrow(TypeError);
  });
});
