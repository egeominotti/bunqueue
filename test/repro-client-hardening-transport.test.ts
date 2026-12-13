/**
 * Wave 8A RED -> GREEN regressions:
 * - Baseline #0: Bundled BunqueueError + subclass `.name` exactness & unified error identity
 * - Item #1a: BigInt rejected at client TCP send boundary with SerializationError
 * - Item #1b: 64 MiB MAX_FRAME_SIZE guard before socket write without tearing down connection
 * - Item #9: Auth failure throws typed AuthError and stops reconnect loop
 * - Item #10: failWire uses isUnrecoverableError (canonical + legacy symbol + cross-realm)
 * - Item #11a: CLIENT_MAX_WRITE_QUEUE_BYTES includes 4-byte frame header (64 MiB + 4)
 * - Item #11b: IPv6 bracket stripping ([::1] -> ::1) in native Bun.connect transport
 * - Item #11c: TLS handshake failure onClose() does not rejectAll() queued commands awaiting reconnect
 * - Item #14b: getSharedTcpClient evicts closed clients & safe ref-counted release
 * - Item #14c: TcpConnectionPool.release() prevents double-release underflow / stealing
 * - Item #14d: Redact token, tls.key, tls.passphrase on TcpClientState and TcpConnectionPool
 */

import { afterEach, describe, expect, test } from 'bun:test';
import { once } from 'node:events';
import { mkdtempSync, readFileSync, rmSync } from 'node:fs';
import { createServer, type Socket } from 'node:net';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { createServer as createTlsServer } from 'node:tls';
import { inspect } from 'node:util';
import { runInNewContext } from 'node:vm';
import * as canonicalClient from '../src/client';
import { Queue } from '../src/client';
import { buildFailCommand, failEmbeddedArgs } from '../src/client/queue/failWire';
import { TcpClient } from '../src/client/tcp/client';
import {
  assertClientSerializable,
  encodeClientFrame,
} from '../src/client/tcp/runtime/encodeCommand';
import * as sharedTcp from '../src/client/tcp/shared';
import * as nativeTransport from '../src/client/tcp/transport';
import { closeAllSharedPools, getSharedPool, TcpConnectionPool } from '../src/client/tcpPool';
import { FrameParser, MAX_FRAME_SIZE } from '../src/infrastructure/server/protocol/frameParser';
import { decodeMessagePack as unpack, encodeMessagePack as pack } from '../src/shared/msgpack';

const distIndex = (await import('../sdk/typescript/dist/index.js')) as Record<string, unknown>;
const distLegacy = (await import('../sdk/typescript/dist/legacy.js')) as Record<string, unknown>;

const tempDirs: string[] = [];
const cleanups: Array<() => void | Promise<void>> = [];

function trackCleanup(fn: () => void | Promise<void>): void {
  cleanups.push(fn);
}

afterEach(async () => {
  while (cleanups.length > 0) {
    await cleanups.pop()?.();
  }
  sharedTcp.closeSharedTcpClient();
  closeAllSharedPools();
  while (tempDirs.length > 0) {
    rmSync(tempDirs.pop()!, { recursive: true, force: true });
  }
});

async function startFrameServer(
  onCommand: (cmd: Record<string, unknown>, socket: Socket) => void,
  host = '127.0.0.1'
): Promise<{
  port: number;
  connections: () => number;
  received: Array<Record<string, unknown>>;
  dropAll: () => void;
  close: () => Promise<void>;
}> {
  const sockets = new Set<Socket>();
  const received: Array<Record<string, unknown>> = [];
  let connectionCount = 0;

  const server = createServer((socket) => {
    connectionCount++;
    sockets.add(socket);
    socket.on('error', () => {});
    socket.on('close', () => sockets.delete(socket));
    const parser = new FrameParser();
    socket.on('data', (chunk) => {
      for (const frame of parser.addData(chunk as Buffer)) {
        const msg = unpack<Record<string, unknown>>(frame);
        received.push(msg);
        onCommand(msg, socket);
      }
    });
  });

  server.listen(0, host);
  await once(server, 'listening');
  const port = (server.address() as { port: number }).port;

  const close = async () => {
    for (const s of sockets) s.destroy();
    await new Promise<void>((resolve) => server.close(() => resolve()));
  };
  trackCleanup(close);

  return {
    port,
    connections: () => connectionCount,
    received,
    dropAll: () => {
      for (const s of sockets) s.destroy();
    },
    close,
  };
}

function generateSelfSignedCert(): { cert: string; key: string } {
  const dir = mkdtempSync(join(tmpdir(), 'bq-8a-tls-'));
  tempDirs.push(dir);
  const certPath = join(dir, 'cert.pem');
  const keyPath = join(dir, 'key.pem');
  const res = Bun.spawnSync([
    'openssl',
    'req',
    '-x509',
    '-newkey',
    'rsa:2048',
    '-keyout',
    keyPath,
    '-out',
    certPath,
    '-days',
    '1',
    '-nodes',
    '-subj',
    '/CN=localhost',
  ]);
  if (res.exitCode !== 0) throw new Error(res.stderr.toString());
  return { cert: readFileSync(certPath, 'utf8'), key: readFileSync(keyPath, 'utf8') };
}

describe('Wave 8A: Baseline #0 — Error names & unified identity', () => {
  const errorNames = [
    'BunqueueError',
    'ConnectionClosedError',
    'CommandTimeoutError',
    'CommandError',
    'SerializationError',
    'AuthError',
    'UnrecoverableError',
  ] as const;

  test('bundled dist/index.js and dist/legacy.js expose exact .name without bundler "2" suffix and share identity', () => {
    const cause = new Error('root');
    for (const name of errorNames) {
      const IndexCtor = distIndex[name] as new (msg: string, opts?: ErrorOptions) => Error;
      const LegacyCtor = distLegacy[name] as new (msg: string, opts?: ErrorOptions) => Error;
      expect(typeof IndexCtor).toBe('function');
      expect(typeof LegacyCtor).toBe('function');
      expect(IndexCtor).toBe(LegacyCtor);

      const err = new IndexCtor(`${name}-msg`, { cause });
      expect(err.name).toBe(name);
      expect(err.message).toBe(`${name}-msg`);
      expect(err.cause).toBe(cause);
      expect(err instanceof (distIndex.BunqueueError as new () => Error)).toBe(true);
    }
  });

  test('canonical src/client exports the full typed error hierarchy with exact .name', () => {
    const clientMod = canonicalClient as Record<string, unknown>;
    const cause = new Error('canonical-root');
    for (const name of errorNames) {
      const Ctor = clientMod[name] as new (msg: string, opts?: ErrorOptions) => Error;
      expect(typeof Ctor).toBe('function');
      const err = new Ctor(`${name}-msg`, { cause });
      expect(err.name).toBe(name);
      expect(err.message).toBe(`${name}-msg`);
      expect(err.cause).toBe(cause);
    }
    expect(typeof clientMod.isUnrecoverableError).toBe('function');
    expect(clientMod.UNRECOVERABLE_ERROR_BRAND).toBe(Symbol.for('bunqueue.unrecoverable'));
  });
});

describe('Wave 8A: Items #1a & #1b — BigInt and 64 MiB frame guards on client TCP send', () => {
  test('#1a: rejects BigInt payloads (connected fast path & queued path) with SerializationError without touching the socket', async () => {
    const srv = await startFrameServer((msg, socket) => {
      socket.write(FrameParser.frame(pack({ ok: true, reqId: msg.reqId, data: { pong: true } })));
    });

    const client = new TcpClient({
      host: '127.0.0.1',
      port: srv.port,
      autoReconnect: false,
      commandTimeout: 2_000,
      pingInterval: 0,
    });
    trackCleanup(() => client.close());

    // 1. Queued path (before connect)
    const queuedBigInt = await client
      .send({ cmd: 'PUSH', queue: 'q', data: { nested: [1, 2n] } })
      .catch((e: unknown) => e);
    expect(queuedBigInt).toBeInstanceOf(Error);
    expect((queuedBigInt as Error).name).toBe('SerializationError');
    const SerErr = (canonicalClient as Record<string, unknown>).SerializationError as new (
      m?: string
    ) => Error;
    expect(typeof SerErr).toBe('function');
    expect(queuedBigInt).toBeInstanceOf(SerErr);
    expect(srv.received.filter((m) => m.cmd === 'PUSH')).toHaveLength(0);

    // 2. Connected fast path: direct, nested object, Map, Set
    await client.connect();
    for (const data of [
      { id: 42n },
      { map: new Map<unknown, unknown>([['k', 7n]]) },
      { set: new Set<unknown>([9n]) },
    ]) {
      const err = await client.send({ cmd: 'PUSH', queue: 'q', data }).catch((e: unknown) => e);
      expect(err).toBeInstanceOf(SerErr);
      expect((err as Error).name).toBe('SerializationError');
    }
    expect(srv.received.filter((m) => m.cmd === 'PUSH')).toHaveLength(0);

    // 3. Binary TypedArrays including BigInt64Array remain valid and connection stays healthy
    const viewRes = await client.send({
      cmd: 'PUSH',
      queue: 'q',
      data: { raw: new BigInt64Array([1n, -2n]) },
    });
    expect(viewRes.ok).toBe(true);
    expect(client.isConnected()).toBe(true);
    expect((await client.send({ cmd: 'Ping' })).ok).toBe(true);
  });

  test('#1b: rejects >64 MiB frames with SerializationError before writing without tearing down the live TCP connection', async () => {
    const srv = await startFrameServer((msg, socket) => {
      socket.write(FrameParser.frame(pack({ ok: true, reqId: msg.reqId, data: { pong: true } })));
    });

    const client = new TcpClient({
      host: '127.0.0.1',
      port: srv.port,
      autoReconnect: false,
      commandTimeout: 5_000,
      pingInterval: 0,
    });
    trackCleanup(() => client.close());
    await client.connect();

    let disconnectedCount = 0;
    client.on('disconnected', () => {
      disconnectedCount++;
    });

    // Exact boundary: 64 MiB binary payload + command fields pushes encoded frame payload > MAX_FRAME_SIZE
    const boundaryPayload = new Uint8Array(MAX_FRAME_SIZE);
    const boundaryErr = await client
      .send({ cmd: 'PUSH', queue: 'q', data: { blob: boundaryPayload } })
      .catch((e: unknown) => e);
    expect(boundaryErr).toBeInstanceOf(Error);
    expect((boundaryErr as Error).name).toBe('SerializationError');

    const SerErr = (canonicalClient as Record<string, unknown>).SerializationError as new (
      m?: string
    ) => Error;
    expect(typeof SerErr).toBe('function');
    expect(boundaryErr).toBeInstanceOf(SerErr);

    // Huge payload (> MAX_FRAME_SIZE) rejected immediately without socket disruption
    const hugeErr = await client
      .send({ cmd: 'PUSH', queue: 'q', data: { blob: new Uint8Array(MAX_FRAME_SIZE + 64) } })
      .catch((e: unknown) => e);
    expect(hugeErr).toBeInstanceOf(SerErr);
    expect((hugeErr as Error).name).toBe('SerializationError');

    // Zero oversized commands reached the server and live connection stayed intact
    expect(srv.received.filter((m) => m.cmd === 'PUSH')).toHaveLength(0);
    expect(disconnectedCount).toBe(0);
    expect(client.isConnected()).toBe(true);
    expect((await client.send({ cmd: 'Ping' })).ok).toBe(true);
    expect(srv.connections()).toBe(1);
  });

  test('Fix R1 #2 & #3: Error name/message/cause, Symbol -> SerializationError, exact 64 MiB leaf, cumulative budget, and multibyte post-encode guard', async () => {
    const srv = await startFrameServer((msg, socket) => {
      socket.write(FrameParser.frame(pack({ ok: true, reqId: msg.reqId, data: { pong: true } })));
    });
    const client = new TcpClient({
      host: '127.0.0.1',
      port: srv.port,
      autoReconnect: false,
      commandTimeout: 2_000,
      pingInterval: 0,
    });
    trackCleanup(() => client.close());
    await client.connect();

    const SerErr = canonicalClient.SerializationError;

    // #2: Error.name, Error.message, and Error.cause are all validated
    const bigIntNameErr = new Error('ok');
    (bigIntNameErr as unknown as { name: unknown }).name = 1n;
    const bigIntMsgErr = new Error('ok');
    (bigIntMsgErr as unknown as { message: unknown }).message = 2n;
    const bigIntCauseErr = new Error('ok', { cause: 3n });
    const hugeMsgErr = new Error('e'.repeat(MAX_FRAME_SIZE));

    for (const badErr of [bigIntNameErr, bigIntMsgErr, bigIntCauseErr, hugeMsgErr]) {
      expect(() => assertClientSerializable({ cmd: 'PUSH', data: badErr })).toThrow(SerErr);
    }

    // #3a: Symbol rejects with SerializationError (not raw TypeError) without breaking connection
    const symErr = await client
      .send({ cmd: 'PUSH', queue: 'q', data: { sym: Symbol('s') } })
      .catch((e: unknown) => e);
    expect(symErr).toBeInstanceOf(SerErr);
    expect((symErr as Error).name).toBe('SerializationError');

    // #3b: Exact 64 MiB string/binary leaves and repeated-reference cumulative budget reject BEFORE encode allocation
    expect(() =>
      assertClientSerializable({ cmd: 'PUSH', data: 'a'.repeat(MAX_FRAME_SIZE) })
    ).toThrow(SerErr);
    expect(() =>
      assertClientSerializable({ cmd: 'PUSH', data: new Uint8Array(MAX_FRAME_SIZE) })
    ).toThrow(SerErr);
    const shared1MiB = new Uint8Array(1024 * 1024);
    expect(() =>
      assertClientSerializable({ cmd: 'PUSH', data: new Array(100).fill(shared1MiB) })
    ).toThrow(SerErr);

    // #3c: Multibyte UTF-8 near-64 MiB payload (35M chars -> 70 MiB UTF-8) caught by post-encode MAX_FRAME_SIZE guard
    const multibyteOversized = 'é'.repeat(35 * 1024 * 1024);
    expect(() => encodeClientFrame({ cmd: 'PUSH', data: multibyteOversized })).toThrow(SerErr);

    // Live connection remains healthy after all rejections
    expect(srv.received.filter((m) => m.cmd === 'PUSH')).toHaveLength(0);
    expect(client.isConnected()).toBe(true);
    expect((await client.send({ cmd: 'Ping' })).ok).toBe(true);
  });
});

describe('Wave 8A: Item #9 — AuthError stops reconnect loop while transient drops reconnect', () => {
  test('TcpClient throws typed AuthError, rejects queued commands, stops reconnect loop, and keeps explicit re-connect working', async () => {
    let authCalls = 0;
    const srv = await startFrameServer((msg, socket) => {
      if (msg.cmd === 'Auth') {
        authCalls++;
        socket.write(
          FrameParser.frame(pack({ ok: false, reqId: msg.reqId, error: 'Invalid token' }))
        );
      }
    });

    const client = new TcpClient({
      host: '127.0.0.1',
      port: srv.port,
      token: 'wrong-token',
      autoReconnect: true,
      maxReconnectAttempts: 5,
      reconnectDelay: 25,
      maxReconnectDelay: 50,
      connectTimeout: 2_000,
      commandTimeout: 2_000,
      pingInterval: 0,
    });
    client.on('error', () => {});
    trackCleanup(() => client.close());

    let reconnectingEvents = 0;
    client.on('reconnecting', () => {
      reconnectingEvents++;
    });

    const cmdPromise = client.send({ cmd: 'Ping' }).catch((e: unknown) => e);
    const err = await cmdPromise;
    expect(err).toBeInstanceOf(Error);
    expect((err as Error).message).toBe('Authentication failed');
    expect(client.isConnected()).toBe(false);
    expect(client.getState()).toBe('disconnected');

    await Bun.sleep(200);
    expect(reconnectingEvents).toBe(0);
    expect(authCalls).toBe(1);

    const AuthErrCtor = (canonicalClient as Record<string, unknown>).AuthError as new (
      m?: string
    ) => Error;
    expect(typeof AuthErrCtor).toBe('function');
    expect(err).toBeInstanceOf(AuthErrCtor);
    expect((err as Error).name).toBe('AuthError');

    // Explicit second connect() still attempts a real connection and throws AuthError
    const secondErr = await client.connect().catch((e: unknown) => e);
    expect(secondErr).toBeInstanceOf(AuthErrCtor);
    expect((secondErr as Error).message).toBe('Authentication failed');
    expect(authCalls).toBe(2);
  });

  test('Queue with invalid token rejects with AuthError and does not reconnect-loop; valid transient drop still reconnects', async () => {
    let authRejects = 0;
    const srv = await startFrameServer((msg, socket) => {
      if (msg.cmd === 'Auth') {
        if (msg.token === 'good-token') {
          socket.write(FrameParser.frame(pack({ ok: true, reqId: msg.reqId })));
        } else {
          authRejects++;
          socket.write(FrameParser.frame(pack({ ok: false, reqId: msg.reqId, error: 'Denied' })));
        }
        return;
      }
      socket.write(FrameParser.frame(pack({ ok: true, reqId: msg.reqId, data: { pong: true } })));
    });

    const badQueue = new Queue('auth-loop-q', {
      embedded: false,
      connection: {
        host: '127.0.0.1',
        port: srv.port,
        token: 'bad-token',
        poolSize: 1,
        autoReconnect: true,
        maxReconnectAttempts: 4,
        reconnectDelay: 25,
        connectTimeout: 2_000,
        commandTimeout: 2_000,
        pingInterval: 0,
      },
    });
    trackCleanup(() => badQueue.close());

    const qErr = await badQueue.add('j', { x: 1 }).catch((e: unknown) => e);
    expect(qErr).toBeInstanceOf(Error);
    await Bun.sleep(200);
    expect(authRejects).toBe(1);

    const AuthErrCtor = (canonicalClient as Record<string, unknown>).AuthError as new (
      m?: string
    ) => Error;
    expect(typeof AuthErrCtor).toBe('function');
    expect(qErr).toBeInstanceOf(AuthErrCtor);

    // Bundled dist/index.js Queue must throw errors matching distIndex.AuthError and distIndex.SerializationError
    const DistQueue = distIndex.Queue as new (
      name: string,
      opts: Record<string, unknown>
    ) => { add: (n: string, d: unknown) => Promise<unknown>; close: () => Promise<void> };
    const DistAuthError = distIndex.AuthError as new () => Error;
    const DistSerializationError = distIndex.SerializationError as new () => Error;

    const distBadQueue = new DistQueue('dist-auth-q', {
      embedded: false,
      connection: {
        host: '127.0.0.1',
        port: srv.port,
        token: 'bad-token',
        poolSize: 1,
        autoReconnect: true,
        maxReconnectAttempts: 3,
        reconnectDelay: 25,
        pingInterval: 0,
      },
    });
    trackCleanup(() => distBadQueue.close());
    const distAuthErr = await distBadQueue.add('j', { ok: false }).catch((e: unknown) => e);
    expect(distAuthErr).toBeInstanceOf(DistAuthError);
    expect((distAuthErr as Error).name).toBe('AuthError');

    const distGoodQueue = new DistQueue('dist-ser-q', {
      embedded: false,
      connection: {
        host: '127.0.0.1',
        port: srv.port,
        token: 'good-token',
        poolSize: 1,
        autoReconnect: false,
        pingInterval: 0,
      },
    });
    trackCleanup(() => distGoodQueue.close());
    const distSerErr = await distGoodQueue.add('big', { n: 99n }).catch((e: unknown) => e);
    expect(distSerErr).toBeInstanceOf(DistSerializationError);
    expect((distSerErr as Error).name).toBe('SerializationError');

    // Transient TCP drop on an authenticated client STILL reconnects automatically
    const goodClient = new TcpClient({
      host: '127.0.0.1',
      port: srv.port,
      token: 'good-token',
      autoReconnect: true,
      maxReconnectAttempts: 5,
      reconnectDelay: 20,
      maxReconnectDelay: 50,
      pingInterval: 0,
    });
    goodClient.on('error', () => {});
    trackCleanup(() => goodClient.close());
    await goodClient.connect();
    expect(goodClient.isConnected()).toBe(true);

    let reconnected!: () => void;
    const reconnectedPromise = new Promise<void>((resolve) => {
      reconnected = resolve;
    });
    goodClient.once('connected', reconnected);
    srv.dropAll();
    await Promise.race([
      reconnectedPromise,
      Bun.sleep(2_000).then(() => {
        throw new Error('Transient drop did not reconnect');
      }),
    ]);
    expect(goodClient.isConnected()).toBe(true);
    expect((await goodClient.send({ cmd: 'Ping' })).ok).toBe(true);
  });
});

describe('Wave 8A: Item #10 — failWire honors cross-realm & legacy UnrecoverableError brands', () => {
  test('buildFailCommand and failEmbeddedArgs recognize canonical brand, legacy brand, cross-realm name, and falsy suppression', () => {
    const canonicalBranded = Object.assign(new Error('canon'), {
      [Symbol.for('bunqueue.unrecoverable')]: true,
    });
    const legacyBranded = Object.assign(new Error('legacy'), {
      [Symbol.for('bunqueue.UnrecoverableError')]: true,
    });
    const crossRealm = runInNewContext(
      `(() => { const e = new Error('xrealm'); e.name = 'UnrecoverableError'; return e; })()`
    ) as Error;
    const suppressed = Object.assign(new Error('suppressed'), {
      name: 'UnrecoverableError',
      [Symbol.for('bunqueue.unrecoverable')]: false,
    });

    for (const err of [canonicalBranded, legacyBranded, crossRealm]) {
      expect(buildFailCommand('j1', err, 'tok').unrecoverable).toBe(true);
      expect(failEmbeddedArgs(err, 'tok')[2]).toBe(true);
    }
    expect(buildFailCommand('j2', suppressed, 'tok').unrecoverable).toBeUndefined();
    expect(failEmbeddedArgs(suppressed, 'tok')[2]).toBe(false);
  });
});

describe('Wave 8A: Items #11a, #11b, #11c — Transport queue cap, IPv6 brackets, TLS handshake onClose', () => {
  test('#11a: native transport write queue cap accommodates 64 MiB payload + 4-byte framing header', () => {
    const mod = nativeTransport as Record<string, unknown>;
    expect(mod.CLIENT_MAX_WRITE_QUEUE_BYTES).toBe(64 * 1024 * 1024 + 4);
  });

  test('#11b: native Bun.connect strips IPv6 brackets from [::1]', async () => {
    const mod = nativeTransport as Record<string, unknown>;
    expect(typeof mod.stripBrackets).toBe('function');
    expect((mod.stripBrackets as (h: string) => string)('[::1]')).toBe('::1');
    expect((mod.stripBrackets as (h: string) => string)('::1')).toBe('::1');
    expect((mod.stripBrackets as (h: string) => string)('127.0.0.1')).toBe('127.0.0.1');

    const srv = await startFrameServer((msg, socket) => {
      socket.write(FrameParser.frame(pack({ ok: true, reqId: msg.reqId, ipv6: true })));
    }, '::1');

    let resolveFrame!: (msg: Record<string, unknown>) => void;
    const reply = new Promise<Record<string, unknown>>((resolve) => {
      resolveFrame = resolve;
    });

    const conn = await nativeTransport.createConnection({ host: '[::1]', port: srv.port }, 2_000, {
      onData: (frame) => resolveFrame(unpack(frame)),
      onClose: () => {},
      onError: () => {},
    });
    trackCleanup(() => conn.socket.end());

    conn.socket.write(FrameParser.frame(pack({ cmd: 'Ping', reqId: 'v6' })));
    expect(await reply).toEqual({ ok: true, reqId: 'v6', ipv6: true });
  });

  test('#11c: TLS handshake failure onClose() does not rejectAll() queued commands awaiting reconnect', async () => {
    const { cert, key } = generateSelfSignedCert();
    const server = createTlsServer({ cert, key }, (s) => s.on('error', () => {}));
    server.listen(0, '127.0.0.1');
    await once(server, 'listening');
    const port = (server.address() as { port: number }).port;
    trackCleanup(
      () =>
        new Promise<void>((resolve) => {
          server.close(() => resolve());
        })
    );

    // 1. With autoReconnect: true, a queued command must NOT be killed with "Connection lost"
    // when the failed TLS handshake's socket emits onClose().
    const reconnectingClient = new TcpClient({
      host: '127.0.0.1',
      port,
      tls: true,
      autoReconnect: true,
      maxReconnectAttempts: 2,
      reconnectDelay: 250,
      maxReconnectDelay: 250,
      connectTimeout: 2_000,
      commandTimeout: 2_000,
      pingInterval: 0,
    });
    reconnectingClient.on('error', () => {});
    trackCleanup(() => reconnectingClient.close());

    let settledReason: string | null = null;
    const queued = reconnectingClient.send({ cmd: 'Ping' }).then(
      () => {
        settledReason = 'RESOLVED';
      },
      (err: Error) => {
        settledReason = err.message;
      }
    );

    // Wait long enough for TLS handshake to fail and socket close to fire, before reconnectDelay (250ms)
    await Bun.sleep(100);
    expect(settledReason).toBeNull();

    reconnectingClient.close();
    await queued;

    // 2. With autoReconnect: false, queued command rejects with TLS verification error, NOT "Connection lost"
    const singleShotClient = new TcpClient({
      host: '127.0.0.1',
      port,
      tls: true,
      autoReconnect: false,
      connectTimeout: 2_000,
      commandTimeout: 2_000,
      pingInterval: 0,
    });
    singleShotClient.on('error', () => {});
    trackCleanup(() => singleShotClient.close());

    const err = await singleShotClient.send({ cmd: 'Ping' }).catch((e: unknown) => e);
    expect(err).toBeInstanceOf(Error);
    expect((err as Error).message).toMatch(/TLS verification failed/);
  });

  test('Fix R1 #1: immediate close-on-open (nextTick/sync before Promise microtask) rejects and reconnects instead of sticking connected=true', async () => {
    const srv = await startFrameServer((msg, socket) => {
      socket.write(FrameParser.frame(pack({ ok: true, reqId: msg.reqId, data: { pong: true } })));
    });

    for (const timing of ['sync', 'preMicrotask'] as const) {
      let endedFirstSocket = false;
      let attempts = 0;

      class ImmediateCloseTcpClient extends TcpClient {
        protected override openConnection(
          target: nativeTransport.ConnectionTarget,
          connectTimeout: number,
          events: nativeTransport.ConnectionEvents
        ): Promise<nativeTransport.ConnectionResult> {
          attempts++;
          if (attempts === 1) {
            return new Promise((resolve) => {
              // Fire onClose BEFORE the Promise microtask resumes `await openConnection(...)`
              // (matches Node's process.nextTick firing ahead of Promise microtasks and uSockets
              // open+close in one turn).
              if (timing === 'preMicrotask') {
                queueMicrotask(() => events.onClose());
              }
              resolve({
                socket: {
                  write: () => {},
                  end: () => {
                    endedFirstSocket = true;
                  },
                  frameParser: new FrameParser(),
                },
                cleanup: () => {},
              });
              if (timing === 'sync') {
                events.onClose();
              }
            });
          }
          return super.openConnection(target, connectTimeout, events);
        }
      }

      // 1. autoReconnect: false -> connect() must reject with 'Connection lost' and NEVER stick connected=true
      const single = new ImmediateCloseTcpClient({
        host: '127.0.0.1',
        port: srv.port,
        autoReconnect: false,
        connectTimeout: 2_000,
        commandTimeout: 2_000,
        pingInterval: 0,
      });
      trackCleanup(() => single.close());

      const connectErr = await single.connect().catch((e: unknown) => e);
      expect(connectErr).toBeInstanceOf(Error);
      expect((connectErr as Error).message).toBe('Connection lost');
      expect(single.isConnected()).toBe(false);
      expect(single.getState()).toBe('disconnected');
      expect(endedFirstSocket).toBe(true);

      // 2. autoReconnect: true -> queued command survives the aborted attempt #1 and succeeds on real attempt #2
      attempts = 0;
      endedFirstSocket = false;
      const recovering = new ImmediateCloseTcpClient({
        host: '127.0.0.1',
        port: srv.port,
        autoReconnect: true,
        maxReconnectAttempts: 3,
        reconnectDelay: 20,
        maxReconnectDelay: 40,
        connectTimeout: 2_000,
        commandTimeout: 2_000,
        pingInterval: 0,
      });
      trackCleanup(() => recovering.close());

      const reply = await recovering.send({ cmd: 'Ping' });
      expect(reply.ok).toBe(true);
      expect(attempts).toBe(2);
      expect(endedFirstSocket).toBe(true);
      expect(recovering.isConnected()).toBe(true);
    }
  });
});

describe('Wave 8A: Items #14b, #14c, #14d — Shared clients, pool release guard, and secret redaction', () => {
  test('#14b: getSharedTcpClient evicts closed clients and releaseSharedTcpClient ref-counts safely', () => {
    const opts = { host: '127.0.0.1', port: 19_414 };
    const first = sharedTcp.getSharedTcpClient(opts);
    first.close();
    expect(first.getState()).toBe('closed');

    const second = sharedTcp.getSharedTcpClient(opts);
    expect(second).not.toBe(first);
    expect(second.getState()).not.toBe('closed');

    // Ref-count safe release if exported
    const releaseFn = (sharedTcp as Record<string, unknown>).releaseSharedTcpClient as
      ((c: TcpClient) => void) | undefined;
    expect(typeof releaseFn).toBe('function');
    const secondAgain = sharedTcp.getSharedTcpClient(opts);
    expect(secondAgain).toBe(second);

    releaseFn!(second);
    expect(second.getState()).not.toBe('closed');
    releaseFn!(second);
    expect(second.getState()).toBe('closed');
    // Extra release is idempotent and does not affect a newly created client
    const third = sharedTcp.getSharedTcpClient(opts);
    releaseFn!(second);
    expect(third.getState()).not.toBe('closed');
  });

  test('#14c: TcpConnectionPool.release() guards against underflow and double-release after close', () => {
    const unreferenced = new TcpConnectionPool({ host: '127.0.0.1', port: 19_415, poolSize: 1 });
    trackCleanup(() => unreferenced.close());

    // Releasing when refCount === 0 must NOT underflow refCount or close the pool
    unreferenced.release();
    expect(unreferenced.isClosed()).toBe(false);
    expect((unreferenced as unknown as { refCount: number }).refCount).toBe(0);

    // Subsequent addRef + release closes cleanly
    unreferenced.addRef();
    expect((unreferenced as unknown as { refCount: number }).refCount).toBe(1);
    unreferenced.release();
    expect(unreferenced.isClosed()).toBe(true);
    expect((unreferenced as unknown as { refCount: number }).refCount).toBe(0);

    // Double-release after close keeps refCount at 0 (no underflow)
    unreferenced.release();
    expect((unreferenced as unknown as { refCount: number }).refCount).toBe(0);

    // Stale double-release on a released shared pool cannot touch a fresh shared pool for the same key
    const p1 = getSharedPool({ host: '127.0.0.1', port: 19_416, poolSize: 1 });
    p1.release();
    expect(p1.isClosed()).toBe(true);
    const p2 = getSharedPool({ host: '127.0.0.1', port: 19_416, poolSize: 1 });
    expect(p2).not.toBe(p1);
    p1.release();
    expect(p2.isClosed()).toBe(false);
    p2.release();
  });

  test('#14d: TcpClientState and TcpConnectionPool redact token, tls.key, and tls.passphrase while preserving internal reads', () => {
    const secretToken = 'bq-super-secret-token-8a';
    const secretKey =
      '-----BEGIN PRIVATE KEY-----\nBQ_SUPER_SECRET_KEY_8A\n-----END PRIVATE KEY-----';
    const secretPass = 'bq-super-secret-passphrase-8a';

    const opts = {
      host: '127.0.0.1',
      port: 19_417,
      token: secretToken,
      connectTimeout: 4_321,
      tls: {
        key: secretKey,
        passphrase: secretPass,
        servername: 'tls.example.test',
        rejectUnauthorized: false,
      },
    };

    const client = new TcpClient(opts);
    const pool = new TcpConnectionPool({ ...opts, poolSize: 1 });
    trackCleanup(() => client.close());
    trackCleanup(() => pool.close());

    const clientOpts = (client as unknown as { options: Record<string, unknown> }).options;
    const poolOpts = (pool as unknown as { options: Record<string, unknown> }).options;

    // Enumerable Object.keys must not expose secrets
    expect(Object.keys(clientOpts)).not.toContain('token');
    expect(Object.keys(clientOpts.tls as Record<string, unknown>)).not.toContain('key');
    expect(Object.keys(clientOpts.tls as Record<string, unknown>)).not.toContain('passphrase');
    expect(Object.keys(poolOpts)).not.toContain('token');
    expect(Object.keys(poolOpts.tls as Record<string, unknown>)).not.toContain('key');
    expect(Object.keys(poolOpts.tls as Record<string, unknown>)).not.toContain('passphrase');

    // JSON.stringify, util.inspect, and hidden-property inspect must not leak any secret
    const serialized = [
      JSON.stringify(client),
      JSON.stringify(pool),
      JSON.stringify(clientOpts),
      JSON.stringify(poolOpts),
      inspect(client, { depth: 10 }),
      inspect(pool, { depth: 10 }),
      inspect(client, { depth: 10, showHidden: true, customInspect: false }),
      inspect(pool, { depth: 10, showHidden: true, customInspect: false }),
    ].join('\n');

    for (const secret of [secretToken, 'BQ_SUPER_SECRET_KEY_8A', secretPass]) {
      expect(serialized).not.toContain(secret);
    }

    // Internal direct reads and non-secret properties still work
    expect(clientOpts.token).toBe(secretToken);
    expect((clientOpts.tls as Record<string, unknown>).key).toBe(secretKey);
    expect((clientOpts.tls as Record<string, unknown>).passphrase).toBe(secretPass);
    expect(clientOpts.connectTimeout).toBe(4_321);
    expect((clientOpts.tls as Record<string, unknown>).servername).toBe('tls.example.test');
    expect(poolOpts.token).toBe(secretToken);
    expect(poolOpts.connectTimeout).toBe(4_321);
  });
});
