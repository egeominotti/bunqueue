/**
 * Regression: tcp-client-tls-noverify-and-auth-close-rejects-queued
 *
 * 1. In src/client/tcp/transport.ts, when tls.rejectUnauthorized is false
 *    (verifyTls=false), a failed TLS handshake (early TCP reset on Linux
 *    BoringSSL, plaintext non-TLS peer, or TLS alert) must fail closed instead
 *    of resolving createConnection() on a dead socket, while valid TLS
 *    handshakes against self-signed/untrusted certs still succeed.
 * 2. In src/client/tcp/runtime/connectivity.ts, setting established=true before
 *    await this.authenticate() caused a TCP close while Auth was in flight to
 *    call handleClose() -> commands.rejectAll('Connection lost'), killing
 *    queued user commands instead of letting autoReconnect retry.
 */

import { afterEach, describe, expect, test } from 'bun:test';
import type { Socket as BunSocket } from 'bun';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { QueueManager } from '../src/application/queueManager';
import { AuthError } from '../src/client/errors';
import { TcpClient } from '../src/client/tcp/client';
import * as nativeTransport from '../src/client/tcp/transport';
import { createTcpServer } from '../src/infrastructure/server/tcp';
import { RealTcpFaultProxy } from './support/real-tcp-fault-proxy';

const tempDirs: string[] = [];
const cleanups: Array<() => void | Promise<void>> = [];

function trackCleanup(fn: () => void | Promise<void>): void {
  cleanups.push(fn);
}

afterEach(async () => {
  while (cleanups.length > 0) {
    await cleanups.pop()?.();
  }
  while (tempDirs.length > 0) {
    rmSync(tempDirs.pop()!, { recursive: true, force: true });
  }
});

function generateSelfSignedCert(
  commonName: string,
  san?: string
): {
  certPath: string;
  keyPath: string;
} {
  const dir = mkdtempSync(join(tmpdir(), 'bq-tls-noverify-'));
  tempDirs.push(dir);
  const certPath = join(dir, 'cert.pem');
  const keyPath = join(dir, 'key.pem');
  const args = [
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
    `/CN=${commonName}`,
  ];
  if (san) {
    args.push('-addext', `subjectAltName=${san}`);
  }
  const res = Bun.spawnSync(args);
  if (res.exitCode !== 0) throw new Error(res.stderr.toString());
  return { certPath, keyPath };
}

interface DropFirstRelayState {
  dropped: boolean;
  closed: boolean;
  upstream: BunSocket<{ client: BunSocket<DropFirstRelayState> }> | null;
  pending: Uint8Array[];
}

function startDropFirstProxy(
  upstreamPort: number,
  dropFirst: number
): { port: number; accepted: () => number } {
  let accepted = 0;
  const upstreams = new Set<BunSocket<{ client: BunSocket<DropFirstRelayState> }>>();
  const proxy = Bun.listen<DropFirstRelayState>({
    hostname: '127.0.0.1',
    port: 0,
    socket: {
      open(socket) {
        accepted++;
        const state: DropFirstRelayState = {
          dropped: accepted <= dropFirst,
          closed: false,
          upstream: null,
          pending: [],
        };
        socket.data = state;
        if (state.dropped) {
          state.closed = true;
          socket.terminate();
          return;
        }
        void Bun.connect<{ client: BunSocket<DropFirstRelayState> }>({
          hostname: '127.0.0.1',
          port: upstreamPort,
          data: { client: socket },
          socket: {
            open(upstream) {
              if (state.closed) {
                upstream.end();
                return;
              }
              state.upstream = upstream;
              upstreams.add(upstream);
              for (const chunk of state.pending.splice(0)) upstream.write(chunk);
            },
            data(upstream, chunk) {
              const client = upstream.data.client;
              if (!client.data.closed) client.write(chunk);
            },
            close(upstream) {
              upstreams.delete(upstream);
              if (!state.closed) socket.end();
            },
            error(upstream) {
              upstreams.delete(upstream);
              if (!state.closed) socket.end();
            },
          },
        }).catch(() => {
          if (!state.closed) socket.end();
        });
      },
      data(socket, chunk) {
        const state = socket.data;
        if (state.closed || state.dropped) return;
        const copy = new Uint8Array(chunk);
        if (state.upstream) state.upstream.write(copy);
        else state.pending.push(copy);
      },
      close(socket) {
        socket.data.closed = true;
        socket.data.upstream?.end();
      },
      error(socket) {
        socket.data.closed = true;
        socket.data.upstream?.end();
      },
    },
  });
  trackCleanup(() => {
    for (const u of upstreams) u.terminate();
    proxy.stop(true);
  });
  return { port: proxy.port, accepted: () => accepted };
}

describe('TLS rejectUnauthorized=false handshake failure and Auth-phase close resilience', () => {
  test('rejectUnauthorized=false fails closed on plaintext non-TLS peer and early TCP reset, while valid self-signed TLS still connects', async () => {
    // 1. Plaintext non-TLS peer must fail closed even with rejectUnauthorized: false
    const plainPeer = Bun.listen({
      hostname: '127.0.0.1',
      port: 0,
      socket: {
        open() {},
        data(socket) {
          socket.write('HTTP/1.1 400 Bad Request\r\n\r\n');
          socket.end();
        },
        close() {},
        error() {},
      },
    });
    trackCleanup(() => plainPeer.stop(true));

    const plainErr = await nativeTransport
      .createConnection(
        { host: '127.0.0.1', port: plainPeer.port, tls: { rejectUnauthorized: false } },
        2_000,
        { onData: () => {}, onClose: () => {}, onError: () => {} }
      )
      .then(
        (conn) => {
          conn.socket.end();
          return new Error('UNEXPECTED_RESOLVE_ON_PLAINTEXT_PEER');
        },
        (err: unknown) => err
      );
    expect(plainErr).toBeInstanceOf(Error);
    expect((plainErr as Error).message).not.toBe('UNEXPECTED_RESOLVE_ON_PLAINTEXT_PEER');
    expect((plainErr as Error).message).toMatch(/TLS handshake failed|Connection closed/);

    // 2. Immediate TCP reset during TLS handshake must fail closed even with rejectUnauthorized: false
    const resetPeer = Bun.listen({
      hostname: '127.0.0.1',
      port: 0,
      socket: {
        open(socket) {
          socket.terminate();
        },
        data() {},
        close() {},
        error() {},
      },
    });
    trackCleanup(() => resetPeer.stop(true));

    const resetErr = await nativeTransport
      .createConnection(
        { host: '127.0.0.1', port: resetPeer.port, tls: { rejectUnauthorized: false } },
        2_000,
        { onData: () => {}, onClose: () => {}, onError: () => {} }
      )
      .then(
        (conn) => {
          conn.socket.end();
          return new Error('UNEXPECTED_RESOLVE_ON_EARLY_RESET');
        },
        (err: unknown) => err
      );
    expect(resetErr).toBeInstanceOf(Error);
    expect((resetErr as Error).message).not.toBe('UNEXPECTED_RESOLVE_ON_EARLY_RESET');
    expect((resetErr as Error).message).toMatch(/TLS handshake failed|Connection closed/);

    // 3. Valid TLS server with self-signed non-matching CN still succeeds with rejectUnauthorized: false
    const { certPath, keyPath } = generateSelfSignedCert(
      'wrong.example.com',
      'DNS:wrong.example.com'
    );
    const qm = new QueueManager();
    const tlsServer = createTcpServer(qm, {
      hostname: '127.0.0.1',
      port: 0,
      authTokens: ['secret'],
      tls: { certFile: certPath, keyFile: keyPath },
    });
    trackCleanup(() => {
      tlsServer.stop();
      qm.shutdown();
    });

    const okClient = new TcpClient({
      host: '127.0.0.1',
      port: tlsServer.server.port,
      token: 'secret',
      tls: { rejectUnauthorized: false },
      autoReconnect: false,
      connectTimeout: 2_000,
      commandTimeout: 2_000,
      pingInterval: 0,
    });
    trackCleanup(() => okClient.close());

    await okClient.connect();
    expect(okClient.isConnected()).toBe(true);
    expect(await okClient.send({ cmd: 'Ping' })).toMatchObject({ ok: true, data: { pong: true } });
  });

  test('tls rejectUnauthorized=false with autoReconnect survives early TCP drop on attempt 1 and completes queued command on attempt 2', async () => {
    const { certPath, keyPath } = generateSelfSignedCert('localhost', 'DNS:localhost,IP:127.0.0.1');
    const qm = new QueueManager();
    const tlsServer = createTcpServer(qm, {
      hostname: '127.0.0.1',
      port: 0,
      authTokens: ['secret'],
      tls: { certFile: certPath, keyFile: keyPath },
    });
    trackCleanup(() => {
      tlsServer.stop();
      qm.shutdown();
    });

    const proxy = startDropFirstProxy(tlsServer.server.port, 1);
    const client = new TcpClient({
      host: '127.0.0.1',
      port: proxy.port,
      token: 'secret',
      tls: { rejectUnauthorized: false },
      autoReconnect: true,
      maxReconnectAttempts: 3,
      reconnectDelay: 20,
      maxReconnectDelay: 40,
      connectTimeout: 2_000,
      commandTimeout: 2_000,
      pingInterval: 0,
    });
    client.on('error', () => {});
    trackCleanup(() => client.close());

    const res = await client.send({ cmd: 'Ping' });
    expect(res).toMatchObject({ ok: true, data: { pong: true } });
    expect(proxy.accepted()).toBeGreaterThanOrEqual(2);
    expect(client.isConnected()).toBe(true);
  });

  test('socket close while Auth is in flight rejects Auth fast without rejecting queued user commands when autoReconnect is enabled', async () => {
    const qm = new QueueManager();
    const server = createTcpServer(qm, {
      hostname: '127.0.0.1',
      port: 0,
      authTokens: ['secret'],
    });
    let authAttempts = 0;
    const proxy = new RealTcpFaultProxy({
      upstreamPort: server.server.port,
      onRequest(cmd) {
        if (cmd === 'Auth') {
          authAttempts++;
          if (authAttempts === 1) return 'drop';
        }
        return 'forward';
      },
    });
    trackCleanup(() => {
      proxy.stop();
      server.stop();
      qm.shutdown();
    });

    const client = new TcpClient({
      host: '127.0.0.1',
      port: proxy.port,
      token: 'secret',
      autoReconnect: true,
      maxReconnectAttempts: 3,
      reconnectDelay: 25,
      maxReconnectDelay: 50,
      connectTimeout: 2_000,
      commandTimeout: 5_000,
      pingInterval: 0,
    });
    client.on('error', () => {});
    trackCleanup(() => client.close());

    const started = performance.now();
    const [pingRes, pushRes] = await Promise.all([
      client.send({ cmd: 'Ping' }),
      client.send({ cmd: 'PUSH', queue: 'auth-drop-q', data: { survived: true } }),
    ]);
    const elapsedMs = performance.now() - started;

    expect(authAttempts).toBe(2);
    expect(elapsedMs).toBeLessThan(2_000);
    expect(pingRes).toMatchObject({ ok: true, data: { pong: true } });
    expect(pushRes.ok).toBe(true);
    expect(client.isConnected()).toBe(true);
    expect(qm.getStats().waiting).toBe(1);
  });

  test('socket close during Auth with autoReconnect=false fails fast and invalid token still stops reconnect with AuthError', async () => {
    const qm = new QueueManager();
    const server = createTcpServer(qm, {
      hostname: '127.0.0.1',
      port: 0,
      authTokens: ['secret'],
    });
    let dropAuth = true;
    let authAttempts = 0;
    const proxy = new RealTcpFaultProxy({
      upstreamPort: server.server.port,
      onRequest(cmd) {
        if (cmd === 'Auth') {
          authAttempts++;
          if (dropAuth) return 'drop';
        }
        return 'forward';
      },
    });
    trackCleanup(() => {
      proxy.stop();
      server.stop();
      qm.shutdown();
    });

    // 1. autoReconnect: false + drop mid-Auth -> rejects promptly without waiting for 5s commandTimeout
    const singleShot = new TcpClient({
      host: '127.0.0.1',
      port: proxy.port,
      token: 'secret',
      autoReconnect: false,
      connectTimeout: 2_000,
      commandTimeout: 5_000,
      pingInterval: 0,
    });
    singleShot.on('error', () => {});
    trackCleanup(() => singleShot.close());

    const t0 = performance.now();
    const dropErr = await singleShot.send({ cmd: 'Ping' }).catch((e: unknown) => e);
    expect(performance.now() - t0).toBeLessThan(1_500);
    expect(dropErr).toBeInstanceOf(Error);
    expect((dropErr as Error).message).toBe('Connection lost');
    expect(singleShot.isConnected()).toBe(false);
    expect(singleShot.getState()).toBe('disconnected');

    // 2. Real auth rejection with autoReconnect: true still rejects with AuthError and stops reconnecting
    dropAuth = false;
    authAttempts = 0;
    const badAuth = new TcpClient({
      host: '127.0.0.1',
      port: proxy.port,
      token: 'wrong-secret',
      autoReconnect: true,
      maxReconnectAttempts: 4,
      reconnectDelay: 20,
      maxReconnectDelay: 40,
      connectTimeout: 2_000,
      commandTimeout: 2_000,
      pingInterval: 0,
    });
    badAuth.on('error', () => {});
    trackCleanup(() => badAuth.close());

    const authErr = await badAuth.send({ cmd: 'Ping' }).catch((e: unknown) => e);
    expect(authErr).toBeInstanceOf(AuthError);
    expect((authErr as Error).message).toBe('Authentication failed');
    await Bun.sleep(150);
    expect(authAttempts).toBe(1);
    expect(badAuth.getState()).toBe('disconnected');
  });
});
