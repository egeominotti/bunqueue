/**
 * Regression test for Proxmox D3 finding:
 * When a PostgreSQL-backed broker transitions to degraded storage (`/ready = 503`),
 * the TCP server must shed pre-existing persistent client connections (without releasing
 * remote PostgreSQL leases) and fast-fail incoming storage commands instead of letting
 * clients hang for the full 30-second Command timeout. Single-node SQLite diskFull must
 * remain unaffected.
 *
 * Uses real PostgresQueueManager + real loopback TCP fault sockets and real SQLite
 * QueueManager + real SQLite abort triggers with zero mocks or monkey-patched managers.
 */

import type { Database } from 'bun:sqlite';
import { afterEach, describe, expect, test } from 'bun:test';
import { mkdtemp, rm } from 'node:fs/promises';
import net from 'node:net';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { PostgresQueueManager } from '../src/application/postgresQueueManager';
import { QueueManager } from '../src/application/queueManager';
import { TcpClient } from '../src/client/tcpClient';
import type { PostgresQueueStore } from '../src/infrastructure/persistence/postgres';
import { FrameParser } from '../src/infrastructure/server/protocol';
import { createTcpServer, type TcpServer } from '../src/infrastructure/server/tcp';
import { decodeMessagePack, encodeMessagePack } from '../src/shared/msgpack';
import { installJobsInsertAbortTrigger } from './support/real-sqlite-fault';

const servers: TcpServer[] = [];
const managers: QueueManager[] = [];
const pgManagers: PostgresQueueManager[] = [];
const clients: TcpClient[] = [];
const tempDirs: string[] = [];
const listeners: Array<{ close: () => void }> = [];

async function waitUntil(
  fn: () => Promise<boolean> | boolean,
  timeoutMs: number,
  label: string
): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    if (await fn()) return;
    await Bun.sleep(20);
  }
  throw new Error(`Timed out after ${timeoutMs}ms waiting for: ${label}`);
}

/** Reserve an ephemeral port and close it immediately so TCP connect fails with ECONNREFUSED. */
function allocateClosedPort(): number {
  const probe = Bun.listen({
    hostname: '127.0.0.1',
    port: 0,
    socket: { data() {} },
  });
  const port = probe.port;
  probe.stop(true);
  return port;
}

/** A mute TCP listener that accepts connections and holds them silently until closed. */
function createMuteListener(): { port: number; close: () => void } {
  const accepted: Array<{ terminate: () => void }> = [];
  const server = Bun.listen({
    hostname: '127.0.0.1',
    port: 0,
    socket: {
      open(sock) {
        accepted.push(sock);
      },
      data() {},
      close() {},
    },
  });
  const handle = {
    port: server.port,
    close() {
      for (const sock of accepted.splice(0)) {
        try {
          sock.terminate();
        } catch {
          // already closed
        }
      }
      server.stop(true);
    },
  };
  listeners.push(handle);
  return handle;
}

function createRealPostgresManager(port: number, tag: string): PostgresQueueManager {
  const manager = new PostgresQueueManager({
    postgres: {
      url: `postgres://postgres:postgres@127.0.0.1:${port}/bunqueue`,
      namespace: `tcp-shed-${tag}-${Date.now()}`,
      brokerId: `tcp-shed-${tag}`,
      statementTimeoutMs: 1,
      lockTimeoutMs: 100,
      idleTransactionTimeoutMs: 100,
    },
  });
  // Observe startup failure cleanly so connection refusal does not surface as unhandledRejection.
  manager.waitUntilReady().catch(() => undefined);
  pgManagers.push(manager);
  return manager;
}

afterEach(async () => {
  for (const c of clients.splice(0)) c.close();
  for (const s of servers.splice(0)) s.stop();
  for (const l of listeners.splice(0)) l.close();
  await Promise.allSettled(pgManagers.splice(0).map((m) => m.shutdownPostgres()));
  for (const m of managers.splice(0)) m.shutdown();
  for (const dir of tempDirs.splice(0)) {
    await rm(dir, { recursive: true, force: true });
  }
});

describe('TCP server degraded PostgreSQL storage shedding and fast-fail (Proxmox D3)', () => {
  test('sheds pre-existing TCP sockets quickly without hanging when PG storage degrades, then recovers', async () => {
    const mutePg = createMuteListener();
    const manager = createRealPostgresManager(mutePg.port, 'shed-recover');
    const store = (manager as unknown as { postgresStore: PostgresQueueStore }).postgresStore;

    const tcp = createTcpServer(manager, {
      hostname: '127.0.0.1',
      port: 0,
      storageHealthPollMs: 40,
    });
    servers.push(tcp);

    const client = new TcpClient({
      host: '127.0.0.1',
      port: tcp.server.port,
      commandTimeout: 2_500,
      autoReconnect: false,
    });
    client.on('error', () => {});
    clients.push(client);
    await client.connect();

    // Healthy baseline works while PG startup has not reported degradation.
    const pingRes = await client.send({ cmd: 'Ping' });
    expect(pingRes.ok).toBe(true);
    expect(tcp.getConnectionCount()).toBe(1);

    // PUSH enters real PostgresQueueManager.push() and genuinely blocks awaiting postgresReady
    // against the mute TCP peer. Flipping the real health tracker degraded must shed the socket.
    const t0 = Date.now();
    const hungPush = client.send({ cmd: 'PUSH', queue: 'shed-q', data: { seq: 2 } });
    await Bun.sleep(30);
    store.reportQueueRefresh('shed-q', new Error('PostgreSQL broker heartbeat stalled for 5100ms'));

    await expect(hungPush).rejects.toThrow(/Connection lost|Connection closed|Storage unavailable/);
    expect(Date.now() - t0).toBeLessThan(1_500);
    await waitUntil(() => tcp.getConnectionCount() === 0, 2_000, 'degraded socket shed');

    // While still degraded, a newly connected client receives immediate fast-fail and disconnect.
    const client2 = new TcpClient({
      host: '127.0.0.1',
      port: tcp.server.port,
      commandTimeout: 5_000,
      autoReconnect: false,
    });
    client2.on('error', () => {});
    clients.push(client2);
    await client2.connect();

    const tFast = Date.now();
    const fastRes = await client2
      .send({ cmd: 'PUSH', queue: 'shed-q', data: { seq: 3 } })
      .catch((err: Error) => ({ ok: false, error: err.message }));
    expect(fastRes.ok).toBe(false);
    expect(String(fastRes.error)).toMatch(/Storage unavailable|Connection closed/);
    expect(Date.now() - tFast).toBeLessThan(1_000);
    await waitUntil(() => tcp.getConnectionCount() === 0, 2_000, 'fast-failed socket closed');

    // Once storage health recovers, new TCP connections work cleanly without server restart.
    store.reportQueueRefresh('shed-q', null);
    expect(manager.getStorageStatus().error).toBeNull();

    const client3 = new TcpClient({
      host: '127.0.0.1',
      port: tcp.server.port,
      commandTimeout: 5_000,
      autoReconnect: false,
    });
    client3.on('error', () => {});
    clients.push(client3);
    await client3.connect();

    const healedRes = await client3.send({ cmd: 'Ping' });
    expect(healedRes.ok).toBe(true);
    expect(tcp.getConnectionCount()).toBe(1);
  });

  test('control: single-node SQLite diskFull does not shed existing TCP client connections', async () => {
    const tempDir = await mkdtemp(join(tmpdir(), 'bq-sqlite-diskfull-'));
    tempDirs.push(tempDir);
    const manager = new QueueManager({ dataPath: join(tempDir, 'queue.db') });
    managers.push(manager);
    const db = (manager as unknown as { storage: { db: Database } }).storage.db;

    installJobsInsertAbortTrigger(db, 'SQLITE_FULL: database or disk is full');
    await manager.push('diskfull-q', { data: { n: 1 }, durable: true }).catch(() => undefined);
    expect(manager.getStorageStatus().diskFull).toBe(true);

    const tcp = createTcpServer(manager, {
      hostname: '127.0.0.1',
      port: 0,
      storageHealthPollMs: 40,
    });
    servers.push(tcp);

    const client = new TcpClient({
      host: '127.0.0.1',
      port: tcp.server.port,
      commandTimeout: 5_000,
      autoReconnect: false,
    });
    client.on('error', () => {});
    clients.push(client);
    await client.connect();

    await Bun.sleep(150);
    expect(tcp.getConnectionCount()).toBe(1);
    const stats = await client.send({ cmd: 'Stats' });
    expect(stats.ok).toBe(true);
  });

  test('pipelined [Auth, PUSH] on degraded auth-enabled PG broker rejects PUSH with Storage unavailable', async () => {
    const deadPort = allocateClosedPort();
    const manager = createRealPostgresManager(deadPort, 'pipelined-auth');
    await waitUntil(
      () => manager.getStorageStatus().error !== null,
      3_000,
      'real PG connection-refused degraded status'
    );

    const tcp = createTcpServer(manager, {
      hostname: '127.0.0.1',
      port: 0,
      authTokens: ['secret-tok'],
      storageHealthPollMs: 0,
    });
    servers.push(tcp);

    const sock = net.connect({ host: '127.0.0.1', port: tcp.server.port });
    try {
      await new Promise<void>((resolve, reject) => {
        sock.once('connect', resolve);
        sock.once('error', reject);
      });
      const parser = new FrameParser();
      const responses: Array<Record<string, unknown>> = [];
      const done = new Promise<void>((resolve, reject) => {
        const timer = setTimeout(
          () => reject(new Error('Timed out waiting for pipelined responses')),
          2_000
        );
        sock.on('data', (chunk) => {
          const buf = typeof chunk === 'string' ? Buffer.from(chunk) : chunk;
          for (const frame of parser.addData(new Uint8Array(buf))) {
            responses.push(decodeMessagePack(frame) as Record<string, unknown>);
          }
          if (responses.length >= 2) {
            clearTimeout(timer);
            resolve();
          }
        });
        sock.once('close', () => {
          clearTimeout(timer);
          resolve();
        });
        sock.once('error', (err) => {
          clearTimeout(timer);
          reject(err);
        });
      });

      const authFrame = FrameParser.frame(
        encodeMessagePack({ cmd: 'Auth', token: 'secret-tok', reqId: 'r-auth' })
      );
      const pushFrame = FrameParser.frame(
        encodeMessagePack({ cmd: 'PUSH', queue: 'shed-auth-q', data: { x: 1 }, reqId: 'r-push' })
      );
      sock.write(Buffer.concat([Buffer.from(authFrame), Buffer.from(pushFrame)]));
      await done;

      const pushResp = responses.find((r) => r.reqId === 'r-push');
      expect(pushResp?.ok).toBe(false);
      expect(String(pushResp?.error)).toMatch(/Storage unavailable/);
      await waitUntil(() => tcp.getConnectionCount() === 0, 2_000, 'socket closed after fast-fail');
    } finally {
      sock.destroy();
    }
  });

  test('naturally degraded PG broker permits StorageStatus/Hello and fast-fails PUSH cleanly on abrupt close', async () => {
    const deadPort = allocateClosedPort();
    const manager = createRealPostgresManager(deadPort, 'natural-degraded');
    await waitUntil(
      () => manager.getStorageStatus().error !== null,
      3_000,
      'real PG startup failure sets degraded status'
    );

    const tcp = createTcpServer(manager, {
      hostname: '127.0.0.1',
      port: 0,
      storageHealthPollMs: 0,
    });
    servers.push(tcp);

    // Diagnostic handshake commands stay allowed while degraded.
    const diagClient = new TcpClient({
      host: '127.0.0.1',
      port: tcp.server.port,
      commandTimeout: 2_000,
      autoReconnect: false,
    });
    diagClient.on('error', () => {});
    clients.push(diagClient);
    await diagClient.connect();

    const statusRes = await diagClient.send({ cmd: 'StorageStatus' });
    expect(statusRes.ok).toBe(true);
    expect((statusRes as { data?: { error: string | null } }).data?.error).toBe(
      'Internal server error'
    );
    diagClient.close();

    // Storage-dependent PUSH fast-fails and closes socket without leaking connections/timers.
    const client = new TcpClient({
      host: '127.0.0.1',
      port: tcp.server.port,
      commandTimeout: 2_000,
      autoReconnect: false,
    });
    client.on('error', () => {});
    clients.push(client);
    await client.connect();

    const t0 = Date.now();
    const res = await client
      .send({ cmd: 'PUSH', queue: 'degraded-q', data: { x: 1 } })
      .catch((err: Error) => ({ ok: false, error: err.message }));
    expect(res.ok).toBe(false);
    expect(String(res.error)).toMatch(/Storage unavailable|Connection closed/);
    expect(Date.now() - t0).toBeLessThan(1_000);
    await waitUntil(() => tcp.getConnectionCount() === 0, 2_000, 'degraded socket closed cleanly');
  });
});
