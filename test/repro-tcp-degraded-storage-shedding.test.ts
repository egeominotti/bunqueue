/**
 * Regression test for Proxmox D3 finding:
 * When a PostgreSQL-backed broker transitions to degraded storage (`/ready = 503`),
 * the TCP server must shed pre-existing persistent client connections (without releasing
 * remote PostgreSQL leases) and fast-fail incoming storage commands instead of letting
 * clients hang for the full 30-second Command timeout. Single-node SQLite diskFull must
 * remain unaffected.
 */

import { afterEach, describe, expect, test } from 'bun:test';
import net from 'node:net';
import { QueueManager } from '../src/application/queueManager';
import { TcpClient } from '../src/client/tcpClient';
import { FrameParser } from '../src/infrastructure/server/protocol';
import { createTcpServer, type TcpServer } from '../src/infrastructure/server/tcp';
import { rejectDegradedCommand } from '../src/infrastructure/server/tcp/storageGuard';
import type { TcpConnectionData } from '../src/infrastructure/server/types/tcpServer';
import { decodeMessagePack, encodeMessagePack } from '../src/shared/msgpack';

const servers: TcpServer[] = [];
const managers: QueueManager[] = [];
const clients: TcpClient[] = [];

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

afterEach(() => {
  for (const c of clients.splice(0)) c.close();
  for (const s of servers.splice(0)) s.stop();
  for (const m of managers.splice(0)) m.shutdown();
});

describe('TCP server degraded PostgreSQL storage shedding and fast-fail (Proxmox D3)', () => {
  test('sheds pre-existing TCP sockets quickly without releasing client jobs when PG storage degrades, then recovers', async () => {
    const manager = new QueueManager();
    managers.push(manager);

    let degraded = false;
    let hangNextPush = false;
    let releaseCalls = 0;
    const origPush = manager.push.bind(manager);
    const pushControl: { entered: () => void; release: (() => void) | null } = {
      entered: () => {},
      release: null,
    };
    const pushEntered = new Promise<void>((resolve) => {
      pushControl.entered = resolve;
    });

    (manager as unknown as { storageBackend?: string }).storageBackend = 'postgres';
    (manager as unknown as { getStorageStatus: typeof manager.getStorageStatus }).getStorageStatus =
      () => ({
        diskFull: false,
        error: degraded ? 'PostgreSQL broker heartbeat stalled for 5100ms' : null,
        since: degraded ? Date.now() - 5100 : null,
      });
    (
      manager as unknown as { releaseClientJobs: typeof manager.releaseClientJobs }
    ).releaseClientJobs = async () => {
      releaseCalls++;
      return 0;
    };
    (manager as unknown as { push: typeof manager.push }).push = async (queue, input) => {
      if (hangNextPush) {
        hangNextPush = false;
        pushControl.entered();
        await new Promise<void>((resolve) => {
          pushControl.release = resolve;
        });
      }
      return origPush(queue, input);
    };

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

    // Healthy baseline works.
    const okRes = await client.send({ cmd: 'PUSH', queue: 'shed-q', data: { seq: 1 } });
    expect(okRes.ok).toBe(true);
    expect(tcp.getConnectionCount()).toBe(1);

    // Simulate silent partition: push enters server and hangs on PG, then storage flips degraded.
    hangNextPush = true;
    const t0 = Date.now();
    const hungPush = client.send({ cmd: 'PUSH', queue: 'shed-q', data: { seq: 2 } });
    await pushEntered;
    degraded = true;

    try {
      await expect(hungPush).rejects.toThrow(
        /Connection lost|Connection closed|Storage unavailable/
      );
      const elapsedMs = Date.now() - t0;
      expect(elapsedMs).toBeLessThan(1_500);
    } finally {
      pushControl.release?.();
    }

    await waitUntil(() => tcp.getConnectionCount() === 0, 2_000, 'degraded socket shed');
    expect(releaseCalls).toBe(0);

    // While still degraded, a newly connected client hitting the pod before K8s eviction
    // receives immediate fast-fail and gets disconnected so it can reconnect to a healthy pod.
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

    // Once storage recovers, new TCP connections work cleanly without server restart.
    degraded = false;
    const client3 = new TcpClient({
      host: '127.0.0.1',
      port: tcp.server.port,
      commandTimeout: 5_000,
      autoReconnect: false,
    });
    client3.on('error', () => {});
    clients.push(client3);
    await client3.connect();

    const healedRes = await client3.send({ cmd: 'PUSH', queue: 'shed-q', data: { seq: 4 } });
    expect(healedRes.ok).toBe(true);
    expect(tcp.getConnectionCount()).toBe(1);
  });

  test('control: single-node SQLite diskFull does not shed existing TCP client connections', async () => {
    const manager = new QueueManager();
    managers.push(manager);
    (manager as unknown as { getStorageStatus: typeof manager.getStorageStatus }).getStorageStatus =
      () => ({
        diskFull: true,
        error: 'SQLITE_FULL: database or disk is full',
        since: Date.now(),
      });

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
    const manager = new QueueManager();
    managers.push(manager);

    let pushCalls = 0;
    (manager as unknown as { storageBackend?: string }).storageBackend = 'postgres';
    (manager as unknown as { getStorageStatus: typeof manager.getStorageStatus }).getStorageStatus =
      () => ({
        diskFull: false,
        error: 'PostgreSQL broker heartbeat stalled for 5100ms',
        since: Date.now() - 5100,
      });
    (manager as unknown as { push: typeof manager.push }).push = async () => {
      pushCalls++;
      throw new Error('should never hit degraded storage');
    };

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

      expect(pushCalls).toBe(0);
      const pushResp = responses.find((r) => r.reqId === 'r-push');
      expect(pushResp?.ok).toBe(false);
      expect(String(pushResp?.error)).toMatch(/Storage unavailable/);
    } finally {
      sock.destroy();
    }
  });

  test('throwing getStorageStatus() on PG broker fails closed without hanging client', async () => {
    const manager = new QueueManager();
    managers.push(manager);

    (manager as unknown as { storageBackend?: string }).storageBackend = 'postgres';
    (manager as unknown as { getStorageStatus: typeof manager.getStorageStatus }).getStorageStatus =
      () => {
        throw new Error('corrupt storage handle');
      };

    const tcp = createTcpServer(manager, {
      hostname: '127.0.0.1',
      port: 0,
      storageHealthPollMs: 0,
    });
    servers.push(tcp);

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
      .send({ cmd: 'PUSH', queue: 'throw-q', data: { x: 1 } })
      .catch((err: Error) => ({ ok: false, error: err.message }));
    expect(res.ok).toBe(false);
    expect(String(res.error)).toMatch(/Storage unavailable|Connection closed/);
    expect(Date.now() - t0).toBeLessThan(1_000);
  });

  test('rejectDegradedCommand does not leak stallTimer if safeWrite or socket.end closes socket synchronously', () => {
    const connections = new Map<string, never>();
    let stallTimerCleared = 0;
    const fakeSocket = {
      data: {
        state: { clientId: 'sync-close-client' },
        abortController: new AbortController(),
        stallTimer: null,
        abandonJobsOnClose: false,
      } as unknown as TcpConnectionData,
      end() {
        connections.delete('sync-close-client');
        if (fakeSocket.data.stallTimer) {
          fakeSocket.data.stallTimer.clear();
          fakeSocket.data.stallTimer = null;
          stallTimerCleared++;
        }
      },
      terminate() {},
    };
    connections.set('sync-close-client', fakeSocket as never);

    rejectDegradedCommand(
      fakeSocket as never,
      {
        connections,
        clearStallTimer(sock) {
          if (sock.data.stallTimer) {
            sock.data.stallTimer.clear();
            sock.data.stallTimer = null;
          }
        },
      },
      () => {}
    );

    expect(fakeSocket.data.stallTimer).toBeNull();
    expect(stallTimerCleared).toBe(1);
  });
});
