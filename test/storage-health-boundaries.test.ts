import type { Database } from 'bun:sqlite';
import { afterEach, describe, expect, test } from 'bun:test';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { PostgresQueueManager } from '../src/application/postgresQueueManager';
import { QueueManager } from '../src/application/queueManager';
import { createHttpServer, type HttpServer } from '../src/infrastructure/server/http';
import { buildHealthSnapshot } from '../src/infrastructure/server/ws/snapshots';
import { installSqliteFullJobsTrigger } from './support/real-sqlite-fault';

const managers: QueueManager[] = [];
const pgManagers: PostgresQueueManager[] = [];
const servers: HttpServer[] = [];
const listeners: Array<{ stop: () => void }> = [];
const tempDirs: string[] = [];

function startPostgresErrorListener(sqlState: string, message: string): { port: number } {
  const encoder = new TextEncoder();
  const body = encoder.encode(`SFATAL\0VFATAL\0C${sqlState}\0M${message}\0\0`);
  const errorFrame = new Uint8Array(1 + 4 + body.byteLength);
  errorFrame[0] = 0x45; // PostgreSQL v3 ErrorResponse ('E')
  new DataView(errorFrame.buffer).setInt32(1, 4 + body.byteLength, false);
  errorFrame.set(body, 5);

  const listener = Bun.listen({
    hostname: '127.0.0.1',
    port: 0,
    socket: {
      data(socket, chunk) {
        if (
          chunk.byteLength === 8 &&
          new DataView(chunk.buffer, chunk.byteOffset, 8).getUint32(4, false) === 80877103
        ) {
          socket.write(new Uint8Array([0x4e]));
          return;
        }
        socket.write(errorFrame);
        socket.end();
      },
      error() {},
    },
  });
  listeners.push({ stop: () => listener.stop(true) });
  return { port: listener.port };
}

async function waitUntil(
  predicate: () => boolean,
  label: string,
  timeoutMs = 3_000
): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    if (predicate()) return;
    await Bun.sleep(10);
  }
  throw new Error(`Timed out waiting for ${label}`);
}

function sqliteManager(prefix: string): QueueManager {
  const dir = mkdtempSync(join(tmpdir(), prefix));
  tempDirs.push(dir);
  const queueManager = new QueueManager({ dataPath: join(dir, 'queue.db') });
  managers.push(queueManager);
  return queueManager;
}

async function degradedPostgresManager(
  tag: string,
  diagnostic: string
): Promise<PostgresQueueManager> {
  const listener = startPostgresErrorListener('42501', diagnostic);
  const queueManager = new PostgresQueueManager({
    postgres: {
      url: `postgres://postgres:postgres@127.0.0.1:${listener.port}/bunqueue?sslmode=disable`,
      namespace: `health-bounds-${tag}-${Date.now()}`,
      brokerId: `health-bounds-${tag}`,
      statementTimeoutMs: 1,
      lockTimeoutMs: 100,
      idleTransactionTimeoutMs: 100,
    },
  });
  queueManager.waitUntilReady().catch(() => undefined);
  pgManagers.push(queueManager);
  await waitUntil(
    () => queueManager.getStorageStatus().error !== null,
    'real PostgreSQL degraded storage status'
  );
  return queueManager;
}

function server(queueManager: QueueManager): HttpServer {
  const httpServer = createHttpServer(queueManager, { hostname: '127.0.0.1', port: 0 });
  servers.push(httpServer);
  return httpServer;
}

afterEach(async () => {
  for (const httpServer of servers.splice(0)) httpServer.stop();
  await Promise.allSettled(
    pgManagers.splice(0).map((queueManager) => queueManager.shutdownPostgres())
  );
  for (const queueManager of managers.splice(0)) queueManager.shutdown();
  for (const listener of listeners.splice(0)) listener.stop();
  for (const dir of tempDirs.splice(0)) rmSync(dir, { recursive: true, force: true });
});

describe('storage health boundaries', () => {
  test('keeps healthy SQLite HTTP endpoints and metrics healthy', async () => {
    const httpServer = server(sqliteManager('bq-health-ok-'));
    const [health, ready, metrics] = await Promise.all([
      fetch(new URL('/health', httpServer.server.url)),
      fetch(new URL('/ready', httpServer.server.url)),
      fetch(new URL('/prometheus', httpServer.server.url)),
    ]);

    expect(health.status).toBe(200);
    expect(await health.json()).toMatchObject({ ok: true, status: 'healthy' });
    expect(ready.status).toBe(200);
    expect(await ready.json()).toMatchObject({ ok: true, ready: true });
    const metricsText = await metrics.text();
    expect(metricsText).toContain('bunqueue_storage_degraded 0');
    expect(metricsText).toContain('bunqueue_storage_disk_full 0');
  });

  test('surfaces degraded PostgreSQL storage without exposing diagnostics through HTTP', async () => {
    const diagnostic = 'PostgreSQL event drain failure at db.internal:5432';
    const queueManager = await degradedPostgresManager('http', diagnostic);
    const status = queueManager.getStorageStatus();
    expect(status.diskFull).toBe(false);
    expect(status.error).toContain('db.internal:5432');
    expect(status.since).toBeNumber();

    const httpServer = server(queueManager);
    const [health, ready, metrics] = await Promise.all([
      fetch(new URL('/health', httpServer.server.url)),
      fetch(new URL('/ready', httpServer.server.url)),
      fetch(new URL('/prometheus', httpServer.server.url)),
    ]);

    expect(health.status).toBe(503);
    const healthJson = await health.json();
    expect(healthJson).toMatchObject({
      ok: false,
      status: 'degraded',
      storage: {
        diskFull: false,
        error: 'Internal server error',
        since: status.since,
      },
    });
    expect(JSON.stringify(healthJson)).not.toContain('db.internal');

    expect(ready.status).toBe(503);
    const readyJson = await ready.json();
    expect(readyJson).toMatchObject({
      ok: false,
      ready: false,
      storage: {
        diskFull: false,
        error: 'Internal server error',
        since: status.since,
      },
    });
    expect(JSON.stringify(readyJson)).not.toContain('db.internal');

    const metricsText = await metrics.text();
    expect(metricsText).toContain('bunqueue_storage_degraded 1');
    expect(metricsText).toContain('bunqueue_storage_disk_full 0');
  });

  test('marks a WebSocket health snapshot unhealthy for real PostgreSQL and SQLite storage errors', async () => {
    const pgManager = await degradedPostgresManager(
      'ws',
      'PostgreSQL heartbeat failure at db.internal:5432'
    );
    expect(buildHealthSnapshot(pgManager, 3)).toMatchObject({ ok: false });

    const sqliteQm = sqliteManager('bq-health-full-');
    const db = (sqliteQm as unknown as { storage: { db: Database } }).storage.db;
    installSqliteFullJobsTrigger(db);
    await sqliteQm.push('disk-full-q', { data: { probe: true }, durable: true }).catch(() => {
      // Expected SQLITE_FULL rejection from native SQLite trigger.
    });
    expect(sqliteQm.getStorageStatus().diskFull).toBe(true);
    expect(buildHealthSnapshot(sqliteQm, 3)).toMatchObject({ ok: false });

    const httpServer = server(sqliteQm);
    const metricsText = await (await fetch(new URL('/prometheus', httpServer.server.url))).text();
    expect(metricsText).toContain('bunqueue_storage_degraded 1');
    expect(metricsText).toContain('bunqueue_storage_disk_full 1');
  });
});
