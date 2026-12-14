import type { Database } from 'bun:sqlite';
import { afterEach, describe, expect, test } from 'bun:test';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { PostgresQueueManager } from '../src/application/postgresQueueManager';
import { QueueManager } from '../src/application/queueManager';
import { TcpClient } from '../src/client/tcp/client';
import { handleCommand } from '../src/infrastructure/server/handler';
import { createHttpServer } from '../src/infrastructure/server/http';
import { dashboardOverviewEndpoint } from '../src/infrastructure/server/httpDashboardEndpoints';
import { healthEndpoint, readinessEndpoint } from '../src/infrastructure/server/httpEndpoints';
import { createTcpServer } from '../src/infrastructure/server/tcp';
import type { HandlerContext } from '../src/infrastructure/server/types';
import { installSqliteFullJobsTrigger } from './support/real-sqlite-fault';

const rawDiagnostic =
  'permission denied for relation bunqueue_jobs (SQLSTATE 42501) at db.internal:5432';

const managers: QueueManager[] = [];
const pgManagers: PostgresQueueManager[] = [];
const stops: Array<() => void> = [];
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
  stops.push(() => listener.stop(true));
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

async function degradedPostgresManager(): Promise<PostgresQueueManager> {
  const listener = startPostgresErrorListener('42501', rawDiagnostic);
  const manager = new PostgresQueueManager({
    postgres: {
      url: `postgres://postgres:postgres@127.0.0.1:${listener.port}/bunqueue?sslmode=disable`,
      namespace: `status-sanitize-${Date.now()}`,
      brokerId: 'status-sanitize',
      statementTimeoutMs: 1,
      lockTimeoutMs: 100,
      idleTransactionTimeoutMs: 100,
    },
  });
  manager.waitUntilReady().catch(() => undefined);
  pgManagers.push(manager);
  await waitUntil(
    () => manager.getStorageStatus().error !== null,
    'real PostgreSQL degraded storage status'
  );
  return manager;
}

async function diskFullSqliteManager(): Promise<QueueManager> {
  const dir = mkdtempSync(join(tmpdir(), 'bq-status-sanitize-'));
  tempDirs.push(dir);
  const manager = new QueueManager({ dataPath: join(dir, 'queue.db') });
  managers.push(manager);
  const db = (manager as unknown as { storage: { db: Database } }).storage.db;
  installSqliteFullJobsTrigger(db);
  await manager.push('disk-full-q', { data: { probe: true }, durable: true }).catch(() => {
    // Expected SQLITE_FULL rejection from native SQLite trigger.
  });
  return manager;
}

function context(manager: QueueManager): HandlerContext {
  return { queueManager: manager, authTokens: new Set(), authenticated: true };
}

afterEach(async () => {
  for (const stop of stops.splice(0)) stop();
  await Promise.allSettled(pgManagers.splice(0).map((manager) => manager.shutdownPostgres()));
  for (const manager of managers.splice(0)) manager.shutdown();
  for (const dir of tempDirs.splice(0)) rmSync(dir, { recursive: true, force: true });
});

describe('client storage-status sanitization', () => {
  test('redacts PostgreSQL diagnostics from every HTTP and TCP server surface', async () => {
    const manager = await degradedPostgresManager();
    const internal = manager.getStorageStatus();
    expect(internal.diskFull).toBe(false);
    expect(internal.error).toContain('42501');
    expect(internal.error).toContain('bunqueue_jobs');
    expect(internal.error).toContain('db.internal');

    const http = createHttpServer(manager, { hostname: '127.0.0.1', port: 0 });
    const tcp = createTcpServer(manager, {
      hostname: '127.0.0.1',
      port: 0,
      storageHealthPollMs: 0,
    });
    stops.push(
      () => http.stop(),
      () => tcp.stop()
    );
    const client = new TcpClient({
      host: '127.0.0.1',
      port: tcp.server.port,
      autoReconnect: false,
      pingInterval: 0,
      commandTimeout: 5_000,
    });
    client.on('error', () => {});
    stops.push(() => client.close());
    await client.connect();

    const [health, ready, storageHttp, dashboardHttp, storageTcp] = await Promise.all([
      fetch(new URL('/health', http.server.url)).then((response) => response.json()),
      fetch(new URL('/ready', http.server.url)).then((response) => response.json()),
      fetch(new URL('/storage', http.server.url)).then((response) => response.json()),
      fetch(new URL('/dashboard', http.server.url)).then((response) => response.json()),
      client.send({ cmd: 'StorageStatus' }),
    ]);

    // On a degraded PostgreSQL broker, non-diagnostic TCP commands like DashboardOverview
    // fast-fail with a sanitized storage error without leaking backend diagnostics.
    const dashboardTcp = await client
      .send({ cmd: 'DashboardOverview' })
      .catch((error: Error) => ({ ok: false, error: error.message }));

    for (const response of [health, ready, storageHttp, dashboardHttp, storageTcp, dashboardTcp]) {
      const serialized = JSON.stringify(response);
      expect(serialized).not.toContain('42501');
      expect(serialized).not.toContain('bunqueue_jobs');
      expect(serialized).not.toContain('db.internal');
    }
    expect(health).toMatchObject({ storage: { error: 'Internal server error' } });
    expect(ready).toMatchObject({ storage: { error: 'Internal server error' } });
    expect(storageHttp).toMatchObject({ data: { error: 'Internal server error' } });
    expect(storageTcp).toMatchObject({ data: { error: 'Internal server error' } });
    expect(dashboardHttp).toMatchObject({ ok: false, error: 'Internal server error' });
    expect(dashboardTcp.ok).toBe(false);
    expect(manager.getStorageStatus()).toEqual(internal);
  });

  test('preserves the useful SQLite disk-full status and message', async () => {
    const manager = await diskFullSqliteManager();
    const diskFull = manager.getStorageStatus();
    expect(diskFull.diskFull).toBe(true);
    expect(diskFull.error).toContain('database or disk is full');
    expect(diskFull.since).toBeNumber();

    const commandContext = context(manager);
    const health = await healthEndpoint(manager, 0, 0).json();
    const ready = await readinessEndpoint(manager).json();
    const storage = await handleCommand({ cmd: 'StorageStatus' }, commandContext);
    const dashboard = await handleCommand({ cmd: 'DashboardOverview' }, commandContext);
    const dashboardHttp = await (await dashboardOverviewEndpoint(manager)).json();

    expect(health).toMatchObject({ storage: diskFull });
    expect(ready).toMatchObject({ storage: diskFull });
    expect(storage).toMatchObject({ data: diskFull });
    expect(dashboard).toMatchObject({ data: { storage: diskFull } });
    expect(dashboardHttp).toMatchObject({ storage: diskFull });
  });
});
