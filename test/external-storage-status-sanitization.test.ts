import type { Database } from 'bun:sqlite';
import { afterEach, describe, expect, test } from 'bun:test';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { PostgresQueueManager } from '../src/application/postgresQueueManager';
import { QueueManager } from '../src/application/queueManager';
import { getSharedManager, shutdownManager } from '../src/client/manager';
import { collectSnapshot } from '../src/infrastructure/cloud/snapshotCollector';
import { createTcpServer, type TcpServer } from '../src/infrastructure/server/tcp';
import { EmbeddedBackend, TcpBackend } from '../src/mcp/adapter';
import { clientStorageStatus } from '../src/shared/storageHealth';
import { installSqliteFullJobsTrigger } from './support/real-sqlite-fault';

const rawDiagnostic =
  'permission denied for relation bunqueue_jobs (SQLSTATE 42501) at db.internal:5432';

const managers: QueueManager[] = [];
const pgManagers: PostgresQueueManager[] = [];
const tcpServers: TcpServer[] = [];
const listeners: Array<{ stop: () => void }> = [];
const tempDirs: string[] = [];

function startPostgresErrorListener(sqlState: string, message: string): { port: number } {
  const encoder = new TextEncoder();
  const body = encoder.encode(`SFATAL\0VFATAL\0C${sqlState}\0M${message}\0\0`);
  const errorFrame = new Uint8Array(1 + 4 + body.byteLength);
  errorFrame[0] = 0x45; // PostgreSQL v3 ErrorResponse ('E')
  new DataView(errorFrame.buffer).setInt32(1, 4 + body.byteLength, false);
  errorFrame.set(body, 5);

  const server = Bun.listen({
    hostname: '127.0.0.1',
    port: 0,
    socket: {
      data(socket, chunk) {
        if (
          chunk.byteLength === 8 &&
          new DataView(chunk.buffer, chunk.byteOffset, 8).getUint32(4, false) === 80877103
        ) {
          socket.write(new Uint8Array([0x4e])); // 'N' (SSL not supported)
          return;
        }
        socket.write(errorFrame);
        socket.end();
      },
      error() {},
    },
  });
  listeners.push({ stop: () => server.stop(true) });
  return { port: server.port };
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

async function degradedPostgresManager(tag: string): Promise<PostgresQueueManager> {
  const listener = startPostgresErrorListener('42501', rawDiagnostic);
  const manager = new PostgresQueueManager({
    postgres: {
      url: `postgres://postgres:postgres@127.0.0.1:${listener.port}/bunqueue?sslmode=disable`,
      namespace: `ext-sanitize-${tag}-${Date.now()}`,
      brokerId: `ext-sanitize-${tag}`,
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

function sqliteDataPath(prefix: string): string {
  const dir = mkdtempSync(join(tmpdir(), prefix));
  tempDirs.push(dir);
  return join(dir, 'queue.db');
}

async function triggerRealSqliteDiskFull(manager: QueueManager): Promise<void> {
  const db = (manager as unknown as { storage: { db: Database } }).storage.db;
  installSqliteFullJobsTrigger(db);
  await manager.push('disk-full-probe', { data: { probe: true }, durable: true }).catch(() => {
    // Expected SQLITE_FULL rejection from native SQLite trigger.
  });
}

afterEach(async () => {
  shutdownManager();
  for (const srv of tcpServers.splice(0)) srv.stop();
  await Promise.allSettled(pgManagers.splice(0).map((manager) => manager.shutdownPostgres()));
  for (const manager of managers.splice(0)) manager.shutdown();
  for (const listener of listeners.splice(0)) listener.stop();
  for (const dir of tempDirs.splice(0)) rmSync(dir, { recursive: true, force: true });
});

describe('external storage-status sanitization', () => {
  test('redacts non-disk diagnostics from MCP and cloud storage projections', async () => {
    const pgManager = await degradedPostgresManager('redaction');
    const rawStatus = pgManager.getStorageStatus();
    expect(rawStatus.diskFull).toBe(false);
    expect(rawStatus.error).toContain('42501');
    expect(rawStatus.error).toContain('db.internal');
    expect(rawStatus.since).toBeNumber();

    const tcpServer = createTcpServer(pgManager, {
      hostname: '127.0.0.1',
      port: 0,
      storageHealthPollMs: 0,
    });
    tcpServers.push(tcpServer);
    const mcpTcp = new TcpBackend({ host: '127.0.0.1', port: tcpServer.server.port });
    try {
      await mcpTcp.connect();
      const mcp = await mcpTcp.getStorageStatus();
      const projected = clientStorageStatus(rawStatus);

      for (const value of [mcp, projected]) {
        expect(value).toMatchObject({ diskFull: false, error: 'Internal server error' });
        expect(JSON.stringify(value)).not.toContain('42501');
        expect(JSON.stringify(value)).not.toContain('db.internal');
      }
      expect(pgManager.getStorageStatus()).toEqual(rawStatus);
    } finally {
      mcpTcp.shutdown();
    }
  });

  test('preserves real SQLite disk-full messages across MCP embedded and cloud payloads', async () => {
    shutdownManager();
    const sharedPath = sqliteDataPath('bq-ext-sanitize-shared-');
    const shared = getSharedManager(sharedPath);
    const embedded = new EmbeddedBackend();
    await triggerRealSqliteDiskFull(shared);

    const cloudManager = new QueueManager({ dataPath: sqliteDataPath('bq-ext-sanitize-cloud-') });
    managers.push(cloudManager);
    await triggerRealSqliteDiskFull(cloudManager);

    const expectedError = shared.getStorageStatus().error;
    expect(shared.getStorageStatus().diskFull).toBe(true);
    expect(expectedError).toContain('database or disk is full');
    expect(cloudManager.getStorageStatus().diskFull).toBe(true);
    expect(cloudManager.getStorageStatus().error).toBe(expectedError);

    expect(await embedded.getStorageStatus()).toEqual({
      diskFull: true,
      error: expectedError,
    });
    expect(
      (
        await collectSnapshot({
          queueManager: cloudManager,
          instanceId: 'disk-full',
          instanceName: 'disk-full',
          startedAt: Date.now(),
          sequenceId: 1,
          includeHeavy: false,
        })
      ).storage
    ).toEqual({ diskFull: true, error: expectedError });
    embedded.shutdown();
  });
});
