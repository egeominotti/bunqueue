/**
 * S3 Backup Bug Reproduction Tests - Round 2
 *
 * BUG 5: maxKeys:100 hardcoded - listBackups misses backups beyond 100
 * BUG 6: WAL file not checkpointed before backup - data loss risk
 * BUG 7: gzipSync blocks the event loop - should use async compression
 */

import { describe, test, expect, beforeEach, afterEach } from 'bun:test';
import { Database } from 'bun:sqlite';
import { unlink } from 'fs/promises';
import type { S3Client } from 'bun';
import {
  performBackup,
  listBackups,
  restoreBackup,
} from '../src/infrastructure/backup/s3BackupOperations';
import { startLocalS3Server, type LocalS3Server } from './support/real-s3-server';

// --- Helpers ---

const TMP = Bun.env.TMPDIR ?? '/tmp';
let tempFiles: string[] = [];

function tmpPath(name: string): string {
  const p = `${TMP}/bunqueue-bug2-${name}-${Date.now()}-${Math.random().toString(36).slice(2)}.db`;
  tempFiles.push(p);
  return p;
}

async function cleanupTempFiles(): Promise<void> {
  for (const f of tempFiles) {
    for (const suffix of ['', '-wal', '-shm']) {
      try {
        await unlink(`${f}${suffix}`);
      } catch {
        /* ok */
      }
    }
  }
  tempFiles = [];
}

// =============================================================================
// BUG 5: maxKeys:100 prevents listing all backups
// =============================================================================
describe('BUG: listBackups limited to 100 items', () => {
  let s3Server: LocalS3Server;
  let client: S3Client;

  beforeEach(() => {
    s3Server = startLocalS3Server();
    client = s3Server.createClient();
  });

  afterEach(async () => {
    await s3Server.stop();
  });

  test('lists more than 100 backups via pagination', async () => {
    // Seed 120 backup objects into the local HTTP S3 server
    for (let i = 0; i < 120; i++) {
      const key = `backups/bunqueue-2024-01-01T00-00-${String(i).padStart(3, '0')}.db`;
      s3Server.putObject(key, new Uint8Array([1, 2, 3]));
    }

    const backups = await listBackups(s3Server.createConfig('/tmp/test.db'), client);

    expect(backups.length).toBe(120);
    expect(s3Server.requests.filter((r) => r.listType).length).toBeGreaterThanOrEqual(2);
  });
});

// =============================================================================
// BUG 6: WAL data not included in backup
// =============================================================================
describe('BUG: backup misses WAL-pending data', () => {
  let s3Server: LocalS3Server;
  let client: S3Client;
  let dbPath: string;

  beforeEach(() => {
    s3Server = startLocalS3Server();
    client = s3Server.createClient();
    dbPath = tmpPath('wal-bug');
  });

  afterEach(async () => {
    await s3Server.stop();
    await cleanupTempFiles();
  });

  test('backup includes data written in WAL mode', async () => {
    // Create DB with WAL mode and disable auto-checkpoint
    const db = new Database(dbPath);
    db.exec('PRAGMA journal_mode=WAL');
    db.exec('PRAGMA wal_autocheckpoint=0');
    db.exec('CREATE TABLE wal_test (id INTEGER PRIMARY KEY, data TEXT)');

    // Insert data - goes to WAL only (no auto-checkpoint)
    for (let i = 0; i < 50; i++) {
      db.run('INSERT INTO wal_test VALUES (?, ?)', [i, `row-${i}`]);
    }

    // Backup while DB is open (WAL has uncheckpointed data)
    const result = await performBackup(s3Server.createConfig(dbPath), client);
    db.close();
    expect(result.success).toBe(true);

    // Restore to new path
    const restorePath = tmpPath('restore-wal');
    const restoreResult = await restoreBackup(
      result.key!,
      s3Server.createConfig(restorePath),
      client
    );
    expect(restoreResult.success).toBe(true);

    const restored = new Database(restorePath);
    const count = restored.query('SELECT COUNT(*) as c FROM wal_test').get() as { c: number };
    restored.close();

    expect(count.c).toBe(50);
  });
});

// =============================================================================
// BUG 7: gzipSync blocks event loop - should use async compression
// =============================================================================
describe('BUG: compression should be non-blocking', () => {
  let s3Server: LocalS3Server;
  let client: S3Client;
  let dbPath: string;

  beforeEach(() => {
    s3Server = startLocalS3Server();
    client = s3Server.createClient();
    dbPath = tmpPath('async-gz');
    const db = new Database(dbPath);
    db.run('CREATE TABLE t (id INTEGER)');
    db.close();
  });

  afterEach(async () => {
    await s3Server.stop();
    await cleanupTempFiles();
  });

  test('performBackup does not use gzipSync (non-blocking)', async () => {
    const originalGzipSync = Bun.gzipSync;
    let syncCalled = false;
    const bunGlobals = Bun as unknown as { gzipSync: typeof Bun.gzipSync };
    bunGlobals.gzipSync = (...args: Parameters<typeof Bun.gzipSync>) => {
      syncCalled = true;
      return originalGzipSync(...args);
    };

    try {
      const result = await performBackup(s3Server.createConfig(dbPath), client);
      expect(result.success).toBe(true);
      expect(syncCalled).toBe(false);
    } finally {
      bunGlobals.gzipSync = originalGzipSync;
    }
  });
});
