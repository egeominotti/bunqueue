/**
 * S3 Backup CRITICAL Bug Reproduction Tests
 *
 * 6 CRITICAL bugs from production readiness analysis:
 * 1. WAL checkpoint fails silently -> data loss
 * 2. Write buffer not flushed before backup -> recent jobs lost
 * 3. Non-atomic restore -> DB corruption on partial write failure
 * 4. No retry/backoff -> transient S3 failures = permanent backup loss
 * 5. Restore without full validation -> corrupt DB accepted
 * 6. No S3 operation timeouts -> indefinite hangs
 */

import { describe, test, expect, beforeEach, afterEach } from 'bun:test';
import { Database } from 'bun:sqlite';
import { unlink } from 'fs/promises';
import type { S3Client } from 'bun';
import type { BackupMetadata } from '../src/infrastructure/backup/s3BackupConfig';
import { gzipAsync } from '../src/infrastructure/backup/s3BackupIo';
import { performBackup, restoreBackup } from '../src/infrastructure/backup/s3BackupOperations';
import { S3BackupManager } from '../src/infrastructure/backup/s3Backup';
import { startLocalS3Server, type LocalS3Server } from './support/real-s3-server';

// --- Helpers ---

const TMP = Bun.env.TMPDIR ?? '/tmp';
let tempFiles: string[] = [];
const activeServers: LocalS3Server[] = [];
const pendingResolvers: Array<() => void> = [];

function tmpPath(name: string): string {
  const p = `${TMP}/bunqueue-crit-${name}-${Date.now()}-${Math.random().toString(36).slice(2)}.db`;
  tempFiles.push(p);
  return p;
}

function makeS3Server(): LocalS3Server {
  const server = startLocalS3Server();
  activeServers.push(server);
  return server;
}

function serviceUnavailableResponse(message: string): Response {
  return new Response(
    `<Error><Code>ServiceUnavailable</Code><Message>${message}</Message></Error>`,
    {
      status: 503,
      headers: { 'Content-Type': 'application/xml' },
    }
  );
}

async function cleanupAll(): Promise<void> {
  for (const resolve of pendingResolvers.splice(0)) {
    resolve();
  }
  await Promise.all(activeServers.splice(0).map((server) => server.stop()));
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
// BUG 1: WAL checkpoint fails silently -> data loss
// =============================================================================
describe('CRITICAL BUG 1: WAL checkpoint silent failure', () => {
  let s3Server: LocalS3Server;
  let client: S3Client;
  let dbPath: string;

  beforeEach(() => {
    s3Server = makeS3Server();
    client = s3Server.createClient();
    dbPath = tmpPath('wal-crit');
  });

  afterEach(cleanupAll);

  test('backup includes WAL data even when another connection holds a write lock', async () => {
    // Create DB in WAL mode, disable auto-checkpoint
    const db = new Database(dbPath);
    db.exec('PRAGMA journal_mode=WAL');
    db.exec('PRAGMA wal_autocheckpoint=0');
    db.exec('CREATE TABLE critical_data (id INTEGER PRIMARY KEY, value TEXT)');

    // Insert data that stays in WAL only
    for (let i = 0; i < 100; i++) {
      db.run('INSERT INTO critical_data VALUES (?, ?)', [i, `important-data-${i}`]);
    }

    // Keep a BEGIN IMMEDIATE to hold a write lock - this prevents checkpoint
    db.exec('BEGIN IMMEDIATE');
    db.run('INSERT INTO critical_data VALUES (?, ?)', [999, 'locked-row']);

    // performBackup must snapshot consistent data or fail explicitly
    const result = await performBackup(s3Server.createConfig(dbPath), client);

    // Rollback and close
    db.exec('ROLLBACK');
    db.close();

    // If backup succeeded, verify data completeness in restored DB
    if (result.success) {
      const restorePath = tmpPath('wal-crit-restore');
      const restoreResult = await restoreBackup(
        result.key!,
        s3Server.createConfig(restorePath),
        client
      );
      expect(restoreResult.success).toBe(true);

      const restored = new Database(restorePath);
      const count = restored.query('SELECT COUNT(*) as c FROM critical_data').get() as {
        c: number;
      };
      restored.close();

      expect(count.c).toBeGreaterThanOrEqual(100);
    } else {
      expect(result.error).toBeDefined();
    }
  });
});

// =============================================================================
// BUG 2: Write buffer not flushed before backup -> recent jobs lost
// =============================================================================
describe('CRITICAL BUG 2: Write buffer not flushed before backup', () => {
  afterEach(cleanupAll);

  test('S3BackupManager accepts and calls flushBeforeBackup callback', async () => {
    const dbPath = tmpPath('flush-bug');
    const db = new Database(dbPath);
    db.run('CREATE TABLE t (id INTEGER)');
    db.close();

    const s3Server = makeS3Server();
    let flushCalled = false;
    const flushFn = async () => {
      flushCalled = true;
    };

    const manager = new S3BackupManager({
      ...s3Server.createConfig(dbPath),
      flushBeforeBackup: flushFn,
    });

    try {
      const result = await manager.backup();
      expect(flushCalled).toBe(true);
      expect(result.success).toBe(true);
      expect(s3Server.objects.size).toBe(2);
    } finally {
      manager.stop();
    }
  });
});

// =============================================================================
// BUG 3: Non-atomic restore -> DB corruption on partial write failure
// =============================================================================
describe('CRITICAL BUG 3: Non-atomic restore', () => {
  let s3Server: LocalS3Server;
  let client: S3Client;
  let dbPath: string;

  beforeEach(() => {
    s3Server = makeS3Server();
    client = s3Server.createClient();
    dbPath = tmpPath('atomic-restore');
    const db = new Database(dbPath);
    db.run('CREATE TABLE original (id INTEGER PRIMARY KEY, data TEXT)');
    db.run("INSERT INTO original VALUES (1, 'must-survive')");
    db.close();
  });

  afterEach(cleanupAll);

  // A restore over an existing database is in repro-s3-backup-production.test.ts.
  test('original database survives if restore write fails', async () => {
    const c = s3Server.createConfig(dbPath);
    const backup = await performBackup(c, client);
    expect(backup.success).toBe(true);

    // Get original file content hash
    const originalData = await Bun.file(dbPath).arrayBuffer();
    const originalHash = new Bun.CryptoHasher('sha256');
    originalHash.update(new Uint8Array(originalData));
    const originalChecksum = originalHash.digest('hex');

    // Corrupt the backup in S3 (replace with truncated data that passes header check)
    const dbFileData = new Uint8Array(originalData);
    const corruptData = dbFileData.slice(0, 100);
    const compressed = await gzipAsync(corruptData);

    // Replace backup with corrupt data (keep metadata pointing to correct checksum)
    await client.file(backup.key!).write(compressed);

    // Try restore - should fail due to checksum/size mismatch
    const result = await restoreBackup(backup.key!, c, client);
    expect(result.success).toBe(false);

    const afterData = await Bun.file(dbPath).arrayBuffer();
    const afterHash = new Bun.CryptoHasher('sha256');
    afterHash.update(new Uint8Array(afterData));
    const afterChecksum = afterHash.digest('hex');

    expect(afterChecksum).toBe(originalChecksum);
  });
});

// =============================================================================
// BUG 4: No retry/backoff -> transient S3 failures = permanent backup loss
// =============================================================================
describe('CRITICAL BUG 4: No retry/backoff on transient failures', () => {
  afterEach(cleanupAll);

  test('performBackup retries on transient S3 errors', async () => {
    const dbPath = tmpPath('retry-bug');
    const db = new Database(dbPath);
    db.run('CREATE TABLE t (id INTEGER)');
    db.close();

    const s3Server = makeS3Server();
    let uploadAttempts = 0;
    s3Server.setInterceptor((ctx) => {
      if (ctx.method === 'PUT') {
        uploadAttempts++;
        if (uploadAttempts <= 2) {
          return serviceUnavailableResponse('S3 transient error: connection reset');
        }
      }
      return null;
    });

    const client = s3Server.createClient();
    const result = await performBackup(s3Server.createConfig(dbPath), client);

    expect(result.success).toBe(true);
    expect(uploadAttempts).toBeGreaterThan(2);
  }, 10_000);

  test('S3BackupManager retries scheduled backup on failure', async () => {
    const dbPath = tmpPath('retry-sched');
    const db = new Database(dbPath);
    db.run('CREATE TABLE t (id INTEGER)');
    db.close();

    const s3Server = makeS3Server();
    let uploadAttempts = 0;
    s3Server.setInterceptor((ctx) => {
      if (ctx.method === 'PUT') {
        uploadAttempts++;
        return serviceUnavailableResponse('S3 transient error: connection reset');
      }
      return null;
    });

    const manager = new S3BackupManager(s3Server.createConfig(dbPath, { timeoutMs: 2_000 }));
    try {
      const result = await manager.backup();
      expect(result.success).toBe(false);
      expect(uploadAttempts).toBeGreaterThan(1);
    } finally {
      manager.stop();
    }
  }, 10_000);
});

// =============================================================================
// BUG 5: Restore without full validation -> accepts corrupt database
// =============================================================================
describe('CRITICAL BUG 5: Restore without full validation', () => {
  let s3Server: LocalS3Server;
  let client: S3Client;

  beforeEach(() => {
    s3Server = makeS3Server();
    client = s3Server.createClient();
  });

  afterEach(cleanupAll);

  test('restore runs integrity check on restored database', async () => {
    // Create a file that has valid SQLite header but is corrupt
    const header = new TextEncoder().encode('SQLite format 3\0');
    const corrupt = new Uint8Array(4096);
    corrupt.set(header, 0);
    for (let i = header.length; i < corrupt.length; i++) {
      corrupt[i] = Math.floor(Math.random() * 256);
    }

    const compressed = await gzipAsync(corrupt);
    const key = 'backups/bunqueue-corrupt-test.db';
    await client.file(key).write(compressed);

    // Upload metadata without checksum (simulates old backup without checksums)
    const metadata: BackupMetadata = {
      timestamp: new Date().toISOString(),
      version: '2.1.9',
      size: corrupt.byteLength,
      compressedSize: compressed.byteLength,
      checksum: '',
      compressed: true,
    };
    await client.file(`${key}.meta.json`).write(JSON.stringify(metadata));

    const restorePath = tmpPath('integrity-check');
    const result = await restoreBackup(key, s3Server.createConfig(restorePath), client);

    expect(result.success).toBe(false);
    expect(result.error).toMatch(/corrupt|integrity|invalid/i);
  });
});

// =============================================================================
// BUG 6: No S3 operation timeouts -> indefinite hangs
// =============================================================================
describe('CRITICAL BUG 6: No S3 operation timeouts', () => {
  afterEach(cleanupAll);

  test('restoreBackup times out on hung S3 download', async () => {
    const s3Server = makeS3Server();
    s3Server.putObject('backups/hung-test.db', new Uint8Array([1, 2, 3]));
    s3Server.setInterceptor((ctx) => {
      if (ctx.method === 'GET' && !ctx.listType) {
        return new Promise<Response>((resolve) => {
          pendingResolvers.push(() => resolve(new Response(null, { status: 500 })));
        });
      }
      return null;
    });

    const restorePath = tmpPath('timeout-dl');
    let timer: ReturnType<typeof setTimeout> | undefined;
    const timeoutPromise = new Promise<'timeout'>((resolve) => {
      timer = setTimeout(() => resolve('timeout'), 5_000);
    });

    try {
      const restorePromise = restoreBackup(
        'backups/hung-test.db',
        s3Server.createConfig(restorePath, { timeoutMs: 500 }),
        s3Server.createClient()
      );
      const winner = await Promise.race([restorePromise, timeoutPromise]);
      expect(winner).not.toBe('timeout');
      if (winner !== 'timeout') {
        expect(winner.success).toBe(false);
        expect(winner.error).toContain('timed out after');
      }
    } finally {
      if (timer) clearTimeout(timer);
    }
  }, 10_000);

  test('performBackup times out on hung S3 upload', async () => {
    const dbPath = tmpPath('timeout-ul');
    const db = new Database(dbPath);
    db.run('CREATE TABLE t (id INTEGER)');
    db.close();

    const s3Server = makeS3Server();
    s3Server.setInterceptor((ctx) => {
      if (ctx.method === 'PUT') {
        return new Promise<Response>((resolve) => {
          pendingResolvers.push(() => resolve(new Response(null, { status: 500 })));
        });
      }
      return null;
    });

    let timer: ReturnType<typeof setTimeout> | undefined;
    const timeoutPromise = new Promise<'timeout'>((resolve) => {
      timer = setTimeout(() => resolve('timeout'), 5_000);
    });

    try {
      const backupPromise = performBackup(
        s3Server.createConfig(dbPath, { timeoutMs: 500 }),
        s3Server.createClient()
      );
      const winner = await Promise.race([backupPromise, timeoutPromise]);
      expect(winner).not.toBe('timeout');
      if (winner !== 'timeout') {
        expect(winner.success).toBe(false);
        expect(winner.error).toContain('timed out after');
      }
    } finally {
      if (timer) clearTimeout(timer);
    }
  }, 10_000);
});
