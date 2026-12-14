/**
 * S3 Backup Tests
 * Config validation, backup/restore operations, cleanup, manager lifecycle
 */

import { describe, test, expect, beforeEach, afterEach } from 'bun:test';
import { Database } from 'bun:sqlite';
import { unlink } from 'fs/promises';
import type { S3Client } from 'bun';
import { validateConfig, DEFAULTS } from '../src/infrastructure/backup/s3BackupConfig';
import type { S3BackupConfig, BackupMetadata } from '../src/infrastructure/backup/s3BackupConfig';
import {
  performBackup,
  listBackups,
  restoreBackup,
  cleanupOldBackups,
} from '../src/infrastructure/backup/s3BackupOperations';
import { S3BackupManager } from '../src/infrastructure/backup/s3Backup';
import { startLocalS3Server, type LocalS3Server } from './support/real-s3-server';

// --- Helpers ---

const TMP = Bun.env.TMPDIR ?? '/tmp';
let tempFiles: string[] = [];

function tmpPath(name: string): string {
  const p = `${TMP}/bunqueue-test-${name}-${Date.now()}-${Math.random().toString(36).slice(2)}.db`;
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

function baseCfg(overrides: Partial<S3BackupConfig> = {}): S3BackupConfig {
  return {
    enabled: true,
    accessKeyId: 'test-key',
    secretAccessKey: 'test-secret',
    bucket: 'test-bucket',
    region: 'us-east-1',
    intervalMs: DEFAULTS.intervalMs,
    retention: DEFAULTS.retention,
    prefix: DEFAULTS.prefix,
    databasePath: '/tmp/test.db',
    ...overrides,
  };
}

// --- Tests ---

describe('S3 Backup Config', () => {
  test('validates correct config', () => {
    const r = validateConfig(baseCfg());
    expect(r.valid).toBe(true);
    expect(r.errors).toHaveLength(0);
  });

  test('rejects missing accessKeyId', () => {
    const r = validateConfig(baseCfg({ accessKeyId: '' }));
    expect(r.valid).toBe(false);
    expect(r.errors).toContain('S3_ACCESS_KEY_ID is required');
  });

  test('rejects missing secretAccessKey', () => {
    const r = validateConfig(baseCfg({ secretAccessKey: '' }));
    expect(r.valid).toBe(false);
    expect(r.errors).toContain('S3_SECRET_ACCESS_KEY is required');
  });

  test('rejects missing bucket', () => {
    const r = validateConfig(baseCfg({ bucket: '' }));
    expect(r.valid).toBe(false);
    expect(r.errors).toContain('S3_BUCKET is required');
  });

  test('rejects missing databasePath', () => {
    const r = validateConfig(baseCfg({ databasePath: '' }));
    expect(r.valid).toBe(false);
    expect(r.errors).toContain('Database path is required');
  });

  test('reports all errors at once', () => {
    const r = validateConfig(
      baseCfg({ accessKeyId: '', secretAccessKey: '', bucket: '', databasePath: '' })
    );
    expect(r.valid).toBe(false);
    expect(r.errors).toHaveLength(4);
  });

  test('defaults are correct', () => {
    expect(DEFAULTS.intervalMs).toBe(6 * 60 * 60 * 1000);
    expect(DEFAULTS.retention).toBe(7);
    expect(DEFAULTS.prefix).toBe('backups/');
    expect(DEFAULTS.region).toBe('us-east-1');
  });
});

describe('performBackup', () => {
  let s3Server: LocalS3Server;
  let client: S3Client;
  let dbPath: string;

  beforeEach(() => {
    s3Server = startLocalS3Server();
    client = s3Server.createClient();
    dbPath = tmpPath('backup');
    const db = new Database(dbPath);
    db.run('CREATE TABLE t (id INTEGER)');
    db.close();
  });

  afterEach(async () => {
    await s3Server.stop();
    await cleanupTempFiles();
  });

  test('creates backup successfully', async () => {
    const result = await performBackup(s3Server.createConfig(dbPath), client);
    expect(result.success).toBe(true);
    expect(result.key).toMatch(/^backups\/bunqueue-.*\.db$/);
    expect(result.size).toBeGreaterThan(0);
    expect(result.duration).toBeGreaterThanOrEqual(0);
  });

  test('uploads compressed data + metadata to S3', async () => {
    await performBackup(s3Server.createConfig(dbPath), client);
    expect(s3Server.objects.size).toBe(2);

    const metaKey = [...s3Server.objects.keys()].find((k) => k.endsWith('.meta.json'))!;
    expect(metaKey).toBeDefined();

    const meta = (await client.file(metaKey).json()) as BackupMetadata;
    expect(meta.timestamp).toBeDefined();
    expect(meta.version).toBeDefined();
    expect(meta.size).toBeGreaterThan(0);
    expect(meta.compressedSize).toBeGreaterThan(0);
    expect(meta.checksum).toMatch(/^[a-f0-9]{64}$/);
    expect(meta.compressed).toBe(true);
  });

  // A missing database file: s3-backup-concurrent.test.ts.
  test('uses configured prefix', async () => {
    const result = await performBackup(
      s3Server.createConfig(dbPath, { prefix: 'custom/' }),
      client
    );
    expect(result.success).toBe(true);
    expect(result.key).toMatch(/^custom\/bunqueue-/);
  });
});

describe('listBackups', () => {
  let s3Server: LocalS3Server;
  let client: S3Client;
  let dbPath: string;

  beforeEach(() => {
    s3Server = startLocalS3Server();
    client = s3Server.createClient();
    dbPath = tmpPath('list');
    const db = new Database(dbPath);
    db.run('CREATE TABLE t (id INTEGER)');
    db.close();
  });

  afterEach(async () => {
    await s3Server.stop();
    await cleanupTempFiles();
  });

  test('returns empty array when no backups', async () => {
    expect(await listBackups(s3Server.createConfig(dbPath), client)).toHaveLength(0);
  });

  test('lists backups and filters .meta.json', async () => {
    const c = s3Server.createConfig(dbPath);
    await performBackup(c, client);
    await Bun.sleep(5);
    await performBackup(c, client);

    const backups = await listBackups(c, client);
    expect(backups).toHaveLength(2);
    for (const b of backups) {
      expect(b.key).toMatch(/\.db$/);
      expect(b.key).not.toContain('.meta.json');
      expect(b.size).toBeGreaterThan(0);
    }
  });
});

describe('restoreBackup', () => {
  let s3Server: LocalS3Server;
  let client: S3Client;
  let dbPath: string;

  beforeEach(() => {
    s3Server = startLocalS3Server();
    client = s3Server.createClient();
    dbPath = tmpPath('restore-src');
    // Create a real SQLite database so restore validation passes
    const db = new Database(dbPath);
    db.run('CREATE TABLE test (id INTEGER PRIMARY KEY, value TEXT)');
    db.run("INSERT INTO test VALUES (1, 'hello')");
    db.close();
  });

  afterEach(async () => {
    await s3Server.stop();
    await cleanupTempFiles();
  });

  test('restores backup with correct content', async () => {
    const c = s3Server.createConfig(dbPath);
    const backup = await performBackup(c, client);
    expect(backup.success).toBe(true);

    const restorePath = tmpPath('restore-target');
    const result = await restoreBackup(backup.key!, s3Server.createConfig(restorePath), client);
    expect(result.success).toBe(true);
    expect(result.size).toBeGreaterThan(0);

    // Verify restored database is valid and has same data
    const restoredDb = new Database(restorePath);
    const rows = restoredDb.query('SELECT value FROM test WHERE id = 1').get() as { value: string };
    restoredDb.close();
    expect(rows.value).toBe('hello');
  });

  test('fails when backup not found', async () => {
    const result = await restoreBackup('nonexistent.db', s3Server.createConfig(dbPath), client);
    expect(result.success).toBe(false);
    expect(result.error).toContain('Backup not found');
  });

  test('detects checksum mismatch', async () => {
    const c = s3Server.createConfig(dbPath);
    const backup = await performBackup(c, client);

    // Corrupt metadata checksum
    const metaKey = `${backup.key}.meta.json`;
    const meta = (await client.file(metaKey).json()) as BackupMetadata;
    meta.checksum = 'aaaa'.repeat(16);
    await client.file(metaKey).write(JSON.stringify(meta));

    const restorePath = tmpPath('restore-corrupt');
    const result = await restoreBackup(backup.key!, s3Server.createConfig(restorePath), client);
    expect(result.success).toBe(false);
    expect(result.error).toContain('checksum mismatch');
  });
});

describe('cleanupOldBackups', () => {
  let s3Server: LocalS3Server;
  let client: S3Client;
  let dbPath: string;

  beforeEach(() => {
    s3Server = startLocalS3Server();
    client = s3Server.createClient();
    dbPath = tmpPath('cleanup');
    const db = new Database(dbPath);
    db.run('CREATE TABLE t (id INTEGER)');
    db.close();
  });

  afterEach(async () => {
    await s3Server.stop();
    await cleanupTempFiles();
  });

  test('keeps backups within retention limit', async () => {
    const c = s3Server.createConfig(dbPath, { retention: 5 });
    await performBackup(c, client);
    await Bun.sleep(5);
    await performBackup(c, client);
    await Bun.sleep(5);
    await performBackup(c, client);

    await cleanupOldBackups(c, client);
    expect(await listBackups(c, client)).toHaveLength(3);
  });

  // Deleting the oldest backups beyond retention: s3-backup-concurrent.test.ts.
  test('deletes metadata alongside backups', async () => {
    const c = s3Server.createConfig(dbPath, { retention: 1 });
    await performBackup(c, client);
    await Bun.sleep(5);
    await performBackup(c, client);

    expect(s3Server.objects.size).toBe(4); // 2 .db + 2 .meta.json
    await cleanupOldBackups(c, client);
    expect(s3Server.objects.size).toBe(2); // 1 .db + 1 .meta.json
  });
});

describe('S3BackupManager', () => {
  // getStatus() defaults and start() while disabled: s3-backup-concurrent.test.ts.
  test('validate detects invalid config', () => {
    const m = new S3BackupManager({ accessKeyId: '', databasePath: '/tmp/t.db' });
    const r = m.validate();
    expect(r.valid).toBe(false);
    expect(r.errors.length).toBeGreaterThan(0);
  });

  test('stop is safe when never started', () => {
    const m = new S3BackupManager({ enabled: false, databasePath: '/tmp/t.db' });
    m.stop();
    expect(m.getStatus().isRunning).toBe(false);
  });
});
