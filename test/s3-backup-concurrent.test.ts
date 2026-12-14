/**
 * S3 Backup Edge Cases & Concurrency Tests (Embedded Mode)
 * Tests: empty DB, file creation, sequential uniqueness, concurrent writes,
 * retention, missing paths, status, concurrent mutex, data completeness.
 */
import { describe, test, expect, afterEach } from 'bun:test';
import { Database } from 'bun:sqlite';
import { unlink } from 'fs/promises';
import { DEFAULTS } from '../src/infrastructure/backup/s3BackupConfig';
import type { BackupMetadata } from '../src/infrastructure/backup/s3BackupConfig';
import {
  performBackup,
  listBackups,
  restoreBackup,
  cleanupOldBackups,
} from '../src/infrastructure/backup/s3BackupOperations';
import { S3BackupManager } from '../src/infrastructure/backup/s3Backup';
import { startLocalS3Server, type LocalS3Server } from './support/real-s3-server';

const TMP = Bun.env.TMPDIR ?? '/tmp';
let tempFiles: string[] = [];
const activeServers: LocalS3Server[] = [];

const tmp = (n: string) => {
  const p = `${TMP}/bq-edge-${n}-${Date.now()}-${Math.random().toString(36).slice(2)}.db`;
  tempFiles.push(p);
  return p;
};

const makeS3 = (opts?: { writeDelayMs?: number }): LocalS3Server => {
  const server = startLocalS3Server();
  if (opts?.writeDelayMs) {
    const delayMs = opts.writeDelayMs;
    server.setInterceptor(async (ctx) => {
      if (ctx.method === 'PUT') {
        await Bun.sleep(delayMs);
      }
      return null;
    });
  }
  activeServers.push(server);
  return server;
};

const mkDb = (path: string, table = 'test_data') => {
  const db = new Database(path);
  db.run(`CREATE TABLE ${table} (id INTEGER PRIMARY KEY, value TEXT)`);
  return db;
};

afterEach(async () => {
  await Promise.all(activeServers.splice(0).map((s) => s.stop()));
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
});

describe('1: empty database backup', () => {
  test('succeeds and is restorable', async () => {
    const s3Server = makeS3();
    const s3 = s3Server.createClient();
    const p = tmp('empty');
    mkDb(p).close();
    const r = await performBackup(s3Server.createConfig(p), s3);
    expect(r.success).toBe(true);
    expect(r.size).toBeGreaterThan(0);
    const rp = tmp('empty-r');
    const rr = await restoreBackup(r.key!, s3Server.createConfig(rp), s3);
    expect(rr.success).toBe(true);
    const db = new Database(rp);
    expect(
      db.query("SELECT name FROM sqlite_master WHERE type='table' AND name='test_data'").all()
    ).toHaveLength(1);
    db.close();
  });
});

describe('2: backup creates valid file', () => {
  test('writes .db and .meta.json with correct metadata', async () => {
    const s3Server = makeS3();
    const s3 = s3Server.createClient();
    const p = tmp('valid');
    const db = mkDb(p);
    db.run("INSERT INTO test_data VALUES (1, 'x')");
    db.close();
    const r = await performBackup(s3Server.createConfig(p), s3);
    expect(r.success).toBe(true);
    const keys = [...s3Server.objects.keys()];
    expect(keys.filter((k) => k.endsWith('.db'))).toHaveLength(1);
    const metaKey = keys.find((k) => k.endsWith('.meta.json'))!;
    expect(metaKey).toBeDefined();
    const meta = (await s3.file(metaKey).json()) as BackupMetadata;
    expect(meta.checksum).toMatch(/^[a-f0-9]{64}$/);
    expect(meta.compressed).toBe(true);
    expect(meta.size).toBeGreaterThan(0);
  });
});

describe('3: sequential backups produce unique files', () => {
  test('three backups yield three distinct keys', async () => {
    const s3Server = makeS3();
    const s3 = s3Server.createClient();
    const p = tmp('seq');
    mkDb(p).close();
    const keys: string[] = [];
    for (let i = 0; i < 3; i++) {
      const r = await performBackup(s3Server.createConfig(p), s3);
      expect(r.success).toBe(true);
      keys.push(r.key!);
      await Bun.sleep(5);
    }
    expect(new Set(keys).size).toBe(3);
    expect(await listBackups(s3Server.createConfig(p), s3)).toHaveLength(3);
  });
});

describe('4: backup during concurrent writes', () => {
  test('produces a valid (non-corrupt) restore', async () => {
    const s3Server = makeS3();
    const s3 = s3Server.createClient();
    const p = tmp('cw');
    const db = mkDb(p);
    for (let i = 0; i < 50; i++) db.run('INSERT INTO test_data VALUES (?, ?)', [i, `v${i}`]);
    const bp = performBackup(s3Server.createConfig(p), s3);
    for (let i = 50; i < 100; i++) db.run('INSERT INTO test_data VALUES (?, ?)', [i, `v${i}`]);
    const r = await bp;
    db.close();
    expect(r.success).toBe(true);
    const rp = tmp('cw-r');
    expect((await restoreBackup(r.key!, s3Server.createConfig(rp), s3)).success).toBe(true);
    const rd = new Database(rp);
    expect(
      (rd.query('SELECT COUNT(*) as n FROM test_data').get() as { n: number }).n
    ).toBeGreaterThanOrEqual(50);
    rd.close();
  });
});

describe('5: retention cleanup', () => {
  test('retention=2 keeps only 2 of 5 backups', async () => {
    const s3Server = makeS3();
    const s3 = s3Server.createClient();
    const p = tmp('ret');
    mkDb(p).close();
    const conf = s3Server.createConfig(p, { retention: 2 });
    for (let i = 0; i < 5; i++) {
      await performBackup(conf, s3);
      await Bun.sleep(5);
    }
    expect(await listBackups(conf, s3)).toHaveLength(5);
    await cleanupOldBackups(conf, s3);
    expect(await listBackups(conf, s3)).toHaveLength(2);
  });

  test('retention=1 keeps exactly one backup', async () => {
    const s3Server = makeS3();
    const s3 = s3Server.createClient();
    const p = tmp('ret1');
    mkDb(p).close();
    const conf = s3Server.createConfig(p, { retention: 1 });
    for (let i = 0; i < 3; i++) {
      await performBackup(conf, s3);
      await Bun.sleep(5);
    }
    await cleanupOldBackups(conf, s3);
    expect(await listBackups(conf, s3)).toHaveLength(1);
  });
});

describe('6: non-existent database path', () => {
  test('fails gracefully for missing database', async () => {
    const s3Server = makeS3();
    const s3 = s3Server.createClient();
    const r = await performBackup(s3Server.createConfig(`/tmp/bq-missing-${Date.now()}.db`), s3);
    expect(r.success).toBe(false);
    expect(r.error).toContain('Database file not found');
    expect(s3Server.objects.size).toBe(0);
  });

  test('fails gracefully for empty path', async () => {
    const s3Server = makeS3();
    const r = await performBackup(s3Server.createConfig(''), s3Server.createClient());
    expect(r.success).toBe(false);
  });
});

describe('7: backup status reporting', () => {
  test('returns correct defaults and custom endpoint', () => {
    const m1 = new S3BackupManager({
      enabled: true,
      accessKeyId: 'k',
      secretAccessKey: 's',
      bucket: 'bk',
      databasePath: '/tmp/t.db',
    });
    const s1 = m1.getStatus();
    expect(s1.enabled).toBe(true);
    expect(s1.bucket).toBe('bk');
    expect(s1.intervalMs).toBe(DEFAULTS.intervalMs);
    expect(s1.retention).toBe(DEFAULTS.retention);
    expect(s1.isRunning).toBe(false);
    expect(s1.endpoint).toBe('AWS S3');

    const m2 = new S3BackupManager({
      enabled: true,
      accessKeyId: 'k',
      secretAccessKey: 's',
      bucket: 'b',
      endpoint: 'https://r2.cf.com',
      databasePath: '/tmp/t.db',
    });
    expect(m2.getStatus().endpoint).toBe('https://r2.cf.com');
  });

  test('isRunning=false when disabled, even after start()', () => {
    const m = new S3BackupManager({ enabled: false, databasePath: '/tmp/t.db' });
    m.start();
    expect(m.getStatus().isRunning).toBe(false);
    m.stop();
  });
});

describe('8: concurrent backup mutex', () => {
  test('second concurrent backup returns "already in progress"', async () => {
    const s3Server = makeS3({ writeDelayMs: 100 });
    const p = tmp('mtx');
    mkDb(p).close();
    const m = new S3BackupManager(s3Server.createConfig(p));
    try {
      const [r1, r2] = await Promise.all([m.backup(), m.backup()]);
      const results = [r1, r2];
      expect(results.filter((r) => r.success)).toHaveLength(1);
      expect(
        results.filter((r) => !r.success && r.error?.includes('already in progress'))
      ).toHaveLength(1);
    } finally {
      m.stop();
    }
  });

  test('mutex is released after failure so next backup works', async () => {
    const s3Server = makeS3();
    const p = tmp('mtx-rel');
    const m = new S3BackupManager(s3Server.createConfig(p));
    try {
      expect((await m.backup()).success).toBe(false); // no DB file yet
      mkDb(p).close();
      expect((await m.backup()).success).toBe(true);
    } finally {
      m.stop();
    }
  });
});

describe('9: backup data completeness', () => {
  test('all rows present after backup+restore cycle', async () => {
    const s3Server = makeS3();
    const s3 = s3Server.createClient();
    const p = tmp('comp');
    const N = 200;
    const db = mkDb(p);
    for (let i = 0; i < N; i++) {
      db.run('INSERT INTO test_data VALUES (?, ?)', [
        i,
        JSON.stringify({ q: 'e', p: { to: `u${i}@t.c` } }),
      ]);
    }
    db.close();
    const r = await performBackup(s3Server.createConfig(p), s3);
    expect(r.success).toBe(true);
    const rp = tmp('comp-r');
    expect((await restoreBackup(r.key!, s3Server.createConfig(rp), s3)).success).toBe(true);
    const rd = new Database(rp);
    expect((rd.query('SELECT COUNT(*) as n FROM test_data').get() as { n: number }).n).toBe(N);
    expect(
      JSON.parse(
        (rd.query('SELECT value FROM test_data WHERE id=0').get() as { value: string }).value
      ).q
    ).toBe('e');
    rd.close();
  });

  test('backup preserves multiple tables', async () => {
    const s3Server = makeS3();
    const s3 = s3Server.createClient();
    const p = tmp('mt');
    const db = new Database(p);
    db.run('CREATE TABLE jobs (id INTEGER PRIMARY KEY, data TEXT)');
    db.run('CREATE TABLE dlq (id INTEGER PRIMARY KEY, reason TEXT)');
    db.run('CREATE TABLE crons (name TEXT PRIMARY KEY, schedule TEXT)');
    db.run("INSERT INTO jobs VALUES (1, 'jd')");
    db.run("INSERT INTO dlq VALUES (1, 'timeout')");
    db.run("INSERT INTO crons VALUES ('daily', '0 0 * * *')");
    db.close();
    const r = await performBackup(s3Server.createConfig(p), s3);
    expect(r.success).toBe(true);
    const rp = tmp('mt-r');
    await restoreBackup(r.key!, s3Server.createConfig(rp), s3);
    const rd = new Database(rp);
    expect((rd.query('SELECT data FROM jobs WHERE id=1').get() as { data: string }).data).toBe(
      'jd'
    );
    expect((rd.query('SELECT reason FROM dlq WHERE id=1').get() as { reason: string }).reason).toBe(
      'timeout'
    );
    expect(
      (rd.query("SELECT schedule FROM crons WHERE name='daily'").get() as { schedule: string })
        .schedule
    ).toBe('0 0 * * *');
    rd.close();
  });
});
