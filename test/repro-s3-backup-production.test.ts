import { afterEach, describe, expect, test } from 'bun:test';
import { Database } from 'bun:sqlite';
import { mkdtemp, readFile, readdir, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { createJob, jobId } from '../src/domain/types/job';
import {
  cleanupOldBackups,
  listBackups,
  performBackup,
  restoreBackup,
} from '../src/infrastructure/backup/s3BackupOperations';
import { configFromEnv, type BackupMetadata } from '../src/infrastructure/backup/s3BackupConfig';
import { SqliteStorage } from '../src/infrastructure/persistence/sqlite';
import { startLocalS3Server, type LocalS3Server } from './support/real-s3-server';

const tempDirs: string[] = [];
const activeServers: LocalS3Server[] = [];

afterEach(async () => {
  await Promise.all(activeServers.splice(0).map((server) => server.stop()));
  await Promise.all(tempDirs.splice(0).map((dir) => rm(dir, { recursive: true, force: true })));
});

async function makeTempDir(): Promise<string> {
  const dir = await mkdtemp(join(tmpdir(), 'bunqueue-backup-production-'));
  tempDirs.push(dir);
  return dir;
}

function makeS3Server(): LocalS3Server {
  const server = startLocalS3Server();
  activeServers.push(server);
  return server;
}

function accessDeniedResponse(message: string): Response {
  return new Response(`<Error><Code>AccessDenied</Code><Message>${message}</Message></Error>`, {
    status: 403,
    headers: { 'Content-Type': 'application/xml' },
  });
}

describe('S3 backup production regressions', () => {
  test('a persistence flush fails instead of snapshotting while writes remain buffered', async () => {
    const dir = await makeTempDir();
    const dbPath = join(dir, 'buffered.db');
    const storage = new SqliteStorage({
      path: dbPath,
      writeBufferSize: 100,
      writeBufferFlushMs: 60_000,
    });
    const external = new Database(dbPath);
    let tableRenamed = false;

    try {
      storage.insertJob(
        createJob(jobId('buffered-job-1'), 'backup-test', { name: 'test', data: { ok: true } })
      );
      external.run('ALTER TABLE jobs RENAME TO jobs_offline');
      tableRenamed = true;
      expect(() => storage.flushWriteBuffer()).toThrow('1 write remains buffered');
    } finally {
      if (tableRenamed) {
        external.run('ALTER TABLE jobs_offline RENAME TO jobs');
      }
      external.close();
      storage.close();
    }
  });

  test('temporary credentials and virtual-hosted style are read from the environment', () => {
    const previous = {
      awsToken: Bun.env.AWS_SESSION_TOKEN,
      s3Token: Bun.env.S3_SESSION_TOKEN,
      virtualHostedStyle: Bun.env.S3_VIRTUAL_HOSTED_STYLE,
    };
    try {
      Bun.env.AWS_SESSION_TOKEN = 'aws-fallback-token';
      Bun.env.S3_SESSION_TOKEN = 's3-preferred-token';
      Bun.env.S3_VIRTUAL_HOSTED_STYLE = 'true';
      const preferred = configFromEnv('/tmp/bunqueue.db');
      expect(preferred.sessionToken).toBe('s3-preferred-token');
      expect(preferred.virtualHostedStyle).toBe(true);

      delete Bun.env.S3_SESSION_TOKEN;
      expect(configFromEnv('/tmp/bunqueue.db').sessionToken).toBe('aws-fallback-token');
    } finally {
      restoreEnv('AWS_SESSION_TOKEN', previous.awsToken);
      restoreEnv('S3_SESSION_TOKEN', previous.s3Token);
      restoreEnv('S3_VIRTUAL_HOSTED_STYLE', previous.virtualHostedStyle);
    }
  });

  test('a blocked WAL checkpoint cannot produce a successful incomplete snapshot', async () => {
    const dir = await makeTempDir();
    const sourcePath = join(dir, 'source.db');
    const restorePath = join(dir, 'restore.db');
    const writer = new Database(sourcePath);
    writer.exec(
      'PRAGMA journal_mode=WAL; PRAGMA wal_autocheckpoint=0; ' +
        'CREATE TABLE jobs(id INTEGER PRIMARY KEY, value TEXT); ' +
        'PRAGMA wal_checkpoint(TRUNCATE)'
    );

    const reader = new Database(sourcePath);
    reader.exec('BEGIN');
    reader.query('SELECT COUNT(*) AS count FROM jobs').get();
    for (let id = 1; id <= 25; id++) {
      writer.run('INSERT INTO jobs VALUES (?, ?)', [id, `job-${id}`]);
    }

    const s3Server = makeS3Server();
    const client = s3Server.createClient();
    try {
      const backup = await performBackup(s3Server.createConfig(sourcePath), client);
      expect(backup.success).toBe(true);

      const restored = await restoreBackup(backup.key!, s3Server.createConfig(restorePath), client);
      expect(restored.success).toBe(true);

      const restoredDb = new Database(restorePath);
      const row = restoredDb.query('SELECT COUNT(*) AS count FROM jobs').get() as {
        count: number;
      };
      restoredDb.close();
      expect(row.count).toBe(25);
    } finally {
      reader.exec('ROLLBACK');
      reader.close();
      writer.close();
    }
  });

  test('restore quarantines stale WAL and SHM files before installing the snapshot', async () => {
    const dir = await makeTempDir();
    const sourcePath = join(dir, 'backup-source.db');
    const livePath = join(dir, 'live.db');
    const source = new Database(sourcePath);
    source.exec(
      'PRAGMA journal_mode=DELETE; CREATE TABLE jobs(id INTEGER PRIMARY KEY, value TEXT)'
    );
    source.run('INSERT INTO jobs VALUES (?, ?)', [1, 'from-backup']);
    source.close();

    const s3Server = makeS3Server();
    const client = s3Server.createClient();
    const backup = await performBackup(s3Server.createConfig(sourcePath), client);
    expect(backup.success).toBe(true);

    const live = new Database(livePath);
    live.exec(
      'PRAGMA journal_mode=WAL; PRAGMA wal_autocheckpoint=0; ' +
        'CREATE TABLE jobs(id INTEGER PRIMARY KEY, value TEXT); ' +
        'PRAGMA wal_checkpoint(TRUNCATE)'
    );
    live.run('INSERT INTO jobs VALUES (?, ?)', [2, 'post-backup-live-data']);
    const staleWal = await readFile(`${livePath}-wal`);
    const staleShm = await readFile(`${livePath}-shm`);
    live.close();

    // Simulate sidecars retained after an unclean process exit.
    await writeFile(`${livePath}-wal`, staleWal);
    await writeFile(`${livePath}-shm`, staleShm);

    const restored = await restoreBackup(backup.key!, s3Server.createConfig(livePath), client);
    expect(restored.success).toBe(true);

    const restoredDb = new Database(livePath);
    const rows = restoredDb.query('SELECT id, value FROM jobs ORDER BY id').all();
    restoredDb.close();
    expect(rows).toEqual([{ id: 1, value: 'from-backup' }]);
    expect(await Bun.file(`${livePath}-wal`).exists()).toBe(false);
    expect(await Bun.file(`${livePath}-shm`).exists()).toBe(false);
  });

  test('concurrent backups use unique keys and publish metadata before each payload', async () => {
    const dir = await makeTempDir();
    const sourcePath = join(dir, 'concurrent-source.db');
    const source = new Database(sourcePath);
    source.exec('CREATE TABLE jobs(id INTEGER PRIMARY KEY, value TEXT)');
    source.run('INSERT INTO jobs VALUES (?, ?)', [1, 'durable']);
    source.close();
    const s3Server = makeS3Server();
    const client = s3Server.createClient();
    const cfg = s3Server.createConfig(sourcePath);

    const results = await Promise.all([performBackup(cfg, client), performBackup(cfg, client)]);
    expect(results.every(({ success }) => success)).toBe(true);
    expect(new Set(results.map(({ key }) => key)).size).toBe(2);
    const writes = s3Server.requests.filter((r) => r.method === 'PUT').map((r) => r.key);
    for (const { key } of results) {
      expect(writes.indexOf(`${key}.meta.json`)).toBeLessThan(writes.indexOf(key!));
      expect(s3Server.objects.has(`${key}.meta.json`)).toBe(true);
      expect(s3Server.objects.has(key!)).toBe(true);
    }
    expect((await readdir(dir)).some((name) => name.includes('backup-snapshot'))).toBe(false);
  });

  test('list failures are observable and retention does not mutate remote objects', async () => {
    const dir = await makeTempDir();
    const sourcePath = join(dir, 'list-source.db');
    const source = new Database(sourcePath);
    source.exec('CREATE TABLE jobs(id INTEGER PRIMARY KEY)');
    source.close();
    const s3Server = makeS3Server();
    const client = s3Server.createClient();
    const cfg = s3Server.createConfig(sourcePath);
    const backup = await performBackup(cfg, client);
    expect(backup.success).toBe(true);
    const before = new Map(
      [...s3Server.objects.entries()].map(([key, obj]) => [key, new Uint8Array(obj.data)])
    );
    s3Server.setInterceptor((ctx) =>
      ctx.listType ? accessDeniedResponse('simulated list outage') : null
    );

    await expect(listBackups(cfg, client)).rejects.toThrow('Failed to list backups');
    await cleanupOldBackups(cfg, client);
    const after = new Map(
      [...s3Server.objects.entries()].map(([key, obj]) => [key, new Uint8Array(obj.data)])
    );
    expect(after).toEqual(before);
  });

  test('a failed payload publication removes its already-published metadata', async () => {
    const dir = await makeTempDir();
    const sourcePath = join(dir, 'publication-source.db');
    const source = new Database(sourcePath);
    source.exec('CREATE TABLE jobs(id INTEGER PRIMARY KEY)');
    source.close();
    const s3Server = makeS3Server();
    const client = s3Server.createClient();
    s3Server.setInterceptor((ctx) =>
      ctx.method === 'PUT' && ctx.key.endsWith('.db')
        ? accessDeniedResponse('simulated payload failure')
        : null
    );

    const backup = await performBackup(s3Server.createConfig(sourcePath), client);
    expect(backup.success).toBe(false);
    expect(s3Server.objects.size).toBe(0);
    expect((await readdir(dir)).some((name) => name.includes('backup-snapshot'))).toBe(false);
  });

  test('metadata-less legacy SQLite restores but metadata-less gzip is rejected', async () => {
    const dir = await makeTempDir();
    const sourcePath = join(dir, 'legacy-source.db');
    const legacyTarget = join(dir, 'legacy-target.db');
    const gzipTarget = join(dir, 'gzip-target.db');
    const source = new Database(sourcePath);
    source.exec('CREATE TABLE jobs(id INTEGER PRIMARY KEY, value TEXT)');
    source.run('INSERT INTO jobs VALUES (?, ?)', [1, 'legacy']);
    source.close();
    const bytes = new Uint8Array(await Bun.file(sourcePath).arrayBuffer());
    const s3Server = makeS3Server();
    const client = s3Server.createClient();
    await client.file('backups/legacy.db').write(bytes);
    await client.file('backups/orphan-current.db').write(Bun.gzipSync(bytes));

    const legacy = await restoreBackup(
      'backups/legacy.db',
      s3Server.createConfig(legacyTarget),
      client
    );
    expect(legacy.success).toBe(true);
    const restored = new Database(legacyTarget);
    expect(restored.query('SELECT value FROM jobs WHERE id = 1').get()).toEqual({
      value: 'legacy',
    });
    restored.close();

    const rejected = await restoreBackup(
      'backups/orphan-current.db',
      s3Server.createConfig(gzipTarget),
      client
    );
    expect(rejected.success).toBe(false);
    expect(rejected.error).toContain('metadata is missing');
    expect(await Bun.file(gzipTarget).exists()).toBe(false);
    expect((await readdir(dir)).some((name) => name.includes('.restore-'))).toBe(false);
  });

  test('a failed pre-swap validation preserves the live database and sidecars byte-for-byte', async () => {
    const dir = await makeTempDir();
    const sourcePath = join(dir, 'failure-source.db');
    const livePath = join(dir, 'failure-live.db');
    const source = new Database(sourcePath);
    source.exec('CREATE TABLE jobs(id INTEGER PRIMARY KEY, value TEXT)');
    source.run('INSERT INTO jobs VALUES (?, ?)', [1, 'backup']);
    source.close();
    const s3Server = makeS3Server();
    const client = s3Server.createClient();
    const backup = await performBackup(s3Server.createConfig(sourcePath), client);
    expect(backup.success).toBe(true);

    const live = new Database(livePath);
    live.exec(
      'PRAGMA journal_mode=WAL; PRAGMA wal_autocheckpoint=0; ' +
        'CREATE TABLE jobs(id INTEGER PRIMARY KEY, value TEXT); ' +
        'PRAGMA wal_checkpoint(TRUNCATE)'
    );
    live.run('INSERT INTO jobs VALUES (?, ?)', [99, 'must-survive']);
    const staleWal = await readFile(`${livePath}-wal`);
    const staleShm = await readFile(`${livePath}-shm`);
    live.close();
    await writeFile(`${livePath}-wal`, staleWal);
    await writeFile(`${livePath}-shm`, staleShm);

    const before = {
      database: await readFile(livePath),
      wal: await readFile(`${livePath}-wal`),
      shm: await readFile(`${livePath}-shm`),
    };
    const metadataKey = `${backup.key}.meta.json`;
    const metadata = (await client.file(metadataKey).json()) as BackupMetadata;
    metadata.checksum = '0'.repeat(64);
    await client.file(metadataKey).write(JSON.stringify(metadata));

    const failed = await restoreBackup(backup.key!, s3Server.createConfig(livePath), client);
    expect(failed.success).toBe(false);
    expect(await readFile(livePath)).toEqual(before.database);
    expect(await readFile(`${livePath}-wal`)).toEqual(before.wal);
    expect(await readFile(`${livePath}-shm`)).toEqual(before.shm);
    expect(
      (await readdir(dir)).some(
        (name) => name.includes('.restore-') || name.includes('restore-quarantine')
      )
    ).toBe(false);
  });
});

function restoreEnv(name: string, value: string | undefined): void {
  if (value === undefined) {
    delete Bun.env[name];
  } else {
    Bun.env[name] = value;
  }
}
