import { expect, test } from 'bun:test';
import { Database } from 'bun:sqlite';
import { existsSync, mkdtempSync, readFileSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { buildCommand } from '../src/cli/commandRouter';
import { executeBackupCommand } from '../src/cli/commands/backup';
import { parseGlobalOptions } from '../src/cli/globalOptions';
import { runCliRaw } from './cli-invariants/runtimeHarness';
import { startLocalS3Server } from './support/real-s3-server';

async function withRealS3BackupEnv<T>(
  keys: readonly string[],
  run: (ctx: { s3: ReturnType<typeof startLocalS3Server>; targetDbPath: string }) => Promise<T>
): Promise<T> {
  const dir = mkdtempSync(join(tmpdir(), 'bunqueue-cli-review-s3-'));
  const seedPath = join(dir, 'seed.db');
  const seedDb = new Database(seedPath);
  seedDb.run('CREATE TABLE review_marker (id INTEGER PRIMARY KEY)');
  seedDb.close();
  const dbBytes = new Uint8Array(readFileSync(seedPath));
  rmSync(seedPath, { force: true });

  const s3 = startLocalS3Server('cli-review-backups');
  for (const key of keys) s3.putObject(key, dbBytes);

  const targetDbPath = join(dir, 'target.db');
  const envKeys = [
    'BUNQUEUE_DATA_PATH',
    'BUNQUEUE_STORAGE_DRIVER',
    'S3_ENDPOINT',
    'S3_BUCKET',
    'S3_ACCESS_KEY_ID',
    'S3_SECRET_ACCESS_KEY',
    'S3_REGION',
  ] as const;
  const saved = Object.fromEntries(envKeys.map((k) => [k, process.env[k]]));
  process.env.BUNQUEUE_DATA_PATH = targetDbPath;
  process.env.BUNQUEUE_STORAGE_DRIVER = 'sqlite';
  process.env.S3_ENDPOINT = s3.endpoint;
  process.env.S3_BUCKET = s3.bucket;
  process.env.S3_ACCESS_KEY_ID = 'test-access-key';
  process.env.S3_SECRET_ACCESS_KEY = 'test-secret-key';
  process.env.S3_REGION = 'us-east-1';

  try {
    return await run({ s3, targetDbPath });
  } finally {
    await s3.stop();
    for (const k of envKeys) {
      if (saved[k] === undefined) delete process.env[k];
      else process.env[k] = saved[k];
    }
    rmSync(dir, { recursive: true, force: true });
  }
}

for (const [family, subcommand, target, expected] of [
  ['job', 'get', '--json', { cmd: 'GetJob', id: '--json' }],
  ['queue', 'pause', 'audit-q', { cmd: 'Pause', queue: 'audit-q' }],
  ['cron', 'delete', 'audit-cron', { cmd: 'CronDelete', name: 'audit-cron' }],
  ['worker', 'unregister', 'audit-worker', { cmd: 'UnregisterWorker', workerId: 'audit-worker' }],
  ['webhook', 'remove', 'audit-hook', { cmd: 'RemoveWebhook', webhookId: 'audit-hook' }],
  ['dlq', 'purge', 'audit-q', { cmd: 'PurgeDlq', queue: 'audit-q' }],
  ['rate-limit', 'clear', 'audit-q', { cmd: 'RateLimitClear', queue: 'audit-q' }],
  ['concurrency', 'clear', 'audit-q', { cmd: 'ClearConcurrency', queue: 'audit-q' }],
] as const) {
  test(`CLI: a marker before the ${family} subcommand preserves protected positionals`, async () => {
    const parsed = parseGlobalOptions([family, '--', subcommand, target]);
    expect(await buildCommand(parsed.commandArgs[0], parsed.commandArgs.slice(1))).toMatchObject(
      expected
    );
  });
}

test('CLI: unsupported embedded short force flags cannot authorize restore', async () => {
  await withRealS3BackupEnv(['audit-fixture'], async ({ s3, targetDbPath }) => {
    for (const flag of ['-xf=false', '-xfalse', '-xftrue']) {
      let result;
      try {
        result = await executeBackupCommand(['restore', 'audit-fixture', flag]);
      } catch {
        continue;
      }
      expect(result.success).toBe(false);
    }
    expect(s3.requests).toEqual([]);
    expect(existsSync(targetDbPath)).toBe(false);
  });
});

for (const healthy of [true, false]) {
  test(`CLI: healthcheck JSON is safe with unused credential-bearing TCP env (${healthy})`, async () => {
    const server = Bun.serve({
      hostname: '127.0.0.1',
      port: 0,
      fetch: () => Response.json({ status: healthy ? 'healthy' : 'unhealthy' }),
    });
    try {
      const result = await runCliRaw(['healthcheck', server.url.href, '--json'], 5000, {
        TCP_PORT: 'http://audit-user:audit-secret@invalid.example/private',
      });
      expect(result.exitCode).toBe(healthy ? 0 : 1);
      const document = healthy ? result.stdout : result.stderr;
      expect(result.stdout + result.stderr).not.toContain('audit-secret');
      expect(() => JSON.parse(document)).not.toThrow();
      expect(JSON.parse(document).ok).toBe(healthy);
      expect(healthy ? result.stderr : result.stdout).toBe('');
    } finally {
      await server.stop(true);
    }
  });
}

test('CLI: family-level markers protect parsed log text and literal terminators', async () => {
  for (const message of ['--json', '--']) {
    const parsed = parseGlobalOptions(['job', '--', 'log', 'audit-job', message]);
    expect(await buildCommand(parsed.commandArgs[0], parsed.commandArgs.slice(1))).toEqual({
      cmd: 'AddLog',
      id: 'audit-job',
      message,
      level: 'info',
    });
  }
});

test('CLI: backup family markers preserve protected force and config tokens', async () => {
  await withRealS3BackupEnv(['--force', '--config'], async ({ s3, targetDbPath }) => {
    expect((await executeBackupCommand(['--', 'status'])).success).toBe(true);
    const result = await executeBackupCommand(['--', 'restore', '--force']);
    expect(result.success).toBe(false);
    const configKey = await executeBackupCommand(['--', 'restore', '--config']);
    expect(configKey.success).toBe(false);
    expect(s3.requests).toEqual([]);
    expect(existsSync(targetDbPath)).toBe(false);
  });
});

test('CLI: healthcheck ignores invalid unused TCP flags and their diagnostics', async () => {
  const server = Bun.serve({
    hostname: '127.0.0.1',
    port: 0,
    fetch: () => Response.json({ status: 'healthy' }),
  });
  try {
    const result = await runCliRaw([
      'healthcheck',
      server.url.href,
      '--json',
      '--tls-ca=',
      '--token',
      '--port=http://audit-user:audit-secret@invalid.example/private',
    ]);
    expect(result.exitCode).toBe(0);
    expect(JSON.parse(result.stdout)).toEqual({ ok: true, status: 'healthy' });
    expect(result.stderr).toBe('');
    expect(result.stdout + result.stderr).not.toContain('audit-secret');
  } finally {
    await server.stop(true);
  }
});
