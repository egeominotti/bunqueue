import { expect, test } from 'bun:test';
import { Database } from 'bun:sqlite';
import { existsSync, mkdtempSync, readFileSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { buildCommand } from '../src/cli/commandRouter';
import { executeBackupCommand } from '../src/cli/commands/backup';
import { parseCliFlags } from '../src/cli/commands/server';
import { CommandError } from '../src/cli/commands/types';
import { parseGlobalOptions } from '../src/cli/globalOptions';
import { startLocalS3Server } from './support/real-s3-server';

test('CLI: a trailing terminator preserves explicit server binding options', () => {
  const { commandArgs } = parseGlobalOptions(['start', '--host', '127.0.0.1', '--port', '0', '--']);
  expect(parseCliFlags(commandArgs.slice(1))).toMatchObject({ host: '127.0.0.1', tcpPort: 0 });
});

for (const message of ['--json', '--', '--force']) {
  test(`CLI: a leading terminator preserves the literal log message ${message}`, async () => {
    const { options, commandArgs } = parseGlobalOptions([
      '--',
      'job',
      'log',
      'leading-marker-job',
      message,
    ]);
    expect(options.json).toBe(false);
    expect(await buildCommand(commandArgs[0], commandArgs.slice(1))).toEqual({
      cmd: 'AddLog',
      id: 'leading-marker-job',
      message,
      level: 'info',
    });
  });
}

for (const force of ['--force', '--force=true', '-f', '-f=true']) {
  test(`CLI: a leading terminator cannot authorize restore through literal ${force}`, async () => {
    const dir = mkdtempSync(join(tmpdir(), 'bunqueue-cli-leading-s3-'));
    const seedPath = join(dir, 'seed.db');
    const seedDb = new Database(seedPath);
    seedDb.run('CREATE TABLE marker (id INTEGER PRIMARY KEY)');
    seedDb.close();
    const dbBytes = new Uint8Array(readFileSync(seedPath));
    rmSync(seedPath, { force: true });

    const s3 = startLocalS3Server('cli-leading-backups');
    s3.putObject('leading-marker-fixture', dbBytes);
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
      const { commandArgs } = parseGlobalOptions([
        '--',
        'backup',
        'restore',
        'leading-marker-fixture',
        force,
      ]);
      const result = await executeBackupCommand(commandArgs.slice(1)).catch((error) => {
        expect(error).toBeInstanceOf(CommandError);
        return { success: false };
      });
      expect(result.success).toBe(false);
      expect(s3.requests).toEqual([]);
      expect(existsSync(targetDbPath)).toBe(false);
    } finally {
      await s3.stop();
      for (const k of envKeys) {
        if (saved[k] === undefined) delete process.env[k];
        else process.env[k] = saved[k];
      }
      rmSync(dir, { recursive: true, force: true });
    }
  });
}
