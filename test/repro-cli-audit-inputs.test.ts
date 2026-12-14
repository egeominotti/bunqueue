import { expect, test } from 'bun:test';
import { Database } from 'bun:sqlite';
import { existsSync, mkdtempSync, readFileSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { buildCommand } from '../src/cli/commandRouter';
import { parseGlobalOptions } from '../src/cli/globalOptions';
import { executeBackupCommand } from '../src/cli/commands/backup';
import { QueueManager } from '../src/application/queueManager';
import { createTcpServer } from '../src/infrastructure/server/tcp';
import { runCliRaw } from './cli-invariants/runtimeHarness';
import { startLocalS3Server } from './support/real-s3-server';

async function withRealS3BackupEnv<T>(
  keys: readonly string[],
  run: (ctx: { s3: ReturnType<typeof startLocalS3Server>; targetDbPath: string }) => Promise<T>
): Promise<T> {
  const dir = mkdtempSync(join(tmpdir(), 'bunqueue-cli-audit-s3-'));
  const seedPath = join(dir, 'seed.db');
  const seedDb = new Database(seedPath);
  seedDb.run('CREATE TABLE audit_marker (id INTEGER PRIMARY KEY)');
  seedDb.run('INSERT INTO audit_marker VALUES (1)');
  seedDb.close();
  const dbBytes = new Uint8Array(readFileSync(seedPath));
  rmSync(seedPath, { force: true });

  const s3 = startLocalS3Server('cli-audit-backups');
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

test('CLI: explicit false cannot enable deletion or reverse scheduling order', async () => {
  let command: Record<string, unknown> | null;
  try {
    command = await buildCommand('push', [
      'audit-booleans',
      '{}',
      '--remove-on-complete=false',
      '--remove-on-fail=false',
      '--lifo=false',
    ]);
  } catch {
    // Rejecting unsupported boolean syntax is also safe.
    return;
  }
  if (command === null) throw new Error('Expected a push command for explicit false options');
  expect(command.removeOnComplete).not.toBe(true);
  expect(command.removeOnFail).not.toBe(true);
  expect(command.lifo).not.toBe(true);
});

test('CLI: force=false must preserve the restore confirmation requirement', async () => {
  await withRealS3BackupEnv(['audit-fixture'], async ({ s3, targetDbPath }) => {
    const result = await executeBackupCommand(['restore', 'audit-fixture', '--force=false']);
    expect(result.success).toBe(false);
    expect(s3.requests).toEqual([]);
    expect(existsSync(targetDbPath)).toBe(false);
  });
});

for (const state of ['prioritized', 'paused', 'waiting-children']) {
  test(`CLI: queue jobs can filter the supported ${state} state`, async () => {
    expect(await buildCommand('queue', ['jobs', 'audit-state', '--state', state])).toMatchObject({
      cmd: 'GetJobs',
      state,
    });
  });
}

test('CLI: the complete parser preserves an option-looking log message after --', async () => {
  const { commandArgs } = parseGlobalOptions(['job', 'log', 'audit-job', '--', '--json']);
  expect(await buildCommand(commandArgs[0], commandArgs.slice(1))).toMatchObject({
    message: '--json',
  });
});

for (const [flag, field] of [
  ['lifo', 'lifo'],
  ['remove-on-complete', 'removeOnComplete'],
  ['remove-on-fail', 'removeOnFail'],
]) {
  test(`CLI: ${flag} accepts explicit booleans and preserves bare switches`, async () => {
    expect(await buildCommand('push', ['q', '{}', `--${flag}=false`])).not.toHaveProperty(
      field,
      true
    );
    for (const spelling of [`--${flag}`, `--${flag}=true`]) {
      expect(await buildCommand('push', ['q', '{}', spelling])).toHaveProperty(field, true);
    }
    for (const value of ['', 'FALSE', '0', 'yes']) {
      await expect(buildCommand('push', ['q', '{}', `--${flag}=${value}`])).rejects.toThrow(
        /boolean/i
      );
    }
    await expect(buildCommand('push', ['q', '{}', `--${flag}`, 'false'])).rejects.toThrow(
      /=true|=false/
    );
    // A required JSON primitive remains data, even immediately after a bare switch.
    expect(await buildCommand('push', ['q', `--${flag}`, 'false'])).toMatchObject({
      data: false,
      [field]: true,
    });
  });
}

test('CLI: boolean options remain opaque when protected as positional data', async () => {
  expect(await buildCommand('push', ['--', '--lifo=false', 'false'])).toEqual({
    cmd: 'PUSH',
    queue: '--lifo=false',
    name: 'default',
    data: false,
  });
});

test('CLI: restore only crosses the destructive boundary for an enabled force flag', async () => {
  await withRealS3BackupEnv(['fixture'], async ({ s3, targetDbPath }) => {
    const restoredGets = () =>
      s3.requests.filter((r) => r.method === 'GET' && r.key === 'fixture').map((r) => r.key);

    for (const flag of ['--force=false', '-f=false']) {
      expect((await executeBackupCommand(['restore', 'fixture', flag])).success).toBe(false);
      expect(restoredGets()).toEqual([]);
    }
    for (const value of ['', 'FALSE', '0', 'yes']) {
      await expect(
        executeBackupCommand(['restore', 'fixture', `--force=${value}`])
      ).rejects.toThrow(/boolean/i);
      expect(restoredGets()).toEqual([]);
    }
    await expect(executeBackupCommand(['restore', 'fixture', '--force', 'false'])).rejects.toThrow(
      /=true|=false/
    );
    expect(restoredGets()).toEqual([]);
    for (const args of [
      ['--force', 'false'],
      ['-f', 'false'],
      ['fixture', '-ffalse'],
    ]) {
      await expect(executeBackupCommand(['restore', ...args])).rejects.toThrow(/=true|=false/);
      expect(restoredGets()).toEqual([]);
    }
    expect(existsSync(targetDbPath)).toBe(false);

    for (const flag of ['--force', '-f', '--force=true', '-f=true']) {
      expect((await executeBackupCommand(['restore', 'fixture', flag])).success).toBe(true);
    }
    expect(restoredGets()).toEqual(['fixture', 'fixture', 'fixture', 'fixture']);
    expect(existsSync(targetDbPath)).toBe(true);
  });
});

test('CLI: all eight listing states select the expected real broker jobs', async () => {
  const manager = new QueueManager();
  const tcp = createTcpServer(manager, { hostname: '127.0.0.1', port: 0 });
  try {
    const queue = 'audit-all-list-states';
    const completed = await manager.push(queue, { data: {} });
    await manager.pull(queue);
    await manager.ack(completed.id);
    const failed = await manager.push(queue, { data: {}, maxAttempts: 1 });
    await manager.pull(queue);
    await manager.fail(failed.id, 'fixture');
    const active = await manager.push(queue, { data: {} });
    await manager.pull(queue);
    const waiting = await manager.push(queue, { data: {} });
    const delayed = await manager.push(queue, { data: {}, delay: 60_000 });
    const prioritized = await manager.push(queue, { data: {}, priority: 3 });
    const child = await manager.push(queue, { data: {}, dependsOn: [waiting.id] });
    for (const [state, expected] of [
      ['waiting', waiting],
      ['active', active],
      ['completed', completed],
      ['failed', failed],
      ['delayed', delayed],
      ['prioritized', prioritized],
      ['waiting-children', child],
    ] as const) {
      const result = await runCliRaw([
        '--host',
        '127.0.0.1',
        '--port',
        String(tcp.server.port),
        '--json',
        'queue',
        'jobs',
        queue,
        '--state',
        state,
      ]);
      expect(result.exitCode).toBe(0);
      expect(JSON.parse(result.stdout).jobs.map((job: { id: string }) => job.id)).toEqual([
        String(expected.id),
      ]);
    }
    manager.pause(queue);
    const paused = await runCliRaw([
      '--host',
      '127.0.0.1',
      '--port',
      String(tcp.server.port),
      '--json',
      'queue',
      'jobs',
      queue,
      '--state',
      'paused',
    ]);
    expect(paused.exitCode).toBe(0);
    expect(
      JSON.parse(paused.stdout)
        .jobs.map((job: { id: string }) => job.id)
        .sort()
    ).toEqual([String(waiting.id), String(prioritized.id)].sort());
  } finally {
    tcp.stop();
    manager.shutdown();
  }
}, 15_000);

test('CLI: listing state expansion does not broaden clean acceptance', async () => {
  for (const state of ['prioritized', 'paused', 'waiting-children']) {
    await expect(
      buildCommand('queue', ['clean', 'q', '--grace', '0', '--state', state])
    ).rejects.toThrow(/Invalid state/);
  }
});

test('CLI: direct positional builders skip only the protective terminator', async () => {
  for (const [argv, expected] of [
    [['queue', 'pause', '--', '--json'], { cmd: 'Pause', queue: '--json' }],
    [['queue', 'resume', '--', '--'], { cmd: 'Resume', queue: '--' }],
    [['queue', 'count', '--', '--json'], { cmd: 'Count', queue: '--json' }],
    [['cron', 'delete', '--', '--json'], { cmd: 'CronDelete', name: '--json' }],
    [['worker', 'unregister', '--', '--json'], { cmd: 'UnregisterWorker', workerId: '--json' }],
    [['webhook', 'remove', '--', '--json'], { cmd: 'RemoveWebhook', webhookId: '--json' }],
    [['dlq', 'purge', '--', '--json'], { cmd: 'PurgeDlq', queue: '--json' }],
    [['rate-limit', 'set', '--', '--json', '2'], { cmd: 'RateLimit', queue: '--json', limit: 2 }],
    [
      ['concurrency', 'set', '--', '--json', '2'],
      { cmd: 'SetConcurrency', queue: '--json', limit: 2 },
    ],
  ] as const) {
    const { commandArgs } = parseGlobalOptions([...argv]);
    expect(await buildCommand(commandArgs[0], commandArgs.slice(1))).toEqual(expected);
  }
});

test('CLI: protected option-looking log text is actually stored verbatim', async () => {
  const manager = new QueueManager();
  const tcp = createTcpServer(manager, { hostname: '127.0.0.1', port: 0 });
  try {
    const job = await manager.push('audit-protected-log', { data: {} });
    const result = await runCliRaw([
      '--host',
      '127.0.0.1',
      '--port',
      String(tcp.server.port),
      '--json',
      'job',
      'log',
      String(job.id),
      '--',
      '--json',
    ]);
    expect(result.exitCode).toBe(0);
    expect(manager.getLogs(job.id).map((entry) => entry.message)).toEqual(['--json']);
  } finally {
    tcp.stop();
    manager.shutdown();
  }
});
