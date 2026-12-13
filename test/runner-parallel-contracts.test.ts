import { describe, expect, test } from 'bun:test';
import { existsSync } from 'node:fs';
import { join } from 'node:path';
import {
  orderFilesByPriority,
  parseConcurrency,
  parsePositiveInt,
  runWorkerPool,
  safeEmbeddedEnv,
} from '../scripts/shared/runner-utils';
import {
  POSTGRES_CLUSTER_FILES,
  POSTGRES_SERIAL_FILES,
  parsePostgresParallel,
  planPostgresTestBatches,
  postgresTestCommand,
  selectPostgresTestBatches,
} from '../scripts/test-postgres';

const ROOT = join(import.meta.dir, '..');

describe('parallel test runner contracts', () => {
  test('parseConcurrency and parsePositiveInt clamp invalid, zero, negative, and oversized inputs', () => {
    expect(parseConcurrency(undefined, 4)).toBe(4);
    expect(parseConcurrency('', 4)).toBe(4);
    expect(parseConcurrency('0', 4)).toBe(4);
    expect(parseConcurrency('-3', 4)).toBe(4);
    expect(parseConcurrency('abc', 4)).toBe(4);
    expect(parseConcurrency('1', 4)).toBe(1);
    expect(parseConcurrency('6', 4)).toBe(6);
    expect(parseConcurrency('99', 4)).toBe(16);

    expect(parsePositiveInt(undefined, 180_000)).toBe(180_000);
    expect(parsePositiveInt('', 180_000)).toBe(180_000);
    expect(parsePositiveInt('abc', 180_000)).toBe(180_000);
    expect(parsePositiveInt('0', 180_000)).toBe(180_000);
    expect(parsePositiveInt('-10', 180_000)).toBe(180_000);
    expect(parsePositiveInt('45000', 180_000)).toBe(45_000);
  });

  test('runWorkerPool clamps non-positive or NaN concurrency and preserves item order', async () => {
    expect(
      await runWorkerPool(
        [1, 2, 3],
        0,
        () => false,
        async (n) => n * 10
      )
    ).toEqual([10, 20, 30]);
    expect(
      await runWorkerPool(
        [1, 2],
        Number.NaN,
        () => false,
        async (n) => n + 1
      )
    ).toEqual([2, 3]);
    expect(
      await runWorkerPool(
        [],
        4,
        () => false,
        async (n: number) => n
      )
    ).toEqual([]);
  });

  test('importing runner modules never mutates BUNQUEUE_EMBEDDED or installs signal listeners', async () => {
    const script = `
      const beforeEnv = Bun.env.BUNQUEUE_EMBEDDED;
      const beforeInt = process.listenerCount('SIGINT');
      const beforeTerm = process.listenerCount('SIGTERM');
      await import('./scripts/embedded/run-all-tests.ts');
      await import('./scripts/tcp/run-all-tests.ts');
      await import('./scripts/websocket/run-all-tests.ts');
      await import('./scripts/test-postgres.ts');
      console.log(JSON.stringify({
        beforeEnv: beforeEnv ?? null,
        afterEnv: Bun.env.BUNQUEUE_EMBEDDED ?? null,
        intDelta: process.listenerCount('SIGINT') - beforeInt,
        termDelta: process.listenerCount('SIGTERM') - beforeTerm,
      }));
    `;
    const env = { ...process.env };
    delete env.BUNQUEUE_EMBEDDED;
    const proc = Bun.spawn([process.execPath, '-e', script], {
      cwd: ROOT,
      env,
      stdout: 'pipe',
      stderr: 'pipe',
    });
    const [stdout, stderr, code] = await Promise.all([
      new Response(proc.stdout).text(),
      new Response(proc.stderr).text(),
      proc.exited,
    ]);
    expect(code, stderr).toBe(0);
    expect(JSON.parse(stdout.trim())).toEqual({
      beforeEnv: null,
      afterEnv: null,
      intDelta: 0,
      termDelta: 0,
    });
  });

  test('createSignalShutdown finishes async cleanup and preserves SIGTERM exit 143 even if finish(1) races', async () => {
    const script = `
      import { createSignalShutdown } from './scripts/shared/runner-utils';
      const shutdown = createSignalShutdown(async () => {
        await Bun.sleep(60);
        process.stdout.write('CLEANUP_DONE\\n');
      });
      shutdown.install();
      process.stdout.write('READY\\n');
      while (!shutdown.isStopping()) await Bun.sleep(10);
      await shutdown.finish(1);
    `;
    const proc = Bun.spawn([process.execPath, '-e', script], {
      cwd: ROOT,
      stdout: 'pipe',
      stderr: 'pipe',
    });
    const reader = proc.stdout.getReader();
    const decoder = new TextDecoder();
    let seen = '';
    while (!seen.includes('READY')) {
      const chunk = await reader.read();
      if (chunk.done) break;
      seen += decoder.decode(chunk.value, { stream: true });
    }
    proc.kill('SIGTERM');
    while (true) {
      const chunk = await reader.read();
      if (chunk.done) break;
      seen += decoder.decode(chunk.value, { stream: true });
    }
    const [stderr, code] = await Promise.all([new Response(proc.stderr).text(), proc.exited]);
    expect(seen, stderr).toContain('CLEANUP_DONE');
    expect(code, stderr).toBe(143);
  });

  test('bounded-command rejects empty --until budget with exit 125 instead of timeout 124', async () => {
    const proc = Bun.spawn(
      [process.execPath, 'scripts/agents/bounded-command.ts', '--until', '', 'true'],
      { cwd: ROOT, stdout: 'pipe', stderr: 'pipe' }
    );
    expect(await proc.exited).toBe(125);
  });

  test('safeEmbeddedEnv strips shared SQLite path overrides and forces embedded mode', () => {
    const env = safeEmbeddedEnv({
      PATH: '/usr/bin',
      BUNQUEUE_DATA_PATH: '/tmp/shared.db',
      BQ_DATA_PATH: '/tmp/shared2.db',
      DATA_PATH: '/tmp/shared3.db',
      SQLITE_PATH: '/tmp/shared4.db',
      BUNQUEUE_EMBEDDED: '0',
    });
    expect(env.PATH).toBe('/usr/bin');
    expect(env.BUNQUEUE_EMBEDDED).toBe('1');
    expect(env.BUNQUEUE_DATA_PATH).toBeUndefined();
    expect(env.BQ_DATA_PATH).toBeUndefined();
    expect(env.DATA_PATH).toBeUndefined();
    expect(env.SQLITE_PATH).toBeUndefined();
  });

  test('PostgreSQL parallel planner keeps every discovered file exactly once with safe bounds', () => {
    const serial = new Set<string>(POSTGRES_SERIAL_FILES);
    const cluster = new Set<string>(POSTGRES_CLUSTER_FILES);
    for (const file of [...serial, ...cluster]) {
      expect(existsSync(join(ROOT, file)), `missing ${file}`).toBe(true);
    }
    for (const file of serial) {
      expect(cluster.has(file), `overlap ${file}`).toBe(false);
    }

    const allFiles = postgresTestCommand('postgres://configured', []).slice(2);
    const batches = planPostgresTestBatches(allFiles, 3);
    expect(batches.map((b) => b.label)).toEqual(['parallel', 'cluster', 'serial']);
    expect(batches.find((b) => b.label === 'parallel')?.parallel).toBe(3);
    expect(batches.find((b) => b.label === 'cluster')?.parallel).toBe(2);
    expect(batches.find((b) => b.label === 'serial')?.parallel).toBe(1);

    const planned = batches.flatMap((b) => b.files).sort((a, b) => a.localeCompare(b));
    expect(planned).toEqual(allFiles);
    const clusterBatch = batches.find((b) => b.label === 'cluster')?.files ?? [];
    for (const fcFile of allFiles.filter((file) => file.startsWith('test/postgres-fast-check-'))) {
      expect(clusterBatch).toContain(fcFile);
    }

    const sequential = planPostgresTestBatches(allFiles, 1);
    expect(sequential).toEqual([{ label: 'serial', parallel: 1, files: allFiles }]);
    expect(parsePostgresParallel(undefined)).toBe(3);
    expect(parsePostgresParallel('1')).toBe(1);
    expect(parsePostgresParallel('99')).toBe(4);

    // Sharded CI selectors partition every discovered file exactly once with zero overlap.
    const parallelOnly = selectPostgresTestBatches(batches, 'parallel');
    const clusterOnly = selectPostgresTestBatches(batches, 'cluster');
    const serialOnly = selectPostgresTestBatches(batches, 'serial');
    const clusterSerial = selectPostgresTestBatches(batches, 'cluster-serial');
    expect(parallelOnly.map((b) => b.label)).toEqual(['parallel']);
    expect(clusterOnly.map((b) => b.label)).toEqual(['cluster']);
    expect(serialOnly.map((b) => b.label)).toEqual(['serial']);
    expect(clusterSerial.map((b) => b.label)).toEqual(['cluster', 'serial']);
    expect(
      [...parallelOnly, ...clusterOnly, ...serialOnly]
        .flatMap((b) => b.files)
        .sort((a, b) => a.localeCompare(b))
    ).toEqual(allFiles);
    expect(
      [...parallelOnly, ...clusterSerial].flatMap((b) => b.files).sort((a, b) => a.localeCompare(b))
    ).toEqual(allFiles);
    expect(selectPostgresTestBatches(batches, undefined)).toEqual(batches);
    expect(selectPostgresTestBatches(batches, 'all')).toEqual(batches);
    expect(() => selectPostgresTestBatches(batches, '')).toThrow('Unknown PostgreSQL test batch');
    expect(() => selectPostgresTestBatches(batches, 'unknown')).toThrow(
      'Unknown PostgreSQL test batch'
    );
    expect(orderFilesByPriority(['c.ts', 'a.ts', 'b.ts', 'd.ts'], ['d.ts', 'b.ts'])).toEqual([
      'd.ts',
      'b.ts',
      'a.ts',
      'c.ts',
    ]);
  });
});
