/**
 * PostgreSQL HA regression for SandboxedWorker Production-Grade Phase 1:
 * - TCP SandboxedWorker against real PostgreSQL-backed broker
 * - lockDuration + lockRenewTime lease renewal (locksRenewed)
 * - Ordered progress, empty-string log, and stream drained before ACK
 * - removeOnComplete: true and removeOnFail: true retention
 * - Per-job timeout enforcement + respawn without consuming maxRestarts
 * - Non-cloneable processor result fails unrecoverably (0 retries)
 */

import { afterAll, describe, expect, test } from 'bun:test';
import { mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { PostgresQueueManager } from '../src/application/postgresQueueManager';
import { Queue, SandboxedWorker } from '../src/client';
import { createTcpServer } from '../src/infrastructure/server/tcp';
import { cleanupPostgresNamespace } from './support/postgres-event-race';

const postgresUrl = Bun.env.BUNQUEUE_TEST_POSTGRES_URL;
const namespaces: string[] = [];
const tempDirs: string[] = [];

function nextNamespace(label: string): string {
  const ns = `test-pg-sw-p1-${label}-${Date.now()}-${crypto.randomUUID()}`;
  namespaces.push(ns);
  return ns;
}

async function waitUntil(
  check: () => Promise<boolean> | boolean,
  label: string,
  timeoutMs = 15_000
): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    if (await check()) return;
    await Bun.sleep(25);
  }
  throw new Error(`Timed out waiting for: ${label}`);
}

afterAll(async () => {
  while (tempDirs.length > 0) {
    rmSync(tempDirs.pop()!, { recursive: true, force: true });
  }
  if (!postgresUrl) return;
  for (const ns of namespaces) {
    await cleanupPostgresNamespace(postgresUrl, ns);
  }
});

describe.skipIf(!postgresUrl)('PostgreSQL HA SandboxedWorker Phase 1', () => {
  test('lease renewal, ordered IPC before ACK, per-job timeout budget, retention, and uncloneable result', async () => {
    const ns = nextNamespace('reliability');
    const broker = new PostgresQueueManager({
      postgres: {
        url: postgresUrl!,
        namespace: ns,
        brokerId: 'pg-sw-p1-broker',
        poolSize: 4,
        leaseDurationMs: 30_000,
        pollIntervalMs: 100,
      },
    });
    await broker.waitUntilReady();
    const srv = createTcpServer(broker, { hostname: '127.0.0.1', port: 0 });
    const conn = { host: '127.0.0.1', port: srv.server.port, poolSize: 2 };

    const dir = mkdtempSync(join(tmpdir(), 'bq-pg-sw-p1-'));
    tempDirs.push(dir);
    const countFile = join(dir, 'unclone-runs.txt');
    const procPath = join(dir, 'proc.ts');
    writeFileSync(
      procPath,
      `import { appendFileSync } from 'node:fs';
      export default async (job: any) => {
        if (job.data.mode === 'ipc') {
          job.progress(40);
          job.log('');
          job.log('pg-log');
          job.stream({ chunk: 1 }, { event: 'delta' });
          await Bun.sleep(220);
          job.progress(100);
          return { ok: true };
        }
        if (job.data.mode === 'hang') {
          await new Promise(() => {});
        }
        if (job.data.mode === 'unclone') {
          appendFileSync(${JSON.stringify(countFile)}, '1');
          return () => 'fn';
        }
        return { n: job.data.n };
      };`,
      'utf8'
    );

    const queue = new Queue<{ mode: string; n?: number }>('pg-sw-p1', {
      embedded: false,
      connection: conn,
      autoBatch: { enabled: false },
    });
    const worker = new SandboxedWorker(queue.name, {
      processor: procPath,
      connection: conn,
      concurrency: 1,
      timeout: 500,
      maxRestarts: 1,
      lockDuration: 6_000,
      lockRenewTime: 60,
    });
    const errors: Array<Error & { context?: string }> = [];
    let renewed = 0;
    worker.on('error', (err) => errors.push(err as Error & { context?: string }));
    worker.on('locksRenewed', (ev) => {
      renewed += ev.count;
    });

    try {
      await worker.start();

      // 1. Ordered progress, empty-string log, stream before ACK + lease renewal
      const jIpc = await queue.add('ipc', { mode: 'ipc' });
      await waitUntil(async () => (await queue.getJobState(jIpc.id)) === 'completed', 'pg ipc job');
      expect(renewed).toBeGreaterThanOrEqual(1);
      const logs = await queue.getJobLogs(jIpc.id);
      expect(logs.logs).toEqual(['[info] ', '[info] pg-log']);
      const stream = await queue.getJobStream(jIpc.id);
      expect(stream.chunks.length).toBe(1);
      expect((await queue.getJob(jIpc.id))?.progress).toBe(100);

      // 2. Worker timeout x2 exceeds maxRestarts: 1 without crashing or exhausting pool
      for (let i = 0; i < 2; i++) {
        const jHang = await queue.add('hang', { mode: 'hang' }, { attempts: 1 });
        await waitUntil(
          async () => (await queue.getJobState(jHang.id)) === 'failed',
          `pg timeout ${i}`
        );
      }
      expect(errors.filter((e) => e.context === 'crash')).toEqual([]);
      expect(worker.isRunning()).toBe(true);
      await waitUntil(() => worker.getStats().restarts === 2, 'pg timeout restarts == 2');

      // 3. Non-cloneable return value fails once (unrecoverable)
      const jUnclone = await queue.add(
        'unclone',
        { mode: 'unclone' },
        { attempts: 3, backoff: 10 }
      );
      await waitUntil(
        async () => (await queue.getJobState(jUnclone.id)) === 'failed',
        'pg unclone'
      );
      expect(await Bun.file(countFile).text()).toBe('1');

      // 4. Worker-level removeOnComplete: true + useLocks: false concurrency: 2 heartbeat safety on PG
      await worker.stop();
      const retainWorker = new SandboxedWorker(queue.name, {
        processor: procPath,
        connection: conn,
        concurrency: 2,
        useLocks: false,
        lockRenewTime: 50,
        removeOnComplete: true,
      });
      const doneIds: string[] = [];
      const lostOnLockless: string[] = [];
      retainWorker.on('completed', (j) => doneIds.push(j.id));
      retainWorker.on('lockRenewalFailed', (ids) => lostOnLockless.push(...ids));
      try {
        await retainWorker.start();
        const [jRem1, jRem2] = await Promise.all([
          queue.add('ok1', { mode: 'ipc', n: 7 }),
          queue.add('ok2', { mode: 'ipc', n: 8 }),
        ]);
        await waitUntil(
          () => doneIds.includes(jRem1.id) && doneIds.includes(jRem2.id),
          'pg lockless concurrency:2 + removeOnComplete'
        );
        expect(lostOnLockless).toEqual([]);
        expect(await queue.getJob(jRem1.id)).toBeNull();
        expect(await queue.getJob(jRem2.id)).toBeNull();
      } finally {
        await retainWorker.stop(true);
      }
    } finally {
      await worker.stop(true);
      await queue.disconnect();
      srv.stop();
      await broker.shutdownPostgres();
    }
  }, 60_000);
});
