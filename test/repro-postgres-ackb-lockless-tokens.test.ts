/**
 * PostgreSQL HA regression: lockless (`useLocks: false`) staggered solo ACKB flushes.
 *
 * Ensures `AckBatcher` omits `tokens` on `ACKB` when no delivery carries a lock token so
 * `PostgresQueueManager` resolves its internal active lease token instead of rejecting `""`.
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
const tempDirs: string[] = [];
const pgNamespaces: string[] = [];

async function waitUntil(
  check: () => Promise<boolean> | boolean,
  label: string,
  timeoutMs = 10_000
): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    if (await check()) return;
    await Bun.sleep(20);
  }
  throw new Error(`Timed out waiting for: ${label}`);
}

afterAll(async () => {
  while (tempDirs.length > 0) {
    rmSync(tempDirs.pop()!, { recursive: true, force: true });
  }
  if (!postgresUrl) return;
  for (const ns of pgNamespaces) {
    await cleanupPostgresNamespace(postgresUrl, ns);
  }
});

describe.skipIf(!postgresUrl)('PostgreSQL HA lockless staggered ACKB regression', () => {
  test('SandboxedWorker useLocks: false concurrency: 2 completes staggered solo ACKB flushes on PG', async () => {
    const ns = `test-pg-ackb-lockless-${Date.now()}-${crypto.randomUUID()}`;
    pgNamespaces.push(ns);
    const broker = new PostgresQueueManager({
      postgres: {
        url: postgresUrl!,
        namespace: ns,
        brokerId: 'pg-ackb-lockless-broker',
        poolSize: 4,
        leaseDurationMs: 30_000,
        pollIntervalMs: 100,
      },
    });
    await broker.waitUntilReady();
    const srv = createTcpServer(broker, { hostname: '127.0.0.1', port: 0 });
    const conn = { host: '127.0.0.1', port: srv.server.port, poolSize: 2 };
    const dir = mkdtempSync(join(tmpdir(), 'bq-pg-ackb-lockless-'));
    tempDirs.push(dir);
    const procPath = join(dir, 'proc.ts');
    writeFileSync(
      procPath,
      `export default async (job: any) => {
        if (job.data.delayMs) await Bun.sleep(job.data.delayMs);
        return { n: job.data.n };
      };`,
      'utf8'
    );
    const queue = new Queue<{ n: number; delayMs?: number }>('pg-ackb-lockless', {
      embedded: false,
      connection: conn,
      autoBatch: { enabled: false },
    });
    const sw = new SandboxedWorker(queue.name, {
      processor: procPath,
      connection: conn,
      concurrency: 2,
      useLocks: false,
      lockRenewTime: 50,
      removeOnComplete: true,
    });
    const completed: string[] = [];
    const errors: Error[] = [];
    sw.on('completed', (j) => completed.push(j.id));
    sw.on('error', (err) => errors.push(err));
    try {
      await sw.start();
      const [j1, j2] = await Promise.all([
        queue.add('fast', { n: 1, delayMs: 10 }),
        queue.add('slow', { n: 2, delayMs: 120 }),
      ]);
      await waitUntil(
        () => completed.includes(j1.id) && completed.includes(j2.id),
        'pg staggered lockless ACKB'
      );
      expect(errors).toEqual([]);
      expect(await queue.getJob(j1.id)).toBeNull();
      expect(await queue.getJob(j2.id)).toBeNull();
    } finally {
      await sw.stop(true);
      await queue.disconnect();
      srv.stop();
      await broker.shutdownPostgres();
    }
  }, 30_000);
});
