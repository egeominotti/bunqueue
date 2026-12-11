/**
 * PostgreSQL HA regression suite for SandboxedWorker Production-Grade Phase 3:
 * Verifies `isolation: 'process'` (distinct OS PID, PULLB + ACKB batch drain,
 * SIGKILL crash + retry recovery, synchronous infinite-loop SIGKILL timeout,
 * job.stream() receipt, and RegisterWorker visibility) against real PostgreSQL HA.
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

describe.skipIf(!postgresUrl)('PostgreSQL HA SandboxedWorker Phase 3', () => {
  test('isolation="process" runs PULLB/ACKB, SIGKILL crash recovery, infinite-loop timeout, and streaming on PG', async () => {
    const dir = mkdtempSync(join(tmpdir(), 'bq-pg-sw-p3-'));
    tempDirs.push(dir);
    const countFile = join(dir, 'crash-once.txt');
    const procPath = join(dir, 'proc.ts');
    writeFileSync(
      procPath,
      `import { appendFileSync, existsSync, readFileSync } from 'node:fs';
      export default async (job: any) => {
        if (job.data.kind === 'crash-once') {
          appendFileSync(${JSON.stringify(countFile)}, '1\\n');
          const n = existsSync(${JSON.stringify(countFile)})
            ? readFileSync(${JSON.stringify(countFile)}, 'utf8').trim().split('\\n').length
            : 0;
          if (n === 1) {
            process.kill(process.pid, 'SIGKILL');
            return 'unreachable';
          }
          return { recoveredPid: process.pid, attempts: n };
        }
        if (job.data.kind === 'spin') {
          while (true) {}
        }
        const receipt = await job.stream({ n: job.data.n }, { event: 'pg-proc' });
        return { n: job.data.n, pid: process.pid, seq: receipt.seq };
      };`,
      'utf8'
    );

    const ns = `test-pg-sw-p3-${Date.now()}-${crypto.randomUUID()}`;
    namespaces.push(ns);
    const broker = new PostgresQueueManager({
      postgres: {
        url: postgresUrl!,
        namespace: ns,
        brokerId: 'pg-sw-p3-broker',
        poolSize: 4,
        pollIntervalMs: 100,
      },
    });
    await broker.waitUntilReady();
    const srv = createTcpServer(broker, { hostname: '127.0.0.1', port: 0 });
    const conn = { host: '127.0.0.1', port: srv.server.port, poolSize: 4 };
    const queue = new Queue<{ kind?: string; n?: number }>('pg-sw-p3-q', {
      embedded: false,
      connection: conn,
      autoBatch: { enabled: false },
    });
    const worker = new SandboxedWorker(queue.name, {
      name: 'pg-proc-sandbox',
      isolation: 'process',
      processor: procPath,
      connection: conn,
      concurrency: 2,
      timeout: 500,
      lockDuration: 6_000,
      lockRenewTime: 250,
      killGraceMs: 100,
    });

    const results = new Map<string, Record<string, unknown>>();
    const failed = new Map<string, string>();
    worker.on('error', () => undefined);
    worker.on('completed', (j, res) => results.set(j.id, res as Record<string, unknown>));
    worker.on('failed', (j, err) => failed.set(j.id, err.message));

    try {
      await worker.start();
      await waitUntil(
        () => broker.workerManager.list().some((w) => w.name === 'pg-proc-sandbox'),
        'PG process sandbox worker registered',
        10_000
      );

      // 1. Batch drain (PULLB + ACKB) + streaming receipt from OS child process
      const batch = await queue.addBulk(
        Array.from({ length: 8 }, (_, i) => ({ name: `b${i}`, data: { n: i + 1 } }))
      );
      await waitUntil(
        () => batch.every((j) => results.has(j.id)),
        'PG process sandbox batch completed',
        20_000
      );
      for (const j of batch) {
        const r = results.get(j.id)!;
        expect(r.pid).not.toBe(process.pid);
        expect(r.seq).toBe(1);
      }

      // 2. SIGKILL crash on attempt 1 -> retries and completes on attempt 2 in fresh PID
      const jCrash = await queue.add(
        'crash-once',
        { kind: 'crash-once' },
        { attempts: 2, backoff: 50 }
      );
      await waitUntil(() => results.has(jCrash.id), 'PG SIGKILL crash recovered', 20_000);
      expect(results.get(jCrash.id)?.attempts).toBe(2);
      expect(results.get(jCrash.id)?.recoveredPid).not.toBe(process.pid);

      // 3. Synchronous infinite loop -> SIGKILLed by timeout
      const jSpin = await queue.add('spin', { kind: 'spin' }, { attempts: 1 });
      await waitUntil(() => failed.has(jSpin.id), 'PG infinite loop timed out', 20_000);
      expect(failed.get(jSpin.id)).toContain('timed out');
    } finally {
      await worker.stop(true);
      await queue.disconnect();
      srv.stop();
      await broker.shutdown();
    }
  }, 60_000);
});
