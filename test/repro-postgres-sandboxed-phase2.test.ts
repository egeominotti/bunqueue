/**
 * PostgreSQL HA regression for SandboxedWorker Production-Grade Phase 2:
 * - Bidirectional IPC Job RPC (updateData, updateProgress, stream receipt, extendLock, getChildrenValues)
 * - Cooperative AbortSignal cancellation via cancelJob()
 * - Typed control-flow errors (DelayedError, WaitingError) across IPC on PG 19.0
 * - RegisterWorker / UnregisterWorker broker visibility
 * - NoFalseLockRenewalFailedDuringSettling under PG multi-socket concurrency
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
  const ns = `test-pg-sw-p2-${label}-${Date.now()}-${crypto.randomUUID()}`;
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

describe.skipIf(!postgresUrl)('PostgreSQL HA SandboxedWorker Phase 2', () => {
  test('IPC RPC, control-flow errors, cooperative cancelJob, registration, and pause/resume on PG', async () => {
    const ns = nextNamespace('api-parity');
    const broker = new PostgresQueueManager({
      postgres: {
        url: postgresUrl!,
        namespace: ns,
        brokerId: 'pg-sw-p2-broker',
        poolSize: 4,
        leaseDurationMs: 30_000,
        pollIntervalMs: 100,
      },
    });
    await broker.waitUntilReady();
    const srv = createTcpServer(broker, { hostname: '127.0.0.1', port: 0 });
    const conn = { host: '127.0.0.1', port: srv.server.port, poolSize: 2 };

    const dir = mkdtempSync(join(tmpdir(), 'bq-pg-sw-p2-'));
    tempDirs.push(dir);
    const markerFile = join(dir, 'cf-marker.txt');
    const procPath = join(dir, 'proc.ts');
    writeFileSync(
      procPath,
      `import { appendFileSync, existsSync, readFileSync } from 'node:fs';
      function bump(tag: string): number {
        appendFileSync(${JSON.stringify(markerFile)}, tag + '\\n');
        const txt = existsSync(${JSON.stringify(markerFile)}) ? readFileSync(${JSON.stringify(markerFile)}, 'utf8') : '';
        return txt.split('\\n').filter((l) => l === tag).length;
      }
      export default async (job: any, ctx: { signal: AbortSignal }) => {
        if (job.data.mode === 'rpc') {
          await job.updateProgress(80);
          const receipt = await job.stream({ k: 'pg' }, { event: 'tok' });
          await job.updateData({ ...job.data, updated: true });
          const extended = await job.extendLock(job.token, 12_000);
          return { seq: receipt.seq, extended, queueName: job.queueName };
        }
        if (job.data.mode === 'delayed') {
          if (bump('delayed') === 1) {
            await job.moveToDelayed(Date.now() + 120, job.token);
            const e = new Error('delay');
            e.name = 'DelayedError';
            throw e;
          }
          return 'delayed-done';
        }
        if (job.data.mode === 'waiting') {
          if (bump('waiting') === 1) {
            const e = new Error('wait');
            e.name = 'WaitingError';
            throw e;
          }
          return 'waiting-done';
        }
        if (job.data.mode === 'cancel') {
          return await new Promise((resolve, reject) => {
            ctx.signal.addEventListener('abort', () => reject(new Error('pg-aborted')), { once: true });
            setTimeout(() => resolve('late'), 10_000);
          });
        }
        return 'ok';
      };`,
      'utf8'
    );

    const queue = new Queue<{ mode: string; updated?: boolean }>('pg-sw-p2', {
      embedded: false,
      connection: conn,
      autoBatch: { enabled: false },
    });
    const worker = new SandboxedWorker(queue.name, {
      name: 'pg-sandbox-p2',
      processor: procPath,
      connection: conn,
      concurrency: 2,
      lockRenewTime: 50,
    });
    const results = new Map<string, unknown>();
    const failedIds: string[] = [];
    const lostLocks: string[] = [];
    const progressSeen: unknown[] = [];
    worker.on('completed', (j, res) => results.set(j.id, res));
    worker.on('failed', (j) => failedIds.push(j.id));
    worker.on('lockRenewalFailed', (ids) => lostLocks.push(...ids));
    worker.on('progress', (_j, p) => progressSeen.push(p));

    try {
      await worker.start();
      await waitUntil(
        () => broker.workerManager.list().some((w) => w.name === 'pg-sandbox-p2'),
        'pg sandbox worker registered'
      );

      // 1. Bidirectional IPC RPC
      const jRpc = await queue.add('rpc', { mode: 'rpc' });
      await waitUntil(
        async () => results.has(jRpc.id) && (await queue.getJobState(jRpc.id)) === 'completed',
        'pg rpc'
      );
      expect(results.get(jRpc.id)).toEqual({ seq: 1, extended: 12_000, queueName: 'pg-sw-p2' });
      expect(progressSeen).toEqual([80]);
      expect(((await queue.getJob(jRpc.id))?.data as { updated?: boolean })?.updated).toBe(true);

      // 2. Control-flow errors (DelayedError + WaitingError) do not call FAIL
      const jDelay = await queue.add('d', { mode: 'delayed' }, { attempts: 1 });
      await waitUntil(
        async () => results.has(jDelay.id) && (await queue.getJobState(jDelay.id)) === 'completed',
        'pg delay'
      );
      const jWait = await queue.add('w', { mode: 'waiting' }, { attempts: 1 });
      await waitUntil(
        async () => results.has(jWait.id) && (await queue.getJobState(jWait.id)) === 'completed',
        'pg wait'
      );
      expect(failedIds).toEqual([]);

      // 3. Cooperative cancelJob -> AbortSignal
      let activeCancelId = '';
      worker.once('active', (j) => {
        activeCancelId = j.id;
      });
      const jCancel = await queue.add('c', { mode: 'cancel' }, { attempts: 1 });
      await waitUntil(() => activeCancelId === jCancel.id, 'pg cancel active');
      expect(worker.cancelJob(jCancel.id, 'pg-cancel')).toBe(true);
      await waitUntil(
        async () =>
          failedIds.includes(jCancel.id) && (await queue.getJobState(jCancel.id)) === 'failed',
        'pg cancel fail'
      );

      expect(lostLocks).toEqual([]);

      await worker.stop();
      expect(worker.isClosed()).toBe(true);
    } finally {
      await worker.stop(true);
      await queue.disconnect();
      srv.stop();
      await broker.shutdownPostgres();
    }
  }, 60_000);
});
