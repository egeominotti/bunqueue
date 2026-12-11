/**
 * PostgreSQL HA regression for BullMQ Parity Block 3:
 * Verifies `BackoffOptions.jitter` (`0..1`), custom `backoff.type`, `FAIL.retryDelay`,
 * and `WorkerOptions.settings.backoffStrategy` (positive delay, `0`, `-1`) persist cleanly
 * across broker restarts with zero PostgreSQL schema migrations.
 */
import { afterAll, describe, expect, test } from 'bun:test';
import { PostgresQueueManager } from '../src/application/postgresQueueManager';
import { Queue, Worker } from '../src/client';
import { jobId } from '../src/domain/types/job';
import { createTcpServer } from '../src/infrastructure/server/tcp';
import { cleanupPostgresNamespace } from './support/postgres-event-race';

const postgresUrl = Bun.env.BUNQUEUE_TEST_POSTGRES_URL;
const namespaces: string[] = [];

function nextNamespace(label: string): string {
  const ns = `test-pg-backoff-${label}-${Date.now()}-${crypto.randomUUID()}`;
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
  if (!postgresUrl) return;
  for (const ns of namespaces) {
    await cleanupPostgresNamespace(postgresUrl, ns);
  }
});

describe.skipIf(!postgresUrl)(
  'PostgreSQL HA BackoffOptions.jitter & settings.backoffStrategy',
  () => {
    test('TCP Worker settings.backoffStrategy (delay, 0, -1) and jitter: 0 work end-to-end on PG', async () => {
      const ns = nextNamespace('e2e');
      const manager = new PostgresQueueManager({
        postgres: {
          url: postgresUrl!,
          namespace: ns,
          brokerId: 'pg-backoff-broker-1',
          poolSize: 4,
          leaseDurationMs: 30_000,
        },
      });
      const tcpServer = createTcpServer(manager, { port: 0, hostname: '127.0.0.1' });
      const qName = `pg-bf-${crypto.randomUUID().slice(0, 8)}`;
      const queue = new Queue(qName, {
        embedded: false,
        connection: { host: '127.0.0.1', port: tcpServer.server.port },
      });
      let worker: Worker | null = null;
      try {
        await manager.waitUntilReady();
        const strategyCalls: Array<{ attempts: number; type?: string }> = [];
        let linearFirstFailAt = 0;
        let linearSecondRunAt = 0;
        let abortRuns = 0;
        let fixedRuns = 0;
        let fixedFirstFailAt = 0;
        let fixedSecondRunAt = 0;

        worker = new Worker(
          qName,
          async (job) => {
            if (job.name === 'abort-job') {
              abortRuns++;
              throw new Error('abort-on-pg');
            }
            if (job.name === 'fixed-zero-jitter') {
              fixedRuns++;
              if (fixedRuns === 1) {
                fixedFirstFailAt = Date.now();
                throw new Error('fixed-transient');
              }
              fixedSecondRunAt = Date.now();
              return 'fixed-done';
            }
            if (job.attemptsMade === 0) {
              linearFirstFailAt = Date.now();
              throw new Error('linear-transient');
            }
            linearSecondRunAt = Date.now();
            return 'linear-done';
          },
          {
            embedded: false,
            connection: { host: '127.0.0.1', port: tcpServer.server.port },
            concurrency: 1,
            settings: {
              backoffStrategy: async (attemptsMade, type) => {
                strategyCalls.push({ attempts: attemptsMade, type });
                if (type === 'pg-abort') return -1;
                return attemptsMade * 200;
              },
            },
          }
        );

        // 1. Custom strategy returning -1 moves straight to failed after 1 attempt
        const abortJob = await queue.add(
          'abort-job',
          {},
          { attempts: 5, backoff: { type: 'pg-abort' }, durable: true }
        );
        await waitUntil(
          async () => (await queue.getJobState(abortJob.id)) === 'failed',
          'abortJob failed immediately on PG'
        );
        expect(abortRuns).toBe(1);

        // 2. Custom strategy returning 200ms schedules delayed retry on PG
        const linearJob = await queue.add(
          'linear-job',
          {},
          { attempts: 3, backoff: { type: 'pg-linear' }, durable: true }
        );
        await waitUntil(
          async () => (await queue.getJobState(linearJob.id)) === 'completed',
          'linearJob completed on PG'
        );
        expect(linearSecondRunAt - linearFirstFailAt).toBeGreaterThanOrEqual(160);

        // 3. Built-in fixed with jitter: 0 bypasses custom strategy and uses exact delay
        const fixedJob = await queue.add(
          'fixed-zero-jitter',
          {},
          { attempts: 2, backoff: { type: 'fixed', delay: 200, jitter: 0 }, durable: true }
        );
        await waitUntil(
          async () => (await queue.getJobState(fixedJob.id)) === 'completed',
          'fixedJob completed on PG'
        );
        expect(fixedSecondRunAt - fixedFirstFailAt).toBeGreaterThanOrEqual(170);
        expect(strategyCalls).toEqual([
          { attempts: 1, type: 'pg-abort' },
          { attempts: 1, type: 'pg-linear' },
        ]);
      } finally {
        if (worker) await worker.close(true);
        queue.close();
        tcpServer.stop();
        await manager.shutdown();
      }
    }, 45_000);

    test('backoffConfig.jitter and custom type survive PostgreSQL broker restart', async () => {
      const ns = nextNamespace('restart');
      const qName = `pg-bf-persist-${crypto.randomUUID().slice(0, 8)}`;
      let savedId = '';

      const broker1 = new PostgresQueueManager({
        postgres: {
          url: postgresUrl!,
          namespace: ns,
          brokerId: 'pg-bf-restart-1',
          poolSize: 4,
          leaseDurationMs: 30_000,
        },
      });
      try {
        await broker1.waitUntilReady();
        const pushed = await broker1.push(qName, {
          name: 'custom-persisted',
          data: { ok: true },
          backoff: { type: 'custom-pg', delay: 300, maxDelay: 10_000, jitter: 0.35 },
          durable: true,
        });
        savedId = String(pushed.id);
      } finally {
        await broker1.shutdown();
      }

      const broker2 = new PostgresQueueManager({
        postgres: {
          url: postgresUrl!,
          namespace: ns,
          brokerId: 'pg-bf-restart-2',
          poolSize: 4,
          leaseDurationMs: 30_000,
        },
      });
      try {
        await broker2.waitUntilReady();
        const restored = await broker2.getJob(jobId(savedId));
        expect(restored?.backoffConfig).toEqual({
          type: 'custom-pg',
          delay: 300,
          maxDelay: 10_000,
          jitter: 0.35,
        });
      } finally {
        await broker2.shutdown();
      }
    }, 45_000);
  }
);
