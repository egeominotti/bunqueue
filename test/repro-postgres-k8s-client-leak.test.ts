import { afterAll, describe, expect, test } from 'bun:test';
import { PostgresQueueManager } from '../src/application/postgresQueueManager';
import { cleanupPostgresNamespace } from './support/postgres-event-race';

const postgresUrl = Bun.env.BUNQUEUE_TEST_POSTGRES_URL;
const namespaces: string[] = [];

function namespace(label: string): string {
  const value = `test-k8s-client-leak-${label}-${Date.now()}-${crypto.randomUUID()}`;
  namespaces.push(value);
  return value;
}

async function waitUntil(check: () => boolean, timeoutMs = 5_000): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    if (check()) return;
    await Bun.sleep(25);
  }
}

afterAll(async () => {
  if (!postgresUrl) return;
  for (const value of namespaces) await cleanupPostgresNamespace(postgresUrl, value);
});

describe('PostgreSQL broker clientJobs ownership cleanup (K8s leak regression)', () => {
  test.skipIf(!postgresUrl)(
    'detaches clientJobs entries after cross-connection ACK, cross-broker ACK/FAIL, and cancel',
    async () => {
      const ns = namespace('detach');
      const brokerA = new PostgresQueueManager({
        postgres: { url: postgresUrl!, namespace: ns, brokerId: 'leak-a', pollIntervalMs: 25 },
      });
      const brokerB = new PostgresQueueManager({
        postgres: { url: postgresUrl!, namespace: ns, brokerId: 'leak-b', pollIntervalMs: 25 },
      });
      try {
        await Promise.all([brokerA.waitUntilReady(), brokerB.waitUntilReady()]);
        const queue = 'leak-q';
        for (let i = 0; i < 12; i++) {
          await brokerA.push(queue, { data: { i } });
        }

        // Pull all 12 jobs on brokerA and register them under pulling connection 'pull-sock-1'.
        const pulled = await brokerA.pullBatchWithLock(queue, 12, 'worker-1', 0, 30_000);
        expect(pulled.jobs).toHaveLength(12);
        for (const job of pulled.jobs) {
          brokerA.registerClientJob('pull-sock-1', job.id);
        }
        expect(brokerA.getMemoryStats().clientJobsTotal).toBe(12);

        // 1. 4 jobs ACKed on brokerA via a DIFFERENT pooled socket (so unregisterClientJob('ack-sock-2') misses 'pull-sock-1').
        await brokerA.ackBatchWithResults(
          pulled.jobs.slice(0, 4).map((job, idx) => ({
            id: job.id,
            result: { ok: true },
            token: pulled.tokens[idx],
          }))
        );
        for (const job of pulled.jobs.slice(0, 4)) {
          brokerA.unregisterClientJob('ack-sock-2', job.id);
        }

        // 2. 4 jobs ACKed on brokerB (cross-broker pooled socket; brokerA only observes via journal projection).
        await brokerB.ackBatchWithResults(
          pulled.jobs.slice(4, 8).map((job, idx) => ({
            id: job.id,
            result: { ok: true },
            token: pulled.tokens[4 + idx],
          }))
        );

        // 3. 2 jobs FAIL (unrecoverable) on brokerB.
        for (let idx = 8; idx < 10; idx++) {
          await brokerB.fail(pulled.jobs[idx].id, 'fatal', pulled.tokens[idx], true);
        }

        // 4. 2 jobs discarded directly on brokerA.
        for (let idx = 10; idx < 12; idx++) {
          expect(await brokerA.discard(pulled.jobs[idx].id, pulled.tokens[idx])).toBe(true);
        }

        // Wait for brokerA's snapshot to catch up with brokerB's journal projections.
        await waitUntil(() => {
          const counts = brokerA.getQueueJobCounts(queue);
          return counts.active === 0 && counts.completed === 8 && counts.failed === 4;
        });

        const mem = brokerA.getMemoryStats();
        expect(mem.clientJobsTotal).toBe(0);
        expect(mem.clientJobs).toBe(0);
      } finally {
        await Promise.allSettled([brokerA.shutdownPostgres(), brokerB.shutdownPostgres()]);
      }
    }
  );
});
