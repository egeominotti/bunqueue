/**
 * PostgreSQL HA regression for BullMQ Parity Block 2 (`KeepJobs` retention):
 * Verifies `removeOnComplete` and `removeOnFail` (`0`, `number`, `{ count }`, `{ age, limit }`,
 * and `ACKB` batch worker-level retention) persist cleanly across failover/restart and converge
 * across peer broker snapshots with zero schema migrations.
 */
import { afterAll, describe, expect, test } from 'bun:test';
import { PostgresQueueManager } from '../src/application/postgresQueueManager';
import { createTcpServer } from '../src/infrastructure/server/tcp';
import { Queue, Worker } from '../src/client';
import { jobId } from '../src/domain/types/job';
import { cleanupPostgresNamespace } from './support/postgres-event-race';

const postgresUrl = Bun.env.BUNQUEUE_TEST_POSTGRES_URL;
const namespaces: string[] = [];

function nextNamespace(label: string): string {
  const ns = `test-pg-keepjobs-${label}-${Date.now()}-${crypto.randomUUID()}`;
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

describe.skipIf(!postgresUrl)('PostgreSQL HA KeepJobs retention parity', () => {
  test('removeOnComplete 0, count, age+limit, and ACKB worker retention converge across brokers', async () => {
    const ns = nextNamespace('complete');
    const brokerA = new PostgresQueueManager({
      postgres: {
        url: postgresUrl!,
        namespace: ns,
        brokerId: 'pg-keep-broker-a',
        poolSize: 4,
        leaseDurationMs: 30_000,
      },
    });
    const brokerB = new PostgresQueueManager({
      postgres: {
        url: postgresUrl!,
        namespace: ns,
        brokerId: 'pg-keep-broker-b',
        poolSize: 4,
        leaseDurationMs: 30_000,
      },
    });
    const tcpServer = createTcpServer(brokerA, { port: 0, hostname: '127.0.0.1' });
    const qName = `pg-keep-comp-${crypto.randomUUID().slice(0, 8)}`;
    const queue = new Queue(qName, {
      embedded: false,
      connection: { host: '127.0.0.1', port: tcpServer.server.port },
    });
    let worker: Worker | null = null;
    try {
      await Promise.all([brokerA.waitUntilReady(), brokerB.waitUntilReady()]);

      // 1. Immediate deletion (`0`)
      const zero = await brokerA.push(qName, {
        name: 'zero',
        data: { i: 0 },
        removeOnComplete: 0,
        durable: true,
      });
      const pulledZero = await brokerA.pullWithLock(qName, 'w-pg', 0, 30_000);
      expect(pulledZero.job?.id).toBe(zero.id);
      await brokerA.ack(zero.id, 'done', pulledZero.token!);
      expect(await brokerA.getJob(zero.id)).toBeNull();

      // 2. Count retention (`removeOnComplete: 2`) across 5 completions
      const ids: string[] = [];
      for (let i = 1; i <= 5; i++) {
        const j = await brokerA.push(qName, {
          name: `c-${i}`,
          data: { i },
          removeOnComplete: 2,
          durable: true,
        });
        ids.push(String(j.id));
        const p = await brokerA.pullWithLock(qName, 'w-pg', 0, 30_000);
        expect(p.job?.id).toBe(j.id);
        await brokerA.ack(j.id, { i }, p.token!);
        await Bun.sleep(10);
      }

      // Oldest 3 pruned (including bunqueue_completions result rows), newest 2 kept
      for (const prunedId of ids.slice(0, 3)) {
        expect(await brokerA.getJob(jobId(prunedId))).toBeNull();
        expect(await brokerA.getResultAsync(jobId(prunedId))).toBeUndefined();
      }
      for (const keptId of ids.slice(3)) {
        expect(await brokerA.getJobState(jobId(keptId))).toBe('completed');
        expect(await brokerA.getResultAsync(jobId(keptId))).toBeDefined();
      }

      // Peer broker snapshot converges
      await waitUntil(
        async () =>
          (await brokerB.getJob(jobId(ids[0]))) === null &&
          (await brokerB.getJobState(jobId(ids[4]))) === 'completed',
        'peer broker snapshot convergence'
      );

      // 3. Age + limit pruning (`{ age: 0.1, limit: 1 }`)
      await Bun.sleep(160);
      const trigger = await brokerA.push(qName, {
        name: 'age-trigger',
        data: { trigger: true },
        removeOnComplete: { age: 0.1, limit: 1 },
        durable: true,
      });
      const pTrigger = await brokerA.pullWithLock(qName, 'w-pg', 0, 30_000);
      await brokerA.ack(trigger.id, 'ok', pTrigger.token!);
      // Exactly 1 of the 2 aged jobs deleted due to limit: 1; trigger itself is fresh
      expect(await brokerA.getJob(jobId(ids[3]))).toBeNull();
      expect(await brokerA.getResultAsync(jobId(ids[3]))).toBeUndefined();
      expect(await brokerA.getJob(jobId(ids[4]))).not.toBeNull();
      expect(await brokerA.getJob(trigger.id)).not.toBeNull();

      // 3b. Huge valid `age` does not overflow PostgreSQL BIGINT
      const hugeAgeJob = await brokerA.push(qName, {
        name: 'huge-age',
        data: { huge: true },
        removeOnComplete: { age: 1e20, limit: 10 },
        durable: true,
      });
      const pHuge = await brokerA.pullWithLock(qName, 'w-pg', 0, 30_000);
      await brokerA.ack(hugeAgeJob.id, 'safe', pHuge.token!);
      expect(await brokerA.getJobState(hugeAgeJob.id)).toBe('completed');

      // 4. TCP Worker ACKB worker-level retention (`{ count: 2 }`)
      const batchQ = `pg-keep-ackb-${crypto.randomUUID().slice(0, 8)}`;
      const batchQueue = new Queue(batchQ, {
        embedded: false,
        connection: { host: '127.0.0.1', port: tcpServer.server.port },
      });
      let completedCount = 0;
      worker = new Worker(
        batchQ,
        async (job) => {
          completedCount++;
          return job.data;
        },
        {
          embedded: false,
          connection: { host: '127.0.0.1', port: tcpServer.server.port },
          concurrency: 4,
          batchSize: 4,
          removeOnComplete: { count: 2 },
        }
      );
      for (let i = 0; i < 6; i++) {
        await batchQueue.add(`b-${i}`, { i }, { durable: true });
      }
      await waitUntil(() => completedCount === 6, '6 ACKB jobs completed');
      await waitUntil(async () => {
        const counts = await batchQueue.getJobCountsAsync();
        return counts.completed === 2;
      }, 'ACKB trimmed completed jobs to 2');
      batchQueue.close();
    } finally {
      if (worker) await worker.close(true);
      queue.close();
      tcpServer.stop();
      await Promise.all([brokerA.shutdown(), brokerB.shutdown()]);
    }
  }, 45_000);

  test('removeOnFail 0, count, age+limit, and pending policy survive broker restart', async () => {
    const ns = nextNamespace('fail');
    const broker1 = new PostgresQueueManager({
      postgres: {
        url: postgresUrl!,
        namespace: ns,
        brokerId: 'pg-keep-fail-1',
        poolSize: 4,
        leaseDurationMs: 30_000,
      },
    });
    const qName = `pg-keep-fail-${crypto.randomUUID().slice(0, 8)}`;
    let pendingId = '';
    const keptIds: string[] = [];
    try {
      await broker1.waitUntilReady();

      // 1. removeOnFail: 0 deletes immediately
      const zeroFail = await broker1.push(qName, {
        name: 'f-zero',
        data: {},
        maxAttempts: 1,
        removeOnFail: 0,
        durable: true,
      });
      const p0 = await broker1.pullWithLock(qName, 'w-pg', 0, 30_000);
      await broker1.fail(zeroFail.id, 'boom', p0.token!, true);
      expect(await broker1.getJob(zeroFail.id)).toBeNull();
      expect(broker1.getDlq(qName).length).toBe(0);

      // 2. removeOnFail: { count: 2 } keeps newest 2 failed jobs
      const failedIds: string[] = [];
      for (let i = 1; i <= 4; i++) {
        const j = await broker1.push(qName, {
          name: `f-${i}`,
          data: { i },
          maxAttempts: 1,
          removeOnFail: { count: 2 },
          durable: true,
        });
        failedIds.push(String(j.id));
        const p = await broker1.pullWithLock(qName, 'w-pg', 0, 30_000);
        await broker1.fail(j.id, `err-${i}`, p.token!, true);
        await Bun.sleep(10);
      }
      expect(await broker1.getJob(jobId(failedIds[0]))).toBeNull();
      expect(await broker1.getJob(jobId(failedIds[1]))).toBeNull();
      expect(await broker1.getJobState(jobId(failedIds[2]))).toBe('failed');
      expect(await broker1.getJobState(jobId(failedIds[3]))).toBe('failed');

      // 2b. removeOnFail: { age: 0.1, limit: 1 } deletes oldest aged failed job (ASC) and keeps newer
      await Bun.sleep(160);
      const failAgeTrigger = await broker1.push(qName, {
        name: 'f-age-trigger',
        data: { trigger: true },
        maxAttempts: 1,
        removeOnFail: { age: 0.1, limit: 1 },
        durable: true,
      });
      const pFailAge = await broker1.pullWithLock(qName, 'w-pg', 0, 30_000);
      await broker1.fail(failAgeTrigger.id, 'err-age', pFailAge.token!, true);
      expect(await broker1.getJob(jobId(failedIds[2]))).toBeNull();
      expect(await broker1.getJobState(jobId(failedIds[3]))).toBe('failed');
      expect(await broker1.getJobState(failAgeTrigger.id)).toBe('failed');
      keptIds.push(failedIds[3], String(failAgeTrigger.id));

      // 3. Pending job with structured policies survives restart
      const pending = await broker1.push(qName, {
        name: 'pending-policy',
        data: { ok: true },
        removeOnComplete: { age: 300, count: 10, limit: 25 },
        removeOnFail: { age: 60, count: 5 },
        durable: true,
      });
      pendingId = String(pending.id);
    } finally {
      await broker1.shutdown();
    }

    const broker2 = new PostgresQueueManager({
      postgres: {
        url: postgresUrl!,
        namespace: ns,
        brokerId: 'pg-keep-fail-2',
        poolSize: 4,
        leaseDurationMs: 30_000,
      },
    });
    try {
      await broker2.waitUntilReady();
      const restored = await broker2.getJob(jobId(pendingId));
      expect(restored?.removeOnComplete).toEqual({ age: 300, count: 10, limit: 25 });
      expect(restored?.removeOnFail).toEqual({ age: 60, count: 5 });
      expect(await broker2.getJobState(jobId(keptIds[0]))).toBe('failed');
      expect(await broker2.getJobState(jobId(keptIds[1]))).toBe('failed');
    } finally {
      await broker2.shutdown();
    }
  }, 45_000);
});
