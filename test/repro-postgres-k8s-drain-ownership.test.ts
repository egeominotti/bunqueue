import { afterAll, describe, expect, test } from 'bun:test';
import { SQL } from 'bun';
import { PostgresQueueManager } from '../src/application/postgresQueueManager';
import { createServerShutdown } from '../src/infrastructure/server/shutdownCoordinator';
import { cleanupPostgresNamespace } from './support/postgres-event-race';

const postgresUrl = Bun.env.BUNQUEUE_TEST_POSTGRES_URL;
const namespaces: string[] = [];

function namespace(label: string): string {
  const value = `test-k8s-drain-${label}-${Date.now()}-${crypto.randomUUID()}`;
  namespaces.push(value);
  return value;
}

afterAll(async () => {
  if (!postgresUrl) return;
  for (const value of namespaces) await cleanupPostgresNamespace(postgresUrl, value);
});

describe('PostgreSQL broker graceful drain lease ownership (K8s drain regression)', () => {
  test.skipIf(!postgresUrl)(
    'counts only locally owned active leases and never steals or releases live renewed leases during drain',
    async () => {
      const ns = namespace('drain-ownership');
      const brokerA = new PostgresQueueManager({
        postgres: {
          url: postgresUrl!,
          namespace: ns,
          brokerId: 'drain-broker-a',
          leaseDurationMs: 30_000,
          pollIntervalMs: 25,
        },
      });
      const brokerB = new PostgresQueueManager({
        postgres: {
          url: postgresUrl!,
          namespace: ns,
          brokerId: 'drain-broker-b',
          leaseDurationMs: 30_000,
          pollIntervalMs: 25,
        },
      });
      const sql = new SQL(postgresUrl!, { max: 1 });
      let brokerAClosed = false;

      try {
        await Promise.all([brokerA.waitUntilReady(), brokerB.waitUntilReady()]);

        // Broker B owns jobB; Broker A owns jobA (which is actively renewed by a live worker).
        const jobB = await brokerB.push('drain-q', { data: { owner: 'B' } });
        const claimB = await brokerB.pullWithLock('drain-q', 'worker-on-b', 0, 30_000);
        expect(claimB.job?.id).toBe(jobB.id);

        // Wait until brokerA sees jobB active in cluster snapshot.
        const deadline = Date.now() + 3_000;
        while (brokerA.getStats().active < 1 && Date.now() < deadline) await Bun.sleep(25);
        expect(brokerA.getStats().active).toBe(1);

        // 1. Drain active-job count on brokerA MUST be 0 (not cluster-wide 1).
        expect(await brokerA.countOwnedActiveLeases()).toBe(0);

        // Now let brokerA claim jobA and have the live worker renew it once.
        const jobA = await brokerA.push('drain-q', { data: { owner: 'A' } });
        const claimA = await brokerA.pullWithLock('drain-q', 'worker-on-a', 0, 30_000);
        expect(claimA.job?.id).toBe(jobA.id);
        expect(await brokerA.heartbeatDurable(jobA.id, claimA.token!, 30_000)).toBe(true);
        expect(await brokerA.countOwnedActiveLeases()).toBe(1);

        // 2. Broker A enters graceful drain (SIGTERM).
        brokerA.beginDrain();

        // 3. A healthy worker sends a pooled heartbeat for jobB (owned by brokerB) to draining brokerA.
        //    Draining brokerA MUST renew lease_until WITHOUT stealing lease_broker_id from brokerB!
        expect(await brokerA.heartbeatBatchDurable([jobB.id], [claimB.token!])).toBe(1);
        const [jobBRow] = await sql<{ lease_broker_id: string | null }[]>`
          SELECT lease_broker_id FROM bunqueue_jobs
          WHERE namespace = ${ns} AND id = ${String(jobB.id)}
        `;
        expect(jobBRow.lease_broker_id).toBe('drain-broker-b');

        // 4. Broker A finishes shutdown (simulating drain timeout while jobA is still actively renewed).
        await brokerA.shutdownPostgres();
        brokerAClosed = true;

        // Neither jobB (owned by brokerB) nor jobA (actively renewed on a live worker) may be
        // released back to 'waiting' while their workers are healthy.
        expect(await brokerB.getJobState(jobB.id)).toBe('active');
        expect(await brokerB.getJobState(jobA.id)).toBe('active');
        expect(await brokerB.pull('drain-q', 50)).toBeNull();

        // Both workers finish and ACK cleanly via surviving brokerB.
        await brokerB.ack(jobB.id, { ok: 'B' }, claimB.token!);
        await brokerB.ack(jobA.id, { ok: 'A' }, claimA.token!);
        expect(await brokerB.getJobState(jobB.id)).toBe('completed');
        expect(await brokerB.getJobState(jobA.id)).toBe('completed');
      } finally {
        await Promise.allSettled([
          ...(brokerAClosed ? [] : [brokerA.shutdownPostgres()]),
          brokerB.shutdownPostgres(),
          sql.close({ timeout: 5 }),
        ]);
      }
    }
  );

  test('shutdownCoordinator bounds a stalled async getActiveJobs() against shutdownTimeoutMs', async () => {
    const warnings: string[] = [];
    const exitCodes: number[] = [];
    const startedAt = Date.now();
    const shutdown = createServerShutdown(
      {
        shutdownTimeoutMs: 120,
        stopStats: () => {},
        stopTcpIntake: () => {},
        stopHttpIntake: () => {},
        beginStorageDrain: () => {},
        stopTcp: () => {},
        stopHttp: () => {},
        getActiveJobs: () => new Promise<number>(() => {}),
        emitShutdown: () => {},
        shutdownStorage: async () => {},
      },
      {
        now: Date.now,
        sleep: Bun.sleep,
        stopRateLimiter: () => {},
        exit: (code) => {
          exitCodes.push(code);
        },
        info: () => {},
        warn: (message) => {
          warnings.push(message);
        },
        error: () => {},
        cloudTimeoutMs: 100,
        storageAttemptTimeoutMs: 200,
      }
    );

    await shutdown('SIGTERM');
    expect(Date.now() - startedAt).toBeLessThan(1_000);
    expect(exitCodes).toEqual([0]);
    expect(warnings.some((msg) => msg.includes('Active-job inspection failed'))).toBe(true);
  });
});
