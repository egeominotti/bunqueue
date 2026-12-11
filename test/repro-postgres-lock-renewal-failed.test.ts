/**
 * PostgreSQL HA regression for Issue #223:
 * Verifies PostgresQueueManagerLease.heartbeatBatchDetailedDurable and TCP JobHeartbeatB
 * return omitted `stale` on full renewal and exact `stale` IDs on partial/full lease loss.
 */
import { afterAll, describe, expect, test } from 'bun:test';
import { PostgresQueueManager } from '../src/application/postgresQueueManager';
import { createTcpServer } from '../src/infrastructure/server/tcp';
import { TcpConnectionPool, Worker } from '../src/client';
import { jobId } from '../src/domain/types/job';
import { cleanupPostgresNamespace } from './support/postgres-event-race';

const postgresUrl = Bun.env.BUNQUEUE_TEST_POSTGRES_URL;
const namespaces: string[] = [];

function nextNamespace(label: string): string {
  const ns = `test-pg-223-${label}-${Date.now()}-${crypto.randomUUID()}`;
  namespaces.push(ns);
  return ns;
}

afterAll(async () => {
  if (!postgresUrl) return;
  for (const ns of namespaces) {
    await cleanupPostgresNamespace(postgresUrl, ns);
  }
});

describe.skipIf(!postgresUrl)(
  'PostgreSQL HA JobHeartbeatB stale and Worker lockRenewalFailed (#223)',
  () => {
    test('heartbeatBatchDetailedDurable and TCP JobHeartbeatB report exact stale IDs', async () => {
      const ns = nextNamespace('batch-stale');
      const manager = new PostgresQueueManager({
        postgres: {
          url: postgresUrl!,
          namespace: ns,
          brokerId: 'pg-223-broker-1',
          poolSize: 4,
          leaseDurationMs: 30_000,
        },
      });
      const tcpServer = createTcpServer(manager, { port: 0, hostname: '127.0.0.1' });
      const pool = new TcpConnectionPool({
        host: '127.0.0.1',
        port: tcpServer.server.port,
        poolSize: 1,
      });
      try {
        await manager.waitUntilReady();
        const q = `pg-hb-${crypto.randomUUID().slice(0, 8)}`;
        const j1 = await manager.push(q, { data: { n: 1 }, durable: true });
        const j2 = await manager.push(q, { data: { n: 2 }, durable: true });
        const p1 = await manager.pullWithLock(q, 'w-pg-1', 0, 30_000);
        const p2 = await manager.pullWithLock(q, 'w-pg-1', 0, 30_000);
        expect(p1.job).not.toBeNull();
        expect(p2.job).not.toBeNull();
        const id1 = String(p1.job!.id);
        const id2 = String(p2.job!.id);
        const tok1 = p1.token!;
        const tok2 = p2.token!;
        expect([id1, id2].sort()).toEqual([String(j1.id), String(j2.id)].sort());

        const allOk = await pool.send({
          cmd: 'JobHeartbeatB',
          ids: [id1, id2],
          tokens: [tok1, tok2],
        });
        expect(allOk.ok).toBe(true);
        expect(allOk.data).toEqual({ ok: true, count: 2 });

        const partial = await pool.send({
          cmd: 'JobHeartbeatB',
          ids: [id1, id2],
          tokens: [tok1, 'bad-pg-token'],
        });
        expect(partial.ok).toBe(true);
        expect(partial.data).toEqual({ ok: true, count: 1, stale: [id2] });

        const direct = await manager.heartbeatBatchDetailedDurable(
          [jobId(id1), jobId(id2)],
          ['bad-1', 'bad-2']
        );
        expect(direct).toEqual({ count: 0, stale: [id1, id2] });

        // Local snapshot verification rejects mismatched tokens synchronously
        expect(manager.jobHeartbeat(jobId(id1), 'wrong-local-token')).toBe(false);
        expect(
          manager.jobHeartbeatBatchWithStale([jobId(id1), jobId(id2)], [tok1, 'wrong-local-token'])
        ).toEqual({ count: 1, stale: [id2] });
      } finally {
        pool.close();
        tcpServer.stop();
        await manager.shutdown();
      }
    }, 30_000);

    test('TCP Worker against PostgreSQL broker emits lockRenewalFailed once on lease revocation', async () => {
      const ns = nextNamespace('worker-loss');
      const manager = new PostgresQueueManager({
        postgres: {
          url: postgresUrl!,
          namespace: ns,
          brokerId: 'pg-223-broker-2',
          poolSize: 4,
          leaseDurationMs: 30_000,
        },
      });
      const tcpServer = createTcpServer(manager, { port: 0, hostname: '127.0.0.1' });
      const q = `pg-worker-${crypto.randomUUID().slice(0, 8)}`;
      const lockFailed: string[][] = [];
      const active = Promise.withResolvers<{ id: string; token: string }>();
      const release = Promise.withResolvers<void>();

      const worker = new Worker(
        q,
        async (job) => {
          active.resolve({ id: job.id, token: job.token ?? '' });
          await release.promise;
          return 'ok';
        },
        {
          embedded: false,
          connection: { host: '127.0.0.1', port: tcpServer.server.port },
          heartbeatInterval: 50,
          lockDuration: 30_000,
        }
      );
      worker.on('lockRenewalFailed', (ids) => lockFailed.push(ids));
      try {
        await manager.waitUntilReady();
        const pushed = await manager.push(q, { data: { gpu: true }, durable: true });
        const info = await active.promise;
        expect(info.id).toBe(String(pushed.id));
        expect(await manager.moveActiveToWait(pushed.id, info.token)).toBe(true);

        const deadline = Date.now() + 10_000;
        while (lockFailed.length === 0 && Date.now() < deadline) {
          await Bun.sleep(25);
        }
        await Bun.sleep(150);
        expect(lockFailed).toEqual([[String(pushed.id)]]);
      } finally {
        release.resolve();
        await worker.close(true);
        tcpServer.stop();
        await manager.shutdown();
      }
    }, 30_000);
  }
);
