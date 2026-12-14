/**
 * Issues #220 & #221: PostgreSQL delivery parity for `processedBy` & `workerName`.
 *
 * Verifies against a real PostgreSQL database that:
 * - Anonymous lockless `pull` / `pullBatch` lease under `brokerId` without ever leaking
 *   `brokerId` into `processedBy`.
 * - Named lockless `pull` / `pullBatch` trim and persist explicit `workerName`.
 * - Locked `pullWithLock` / `pullBatchWithLock` resolve registered worker names first,
 *   fall back to `owner`, honor explicit `workerName` overrides, and tolerate non-string
 *   wire owners without crashing or stamping `processedBy`.
 */

import { describe, expect, test } from 'bun:test';
import { PostgresQueueManager } from '../src/application/postgresQueueManager';
import { cleanupPostgresNamespace, postgresManagerStore } from './support/postgres-event-race';

const postgresUrl = Bun.env.BUNQUEUE_TEST_POSTGRES_URL ?? Bun.env.POSTGRES_URL;

describe('Issues #220 & #221: PostgreSQL processedBy delivery parity', () => {
  test.skipIf(!postgresUrl)(
    'lockless pulls never leak brokerId as processedBy while locked pulls resolve workerName and persist in PostgreSQL',
    async () => {
      const namespace = `repro-pg-220-${Date.now()}-${crypto.randomUUID()}`;
      const brokerId = 'internal-broker-99';
      const queue = 'q-pg-220';
      const manager = new PostgresQueueManager({
        postgres: {
          url: postgresUrl!,
          namespace,
          brokerId,
          pollIntervalMs: 50,
        },
      });

      try {
        await manager.waitUntilReady();
        const store = postgresManagerStore(manager);
        await manager.registerWorker('pg-registered-worker', [queue], 2, { workerId: 'pg-wk-1' });

        // 1. Anonymous lockless pull -> leaseOwner is brokerId, processedBy stays omitted
        const j1 = await manager.push(queue, { data: { step: 1 } });
        const p1 = await manager.pull(queue, 0);
        expect(p1?.id).toBe(j1.id);
        expect(p1?.processedBy).toBeUndefined();
        expect(Object.hasOwn(p1!, 'processedBy')).toBe(false);
        const s1 = await store.getJob(j1.id);
        expect(s1?.leaseOwner).toBe(brokerId);
        expect(s1?.job.processedBy).toBeUndefined();

        // 2. Anonymous lockless pullBatch -> leaseOwner is brokerId, processedBy stays omitted
        const j2 = await manager.push(queue, { data: { step: 2 } });
        const p2 = await manager.pullBatch(queue, 2, 0);
        expect(p2.map((j) => j.id)).toEqual([j2.id]);
        expect(p2[0]?.processedBy).toBeUndefined();
        expect(Object.hasOwn(p2[0]!, 'processedBy')).toBe(false);
        const s2 = await store.getJob(j2.id);
        expect(s2?.leaseOwner).toBe(brokerId);
        expect(s2?.job.processedBy).toBeUndefined();

        // 3. Named lockless pull -> trims whitespace and persists processedBy while leased by brokerId
        const j3 = await manager.push(queue, { data: { step: 3 } });
        const p3 = await manager.pull(
          queue,
          0,
          undefined,
          undefined,
          undefined,
          '  pg-lockless-name  '
        );
        expect(p3?.id).toBe(j3.id);
        expect(p3?.processedBy).toBe('pg-lockless-name');
        const s3 = await store.getJob(j3.id);
        expect(s3?.leaseOwner).toBe(brokerId);
        expect(s3?.job.processedBy).toBe('pg-lockless-name');

        // 4. Named lockless pullBatch -> stamps processedBy
        const j4 = await manager.push(queue, { data: { step: 4 } });
        const p4 = await manager.pullBatch(
          queue,
          2,
          0,
          undefined,
          undefined,
          undefined,
          'pg-batch-lockless'
        );
        expect(p4.map((j) => j.id)).toEqual([j4.id]);
        expect(p4[0]?.processedBy).toBe('pg-batch-lockless');
        const s4 = await store.getJob(j4.id);
        expect(s4?.leaseOwner).toBe(brokerId);
        expect(s4?.job.processedBy).toBe('pg-batch-lockless');

        // 5. Locked pull with registered worker owner -> resolves registered worker name
        const j5 = await manager.push(queue, { data: { step: 5 } });
        const p5 = await manager.pullWithLock(queue, 'pg-wk-1', 0, 30_000);
        expect(p5.job?.id).toBe(j5.id);
        expect(p5.job?.processedBy).toBe('pg-registered-worker');
        const s5 = await store.getJob(j5.id);
        expect(s5?.leaseOwner).toBe('pg-wk-1');
        expect(s5?.job.processedBy).toBe('pg-registered-worker');

        // 6. Locked pull with unregistered owner -> falls back to owner
        const j6 = await manager.push(queue, { data: { step: 6 } });
        const p6 = await manager.pullWithLock(queue, 'pg-unregistered', 0, 30_000);
        expect(p6.job?.id).toBe(j6.id);
        expect(p6.job?.processedBy).toBe('pg-unregistered');
        const s6 = await store.getJob(j6.id);
        expect(s6?.leaseOwner).toBe('pg-unregistered');
        expect(s6?.job.processedBy).toBe('pg-unregistered');

        // 7. Batch locked pull with explicit workerName override -> overrides registered name
        const j7 = await manager.push(queue, { data: { step: 7 } });
        const p7 = await manager.pullBatchWithLock(
          queue,
          2,
          'pg-wk-1',
          0,
          30_000,
          undefined,
          undefined,
          undefined,
          'pg-explicit-override'
        );
        expect(p7.jobs.map((j) => j.id)).toEqual([j7.id]);
        expect(p7.jobs[0]?.processedBy).toBe('pg-explicit-override');
        const s7 = await store.getJob(j7.id);
        expect(s7?.leaseOwner).toBe('pg-wk-1');
        expect(s7?.job.processedBy).toBe('pg-explicit-override');

        // 8. Non-string wire owner -> never crashes normalizeWorkerName and leaves processedBy undefined
        const j8 = await manager.push(queue, { data: { step: 8 } });
        const p8 = await manager.pullWithLock(queue, 1 as unknown as string, 0, 30_000);
        expect(p8.job?.id).toBe(j8.id);
        expect(p8.job?.processedBy).toBeUndefined();
        expect(Object.hasOwn(p8.job!, 'processedBy')).toBe(false);
        const s8 = await store.getJob(j8.id);
        expect(s8?.job.processedBy).toBeUndefined();
      } finally {
        await manager.shutdownPostgres();
        await cleanupPostgresNamespace(postgresUrl!, namespace);
      }
    }
  );
});
