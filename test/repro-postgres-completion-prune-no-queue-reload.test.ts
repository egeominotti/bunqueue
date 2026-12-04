import { afterAll, describe, expect, test } from 'bun:test';
import { SQL } from 'bun';
import { PostgresQueueManager } from '../src/application/postgresQueueManager';
import { jobId, type JobId } from '../src/domain/types/job';
import type { PostgresQueueStore } from '../src/infrastructure/persistence/postgres';
import { prunePostgresCompletionTombstones } from '../src/infrastructure/persistence/postgres/completionLifecycle';
import { cleanupPostgresNamespace, postgresRaceContext } from './support/postgres-event-race';

const postgresUrl = Bun.env.BUNQUEUE_TEST_POSTGRES_URL;
const namespaces: string[] = [];

function createNamespace(label: string): string {
  const ns = `test-prune-no-reload-${label}-${Date.now()}-${crypto.randomUUID()}`;
  namespaces.push(ns);
  return ns;
}

async function completeJob(
  producer: PostgresQueueManager,
  worker: PostgresQueueManager,
  queue: string,
  customId: string,
  removeOnComplete: boolean
): Promise<JobId> {
  const job = await producer.push(queue, {
    customId,
    data: { customId },
    removeOnComplete,
  });
  const claimed = await worker.pullWithLock(queue, `worker-${customId}`);
  expect(claimed.job?.id).toBe(job.id);
  await worker.ack(job.id, { ok: customId }, claimed.token!);
  return job.id;
}

afterAll(async () => {
  if (!postgresUrl) return;
  for (const ns of namespaces) await cleanupPostgresNamespace(postgresUrl, ns);
});

describe('PostgreSQL completion tombstone prune efficiency and incremental eviction', () => {
  test.skipIf(!postgresUrl)(
    'evicts pruned tombstones incrementally across peer brokers without full-queue read-model reloads',
    async () => {
      const namespace = createNamespace('incremental');
      const brokerA = new PostgresQueueManager({
        maxCompletedJobs: 3,
        maxJobResults: 10,
        postgres: { url: postgresUrl!, namespace, brokerId: 'prune-peer-a', pollIntervalMs: 25 },
      });
      const brokerB = new PostgresQueueManager({
        maxCompletedJobs: 3,
        maxJobResults: 10,
        postgres: { url: postgresUrl!, namespace, brokerId: 'prune-peer-b', pollIntervalMs: 25 },
      });
      try {
        await Promise.all([brokerA.waitUntilReady(), brokerB.waitUntilReady()]);

        // Seed 3 retained jobs (removeOnComplete: false) + 1 pinned dependency consumer
        const queue = 'prune-hot-q';
        for (let i = 0; i < 3; i++) {
          await completeJob(brokerA, brokerB, queue, `retained-${i}`, false);
        }
        const pinnedId = await completeJob(brokerA, brokerB, queue, 'pinned-dep', true);
        const consumer = await brokerA.push('prune-consumer-q', {
          customId: 'live-consumer',
          data: {},
          dependsOn: [pinnedId],
        });

        // Instrument full-queue read-model reloads on BOTH brokers after initial setup
        let reloadsA = 0;
        let reloadsB = 0;
        const storeA = (brokerA as unknown as { postgresStore: PostgresQueueStore }).postgresStore;
        const storeB = (brokerB as unknown as { postgresStore: PostgresQueueStore }).postgresStore;
        const origLoadA = storeA.loadQueueReadModel.bind(storeA);
        const origLoadB = storeB.loadQueueReadModel.bind(storeB);
        storeA.loadQueueReadModel = async (...args) => {
          reloadsA++;
          return await origLoadA(...args);
        };
        storeB.loadQueueReadModel = async (...args) => {
          reloadsB++;
          return await origLoadB(...args);
        };

        // Complete first 3 removeOnComplete: true jobs (fills maxCompletedJobs=3) and confirm
        // peer brokerA caches their completion results before pruning begins.
        const removedIds: JobId[] = [];
        for (let i = 0; i < 3; i++) {
          removedIds.push(await completeJob(brokerA, brokerB, queue, `ephemeral-${i}`, true));
        }
        const cacheDeadline = Date.now() + 5_000;
        while (
          removedIds.some(
            (id) => brokerA.getResult(id) === undefined || brokerB.getResult(id) === undefined
          ) &&
          Date.now() < cacheDeadline
        ) {
          await Bun.sleep(25);
        }
        for (const cachedId of removedIds) {
          expect(brokerA.getResult(cachedId)).toBeDefined();
          expect(brokerB.getResult(cachedId)).toBeDefined();
        }

        // Complete 3 more removeOnComplete: true jobs -> exceeds maxCompletedJobs=3 and prunes oldest 3
        for (let i = 3; i < 6; i++) {
          removedIds.push(await completeJob(brokerA, brokerB, queue, `ephemeral-${i}`, true));
        }

        // Wait for all 3 completions-pruned events to be delivered on BOTH brokers
        const evictedIds = removedIds.slice(0, 3);
        const deadline = Date.now() + 5_000;
        while (
          evictedIds.some(
            (id) => brokerA.getResult(id) !== undefined || brokerB.getResult(id) !== undefined
          ) &&
          Date.now() < deadline
        ) {
          await Bun.sleep(25);
        }

        // Core regression assertion: pruning tombstones must NEVER trigger full-queue reloads!
        expect(reloadsA).toBe(0);
        expect(reloadsB).toBe(0);

        // Oldest 3 unpinned tombstones must be evicted from both PostgreSQL and local caches
        for (const evictedId of evictedIds) {
          expect(brokerA.getResult(evictedId)).toBeUndefined();
          expect(brokerB.getResult(evictedId)).toBeUndefined();
          expect(await brokerB.getResultAsync(evictedId)).toBeUndefined();
        }
        // Newest 3 unpinned tombstones and pinned dependency completion remain durable
        for (const keptId of removedIds.slice(3)) {
          expect(await brokerB.getResultAsync(keptId)).toEqual({ ok: String(keptId) });
        }
        expect(await brokerB.getChildrenValues(consumer.id)).toEqual({
          [`${queue}:${String(pinnedId)}`]: { ok: 'pinned-dep' },
        });
        expect(brokerB.getQueueJobCounts(queue).completed).toBe(3);
      } finally {
        await Promise.allSettled([brokerA.shutdownPostgres(), brokerB.shutdownPostgres()]);
      }
    }
  );

  test.skipIf(!postgresUrl)(
    'stops after a single prune transaction when fewer than a full batch (1000) tombstones exist',
    async () => {
      const namespace = createNamespace('single-pass');
      const manager = new PostgresQueueManager({
        maxCompletedJobs: 3,
        postgres: { url: postgresUrl!, namespace, brokerId: 'single-pass-a', pollIntervalMs: 25 },
      });
      const sql = new SQL(postgresUrl!, { max: 1 });
      try {
        await manager.waitUntilReady();
        const ctx = postgresRaceContext(manager, sql);
        await manager.shutdownPostgres();

        // Seed 8 unpinned tombstones (5 should be pruned in ONE single batch < 1000)
        await sql`
          INSERT INTO bunqueue_completions (namespace, job_id, queue, completed_at, result)
          SELECT ${namespace}, 'tomb-' || i::text, 'single-pass-q', i::bigint, NULL
          FROM generate_series(1, 8) AS i
        `;

        let beginCalls = 0;
        const origBegin = sql.begin.bind(sql);
        const instrumentedSql = new Proxy(sql, {
          get(target, prop, receiver) {
            if (prop === 'begin') {
              return (...args: Parameters<typeof sql.begin>) => {
                beginCalls++;
                return origBegin(...args);
              };
            }
            const val = Reflect.get(target, prop, receiver);
            return typeof val === 'function' ? val.bind(target) : val;
          },
        });

        const removed = await prunePostgresCompletionTombstones({ ...ctx, sql: instrumentedSql });
        expect(removed).toBe(5);
        expect(beginCalls).toBe(1);

        // When total completions <= maxCompletedJobs, lockless pre-check skips transaction & advisory lock completely!
        const removedAgain = await prunePostgresCompletionTombstones({
          ...ctx,
          sql: instrumentedSql,
        });
        expect(removedAgain).toBe(0);
        expect(beginCalls).toBe(1);

        const [countRow] = await sql<{ count: number }[]>`
          SELECT COUNT(*)::int AS count FROM bunqueue_completions WHERE namespace = ${namespace}
        `;
        expect(countRow.count).toBe(3);
        expect(jobId('tomb-8')).toBeDefined();
      } finally {
        await Promise.allSettled([manager.shutdownPostgres(), sql.close({ timeout: 5 })]);
      }
    }
  );
});
