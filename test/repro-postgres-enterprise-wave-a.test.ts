import { afterAll, describe, expect, test } from 'bun:test';
import { SQL } from 'bun';
import { PostgresQueueManager } from '../src/application/postgresQueueManager';
import { planFlows } from '../src/client/flowPlan';
import { FailureReason } from '../src/domain/types/dlq';
import { jobId, type JobId } from '../src/domain/types/job';
import type { PostgresQueueStore } from '../src/infrastructure/persistence/postgres';
import { claimPostgresJobs } from '../src/infrastructure/persistence/postgres/claims';
import { processPostgresCrons } from '../src/infrastructure/persistence/postgres/crons';
import { prunePostgresGroupStates } from '../src/infrastructure/persistence/postgres/groupStateRetention';
import { recordPostgresMetricAdditions } from '../src/infrastructure/persistence/postgres/metricWrites';
import { runPostgresTransactionWithRetry } from '../src/infrastructure/persistence/postgres/transactionRetry';
import { encodePostgresValue } from '../src/infrastructure/persistence/postgres/codec';
import { cleanupPostgresNamespace, postgresRaceContext } from './support/postgres-event-race';

const postgresUrl = Bun.env.BUNQUEUE_TEST_POSTGRES_URL;
const namespaces: string[] = [];

function createNamespace(label: string): string {
  const ns = `test-wave-a-${label}-${Date.now()}-${crypto.randomUUID()}`;
  namespaces.push(ns);
  return ns;
}

afterAll(async () => {
  if (!postgresUrl) return;
  for (const ns of namespaces) await cleanupPostgresNamespace(postgresUrl, ns);
});

describe('PostgreSQL Enterprise Wave A regressions (DLQ reload, repeat ackBatch, cron, metrics, SKIP LOCKED)', () => {
  test.skipIf(!postgresUrl)(
    'DLQ maxEntries pruning evicts pruned DLQ jobs incrementally without full-queue reloads',
    async () => {
      const namespace = createNamespace('dlq-prune');
      const brokerA = new PostgresQueueManager({
        postgres: { url: postgresUrl!, namespace, brokerId: 'dlq-a', pollIntervalMs: 25 },
      });
      const brokerB = new PostgresQueueManager({
        postgres: { url: postgresUrl!, namespace, brokerId: 'dlq-b', pollIntervalMs: 25 },
      });
      try {
        await Promise.all([brokerA.waitUntilReady(), brokerB.waitUntilReady()]);
        const queue = 'dlq-prune-q';
        await brokerA.setDlqConfigDurable(queue, { maxEntries: 3, autoRetry: false });

        async function pushAndFail(idx: number): Promise<JobId> {
          const job = await brokerA.push(queue, {
            customId: `dlq-${idx}`,
            data: { idx },
            maxAttempts: 1,
          });
          const claimed = await brokerB.pullWithLock(queue, `w-${idx}`);
          expect(claimed.job?.id).toBe(job.id);
          await brokerB.fail(job.id, `boom-${idx}`, claimed.token!);
          return job.id;
        }

        // Fill DLQ to maxEntries=3
        const initialIds: JobId[] = [];
        for (let i = 0; i < 3; i++) initialIds.push(await pushAndFail(i));

        // Instrument full-queue reloads on both brokers
        let reloadsA = 0;
        let reloadsB = 0;
        const storeA = (brokerA as unknown as { postgresStore: PostgresQueueStore }).postgresStore;
        const storeB = (brokerB as unknown as { postgresStore: PostgresQueueStore }).postgresStore;
        const origA = storeA.loadQueueReadModel.bind(storeA);
        const origB = storeB.loadQueueReadModel.bind(storeB);
        storeA.loadQueueReadModel = async (...args) => {
          reloadsA++;
          return await origA(...args);
        };
        storeB.loadQueueReadModel = async (...args) => {
          reloadsB++;
          return await origB(...args);
        };

        // Fail 4 more jobs -> triggers oldest-first DLQ eviction on every failure
        for (let i = 3; i < 7; i++) await pushAndFail(i);

        const deadline = Date.now() + 5_000;
        while (
          (brokerA.getDlq(queue).length !== 3 || brokerB.getDlq(queue).length !== 3) &&
          Date.now() < deadline
        ) {
          await Bun.sleep(25);
        }

        expect(reloadsA).toBe(0);
        expect(reloadsB).toBe(0);
        expect(brokerA.getDlq(queue)).toHaveLength(3);
        expect(brokerB.getDlq(queue)).toHaveLength(3);
        expect(await brokerB.getJob(initialIds[0])).toBeNull();
      } finally {
        await Promise.allSettled([brokerA.shutdownPostgres(), brokerB.shutdownPostgres()]);
      }
    }
  );

  test.skipIf(!postgresUrl)(
    'ackBatch on a repeatable job does not trigger a full-queue read-model reload',
    async () => {
      const namespace = createNamespace('repeat-ackb');
      const manager = new PostgresQueueManager({
        postgres: { url: postgresUrl!, namespace, brokerId: 'repeat-a', pollIntervalMs: 25 },
      });
      try {
        await manager.waitUntilReady();
        const queue = 'repeat-ackb-q';
        const job = await manager.push(queue, {
          data: { n: 1 },
          repeat: { every: 60_000, limit: 2 },
        });
        const claimed = await manager.pullWithLock(queue, 'w-repeat');
        expect(claimed.job?.id).toBe(job.id);

        let fullReloads = 0;
        const store = (manager as unknown as { postgresStore: PostgresQueueStore }).postgresStore;
        const orig = store.loadQueueReadModel.bind(store);
        store.loadQueueReadModel = async (...args) => {
          fullReloads++;
          return await orig(...args);
        };

        await manager.ackBatchWithResults([
          { id: job.id, result: { ok: true }, token: claimed.token! },
        ]);
        expect(fullReloads).toBe(0);

        // Repeat successor must still be visible in the local snapshot
        const counts = manager.getQueueJobCounts(queue);
        expect(counts.delayed + counts.waiting).toBe(1);
      } finally {
        await manager.shutdownPostgres();
      }
    }
  );

  test.skipIf(!postgresUrl)(
    'processPostgresCrons ignores exhausted next_run = 0 schedules instead of firing infinitely',
    async () => {
      const namespace = createNamespace('cron-zero');
      const manager = new PostgresQueueManager({
        postgres: { url: postgresUrl!, namespace, brokerId: 'cron-zero-a', pollIntervalMs: 25 },
      });
      const sql = new SQL(postgresUrl!, { max: 1 });
      try {
        await manager.waitUntilReady();
        const ctx = postgresRaceContext(manager, sql);
        await manager.shutdownPostgres();

        const exhaustedCron = {
          name: 'exhausted-cron',
          queue: 'cron-zero-q',
          data: { exhausted: true },
          schedule: '0 0 29 2 *',
          repeatEvery: null,
          priority: 0,
          timezone: null,
          nextRun: 0,
          executions: 1,
          maxLimit: null,
          uniqueKey: null,
          dedup: null,
          skipMissedOnRestart: false,
          skipIfNoWorker: false,
          preventOverlap: false,
          jobOptions: undefined,
        };
        await sql`
          INSERT INTO bunqueue_crons (namespace, name, payload, next_run, executions, max_limit, updated_at)
          VALUES (
            ${namespace},
            ${exhaustedCron.name},
            ${encodePostgresValue(exhaustedCron)},
            0,
            1,
            NULL,
            ${Date.now()}
          )
        `;

        const fired = await processPostgresCrons(ctx);
        expect(fired).toBe(0);
        const [jobCount] = await sql<{ count: number }[]>`
          SELECT COUNT(*)::int AS count FROM bunqueue_jobs WHERE namespace = ${namespace}
        `;
        expect(jobCount.count).toBe(0);
      } finally {
        await Promise.allSettled([manager.shutdownPostgres(), sql.close({ timeout: 5 })]);
      }
    }
  );

  test.skipIf(!postgresUrl)(
    'selectGroupedCandidates skips a row-locked top group job and claims the next unlocked group job',
    async () => {
      const namespace = createNamespace('group-skiplocked');
      const manager = new PostgresQueueManager({
        postgres: { url: postgresUrl!, namespace, brokerId: 'grp-skip-a', pollIntervalMs: 25 },
      });
      const lockSql = new SQL(postgresUrl!, { max: 1 });
      const claimSql = new SQL(postgresUrl!, { max: 2 });
      try {
        await manager.waitUntilReady();
        const ctx = postgresRaceContext(manager, claimSql);
        const queue = 'grp-skip-q';
        const jobA = await manager.push(queue, { data: { g: 'a' }, groupId: 'group-a' });
        const jobB = await manager.push(queue, { data: { g: 'b' }, groupId: 'group-b' });

        // Hold an external FOR UPDATE lock on jobA (simulating updateJobData/changePriority)
        let releaseLock!: () => void;
        const lockHeld = new Promise<void>((resolve) => {
          void lockSql.begin(async (tx) => {
            await tx`
              SELECT id FROM bunqueue_jobs
              WHERE namespace = ${namespace} AND id = ${String(jobA.id)}
              FOR UPDATE
            `;
            resolve();
            await new Promise<void>((done) => {
              releaseLock = done;
            });
          });
        });
        await lockHeld;

        try {
          const claimed = await claimPostgresJobs(ctx, {
            queue,
            count: 1,
            owner: 'worker-1',
            leaseDurationMs: 5_000,
          });
          expect(claimed).toHaveLength(1);
          expect(claimed[0].job.id).toBe(jobB.id);
        } finally {
          releaseLock();
        }
      } finally {
        await Promise.allSettled([
          manager.shutdownPostgres(),
          lockSql.close({ timeout: 5 }),
          claimSql.close({ timeout: 5 }),
        ]);
      }
    }
  );

  test.skipIf(!postgresUrl)(
    'recordPostgresMetricAdditions throttles redundant same-minute deferred bucket prune requests',
    async () => {
      const namespace = createNamespace('metric-delete');
      const manager = new PostgresQueueManager({
        postgres: { url: postgresUrl!, namespace, brokerId: 'metric-a', pollIntervalMs: 25 },
      });
      const sql = new SQL(postgresUrl!, { max: 1 });
      try {
        await manager.waitUntilReady();
        const ctx = postgresRaceContext(manager, sql);
        await manager.shutdownPostgres();

        const now = Date.now();
        await sql`
          INSERT INTO bunqueue_metric_buckets (namespace, queue, metric_type, minute, count)
          VALUES (${namespace}, 'metric-hot-q', 'completed', 1, 99)
        `;

        let pruneRequests = 0;
        await sql.begin(async (tx) => {
          const proxyTx = new Proxy(tx, {
            get(target, prop, receiver) {
              if (prop === 'array') {
                return (values: unknown[], type?: string) => {
                  if (type === 'BIGINT' && values.some((value) => value !== null)) {
                    pruneRequests++;
                  }
                  return target.array(values, type as never);
                };
              }
              const value = Reflect.get(target, prop, receiver);
              return typeof value === 'function' ? value.bind(target) : value;
            },
          });
          for (let i = 0; i < 5; i++) {
            await recordPostgresMetricAdditions(
              proxyTx as typeof tx,
              ctx,
              'completed',
              [{ queue: 'metric-hot-q', count: 10 }],
              now
            );
          }
        });
        expect(pruneRequests).toBe(1);
        const [expired] = await sql<Array<{ count: number | string | bigint }>>`
          SELECT COUNT(*) AS count FROM bunqueue_metric_buckets
          WHERE namespace = ${namespace} AND queue = 'metric-hot-q' AND minute = 1
        `;
        expect(Number(expired.count)).toBe(0);
      } finally {
        await Promise.allSettled([manager.shutdownPostgres(), sql.close({ timeout: 5 })]);
      }
    }
  );

  test.skipIf(!postgresUrl)(
    'concurrent cross-queue failParentOnFailure flows complete without 40P01 metric deadlocks',
    async () => {
      const namespace = createNamespace('cross-queue-fail');
      const manager = new PostgresQueueManager({
        postgres: { url: postgresUrl!, namespace, brokerId: 'xq-fail-a', pollIntervalMs: 25 },
      });
      try {
        await manager.waitUntilReady();
        const claims: Array<{ id: JobId; token: string }> = [];
        for (let i = 0; i < 12; i++) {
          const forward = i % 2 === 0;
          const parentQueue = forward ? 'xq-a' : 'xq-b';
          const childQueue = forward ? 'xq-b' : 'xq-a';
          const planned = planFlows([
            {
              name: `p-${i}`,
              queueName: parentQueue,
              data: { i },
              children: [
                {
                  name: `c-${i}`,
                  queueName: childQueue,
                  data: { i },
                  opts: { attempts: 1, failParentOnFailure: true },
                },
              ],
            },
          ]);
          await manager.pushFlow(planned.batch);
          const claimed = await manager.pullWithLock(childQueue, `w-${i}`);
          expect(claimed.job).not.toBeNull();
          claims.push({ id: claimed.job!.id, token: claimed.token! });
        }

        // Fail all 12 opposing cross-queue children concurrently
        await Promise.all(
          claims.map(({ id, token }) => manager.fail(id, FailureReason.ExplicitFail, token))
        );
        expect(jobId(String(claims[0].id))).toBeDefined();
      } finally {
        await manager.shutdownPostgres();
      }
    }
  );

  test.skipIf(!postgresUrl)(
    'processPostgresCrons isolates a poison-pill cron row so healthy sibling crons still fire',
    async () => {
      const namespace = createNamespace('cron-poison');
      const manager = new PostgresQueueManager({
        postgres: { url: postgresUrl!, namespace, brokerId: 'cron-poison-a', pollIntervalMs: 25 },
      });
      const sql = new SQL(postgresUrl!, { max: 1 });
      try {
        await manager.waitUntilReady();
        const ctx = postgresRaceContext(manager, sql);
        await manager.shutdownPostgres();

        const past = Date.now() - 5_000;
        // 1. Insert a poison-pill cron with corrupted msgpack payload
        await sql`
          INSERT INTO bunqueue_crons (namespace, name, payload, next_run, executions, max_limit, updated_at)
          VALUES (${namespace}, 'a-poison-cron', ${Buffer.from([0xc1, 0xff, 0xff])}, ${past}, 0, NULL, ${past})
        `;
        // 2. Insert a valid sibling due cron that sorts after 'a-poison-cron'
        const goodPayload = encodePostgresValue({
          name: 'z-healthy-cron',
          queue: 'healthy-cron-q',
          data: { ok: true },
          schedule: null,
          repeatEvery: 60_000,
          priority: 0,
          timezone: null,
          nextRun: past,
          executions: 0,
          maxLimit: null,
          skipMissedOnRestart: true,
          skipIfNoWorker: false,
          preventOverlap: false,
        });
        await sql`
          INSERT INTO bunqueue_crons (namespace, name, payload, next_run, executions, max_limit, updated_at)
          VALUES (${namespace}, 'z-healthy-cron', ${goodPayload}, ${past}, 0, NULL, ${past})
        `;

        const fired = await processPostgresCrons(ctx, 100);
        expect(fired).toBe(1);
        const [jobRow] = await sql<{ count: number }[]>`
          SELECT COUNT(*)::int AS count FROM bunqueue_jobs
          WHERE namespace = ${namespace} AND queue = 'healthy-cron-q'
        `;
        expect(jobRow.count).toBe(1);
      } finally {
        await Promise.allSettled([manager.shutdownPostgres(), sql.close({ timeout: 5 })]);
      }
    }
  );

  test.skipIf(!postgresUrl)(
    'pruneInactiveGroups preserves last_served when a live job exists for the group',
    async () => {
      const namespace = createNamespace('group-retention');
      const manager = new PostgresQueueManager({
        postgres: { url: postgresUrl!, namespace, brokerId: 'group-ret-a', pollIntervalMs: 25 },
      });
      const sql = new SQL(postgresUrl!, { max: 1 });
      try {
        await manager.waitUntilReady();
        const queue = 'group-ret-q';
        await manager.push(queue, { data: { i: 1 }, groupId: 'g-live' });
        const ctx = postgresRaceContext(manager, sql);
        await manager.shutdownPostgres();

        // Seed a policy-bearing group row with an old last_served timestamp while a live job exists
        const oldServed = Date.now() - 86_400_000;
        await sql`
          INSERT INTO bunqueue_group_state (namespace, queue, group_id, concurrency_limit, last_served)
          VALUES (${namespace}, ${queue}, 'g-live', 2, ${oldServed})
          ON CONFLICT (namespace, queue, group_id)
          DO UPDATE SET concurrency_limit = 2, last_served = ${oldServed}
        `;

        await prunePostgresGroupStates(ctx);
        const [row] = await sql<{ last_served: string | number | null }[]>`
          SELECT last_served FROM bunqueue_group_state
          WHERE namespace = ${namespace} AND queue = ${queue} AND group_id = 'g-live'
        `;
        expect(Number(row?.last_served)).toBe(oldServed);
      } finally {
        await Promise.allSettled([manager.shutdownPostgres(), sql.close({ timeout: 5 })]);
      }
    }
  );

  test.skipIf(!postgresUrl)(
    'rolled-back metric transaction does not poison context-scoped bucket prune cache',
    async () => {
      const namespace = createNamespace('metric-rollback');
      const manager = new PostgresQueueManager({
        postgres: { url: postgresUrl!, namespace, brokerId: 'metric-rb-a', pollIntervalMs: 25 },
      });
      const sql = new SQL(postgresUrl!, { max: 1 });
      try {
        await manager.waitUntilReady();
        const ctx = postgresRaceContext(manager, sql);
        await manager.shutdownPostgres();

        let pruneRequests = 0;
        const origBegin = sql.begin.bind(sql);
        const spySql = new Proxy(sql, {
          get(target, prop, receiver) {
            if (prop === 'begin') {
              return (fn: (tx: unknown) => Promise<unknown>) =>
                origBegin(async (tx) => {
                  const proxyTx = new Proxy(tx, {
                    get(t, p, r) {
                      if (p === 'array') {
                        return (values: unknown[], type?: string) => {
                          if (type === 'BIGINT' && values.some((value) => value !== null)) {
                            pruneRequests++;
                          }
                          return t.array(values, type as never);
                        };
                      }
                      const v = Reflect.get(t, p, r);
                      return typeof v === 'function' ? v.bind(t) : v;
                    },
                  });
                  return await fn(proxyTx);
                });
            }
            const val = Reflect.get(target, prop, receiver);
            return typeof val === 'function' ? val.bind(target) : val;
          },
        });
        const spyCtx = { ...ctx, sql: spySql };
        const now = Date.now();

        // First transaction stages recordPostgresMetricAdditions then throws -> rolls back!
        await expect(
          runPostgresTransactionWithRetry(spyCtx, async (tx) => {
            await recordPostgresMetricAdditions(
              tx,
              spyCtx,
              'completed',
              [{ queue: 'rb-q', count: 1 }],
              now
            );
            throw new Error('force rollback');
          })
        ).rejects.toThrow('force rollback');
        expect(pruneRequests).toBe(1);

        // Next transaction in the SAME minute MUST still request prune because the first rolled back!
        await runPostgresTransactionWithRetry(spyCtx, async (tx) => {
          await recordPostgresMetricAdditions(
            tx,
            spyCtx,
            'completed',
            [{ queue: 'rb-q', count: 1 }],
            now
          );
        });
        expect(pruneRequests).toBe(2);

        // Third transaction after commit skips redundant prune in the same minute!
        await runPostgresTransactionWithRetry(spyCtx, async (tx) => {
          await recordPostgresMetricAdditions(
            tx,
            spyCtx,
            'completed',
            [{ queue: 'rb-q', count: 1 }],
            now
          );
        });
        expect(pruneRequests).toBe(2);
      } finally {
        await Promise.allSettled([manager.shutdownPostgres(), sql.close({ timeout: 5 })]);
      }
    }
  );
});
