import { afterAll, describe, expect, test } from 'bun:test';
import { SQL, type TransactionSQL } from 'bun';
import { createJob, jobId } from '../src/domain/types/job';
import { PostgresQueueStore } from '../src/infrastructure/persistence/postgres';
import {
  databaseNow,
  type PostgresContext,
} from '../src/infrastructure/persistence/postgres/context';
import { recordPostgresMetricAdditions } from '../src/infrastructure/persistence/postgres/metricWrites';
import {
  POSTGRES_SCHEMA,
  POSTGRES_SCHEMA_VERSION,
} from '../src/infrastructure/persistence/postgres/schema';
import { initializePostgresSchema } from '../src/infrastructure/persistence/postgres/schemaInitialization';
import { cleanupPostgresNamespace, deferred } from './support/postgres-event-race';
import { wrapRealPgWithFaultProxy } from './support/real-pg-fault-proxy';

const postgresUrl = Bun.env.BUNQUEUE_TEST_POSTGRES_URL;
const createdNamespaces: string[] = [];

function makeNamespace(label: string): string {
  const ns = `repro-pg-metric-deferred-${label}-${Date.now()}-${crypto.randomUUID()}`;
  createdNamespaces.push(ns);
  return ns;
}

function sumBuckets(data: readonly number[]): number {
  return data.reduce((total, value) => total + value, 0);
}

afterAll(async () => {
  if (!postgresUrl) return;
  for (const ns of createdNamespaces) {
    await cleanupPostgresNamespace(postgresUrl, ns);
  }
});

describe('PostgreSQL deferred metric commit schema & staging', () => {
  test('schema declares bunqueue_metric_pending with DEFERRABLE INITIALLY DEFERRED constraint trigger and SKIP LOCKED', () => {
    expect(POSTGRES_SCHEMA_VERSION).toBeGreaterThanOrEqual(23);
    expect(POSTGRES_SCHEMA).toContain('CREATE TABLE IF NOT EXISTS bunqueue_metric_pending');
    expect(POSTGRES_SCHEMA).toContain('prune_before BIGINT');
    expect(POSTGRES_SCHEMA).toContain('CREATE CONSTRAINT TRIGGER bunqueue_apply_metric_pending');
    expect(POSTGRES_SCHEMA).toContain('DEFERRABLE INITIALLY DEFERRED');
    expect(POSTGRES_SCHEMA).toContain('FOR UPDATE OF bucket SKIP LOCKED');
  });

  test.skipIf(!postgresUrl)(
    'defers both metric upserts and bucket pruning to COMMIT via bunqueue_metric_pending and ignores non-finite counts',
    async () => {
      const namespace = makeNamespace('staging-and-prune');
      const store = new PostgresQueueStore({
        url: postgresUrl!,
        namespace,
        brokerId: 'broker-staging',
        maxMetricDataPoints: 100,
        poolSize: 2,
      });
      try {
        await store.initialize();
        const metricCallQueries: string[] = [];
        let recording = false;
        const { sql: faultSql } = wrapRealPgWithFaultProxy(store.context.sql, {
          onQuery: (sqlText) => {
            if (recording) metricCallQueries.push(sqlText);
            return 'forward';
          },
        });
        const faultCtx: PostgresContext = { ...store.context, sql: faultSql };

        await faultSql.begin(async (tx) => {
          recording = true;
          await recordPostgresMetricAdditions(
            tx,
            faultCtx,
            'completed',
            [
              { queue: 'hot-q', count: 3 },
              { queue: 'bad-nan', count: Number.NaN },
              { queue: 'bad-inf', count: Number.POSITIVE_INFINITY },
              { queue: 'bad-zero', count: 0 },
            ],
            180_000
          );
          recording = false;

          // First call passes finite prune cutoff (minute 3 - 100 + 1 = -96) and ignores invalid counts.
          const pendingAfterFirst = await tx<
            Array<{
              queue: string;
              delta_count: number;
              prune_before: number | string | bigint | null;
            }>
          >`
            SELECT queue, delta_count, prune_before
            FROM bunqueue_metric_pending
            WHERE namespace = ${namespace}
            ORDER BY queue
          `;
          expect(pendingAfterFirst).toHaveLength(1);
          expect(pendingAfterFirst[0].queue).toBe('hot-q');
          expect(pendingAfterFirst[0].delta_count).toBe(3);
          expect(Number(pendingAfterFirst[0].prune_before)).toBe(-96);

          // Totals & buckets must NOT be mutated until COMMIT.
          const totalsBeforeCommit = await tx<Array<{ total_count: number | string | bigint }>>`
            SELECT total_count FROM bunqueue_metric_totals
            WHERE namespace = ${namespace} AND queue = 'hot-q'
          `;
          expect(totalsBeforeCommit).toHaveLength(0);

          recording = true;
          await recordPostgresMetricAdditions(
            tx,
            faultCtx,
            'completed',
            [{ queue: 'hot-q', count: 2 }],
            180_500
          );
          recording = false;

          // Same-minute second call coalesces into delta_count=5 while keeping prune_before=-96 (2nd call passes NULL).
          const pendingAfterSecond = await tx<
            Array<{
              queue: string;
              delta_count: number;
              prune_before: number | string | bigint | null;
            }>
          >`
            SELECT queue, delta_count, prune_before
            FROM bunqueue_metric_pending
            WHERE namespace = ${namespace}
            ORDER BY queue
          `;
          expect(pendingAfterSecond).toHaveLength(1);
          expect(pendingAfterSecond[0].delta_count).toBe(5);
          expect(Number(pendingAfterSecond[0].prune_before)).toBe(-96);
        });

        expect(metricCallQueries).toHaveLength(2);
        const joined = metricCallQueries.join('\n');
        expect(joined).toContain('INSERT INTO bunqueue_metric_pending');
        expect(joined).toContain('prune_before');
        expect(joined).not.toContain('DELETE FROM bunqueue_metric_buckets');
        expect(joined).not.toContain('INSERT INTO bunqueue_metric_buckets');
        expect(joined).not.toContain('INSERT INTO bunqueue_metric_totals');

        // After COMMIT, deferred constraint trigger flushed totals & buckets and cleared pending rows.
        const metrics = await store.getQueueMetrics('hot-q', 'completed');
        expect(metrics.meta.count).toBe(5);
        expect(metrics.data).toEqual([5]);
        const [remainingPending] = await store.context.sql<
          Array<{ count: number | string | bigint }>
        >`
          SELECT COUNT(*) AS count FROM bunqueue_metric_pending WHERE namespace = ${namespace}
        `;
        expect(Number(remainingPending.count)).toBe(0);
      } finally {
        await store.close();
      }
    },
    15_000
  );
});

describe('PostgreSQL deferred metric commit partition isolation (real PG)', () => {
  test.skipIf(!postgresUrl)(
    'healthy peer broker completes ACK, ACKB, and FAIL without 55P03 while another broker is idle in transaction after metric write',
    async () => {
      const namespace = makeNamespace('partition-isolation');
      const queue = 'hot-metric-q';
      const storeA = new PostgresQueueStore({
        url: postgresUrl!,
        namespace,
        brokerId: 'broker-partitioned',
        lockTimeoutMs: 250,
        poolSize: 2,
      });
      const storeB = new PostgresQueueStore({
        url: postgresUrl!,
        namespace,
        brokerId: 'broker-healthy',
        lockTimeoutMs: 250,
        poolSize: 4,
      });
      const stalledConn = new SQL(postgresUrl!, { max: 1 });
      const enteredTx = deferred<void>();
      const releaseStalledTx = deferred<'commit' | 'rollback'>();
      let stalledTxPromise: Promise<void> | null = null;

      try {
        await storeA.initialize();
        await storeB.initialize();

        await storeB.insertMany([
          createJob(jobId('m-ackb-1'), queue, { data: { k: 1 }, maxAttempts: 1 }),
          createJob(jobId('m-ackb-2'), queue, { data: { k: 2 }, maxAttempts: 1 }),
          createJob(jobId('m-ackb-3'), queue, { data: { k: 3 }, maxAttempts: 1 }),
          createJob(jobId('m-ack-4'), queue, { data: { k: 4 }, maxAttempts: 1 }),
          createJob(jobId('m-fail-5'), queue, { data: { k: 5 }, maxAttempts: 1 }),
          createJob(jobId('m-fail-6'), queue, { data: { k: 6 }, maxAttempts: 1 }),
        ]);
        const claimed = await storeB.claim(queue, 6, 'healthy-worker', 60_000);
        expect(claimed).toHaveLength(6);

        stalledTxPromise = stalledConn
          .begin(async (tx) => {
            const pgNow = await databaseNow(tx);
            await recordPostgresMetricAdditions(
              tx,
              storeA.context,
              'completed',
              [{ queue, count: 7 }],
              pgNow
            );
            await recordPostgresMetricAdditions(
              tx,
              storeA.context,
              'failed',
              [{ queue, count: 2 }],
              pgNow
            );
            enteredTx.resolve();
            const action = await releaseStalledTx.promise;
            if (action === 'rollback') throw new Error('simulated idle-in-tx partition abort');
          })
          .catch((error: unknown) => {
            if (
              error instanceof Error &&
              error.message === 'simulated idle-in-tx partition abort'
            ) {
              return;
            }
            throw error;
          });

        await enteredTx.promise;

        const batchResult = await storeB.completeMany([
          { id: claimed[0].job.id, token: claimed[0].token, result: { ok: 1 } },
          { id: claimed[1].job.id, token: claimed[1].token, result: { ok: 2 } },
          { id: claimed[2].job.id, token: claimed[2].token, result: { ok: 3 } },
        ]);
        expect(batchResult.every((item) => item.applied && item.state === 'completed')).toBe(true);

        const singleResult = await storeB.complete(
          claimed[3].job.id,
          claimed[3].token,
          { ok: 4 },
          false
        );
        expect(singleResult.applied).toBe(true);

        const fail1 = await storeB.fail({
          id: claimed[4].job.id,
          token: claimed[4].token,
          error: 'boom-1',
        });
        const fail2 = await storeB.fail({
          id: claimed[5].job.id,
          token: claimed[5].token,
          error: 'boom-2',
        });
        expect(fail1.applied && fail1.state === 'failed').toBe(true);
        expect(fail2.applied && fail2.state === 'failed').toBe(true);
        expect(storeB.health().ok).toBe(true);

        // Sum across buckets so a natural :00 minute boundary never flakes this assertion.
        const completedBeforeCommit = await storeB.getQueueMetrics(queue, 'completed');
        const failedBeforeCommit = await storeB.getQueueMetrics(queue, 'failed');
        expect(completedBeforeCommit.meta.count).toBe(4);
        expect(sumBuckets(completedBeforeCommit.data)).toBe(4);
        expect(failedBeforeCommit.meta.count).toBe(2);
        expect(sumBuckets(failedBeforeCommit.data)).toBe(2);

        releaseStalledTx.resolve('commit');
        await stalledTxPromise;
        stalledTxPromise = null;

        const completedAfterCommit = await storeB.getQueueMetrics(queue, 'completed');
        const failedAfterCommit = await storeB.getQueueMetrics(queue, 'failed');
        expect(completedAfterCommit.meta.count).toBe(11);
        expect(sumBuckets(completedAfterCommit.data)).toBe(11);
        expect(failedAfterCommit.meta.count).toBe(4);
        expect(sumBuckets(failedAfterCommit.data)).toBe(4);

        const [pending] = await storeB.context.sql<Array<{ count: number | string | bigint }>>`
          SELECT COUNT(*) AS count FROM bunqueue_metric_pending WHERE namespace = ${namespace}
        `;
        expect(Number(pending.count)).toBe(0);
      } finally {
        releaseStalledTx.resolve('rollback');
        await stalledTxPromise?.catch(() => undefined);
        await Promise.allSettled([
          storeA.close(),
          storeB.close(),
          stalledConn.close({ timeout: 5 }),
        ]);
      }
    },
    15_000
  );

  test.skipIf(!postgresUrl)(
    'partitioned pruner under maxMetricDataPoints=1 never holds mid-tx bucket locks or stalls peer event-commit',
    async () => {
      const namespace = makeNamespace('deferred-prune-isolation');
      const queue = 'prune-iso-q';
      const storeA = new PostgresQueueStore({
        url: postgresUrl!,
        namespace,
        brokerId: 'broker-pruner-partitioned',
        lockTimeoutMs: 250,
        maxMetricDataPoints: 1,
        poolSize: 2,
      });
      const storeB = new PostgresQueueStore({
        url: postgresUrl!,
        namespace,
        brokerId: 'broker-committer-healthy',
        lockTimeoutMs: 250,
        maxMetricDataPoints: 1,
        poolSize: 2,
      });
      const prunerConn = new SQL(postgresUrl!, { max: 1 });
      const prunerStaged = deferred<void>();
      const releasePruner = deferred<void>();
      let prunerTx: Promise<void> | null = null;

      try {
        await storeA.initialize();
        await storeB.initialize();

        // Seed minute 100 bucket so a minute-101 pruner under maxMetricDataPoints=1 targets minute 100.
        await storeA.context.sql.begin((tx) =>
          recordPostgresMetricAdditions(
            tx,
            storeA.context,
            'completed',
            [{ queue, count: 5 }],
            100 * 60_000
          )
        );

        // Broker A writes minute 101 (prune_before = 101) and pauses idle-in-transaction (partitioned).
        prunerTx = prunerConn.begin(async (tx) => {
          await recordPostgresMetricAdditions(
            tx,
            storeA.context,
            'completed',
            [{ queue, count: 3 }],
            101 * 60_000
          );
          prunerStaged.resolve();
          await releasePruner.promise;
        });
        await prunerStaged.promise;

        // While Broker A is idle-in-transaction, Broker B writes an event (queuing event-commit(ns))
        // AND increments minute 100 (the exact row Broker A will prune!). Must commit with zero 55P03/40P01!
        await storeB.context.sql.begin(async (tx) => {
          await tx`
            INSERT INTO bunqueue_events (namespace, queue, event_type, job_id, occurred_at, payload)
            VALUES (${namespace}, ${queue}, 'completed', 'ev-peer-100', ${100 * 60_000}, NULL)
          `;
          await recordPostgresMetricAdditions(
            tx,
            storeB.context,
            'completed',
            [{ queue, count: 2 }],
            100 * 60_000
          );
        });

        const beforePrunerCommits = await storeB.getQueueMetrics(queue, 'completed');
        expect(beforePrunerCommits.meta.count).toBe(7);
        expect(beforePrunerCommits.data).toEqual([7]);

        // Release Broker A -> at COMMIT it prunes minute 100 and retains minute 101 cleanly!
        releasePruner.resolve();
        await prunerTx;
        prunerTx = null;

        const afterPrunerCommits = await storeB.getQueueMetrics(queue, 'completed');
        expect(afterPrunerCommits.meta.count).toBe(10);
        expect(afterPrunerCommits.data).toEqual([3]);
      } finally {
        releasePruner.resolve();
        await prunerTx?.catch(() => undefined);
        await Promise.allSettled([
          storeA.close(),
          storeB.close(),
          prunerConn.close({ timeout: 5 }),
        ]);
      }
    },
    15_000
  );

  test.skipIf(!postgresUrl)(
    'handles locked expired buckets, maxMetricDataPoints=0 cleanup, multi-queue/multi-minute writes, rollback, and SAVEPOINT rollback',
    async () => {
      const namespace = makeNamespace('edge-cases');
      const queue = 'prune-skip-q';
      const store = new PostgresQueueStore({
        url: postgresUrl!,
        namespace,
        brokerId: 'broker-edge-cases',
        lockTimeoutMs: 250,
        maxMetricDataPoints: 10,
        poolSize: 2,
      });
      const zeroStore = new PostgresQueueStore({
        url: postgresUrl!,
        namespace,
        brokerId: 'broker-zero-buckets',
        lockTimeoutMs: 250,
        maxMetricDataPoints: 0,
        poolSize: 2,
      });
      const blocker = new SQL(postgresUrl!, { max: 1 });
      const lockedExpired = deferred<void>();
      const releaseExpired = deferred<void>();
      let blockerTx: Promise<void> | null = null;

      try {
        await store.initialize();
        await zeroStore.initialize();

        await blocker`
          INSERT INTO bunqueue_metric_buckets (namespace, queue, metric_type, minute, count)
          VALUES (${namespace}, ${queue}, 'completed', 1, 99)
        `;
        blockerTx = blocker.begin(async (tx) => {
          await tx`
            SELECT count FROM bunqueue_metric_buckets
            WHERE namespace = ${namespace} AND queue = ${queue} AND metric_type = 'completed' AND minute = 1
            FOR UPDATE
          `;
          lockedExpired.resolve();
          await releaseExpired.promise;
        });
        await lockedExpired.promise;

        await store.insert(createJob(jobId('skip-prune-1'), queue, { data: {} }));
        const [claimed] = await store.claim(queue, 1, 'w-prune', 60_000);
        const [res] = await store.completeMany([
          { id: claimed.job.id, token: claimed.token, result: 'ok' },
        ]);
        expect(res.applied).toBe(true);

        releaseExpired.resolve();
        await blockerTx;
        blockerTx = null;

        // maxMetricDataPoints=0 prunes pre-existing buckets at COMMIT and preserves lifetime totals.
        await zeroStore.context.sql.begin((tx) =>
          recordPostgresMetricAdditions(
            tx,
            zeroStore.context,
            'completed',
            [{ queue, count: 4 }],
            200 * 60_000
          )
        );
        const zeroMetrics = await zeroStore.getQueueMetrics(queue, 'completed');
        expect(zeroMetrics.meta.count).toBe(5);
        expect(zeroMetrics.data).toEqual([]);
        const [remainingBuckets] = await store.context.sql<
          Array<{ count: number | string | bigint }>
        >`
          SELECT COUNT(*) AS count FROM bunqueue_metric_buckets
          WHERE namespace = ${namespace} AND queue = ${queue}
        `;
        expect(Number(remainingBuckets.count)).toBe(0);

        const sql = store.context.sql;
        // Full rollback drops all staged rows.
        await expect(
          sql.begin(async (tx) => {
            await recordPostgresMetricAdditions(
              tx,
              store.context,
              'completed',
              [
                { queue: 'multi-b', count: 2 },
                { queue: 'multi-a', count: 3 },
              ],
              60_000
            );
            throw new Error('force-metric-rollback');
          })
        ).rejects.toThrow('force-metric-rollback');
        expect((await store.getQueueMetrics('multi-a', 'completed')).meta.count).toBe(0);

        // Multi-queue, multi-minute commit + SAVEPOINT / ROLLBACK TO SAVEPOINT:
        await sql.begin(async (tx) => {
          await recordPostgresMetricAdditions(
            tx,
            store.context,
            'completed',
            [
              { queue: 'multi-b', count: 2 },
              { queue: 'multi-a', count: 3 },
            ],
            60_000
          );
          await tx
            .savepoint(async (sp) => {
              await recordPostgresMetricAdditions(
                sp as unknown as TransactionSQL,
                store.context,
                'completed',
                [{ queue: 'multi-a', count: 50 }],
                180_000
              );
              throw new Error('abort-savepoint');
            })
            .catch(() => undefined);
          await recordPostgresMetricAdditions(
            tx,
            store.context,
            'completed',
            [
              { queue: 'multi-a', count: 4 },
              { queue: 'multi-b', count: 5 },
            ],
            120_000
          );
        });

        const metricsA = await store.getQueueMetrics('multi-a', 'completed');
        const metricsB = await store.getQueueMetrics('multi-b', 'completed');
        expect(metricsA.meta).toEqual({ count: 7, prevTS: 120_000, prevCount: 4 });
        expect(metricsA.data).toEqual([4, 3]);
        expect(metricsB.meta).toEqual({ count: 7, prevTS: 120_000, prevCount: 5 });
        expect(metricsB.data).toEqual([5, 2]);

        const [pending] = await sql<Array<{ count: number | string | bigint }>>`
          SELECT COUNT(*) AS count FROM bunqueue_metric_pending WHERE namespace = ${namespace}
        `;
        expect(Number(pending.count)).toBe(0);
      } finally {
        releaseExpired.resolve();
        await blockerTx?.catch(() => undefined);
        await Promise.allSettled([store.close(), zeroStore.close(), blocker.close({ timeout: 5 })]);
      }
    },
    15_000
  );

  test.skipIf(!postgresUrl)(
    'initializePostgresSchema isolates function-body tampering, repairs trigger and primary key drift, and keeps clean fast-path OID intact',
    async () => {
      const admin = new SQL(postgresUrl!, { max: 1 });
      const dbName = `bq_metric_guard_${Date.now()}_${crypto.randomUUID().replaceAll('-', '').slice(0, 10)}`;
      const url = new URL(postgresUrl!);
      url.pathname = `/${dbName}`;
      let created = false;
      try {
        await admin.unsafe(`CREATE DATABASE "${dbName}"`).simple();
        created = true;
        const sql = new SQL(url.toString(), { max: 2 });
        try {
          const store = new PostgresQueueStore({
            url: url.toString(),
            namespace: 'metric-guard',
            brokerId: 'metric-guard',
          });
          try {
            await initializePostgresSchema(store.context);
            const [oidBefore] = await sql<Array<{ oid: string }>>`
              SELECT to_regclass('bunqueue_metric_pending_pkey')::oid::text AS oid
            `;
            // Clean re-init MUST stay on catalog-only fast path without recreating PK.
            await initializePostgresSchema(store.context);
            const [oidAfterFastPath] = await sql<Array<{ oid: string }>>`
              SELECT to_regclass('bunqueue_metric_pending_pkey')::oid::text AS oid
            `;
            expect(oidAfterFastPath.oid).toBe(oidBefore.oid);

            // (a) Function-body-only tampering (trigger stays intact!) MUST be detected & repaired.
            await sql
              .unsafe(
                `CREATE OR REPLACE FUNCTION bunqueue_apply_metric_pending()
                 RETURNS TRIGGER LANGUAGE plpgsql AS $fn$ BEGIN RETURN NULL; END; $fn$;`
              )
              .simple();
            await initializePostgresSchema(store.context);
            const [bodyCheck] = await sql<Array<{ repaired: boolean }>>`
              SELECT prosrc LIKE '%bunqueue_metric_buckets%' AS repaired
              FROM pg_proc WHERE oid = to_regprocedure('bunqueue_apply_metric_pending()')
            `;
            expect(bodyCheck.repaired).toBe(true);

            // (b) Trigger + PK drift MUST be detected & repaired.
            await sql
              .unsafe(
                `DROP TRIGGER bunqueue_apply_metric_pending ON bunqueue_metric_pending;
                 ALTER TABLE bunqueue_metric_pending DROP CONSTRAINT bunqueue_metric_pending_pkey;`
              )
              .simple();
            await initializePostgresSchema(store.context);
            const [driftCheck] = await sql<Array<{ trigger_ok: boolean; pk_ok: boolean }>>`
              SELECT
                EXISTS (
                  SELECT 1 FROM pg_trigger
                  WHERE tgrelid = to_regclass('bunqueue_metric_pending')
                    AND tgname = 'bunqueue_apply_metric_pending'
                    AND tgdeferrable AND tginitdeferred
                ) AS trigger_ok,
                EXISTS (
                  SELECT 1 FROM pg_constraint
                  WHERE conrelid = to_regclass('bunqueue_metric_pending')
                    AND conname = 'bunqueue_metric_pending_pkey'
                    AND contype = 'p'
                ) AS pk_ok
            `;
            expect(driftCheck).toEqual({ trigger_ok: true, pk_ok: true });
          } finally {
            await store.close();
          }
        } finally {
          await sql.close({ timeout: 5 });
        }
      } finally {
        if (created) await admin.unsafe(`DROP DATABASE "${dbName}" WITH (FORCE)`).simple();
        await admin.close({ timeout: 5 });
      }
    },
    15_000
  );
});
