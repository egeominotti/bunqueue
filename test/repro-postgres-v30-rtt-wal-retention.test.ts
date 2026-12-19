/**
 * End-to-end verification against live PostgreSQL 19.0 for Schema v30:
 * - Pillar 1: v29 -> v30 migration, unindexed `last_heartbeat`/`state_meta`, completion retention tables/triggers/backfill.
 * - Pillar 2: Zero `payload` WAL rewrites on claim, renew, updateProgress (true PG HOT update), changePriority (float/>int32), and retained ack/ackBatch.
 * - Pillar 3: O(1) `bunqueue_completions` retention tracking (0 OFFSET probes under cap, delta compaction, raw SQL trigger enforcement).
 * - Pillar 4: Serial VPC RTT consolidation (1-RTT GetJob, 1-RTT GetJobCounts, 1-RTT addJobLog/clearJobLogs, direct projection install & relative delay mutations).
 */

import { afterAll, describe, expect, test } from 'bun:test';
import { SQL, type TransactionSQL } from 'bun';
import { applyPostgresJobProjection } from '../src/application/postgres-queue-manager/batchSnapshot';
import { runDirectPush } from '../src/application/postgres-queue-manager/directAdmissions';
import {
  canApplyPostgresEventDirectly,
  PostgresDirectEvents,
} from '../src/application/postgres-queue-manager/directEvents';
import {
  runDirectPostgresMutation,
  type DirectMutationContext,
} from '../src/application/postgres-queue-manager/directMutations';
import { PostgresProjectionRefreshes } from '../src/application/postgres-queue-manager/projectionRefreshes';
import { PostgresQueueSnapshot } from '../src/application/postgres-queue-manager/snapshot';
import { PostgresQueueManager } from '../src/application/postgresQueueManager';
import { createJob, generateJobId, jobId } from '../src/domain/types/job';
import {
  PostgresQueueStore,
  type PostgresDeliveredStoreEvent,
} from '../src/infrastructure/persistence/postgres';
import { acquireCoalescedAdmissionLocks } from '../src/infrastructure/persistence/postgres/admissionLocksSql';
import { postgresAdvisoryLockName } from '../src/infrastructure/persistence/postgres/advisoryLocks';
import { postgresAdmissionLockKeys } from '../src/infrastructure/persistence/postgres/batchAdmissionSql';
import { executeClaimPreamble } from '../src/infrastructure/persistence/postgres/claimPreamble';
import {
  prunePostgresCompletionTombstones,
  sweepPostgresCompletionRetention,
} from '../src/infrastructure/persistence/postgres/completionLifecycle';
import type { PostgresContext } from '../src/infrastructure/persistence/postgres/context';
import { POSTGRES_SCHEMA_VERSION } from '../src/infrastructure/persistence/postgres/schema';
import { initializePostgresSchema } from '../src/infrastructure/persistence/postgres/schemaInitialization';
import {
  handleGetJob,
  handleGetJobCountsDurable,
} from '../src/infrastructure/server/handlers/query';
import type { HandlerContext } from '../src/infrastructure/server/types';
import {
  cleanupPostgresNamespace,
  deferred,
  eventually,
  insertPostgresWaitingJob,
  postgresManagerStore,
} from './support/postgres-event-race';

const postgresUrl = Bun.env.BUNQUEUE_TEST_POSTGRES_URL;
const namespaces: string[] = [];

function nextNs(label: string): string {
  const ns = `v30-${label}-${Date.now()}-${crypto.randomUUID().slice(0, 8)}`;
  namespaces.push(ns);
  return ns;
}

function makeCtx(
  sql: SQL,
  url: string,
  namespace: string,
  maxCompletedJobs = 100
): PostgresContext {
  return {
    sql,
    config: {
      url,
      namespace,
      brokerId: `broker-${namespace}`,
      brokerSessionId: `session-${namespace}`,
      poolSize: 2,
      leaseDurationMs: 30_000,
      pollIntervalMs: 25,
      statementTimeoutMs: 30_000,
      lockTimeoutMs: 5_000,
      idleTransactionTimeoutMs: 30_000,
      maxConcurrentOperations: 32,
      maxQueuedOperations: 64,
      maxSnapshotJobs: 10_000,
      maxSnapshotPayloadBytes: 16 * 1024 * 1024,
      maxCompletedPayloadBytes: 16 * 1024 * 1024,
      maxQueueEvents: 100,
      maxMetricDataPoints: 100,
      maxCompletedJobs,
      maxJobResults: 100,
    },
  };
}

function wrapSqlSpy(sql: SQL): {
  spied: SQL;
  queries: string[];
  beginCount: () => number;
  reset: () => void;
} {
  const queries: string[] = [];
  let begins = 0;

  const capture = (first: unknown): void => {
    if (Array.isArray(first) && 'raw' in first) {
      queries.push((first as TemplateStringsArray).join(' ? ').replace(/\s+/g, ' ').trim());
    }
  };

  const wrap = <T extends object>(target: T): T =>
    new Proxy(target, {
      apply(fn, thisArg, args) {
        capture(args[0]);
        return Reflect.apply(fn as (...a: unknown[]) => unknown, thisArg, args);
      },
      get(obj, prop, receiver) {
        if (prop === 'begin') {
          return (...args: unknown[]) => {
            begins++;
            const cbIdx = typeof args[0] === 'function' ? 0 : 1;
            const origCb = args[cbIdx] as (tx: TransactionSQL) => Promise<unknown>;
            const wrappedArgs = [...args];
            wrappedArgs[cbIdx] = (tx: TransactionSQL) => origCb(wrap(tx));
            return (obj as unknown as { begin: (...a: unknown[]) => unknown }).begin(
              ...wrappedArgs
            );
          };
        }
        if (prop === 'unsafe') {
          return (query: string, params?: unknown[]) => {
            queries.push(query.replace(/\s+/g, ' ').trim());
            return (obj as unknown as { unsafe: (q: string, p?: unknown[]) => unknown }).unsafe(
              query,
              params
            );
          };
        }
        const value = Reflect.get(obj, prop, receiver);
        return typeof value === 'function' ? value.bind(obj) : value;
      },
    });

  return {
    spied: wrap(sql),
    queries,
    beginCount: () => begins,
    reset: () => {
      queries.length = 0;
      begins = 0;
    },
  };
}

async function withIsolatedDatabase(run: (sql: SQL, url: string) => Promise<void>) {
  const admin = new SQL(postgresUrl!, { max: 1 });
  const name = `bq_v30_${Date.now()}_${crypto.randomUUID().replaceAll('-', '').slice(0, 12)}`;
  const url = new URL(postgresUrl!);
  url.pathname = `/${name}`;
  let created = false;
  try {
    await admin.unsafe(`CREATE DATABASE "${name}"`).simple();
    created = true;
    const sql = new SQL(url.toString(), { max: 2 });
    try {
      await run(sql, url.toString());
    } finally {
      await sql.close({ timeout: 5 });
    }
  } finally {
    if (created) await admin.unsafe(`DROP DATABASE "${name}" WITH (FORCE)`).simple();
    await admin.close({ timeout: 5 });
  }
}

afterAll(async () => {
  if (!postgresUrl) return;
  for (const ns of namespaces) await cleanupPostgresNamespace(postgresUrl, ns);
});

describe.skipIf(!postgresUrl)(
  'PostgreSQL Schema v30 RTT consolidation, WAL elimination & O(1) completion retention',
  () => {
    test('1. upgrades v29 -> v30+ cleanly, backfills completion retention state, and repairs trigger drift', async () => {
      expect(POSTGRES_SCHEMA_VERSION).toBeGreaterThanOrEqual(30);
      await withIsolatedDatabase(async (sql, url) => {
        const ctx = makeCtx(sql, url, 'mig-v30');
        await initializePostgresSchema(ctx);

        // Simulate a v29 database with existing completion rows and lacking v30 objects
        await sql
          .unsafe(
            `
            DELETE FROM bunqueue_schema_migrations WHERE version >= 30;
            INSERT INTO bunqueue_schema_migrations (version, applied_at, min_compatible_version)
            VALUES (29, 1000, 29) ON CONFLICT (version) DO NOTHING;
            DROP TRIGGER IF EXISTS bunqueue_completions_track_retention_insert ON bunqueue_completions;
            DROP TRIGGER IF EXISTS bunqueue_completions_track_retention_delete ON bunqueue_completions;
            DROP TABLE IF EXISTS bunqueue_completion_retention_deltas;
            DROP TABLE IF EXISTS bunqueue_completion_retention_state;
            ALTER TABLE bunqueue_jobs DROP COLUMN IF EXISTS last_heartbeat;
            ALTER TABLE bunqueue_jobs DROP COLUMN IF EXISTS state_meta;
            INSERT INTO bunqueue_completions (namespace, job_id, queue, completed_at, result)
            VALUES
              ('ns-alpha', 'c1', 'q', 100, NULL),
              ('ns-alpha', 'c2', 'q', 200, NULL),
              ('ns-alpha', 'c3', 'q', 300, NULL),
              ('ns-beta',  'b1', 'q', 100, NULL);
          `
          )
          .simple();

        // Upgrade v29 -> v30
        await initializePostgresSchema(ctx);

        const [ver] = await sql<{ version: number }[]>`
          SELECT MAX(version) AS version FROM bunqueue_schema_migrations
        `;
        expect(Number(ver.version)).toBe(POSTGRES_SCHEMA_VERSION);

        const stateRows = await sql<Array<{ namespace: string; total_count: string }>>`
          SELECT namespace, total_count::text
          FROM bunqueue_completion_retention_state
          ORDER BY namespace
        `;
        expect([...stateRows]).toEqual([
          { namespace: 'ns-alpha', total_count: '3' },
          { namespace: 'ns-beta', total_count: '1' },
        ]);

        // Verify unindexed nullable overlay columns on bunqueue_jobs
        const cols = await sql<
          Array<{ column_name: string; data_type: string; is_nullable: string }>
        >`
          SELECT column_name, data_type, is_nullable
          FROM information_schema.columns
          WHERE table_schema = current_schema()
            AND table_name = 'bunqueue_jobs'
            AND column_name IN ('last_heartbeat', 'state_meta')
          ORDER BY column_name
        `;
        expect([...cols]).toEqual([
          { column_name: 'last_heartbeat', data_type: 'bigint', is_nullable: 'YES' },
          { column_name: 'state_meta', data_type: 'bytea', is_nullable: 'YES' },
        ]);

        // Verify triggers exist and track live mutations + drift repair works (including PL/pgSQL helpers)
        await sql
          .unsafe(
            `DROP TRIGGER bunqueue_completions_track_retention_delete ON bunqueue_completions;
             DROP FUNCTION bunqueue_add_job_log(text, text, text, text, bigint);`
          )
          .simple();
        await initializePostgresSchema(ctx);
        const triggers = await sql<Array<{ tgname: string }>>`
          SELECT tgname FROM pg_trigger
          WHERE tgrelid = to_regclass('bunqueue_completions')
            AND NOT tgisinternal AND tgenabled = 'O'
          ORDER BY tgname
        `;
        expect(triggers.map((t) => t.tgname)).toEqual([
          'bunqueue_completions_track_retention_delete',
          'bunqueue_completions_track_retention_insert',
        ]);
        const [repairedFn] = await sql<Array<{ present: boolean }>>`
          SELECT to_regprocedure('bunqueue_add_job_log(text,text,text,text,bigint)') IS NOT NULL AS present
        `;
        expect(repairedFn.present).toBe(true);
      });
    }, 30_000);

    test('2. updateProgress triggers true PG HOT update and zero payload rewrite across claim/renew/progress/priority/ack', async () => {
      const ns = nextNs('hot-wal');
      const manager = new PostgresQueueManager({
        postgres: {
          url: postgresUrl!,
          namespace: ns,
          brokerId: 'v30-hot-broker',
          poolSize: 1,
          pollIntervalMs: 60_000,
        },
      });
      const sql = new SQL(postgresUrl!, { max: 2 });
      try {
        await manager.waitUntilReady();
        const mgrSql = postgresManagerStore(manager).context.sql;
        const bigBlob = 'X'.repeat(4096);
        const pushed = await manager.push('hot-q', {
          data: { blob: bigBlob, seq: 1 },
          priority: 1,
        });

        const readPayloadHex = async (id: string) => {
          const [row] = await sql<Array<{ payload_hex: string; has_meta: boolean }>>`
            SELECT encode(payload, 'hex') AS payload_hex, state_meta IS NOT NULL AS has_meta
            FROM bunqueue_jobs WHERE namespace = ${ns} AND id = ${id}
          `;
          return row;
        };

        const initial = await readPayloadHex(String(pushed.id));
        expect(initial.has_meta).toBe(false);

        // A) changePriority with fractional & >int32 priority + lifo=true (no payload rewrite!)
        expect(await manager.changePriority(pushed.id, 3.5, true)).toBe(true);
        const afterFloatPrio = await readPayloadHex(String(pushed.id));
        expect(afterFloatPrio.payload_hex).toBe(initial.payload_hex);
        expect(afterFloatPrio.has_meta).toBe(true);
        const fetchedFloat = await manager.getJob(pushed.id);
        expect(fetchedFloat?.priority).toBe(3.5);
        expect(fetchedFloat?.lifo).toBe(true);

        expect(await manager.changePriority(pushed.id, 3_000_000_000, false)).toBe(true);
        const fetchedBigPrio = await manager.getJob(pushed.id);
        expect(fetchedBigPrio?.priority).toBe(3_000_000_000);
        expect(fetchedBigPrio?.lifo).toBe(false);
        expect((await readPayloadHex(String(pushed.id))).payload_hex).toBe(initial.payload_hex);

        // B) claim (no payload rewrite!)
        const claimed = await manager.pullWithLock(
          'hot-q',
          'w-hot',
          0,
          30_000,
          undefined,
          undefined,
          undefined,
          'gpu-hot-node'
        );
        expect(claimed.job?.id).toBe(pushed.id);
        expect(claimed.job?.processedBy).toBe('gpu-hot-node');
        expect(claimed.job?.priority).toBe(3_000_000_000);
        expect((await readPayloadHex(String(pushed.id))).payload_hex).toBe(initial.payload_hex);

        // C) renewMany / heartbeatDurable (no payload rewrite, no state_meta rewrite!)
        const [metaBeforeRenew] = await sql<Array<{ meta_hex: string; hb: string | null }>>`
          SELECT encode(state_meta, 'hex') AS meta_hex, last_heartbeat::text AS hb
          FROM bunqueue_jobs WHERE namespace = ${ns} AND id = ${String(pushed.id)}
        `;
        await Bun.sleep(15);
        expect(await manager.heartbeatDurable(pushed.id, claimed.token!, 45_000)).toBe(true);
        const [metaAfterRenew] = await sql<
          Array<{ payload_hex: string; meta_hex: string; hb: string | null }>
        >`
          SELECT encode(payload, 'hex') AS payload_hex, encode(state_meta, 'hex') AS meta_hex,
                 last_heartbeat::text AS hb
          FROM bunqueue_jobs WHERE namespace = ${ns} AND id = ${String(pushed.id)}
        `;
        expect(metaAfterRenew.payload_hex).toBe(initial.payload_hex);
        expect(metaAfterRenew.meta_hex).toBe(metaBeforeRenew.meta_hex);
        expect(Number(metaAfterRenew.hb)).toBeGreaterThan(Number(metaBeforeRenew.hb));
        const fetchedRenewed = await manager.getJob(pushed.id);
        expect(fetchedRenewed?.lastHeartbeat).toBe(Number(metaAfterRenew.hb));
        expect(fetchedRenewed?.processedBy).toBe('gpu-hot-node');

        // D) updateProgress -> TRUE PG HOT UPDATE (`n_tup_hot_upd` increments!) + zero payload rewrite
        const readHotUpdates = async () => {
          await mgrSql`SELECT pg_stat_force_next_flush()`;
          await mgrSql`SELECT 1`;
          await sql`SELECT pg_stat_clear_snapshot()`;
          const [stat] = await sql<Array<{ hot: string }>>`
            SELECT COALESCE(n_tup_hot_upd, 0)::text AS hot
            FROM pg_stat_user_tables WHERE relname = 'bunqueue_jobs'
          `;
          return Number(stat?.hot ?? 0);
        };
        const hotBefore = await readHotUpdates();
        for (let pct = 10; pct <= 50; pct += 10) {
          expect(await manager.updateProgress(pushed.id, pct, `step-${pct}`)).toBe(true);
        }
        const hotAfter = await readHotUpdates();
        expect(hotAfter).toBeGreaterThan(hotBefore);
        expect((await readPayloadHex(String(pushed.id))).payload_hex).toBe(initial.payload_hex);
        const fetchedProg = await manager.getJob(pushed.id);
        expect(fetchedProg?.progress).toBe(50);
        expect(fetchedProg?.progressMessage).toBe('step-50');
        expect(fetchedProg?.processedBy).toBe('gpu-hot-node');

        // E) ack (retained, removeOnComplete: false) -> zero payload rewrite!
        await manager.ack(pushed.id, { answer: 42 }, claimed.token!, { removeOnComplete: false });
        expect((await readPayloadHex(String(pushed.id))).payload_hex).toBe(initial.payload_hex);
        const fetchedDone = await manager.getJob(pushed.id);
        expect(fetchedDone?.progress).toBe(100);
        expect(fetchedDone?.processedBy).toBe('gpu-hot-node');
        expect(fetchedDone?.completedAt).not.toBeNull();
        expect(fetchedDone?.timeline.map((e) => e.state)).toContain('completed');
        expect(await manager.getResultAsync(pushed.id)).toEqual({ answer: 42 });

        // F) ackBatchWithResults (mixed retained + removed) preserves retained without payload rewrite
        const batchJobs = await Promise.all([
          manager.push('hot-q', { data: { k: 'keep', pad: bigBlob }, removeOnComplete: false }),
          manager.push('hot-q', { data: { k: 'drop', pad: bigBlob }, removeOnComplete: true }),
        ]);
        const keepBefore = (await readPayloadHex(String(batchJobs[0].id))).payload_hex;
        const pulled = await manager.pullBatchWithLock('hot-q', 2, 'w-batch', 0, 30_000);
        expect(pulled.jobs).toHaveLength(2);
        await manager.ackBatchWithResults(
          pulled.jobs.map((j, idx) => ({ id: j.id, token: pulled.tokens[idx], result: { idx } }))
        );
        expect((await readPayloadHex(String(batchJobs[0].id))).payload_hex).toBe(keepBefore);
        expect(await manager.getJob(batchJobs[1].id)).toBeNull();

        // G) Full-payload write (`updateJobData`) clears `state_meta` & `last_heartbeat` to NULL cleanly
        const editJob = await manager.push('hot-q', { data: { v: 1 }, priority: 2 });
        expect(await manager.changePriority(editJob.id, 7.25, true)).toBe(true);
        expect(await manager.updateJobData(editJob.id, { v: 2 })).toBe(true);
        const [afterFull] = await sql<Array<{ has_meta: boolean; has_hb: boolean }>>`
          SELECT state_meta IS NOT NULL AS has_meta, last_heartbeat IS NOT NULL AS has_hb
          FROM bunqueue_jobs WHERE namespace = ${ns} AND id = ${String(editJob.id)}
        `;
        expect(afterFull).toEqual({ has_meta: false, has_hb: false });
        const fetchedEdited = await manager.getJob(editJob.id);
        expect(fetchedEdited?.data).toEqual({ v: 2 });
        expect(fetchedEdited?.priority).toBe(7.25);
        expect(fetchedEdited?.lifo).toBe(true);
      } finally {
        await Promise.allSettled([manager.shutdownPostgres(), sql.close({ timeout: 5 })]);
      }
    }, 30_000);

    test('3. addJobLog and clearJobLogs run in 1 autocommit RTT and enforce keepLogs=0, 1, 3 & concurrency', async () => {
      const ns = nextNs('logs-rtt');
      const store = new PostgresQueueStore({
        url: postgresUrl!,
        namespace: ns,
        brokerId: 'v30-logs-broker',
        pollIntervalMs: 60_000,
      });
      try {
        await store.initialize();
        const j = createJob(generateJobId(), 'log-q', { data: { ok: true } });
        await store.insert(j);

        const origSql = store.context.sql;
        const { spied, queries, beginCount, reset } = wrapSqlSpy(origSql);
        const logQueries = () =>
          queries.filter((q) =>
            /bunqueue_add_job_log|bunqueue_clear_job_logs|bunqueue_job_logs|bunqueue_jobs/i.test(q)
          );
        store.context.sql = spied;
        try {
          // Missing job returns false in 1 statement, 0 BEGINs
          reset();
          expect(await store.addLog(jobId('missing-job'), 'nope', 'info', 3)).toBe(false);
          expect(logQueries().length).toBe(1);
          expect(beginCount()).toBe(0);

          // keepLogs = 3: 5 sequential adds each use 1 autocommit statement and retain newest 3
          for (let i = 1; i <= 5; i++) {
            reset();
            expect(await store.addLog(j.id, `msg-${i}`, 'info', 3)).toBe(true);
            expect(logQueries().length).toBe(1);
            expect(beginCount()).toBe(0);
          }
          expect((await store.getLogs(j.id)).map((l) => l.message)).toEqual([
            'msg-3',
            'msg-4',
            'msg-5',
          ]);

          // keepLogs = 1: keeps only the newly added log
          reset();
          expect(await store.addLog(j.id, 'only-one', 'warn', 1)).toBe(true);
          expect(logQueries().length).toBe(1);
          expect((await store.getLogs(j.id)).map((l) => l.message)).toEqual(['only-one']);

          // keepLogs = 0: deletes all logs and returns true
          reset();
          expect(await store.addLog(j.id, 'dropped', 'error', 0)).toBe(true);
          expect(logQueries().length).toBe(1);
          expect(await store.getLogs(j.id)).toEqual([]);

          // Concurrent adds with keepLogs = 3 serialize via FOR UPDATE and keep exactly 3 logs
          await Promise.all(
            Array.from({ length: 12 }, (_, idx) => store.addLog(j.id, `conc-${idx}`, 'info', 3))
          );
          const concLogs = await store.getLogs(j.id);
          expect(concLogs).toHaveLength(3);

          // clearLogs with keepLogs = 1 and clearLogs(all) each take 1 autocommit statement
          reset();
          await store.clearLogs(j.id, 1);
          expect(logQueries().length).toBe(1);
          expect(beginCount()).toBe(0);
          expect(await store.getLogs(j.id)).toHaveLength(1);

          reset();
          await store.clearLogs(j.id);
          expect(logQueries().length).toBe(1);
          expect(beginCount()).toBe(0);
          expect(await store.getLogs(j.id)).toEqual([]);
        } finally {
          store.context.sql = origSql;
        }
      } finally {
        await store.close();
      }
    }, 30_000);

    test('4. O(1) completion retention executes 0 OFFSET probes under cap, compacts deltas, and enforces cap after raw SQL inserts', async () => {
      const ns = nextNs('comp-o1');
      const store = new PostgresQueueStore({
        url: postgresUrl!,
        namespace: ns,
        brokerId: 'v30-comp-broker',
        maxCompletedJobs: 10,
      });
      const sql = new SQL(postgresUrl!, { max: 2 });
      try {
        await store.initialize();
        const origSql = store.context.sql;
        const { spied, queries, reset } = wrapSqlSpy(origSql);
        store.context.sql = spied;
        try {
          reset();
          for (let i = 0; i < 5; i++) {
            const j = createJob(generateJobId(), 'comp-q', {
              data: { i },
              removeOnComplete: true,
            });
            await store.insert(j);
            const [claimed] = await store.claim('comp-q', 1, 'w1', 30_000);
            const res = await store.complete(claimed.job.id, claimed.token, { ok: i }, true);
            expect(res.applied).toBe(true);
            expect(res.completionOverflow).toBe(false);
          }
          // ZERO OFFSET probes on bunqueue_completions when under cap!
          const offsetProbes = queries.filter(
            (q) => /FROM\s+bunqueue_completions/i.test(q) && /OFFSET/i.test(q)
          );
          expect(offsetProbes).toEqual([]);
        } finally {
          store.context.sql = origSql;
        }

        // Periodic sweep under cap compacts deltas into bunqueue_completion_retention_state
        expect(await sweepPostgresCompletionRetention(makeCtx(sql, postgresUrl!, ns, 10))).toBe(0);
        const [compacted] = await sql<Array<{ total_count: string; delta_count: string }>>`
          SELECT
            (SELECT total_count::text FROM bunqueue_completion_retention_state WHERE namespace = ${ns}) AS total_count,
            (SELECT COUNT(*)::text FROM bunqueue_completion_retention_deltas WHERE namespace = ${ns}) AS delta_count
        `;
        expect(compacted).toEqual({ total_count: '5', delta_count: '0' });

        // Raw SQL inserts fire statement trigger -> prune immediately sees 5 + 10 = 15 > 10 and prunes 5!
        await sql`
          INSERT INTO bunqueue_completions (namespace, job_id, queue, completed_at, result)
          SELECT ${ns}, 'raw-comp-' || i::text, 'comp-q', 1_000_000 + i::bigint, NULL
          FROM generate_series(1, 10) AS i
        `;
        const pruned = await prunePostgresCompletionTombstones(makeCtx(sql, postgresUrl!, ns, 10));
        expect(pruned).toBe(5);
        const [afterPrune] = await sql<Array<{ actual: string; tracked: string; deltas: string }>>`
          SELECT
            (SELECT COUNT(*)::text FROM bunqueue_completions WHERE namespace = ${ns}) AS actual,
            (SELECT total_count::text FROM bunqueue_completion_retention_state WHERE namespace = ${ns}) AS tracked,
            (SELECT COUNT(*)::text FROM bunqueue_completion_retention_deltas WHERE namespace = ${ns}) AS deltas
        `;
        expect(afterPrune).toEqual({ actual: '10', tracked: '10', deltas: '0' });
      } finally {
        await Promise.allSettled([store.close(), sql.close({ timeout: 5 })]);
      }
    }, 30_000);

    test('5. GetJob, GetJobCountsDurable, changeDelay/promote/moveActiveToWait consolidate VPC RTTs cleanly', async () => {
      const ns = nextNs('vpc-queries');
      const manager = new PostgresQueueManager({
        postgres: {
          url: postgresUrl!,
          namespace: ns,
          brokerId: 'v30-queries-broker',
          pollIntervalMs: 5_000,
        },
      });
      try {
        await manager.waitUntilReady();
        const pushed = await manager.push('q-rtt', { data: { hello: 'world' } });
        const claimed = await manager.pullWithLock('q-rtt', 'w-rtt', 0, 30_000);
        await manager.ack(pushed.id, { done: 99 }, claimed.token!, { removeOnComplete: false });
        const delayed = await manager.push('q-rtt', { data: { d: 1 }, delay: 60_000 });

        const store = postgresManagerStore(manager);
        const origSql = store.context.sql;
        const { spied, queries, reset } = wrapSqlSpy(origSql);
        const handlerCtx = { queueManager: manager } as unknown as HandlerContext;
        store.context.sql = spied;
        try {
          // A) handleGetJob -> 1 PG query (joined projection)
          reset();
          const getRes = await handleGetJob({ cmd: 'GetJob', id: String(pushed.id) }, handlerCtx);
          expect(getRes.ok).toBe(true);
          expect((getRes as { job?: { state?: string; returnvalue?: unknown } }).job?.state).toBe(
            'completed'
          );
          expect(
            (getRes as { job?: { state?: string; returnvalue?: unknown } }).job?.returnvalue
          ).toEqual({ done: 99 });
          const getJobQueries = queries.filter((q) =>
            /bunqueue_jobs|bunqueue_completions/i.test(q)
          );
          expect(getJobQueries.length).toBe(1);

          // B) handleGetJobCountsDurable -> 1 PG query on 1 connection
          reset();
          const countsRes = await handleGetJobCountsDurable(
            { cmd: 'GetJobCounts', queue: 'q-rtt' },
            handlerCtx
          );
          expect(countsRes.ok).toBe(true);
          expect(
            (countsRes as { counts?: { completed?: number; delayed?: number } }).counts
          ).toMatchObject({ completed: 1, delayed: 1 });
          const countQueries = queries.filter((q) => /bunqueue_jobs|bunqueue_queue_state/i.test(q));
          expect(countQueries.length).toBe(1);

          // C) promote & changeDelay: 0 standalone `SELECT ... clock_timestamp() ... AS now` and 0 post-commit projection reloads
          reset();
          expect(await manager.promote(delayed.id)).toBe(true);
          const standaloneNow = queries.filter((q) =>
            /^SELECT\s+floor\(extract\(epoch\s+from\s+clock_timestamp\(\)\)/i.test(q)
          );
          const projectionReloads = queries.filter((q) =>
            /LEFT\s+JOIN\s+bunqueue_completions/i.test(q)
          );
          expect(standaloneNow).toEqual([]);
          expect(projectionReloads).toEqual([]);
          expect(await manager.getJobState(delayed.id)).toBe('waiting');

          reset();
          expect(await manager.changeDelay(delayed.id, 15_000)).toBe(true);
          expect(
            queries.filter((q) =>
              /^SELECT\s+floor\(extract\(epoch\s+from\s+clock_timestamp\(\)\)/i.test(q)
            )
          ).toEqual([]);
          expect(queries.filter((q) => /LEFT\s+JOIN\s+bunqueue_completions/i.test(q))).toEqual([]);
          expect(await manager.getJobState(delayed.id)).toBe('delayed');
        } finally {
          store.context.sql = origSql;
        }
      } finally {
        await manager.shutdownPostgres();
      }
    }, 30_000);

    test('6. concurrent exclusive claims under concurrency_limit never overshoot active cap', async () => {
      const ns = nextNs('conc-limit');
      const manager = new PostgresQueueManager({
        postgres: {
          url: postgresUrl!,
          namespace: ns,
          brokerId: 'v30-conc-broker',
          poolSize: 16,
          pollIntervalMs: 5_000,
        },
      });
      try {
        await manager.waitUntilReady();
        await manager.setConcurrencyDurable('q-conc', 2);
        await manager.pushBatch(
          'q-conc',
          Array.from({ length: 16 }, (_, i) => ({ data: { i } }))
        );
        const results = await Promise.all(
          Array.from({ length: 16 }, (_, i) => manager.pullWithLock('q-conc', `w-${i}`, 0, 30_000))
        );
        const claimed = results.filter((r) => r.job !== null);
        expect(claimed).toHaveLength(2);
      } finally {
        await manager.shutdownPostgres();
      }
    }, 30_000);

    test('7. acquireCoalescedAdmissionLocks acquires all requested locks regardless of sampleClock or empty tiers', async () => {
      const ns = nextNs('advisory-locks');
      const sql = new SQL(postgresUrl!, { max: 4 });
      const ctx = makeCtx(sql, postgresUrl!, ns);
      const readAdvisoryLocks = async (tx: TransactionSQL) => {
        const rows = await tx<Array<{ mode: string; cnt: number }>>`
          SELECT mode, COUNT(*)::int AS cnt
          FROM pg_locks
          WHERE pid = pg_backend_pid() AND locktype = 'advisory'
          GROUP BY mode
        `;
        let shared = 0;
        let exclusive = 0;
        for (const row of rows) {
          if (row.mode === 'ShareLock') shared += Number(row.cnt);
          else if (row.mode === 'ExclusiveLock') exclusive += Number(row.cnt);
        }
        return { shared, exclusive, total: shared + exclusive };
      };

      try {
        // (a) queues only, sampleClock: false -> must acquire 1 shared advisory lock
        await sql.begin(async (tx) => {
          const res = await acquireCoalescedAdmissionLocks(tx, ctx, {
            queues: ['q1'],
            sampleClock: false,
          });
          expect(res.now).toBeNull();
          expect(await readAdvisoryLocks(tx)).toEqual({ shared: 1, exclusive: 0, total: 1 });
        });

        // (b) admissionJobs only, sampleClock: false -> must acquire exclusive advisory locks
        const admJob = createJob(jobId('adm-only-1'), 'q1', {
          data: { ok: true },
          customId: 'custom-adm-1',
          uniqueKey: 'uniq-adm-1',
        });
        const expectedAdmKeys = postgresAdmissionLockKeys([admJob]).length;
        expect(expectedAdmKeys).toBe(2);
        await sql.begin(async (tx) => {
          const res = await acquireCoalescedAdmissionLocks(tx, ctx, {
            admissionJobs: [admJob],
            sampleClock: false,
          });
          expect(res.now).toBeNull();
          expect(await readAdvisoryLocks(tx)).toEqual({
            shared: 0,
            exclusive: expectedAdmKeys,
            total: expectedAdmKeys,
          });
        });

        // (c) upstream queues only with sampleClock: true (downstream 4 arrays empty)
        await sql.begin(async (tx) => {
          const res = await acquireCoalescedAdmissionLocks(tx, ctx, {
            queues: ['q-only-clock'],
            sampleClock: true,
          });
          expect(typeof res.now).toBe('number');
          expect(await readAdvisoryLocks(tx)).toEqual({ shared: 1, exclusive: 0, total: 1 });
        });

        // (d) middle tier flowParentIds only with sampleClock: false AND sampleClock: true
        for (const sampleClock of [false, true]) {
          await sql.begin(async (tx) => {
            const res = await acquireCoalescedAdmissionLocks(tx, ctx, {
              flowParentIds: [jobId('flow-only-parent')],
              sampleClock,
            });
            if (sampleClock) expect(typeof res.now).toBe('number');
            else expect(res.now).toBeNull();
            expect(await readAdvisoryLocks(tx)).toEqual({ shared: 0, exclusive: 1, total: 1 });
          });
        }

        // (e) all 5 lock categories populated with sampleClock: false AND sampleClock: true
        const allJob = createJob(jobId('adm-all-1'), 'q1', {
          data: { all: true },
          customId: 'custom-all-1',
          uniqueKey: 'uniq-all-1',
        });
        const expectedAllExclusive = 1 + 1 + 1 + postgresAdmissionLockKeys([allJob]).length;
        for (const sampleClock of [false, true]) {
          await sql.begin(async (tx) => {
            const res = await acquireCoalescedAdmissionLocks(tx, ctx, {
              queues: ['q1', 'q2'],
              groupCapacities: [{ queue: 'q1', groupId: 'g1' }],
              dependencyIds: [jobId('dep-all-1')],
              flowParentIds: [jobId('flow-all-1')],
              admissionJobs: [allJob],
              sampleClock,
            });
            if (sampleClock) expect(typeof res.now).toBe('number');
            else expect(res.now).toBeNull();
            expect(await readAdvisoryLocks(tx)).toEqual({
              shared: 2,
              exclusive: expectedAllExclusive,
              total: 2 + expectedAllExclusive,
            });
          });
        }

        // (f) clock_timestamp() must execute strictly AFTER lock acquisition completes
        const heldLockName = postgresAdvisoryLockName('queue-lifecycle', ns, 'q-order');
        const holderLocked = deferred<void>();
        const releaseHolder = deferred<void>();
        let releasedAtMs = 0;

        const holder = sql.begin(async (tx) => {
          await tx`SELECT pg_advisory_xact_lock(hashtextextended(${heldLockName}, 0))`;
          holderLocked.resolve();
          await releaseHolder.promise;
          const [clockRow] = await tx<Array<{ now: string }>>`
            SELECT floor(extract(epoch from clock_timestamp()) * 1000)::bigint::text AS now
          `;
          releasedAtMs = Number(clockRow.now);
        });

        await holderLocked.promise;
        const waiter = sql.begin(async (tx) => {
          return await acquireCoalescedAdmissionLocks(tx, ctx, {
            queues: ['q-order'],
            sampleClock: true,
          });
        });

        const blocked = await eventually(async () => {
          const [row] = await sql<Array<{ cnt: number }>>`
            SELECT COUNT(*)::int AS cnt FROM pg_locks
            WHERE locktype = 'advisory' AND NOT granted
          `;
          return Number(row?.cnt ?? 0) >= 1;
        });
        expect(blocked).toBe(true);
        await Bun.sleep(40);
        releaseHolder.resolve();
        const [, waiterRes] = await Promise.all([holder, waiter]);
        expect(waiterRes.now).not.toBeNull();
        expect(waiterRes.now!).toBeGreaterThanOrEqual(releasedAtMs - 1);
      } finally {
        await sql.close({ timeout: 5 });
      }
    }, 30_000);

    test('8. runDirectPostgresMutation and runDirectPush preserve suppressed events and pending refreshes across null, throw, and redirect paths', async () => {
      const ns = nextNs('direct-mut-recovery');
      const store = new PostgresQueueStore({
        url: postgresUrl!,
        namespace: ns,
        brokerId: 'v30-dm-broker',
        pollIntervalMs: 60_000,
      });
      try {
        await store.initialize();
        const j1 = createJob(generateJobId(), 'q-dm', { data: { k: 1 }, priority: 1 });
        const j2 = createJob(generateJobId(), 'q-dm', { data: { k: 2 }, priority: 2 });
        await store.insert(j1);
        await store.insert(j2);

        const initialProjs = await store.loadJobProjections([{ id: j1.id, queue: 'q-dm' }]);
        const initialRow = initialProjs.get(j1.id)!.row!;

        const snapshot = new PostgresQueueSnapshot(100, 100);
        const activeTokens = new Map<typeof j1.id, string>();
        const directEvents = new PostgresDirectEvents();
        const projectionRefreshes = new PostgresProjectionRefreshes(
          (requests) => store.loadJobProjections(requests),
          (id, projection) => applyPostgresJobProjection(snapshot, activeTokens, id, projection),
          () => undefined,
          50
        );
        snapshot.put(initialRow);

        const ctx: DirectMutationContext = {
          snapshot,
          activeTokens,
          directEvents,
          projectionRefreshes,
          invalidateQueueRefreshes: () => undefined,
          detachClient: () => undefined,
          forgetToken: (id) => {
            activeTokens.delete(id);
          },
          refreshJob: async (id, queue = '', ownWrite = false) => {
            await projectionRefreshes.refreshNow(id, queue, ownWrite);
          },
        };

        let commitSeq = 100;
        const deliverRemoteEvent = (
          id: typeof j1.id,
          eventId: number,
          job: typeof j1,
          state: 'waiting' | 'prioritized' | 'delayed'
        ): 'skip' | 'apply' | 'refresh' => {
          const event: PostgresDeliveredStoreEvent = {
            id: eventId,
            commitSeq: ++commitSeq,
            queue: job.queue,
            type: 'priority-changed',
            jobId: id,
            occurredAt: Date.now(),
            job,
            state,
          };
          const status = directEvents.onEventDelivered(event);
          return canApplyPostgresEventDirectly(
            event,
            status,
            directEvents.hasInFlightDirect(id),
            projectionRefreshes.has(id),
            activeTokens.has(id)
          );
        };

        try {
          // (d) Pre-existing pending refresh displaced by beginDirect before execute() returns null
          await store.changePriorityWithResult(j1.id, 44, false);
          projectionRefreshes.request(j1.id, 'q-dm');
          expect(projectionRefreshes.has(j1.id)).toBe(true);
          expect(await runDirectPostgresMutation(ctx, j1.id, async () => null)).toBe(false);
          expect(projectionRefreshes.has(j1.id)).toBe(true);

          // Also verify runDirectPush preserves pre-existing pending refresh on throw
          const pushCtx = {
            projectionRefreshes,
            directEvents,
            snapshot,
            invalidateQueueRefreshes: () => undefined,
            refreshJob: async (id: typeof j1.id, queue: string) => {
              await projectionRefreshes.refreshNow(id, queue, true);
            },
            refreshJobs: async (ids: readonly (typeof j1.id)[], queue: string) => {
              await projectionRefreshes.refreshManyNow(
                ids.map((id) => ({ id, queue })),
                true
              );
            },
          };
          await expect(
            runDirectPush(pushCtx, j1.id, 'q-dm', async () => {
              throw new Error('push failed');
            })
          ).rejects.toThrow('push failed');
          expect(projectionRefreshes.has(j1.id)).toBe(true);

          // Start background refresher and confirm displaced pending refresh converges snapshot
          projectionRefreshes.start();
          expect(await eventually(() => snapshot.get(j1.id)?.job.priority === 44)).toBe(true);
          await projectionRefreshes.drain();

          // (a) Remote event delivered while execute() returns null (false)
          const nullResult = await runDirectPostgresMutation(ctx, j1.id, async () => {
            const remote = await store.changePriorityWithResult(j1.id, 11, false);
            expect(remote).not.toBeNull();
            const action = deliverRemoteEvent(
              j1.id,
              remote!.eventId,
              remote!.row.job,
              remote!.row.state as 'waiting' | 'prioritized' | 'delayed'
            );
            expect(action).toBe('skip');
            return null;
          });
          expect(nullResult).toBe(false);
          expect(await eventually(() => snapshot.get(j1.id)?.job.priority === 11)).toBe(true);
          await projectionRefreshes.drain();

          // (b) Remote event delivered while execute() throws
          await expect(
            runDirectPostgresMutation(ctx, j1.id, async () => {
              const remote = await store.changePriorityWithResult(j1.id, 22, false);
              expect(remote).not.toBeNull();
              const action = deliverRemoteEvent(
                j1.id,
                remote!.eventId,
                remote!.row.job,
                remote!.row.state as 'waiting' | 'prioritized' | 'delayed'
              );
              expect(action).toBe('skip');
              throw new Error('transient pg error');
            })
          ).rejects.toThrow('transient pg error');
          expect(await eventually(() => snapshot.get(j1.id)?.job.priority === 22)).toBe(true);
          await projectionRefreshes.drain();

          // (c) Remote event delivered while execute() redirects to different outcome.row.job.id
          const redirectResult = await runDirectPostgresMutation(ctx, j1.id, async () => {
            const remote = await store.changePriorityWithResult(j1.id, 33, false);
            expect(remote).not.toBeNull();
            const action = deliverRemoteEvent(
              j1.id,
              remote!.eventId,
              remote!.row.job,
              remote!.row.state as 'waiting' | 'prioritized' | 'delayed'
            );
            expect(action).toBe('skip');
            const successor = await store.changePriorityWithResult(j2.id, 55, false);
            expect(successor).not.toBeNull();
            return successor!;
          });
          expect(redirectResult).toBe(true);
          expect(snapshot.get(j2.id)?.job.priority).toBe(55);
          expect(await eventually(() => snapshot.get(j1.id)?.job.priority === 33)).toBe(true);
        } finally {
          projectionRefreshes.close();
          await projectionRefreshes.drain();
        }
      } finally {
        await store.close();
      }
    }, 30_000);

    test('9. executeClaimPreamble reads post-lock snapshot after FOR SHARE wait, handles fresh queue inserts, and checks paused TTL expiry consistently', async () => {
      const ns = nextNs('claim-preamble');
      const store = new PostgresQueueStore({
        url: postgresUrl!,
        namespace: ns,
        brokerId: 'v30-preamble-broker',
        poolSize: 6,
        pollIntervalMs: 60_000,
      });
      const observerSql = new SQL(postgresUrl!, { max: 2 });
      try {
        await store.initialize();
        const ctx = store.context;

        // (a) Concurrent FOR SHARE blocked behind FOR UPDATE must observe post-lock committed LIFO job
        await store.pause('q-epq', true);
        const txALocked = deferred<void>();
        const releaseTxA = deferred<void>();
        const lifoNow = Date.now() - 5_000;
        const lifoJob = createJob(
          generateJobId(),
          'q-epq',
          {
            data: { lifo: true },
            lifo: true,
          },
          lifoNow
        );

        const txA = ctx.sql.begin(async (tx) => {
          await tx`
            SELECT queue FROM bunqueue_queue_state
            WHERE namespace = ${ns} AND queue = 'q-epq'
            FOR UPDATE
          `;
          txALocked.resolve();
          await releaseTxA.promise;
          await insertPostgresWaitingJob(tx, ns, lifoJob);
          await tx`
            UPDATE bunqueue_queue_state
            SET paused = FALSE
            WHERE namespace = ${ns} AND queue = 'q-epq'
          `;
        });

        await txALocked.promise;
        const txB = ctx.sql.begin(async (tx) => {
          return await executeClaimPreamble(tx, ctx, {
            queue: 'q-epq',
            exclusive: false,
            minWaitMs: 0,
          });
        });

        const txBBlocked = await eventually(async () => {
          const [row] = await observerSql<Array<{ cnt: number }>>`
            SELECT COUNT(*)::int AS cnt
            FROM pg_locks
            WHERE NOT granted AND locktype = 'transactionid'
          `;
          return Number(row?.cnt ?? 0) >= 1;
        });
        expect(txBBlocked).toBe(true);
        releaseTxA.resolve();
        const [, preambleB] = await Promise.all([txA, txB]);
        expect(preambleB.state.paused).toBe(false);
        expect(preambleB.hasLifo).toBe(true);

        // (b) Fresh queue (queueRow.queue === null) where concurrent tx inserts queue + LIFO job before commit
        const freshInserted = deferred<void>();
        const releaseFresh = deferred<void>();
        const freshNow = Date.now() - 5_000;
        const freshLifo = createJob(
          generateJobId(),
          'q-fresh',
          {
            data: { fresh: true },
            lifo: true,
          },
          freshNow
        );

        const freshTxA = ctx.sql.begin(async (tx) => {
          await tx`
            INSERT INTO bunqueue_queue_state (namespace, queue, paused)
            VALUES (${ns}, 'q-fresh', FALSE)
          `;
          await insertPostgresWaitingJob(tx, ns, freshLifo);
          freshInserted.resolve();
          await releaseFresh.promise;
        });

        await freshInserted.promise;
        const freshTxB = ctx.sql.begin(async (tx) => {
          return await executeClaimPreamble(tx, ctx, {
            queue: 'q-fresh',
            exclusive: false,
            minWaitMs: 0,
          });
        });

        const freshBlocked = await eventually(async () => {
          const [row] = await observerSql<Array<{ cnt: number }>>`
            SELECT COUNT(*)::int AS cnt
            FROM pg_locks
            WHERE NOT granted AND locktype = 'transactionid'
          `;
          return Number(row?.cnt ?? 0) >= 1;
        });
        expect(freshBlocked).toBe(true);
        releaseFresh.resolve();
        const [, freshPreamble] = await Promise.all([freshTxA, freshTxB]);
        expect(freshPreamble.state.queue).toBe('q-fresh');
        expect(freshPreamble.state.paused).toBe(false);
        expect(freshPreamble.hasLifo).toBe(true);

        // (c) Paused queue TTL expiry parity between exclusive=true and exclusive=false
        await store.pause('q-paused-ttl', true);
        const expiredNow = Date.now() - 10_000;
        const expiredJob = createJob(
          generateJobId(),
          'q-paused-ttl',
          {
            data: { expired: true },
            ttl: 100,
          },
          expiredNow
        );
        await ctx.sql.begin(async (tx) => {
          await insertPostgresWaitingJob(tx, ns, expiredJob);
        });

        const sharedPaused = await ctx.sql.begin(async (tx) => {
          return await executeClaimPreamble(tx, ctx, {
            queue: 'q-paused-ttl',
            exclusive: false,
            minWaitMs: 0,
          });
        });
        const exclusivePaused = await ctx.sql.begin(async (tx) => {
          return await executeClaimPreamble(tx, ctx, {
            queue: 'q-paused-ttl',
            exclusive: true,
            minWaitMs: 0,
          });
        });
        expect(sharedPaused.state.paused).toBe(true);
        expect(exclusivePaused.state.paused).toBe(true);
        expect(sharedPaused.hasExpiredTtl).toBe(true);
        expect(exclusivePaused.hasExpiredTtl).toBe(true);
      } finally {
        await Promise.allSettled([store.close(), observerSql.close({ timeout: 5 })]);
      }
    }, 30_000);

    test('10. cleanupPostgresNamespace removes rows from v30 completion retention state and deltas tables', async () => {
      const ns = nextNs('cleanup-v30');
      const store = new PostgresQueueStore({
        url: postgresUrl!,
        namespace: ns,
        brokerId: 'v30-cleanup-broker',
        maxCompletedJobs: 100,
      });
      const sql = new SQL(postgresUrl!, { max: 2 });
      try {
        await store.initialize();
        for (let i = 0; i < 2; i++) {
          const j = createJob(generateJobId(), 'q-clean', {
            data: { i },
            removeOnComplete: true,
          });
          await store.insert(j);
          const [claimed] = await store.claim('q-clean', 1, 'w-clean', 30_000);
          await store.complete(claimed.job.id, claimed.token, { ok: i }, true);
          if (i === 0) {
            // Compact first delta into state table; second completion leaves a live delta row too
            await sweepPostgresCompletionRetention(makeCtx(sql, postgresUrl!, ns, 100));
          }
        }
        await store.close();

        await cleanupPostgresNamespace(postgresUrl!, ns);
        const [counts] = await sql<Array<{ completions: number; deltas: number; state: number }>>`
          SELECT
            (SELECT COUNT(*)::int FROM bunqueue_completions WHERE namespace = ${ns}) AS completions,
            (SELECT COUNT(*)::int FROM bunqueue_completion_retention_deltas WHERE namespace = ${ns}) AS deltas,
            (SELECT COUNT(*)::int FROM bunqueue_completion_retention_state WHERE namespace = ${ns}) AS state
        `;
        expect(counts).toEqual({ completions: 0, deltas: 0, state: 0 });
      } finally {
        await Promise.allSettled([store.close(), sql.close({ timeout: 5 })]);
      }
    }, 30_000);
  }
);
