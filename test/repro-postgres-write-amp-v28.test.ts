/**
 * Regression tests for PostgreSQL schema v28 redundant-index removal and background sweep
 * round-trip / scan optimizations (stock PostgreSQL 17-19, zero extensions required):
 * 1. Fresh & v27 -> v28 migration drops 5 unused/redundant/HOT-blocking indexes.
 * 2. prunePostgresGroupStates uses 1 RTT when idle, skips UPDATE-before-DELETE for policyless
 *    groups, and skips DELETE for policy-holding groups while preserving MVCC active-job safety.
 * 3. sweepPostgresEventRetention discovers over-cap queues from retention state/deltas without
 *    scanning bunqueue_events when under cap, and trims over-cap queues accurately.
 * 4. drainDuePostgresCrons uses 1 SQL RTT when idle (inlined clock_timestamp()) and drains due
 *    crons accurately.
 */

import { afterAll, describe, expect, test } from 'bun:test';
import { SQL, type TransactionSQL } from 'bun';
import { encodePostgresValue } from '../src/infrastructure/persistence/postgres/codec';
import type { PostgresContext } from '../src/infrastructure/persistence/postgres/context';
import { drainDuePostgresCrons } from '../src/infrastructure/persistence/postgres/cronBatch';
import { prunePostgresGroupStates } from '../src/infrastructure/persistence/postgres/groupStateRetention';
import { POSTGRES_SCHEMA_VERSION } from '../src/infrastructure/persistence/postgres/schema';
import { initializePostgresSchema } from '../src/infrastructure/persistence/postgres/schemaInitialization';
import { sweepPostgresEventRetention } from '../src/infrastructure/persistence/postgres/telemetry';
import type { ResolvedPostgresStorageConfig } from '../src/infrastructure/persistence/postgres/types';
import { cleanupPostgresNamespace } from './support/postgres-event-race';

const postgresUrl = Bun.env.BUNQUEUE_TEST_POSTGRES_URL;
const namespaces: string[] = [];

const DROPPED_PG_INDEXES = [
  'bunqueue_workers_broker_idx',
  'bunqueue_workers_queue_idx',
  'bunqueue_group_state_rotation_idx',
  'bunqueue_job_streams_created_idx',
  'bunqueue_event_prune_watermarks_pending_commit_idx',
] as const;

function nextNs(prefix: string): string {
  const ns = `v28-${prefix}-${Date.now()}-${crypto.randomUUID().slice(0, 8)}`;
  namespaces.push(ns);
  return ns;
}

function makeCtx(sql: SQL, url: string, namespace: string, maxQueueEvents = 100): PostgresContext {
  return {
    sql,
    config: {
      url,
      namespace,
      brokerId: `broker-${namespace}`,
      poolSize: 2,
      leaseDurationMs: 30_000,
      pollIntervalMs: 25,
      maxQueueEvents,
      maxMetricDataPoints: 100,
      maxCompletedJobs: 100,
      maxJobResults: 100,
    } as ResolvedPostgresStorageConfig,
  };
}

function wrapSqlSpy(sql: SQL): { spied: SQL; queries: string[]; reset: () => void } {
  const queries: string[] = [];

  const captureTagged = (first: unknown): void => {
    if (Array.isArray(first) && 'raw' in first) {
      queries.push((first as TemplateStringsArray).join(' ? ').replace(/\s+/g, ' ').trim());
    }
  };

  const wrapRunner = <T extends object>(target: T): T =>
    new Proxy(target, {
      apply(fn, thisArg, args) {
        captureTagged(args[0]);
        return Reflect.apply(fn as (...a: unknown[]) => unknown, thisArg, args);
      },
      get(obj, prop, receiver) {
        if (prop === 'begin') {
          return (...args: unknown[]) => {
            const cbIndex = typeof args[0] === 'function' ? 0 : 1;
            const origCb = args[cbIndex] as (tx: TransactionSQL) => Promise<unknown>;
            const wrappedArgs = [...args];
            wrappedArgs[cbIndex] = (tx: TransactionSQL) => origCb(wrapRunner(tx));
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
    spied: wrapRunner(sql),
    queries,
    reset: () => {
      queries.length = 0;
    },
  };
}

async function withIsolatedDatabase(run: (sql: SQL, url: string) => Promise<void>) {
  const admin = new SQL(postgresUrl!, { max: 1 });
  const name = `bq_v28_${Date.now()}_${crypto.randomUUID().replaceAll('-', '').slice(0, 12)}`;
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
  for (const ns of namespaces) {
    await cleanupPostgresNamespace(postgresUrl, ns);
  }
});

describe.skipIf(!postgresUrl)(
  'PostgreSQL schema v28 write-amp & background sweep optimizations',
  () => {
    test('schema v28 omits 5 redundant indexes and v27 -> current migration drops them cleanly', async () => {
      expect(POSTGRES_SCHEMA_VERSION).toBeGreaterThanOrEqual(28);
      await withIsolatedDatabase(async (sql, url) => {
        const ctx = makeCtx(sql, url, 'schema-v28');
        await initializePostgresSchema(ctx);

        const indexExists = async (names: readonly string[]) => {
          const rows = await sql<{ indexname: string }[]>`
          SELECT indexname FROM pg_indexes
          WHERE schemaname = current_schema()
            AND indexname = ANY(${sql.array([...names], 'TEXT')})
        `;
          return rows.map((r) => r.indexname);
        };

        expect(await indexExists(DROPPED_PG_INDEXES)).toEqual([]);

        // Simulate v27 DB that still has all 5 legacy indexes
        await sql`DELETE FROM bunqueue_schema_migrations WHERE version >= 28`;
        await sql`
        INSERT INTO bunqueue_schema_migrations (version, applied_at, min_compatible_version)
        VALUES (27, ${Date.now()}, 27)
        ON CONFLICT (version) DO NOTHING
      `;
        await sql
          .unsafe(
            `CREATE INDEX bunqueue_workers_queue_idx ON bunqueue_workers USING GIN(queues);
           CREATE INDEX bunqueue_workers_broker_idx ON bunqueue_workers(namespace, broker_id, client_id);
           CREATE INDEX bunqueue_group_state_rotation_idx ON bunqueue_group_state(namespace, queue, last_served, group_id);
           CREATE INDEX bunqueue_job_streams_created_idx ON bunqueue_job_streams(namespace, created_at);
           CREATE INDEX bunqueue_event_prune_watermarks_pending_commit_idx
             ON bunqueue_event_prune_watermarks(namespace, transaction_id) WHERE commit_seq IS NULL;`
          )
          .simple();
        expect((await indexExists(DROPPED_PG_INDEXES)).length).toBe(5);

        // Upgrading drops all 5 legacy indexes and takes fast path on second init
        await initializePostgresSchema(ctx);
        expect(await indexExists(DROPPED_PG_INDEXES)).toEqual([]);
        const [ver] = await sql<{ version: number }[]>`
        SELECT MAX(version) AS version FROM bunqueue_schema_migrations
      `;
        expect(Number(ver.version)).toBe(POSTGRES_SCHEMA_VERSION);
        await initializePostgresSchema(ctx);
      });
    });

    test('prunePostgresGroupStates uses 1 RTT when idle and avoids UPDATE-before-DELETE waste', async () => {
      const sql = new SQL(postgresUrl!, { max: 2 });
      const ns = nextNs('group-prune');
      try {
        const baseCtx = makeCtx(sql, postgresUrl!, ns);
        await initializePostgresSchema(baseCtx);
        const { spied, queries, reset } = wrapSqlSpy(sql);
        const ctx = makeCtx(spied, postgresUrl!, ns);

        // 1. Idle namespace: single SQL round-trip (inlined AS MATERIALIZED clock_timestamp())
        reset();
        expect(await prunePostgresGroupStates(ctx)).toBe(0);
        expect(queries.length).toBe(1);
        expect(queries[0]).toMatch(/WITH\s+clock\s+AS\s+MATERIALIZED\b/i);

        // 2. Policyless inactive group: direct DELETE, zero UPDATE statements
        await sql`
        INSERT INTO bunqueue_group_state (namespace, queue, group_id, last_served)
        VALUES (${ns}, 'q1', 'policyless-g', 1000)
      `;
        reset();
        expect(await prunePostgresGroupStates(ctx)).toBe(1);
        expect(queries.some((q) => /^UPDATE\s+bunqueue_group_state\b/i.test(q))).toBe(false);
        expect(queries.some((q) => /^DELETE\s+FROM\s+bunqueue_group_state\b/i.test(q))).toBe(true);

        // 3. Policy-holding inactive group: UPDATE last_served = NULL only, zero DELETE statements
        await sql`
        INSERT INTO bunqueue_group_state (namespace, queue, group_id, paused, last_served)
        VALUES (${ns}, 'q1', 'paused-g', TRUE, 2000)
      `;
        reset();
        expect(await prunePostgresGroupStates(ctx)).toBe(0);
        expect(queries.some((q) => /^UPDATE\s+bunqueue_group_state\b/i.test(q))).toBe(true);
        expect(queries.some((q) => /^DELETE\s+FROM\s+bunqueue_group_state\b/i.test(q))).toBe(false);
        const [pausedRow] = await sql<{ paused: boolean; last_served: string | null }[]>`
        SELECT paused, last_served FROM bunqueue_group_state
        WHERE namespace = ${ns} AND queue = 'q1' AND group_id = 'paused-g'
      `;
        expect(pausedRow).toEqual({ paused: true, last_served: null });

        // 4. Active-job group is never deleted or reset
        const now = Date.now();
        await sql`
        INSERT INTO bunqueue_jobs (namespace, id, queue, payload, state, run_at, created_at, group_id)
        VALUES (${ns}, 'active-job-1', 'q1', ${encodePostgresValue({ ok: true })}, 'waiting', ${now}, ${now}, 'busy-g')
      `;
        await sql`
        INSERT INTO bunqueue_group_state (namespace, queue, group_id, last_served)
        VALUES (${ns}, 'q1', 'busy-g', 3000)
      `;
        expect(await prunePostgresGroupStates(ctx)).toBe(0);
        const [busyRow] = await sql<{ last_served: string | number | bigint | null }[]>`
        SELECT last_served FROM bunqueue_group_state
        WHERE namespace = ${ns} AND queue = 'q1' AND group_id = 'busy-g'
      `;
        expect(Number(busyRow.last_served)).toBe(3000);
      } finally {
        await sql.close({ timeout: 5 });
      }
    });

    test('sweepPostgresEventRetention reads retention counters instead of scanning bunqueue_events', async () => {
      const sql = new SQL(postgresUrl!, { max: 2 });
      const ns = nextNs('event-sweep');
      try {
        const baseCtx = makeCtx(sql, postgresUrl!, ns, 5);
        await initializePostgresSchema(baseCtx);

        for (let i = 0; i < 3; i++) {
          await sql`
          INSERT INTO bunqueue_events (namespace, queue, event_type, job_id, occurred_at)
          VALUES (${ns}, 'under-cap', 'pushed', ${`u-${i}`}, ${Date.now() + i})
        `;
        }
        for (let i = 0; i < 7; i++) {
          await sql`
          INSERT INTO bunqueue_events (namespace, queue, event_type, job_id, occurred_at)
          VALUES (${ns}, 'over-cap', 'pushed', ${`o-${i}`}, ${Date.now() + i})
        `;
        }

        const { spied, queries, reset } = wrapSqlSpy(sql);
        const ctx = makeCtx(spied, postgresUrl!, ns, 5);

        reset();
        const removed = await sweepPostgresEventRetention(ctx);
        expect(removed).toBe(2);
        // Discovery query must read retention state/deltas, never GROUP BY on bunqueue_events
        expect(queries[0]).not.toMatch(/FROM\s+bunqueue_events\b/i);
        expect(queries[0]).toMatch(/bunqueue_event_retention_state/i);

        // Second sweep with all queues <= cap must touch bunqueue_events 0 times
        reset();
        expect(await sweepPostgresEventRetention(ctx)).toBe(0);
        expect(queries.length).toBe(1);
        expect(queries[0]).not.toMatch(/FROM\s+bunqueue_events\b/i);
      } finally {
        await sql.close({ timeout: 5 });
      }
    });

    test('drainDuePostgresCrons uses 1 SQL RTT when idle and drains due crons across chunks', async () => {
      const sql = new SQL(postgresUrl!, { max: 2 });
      const ns = nextNs('cron-rtt');
      try {
        const baseCtx = makeCtx(sql, postgresUrl!, ns);
        await initializePostgresSchema(baseCtx);
        const { spied, queries, reset } = wrapSqlSpy(sql);
        const ctx = makeCtx(spied, postgresUrl!, ns);

        // Idle poll: single SQL round-trip (inlined AS MATERIALIZED clock_timestamp())
        reset();
        expect(await drainDuePostgresCrons(ctx)).toBe(0);
        expect(queries.length).toBe(1);
        expect(queries[0]).toMatch(/WITH\s+clock\s+AS\s+MATERIALIZED\b/i);
        expect(queries[0]).toMatch(/clock_timestamp/i);

        // Multi-chunk drain (> 100 crons exercises chunk 2 keyset cursor + cutoffNow reuse)
        const past = Date.now() - 5_000;
        for (let i = 1; i <= 105; i++) {
          const cron = {
            name: `cron-${String(i).padStart(3, '0')}`,
            queue: 'cron-q',
            data: { i },
            schedule: null,
            repeatEvery: 60_000,
            priority: 0,
            nextRun: past + i,
            executions: 0,
            maxLimit: null,
            timezone: 'UTC',
            preventOverlap: false,
            skipMissedOnRestart: false,
            skipIfNoWorker: false,
          };
          await sql`
          INSERT INTO bunqueue_crons (namespace, name, payload, next_run, executions, max_limit, updated_at)
          VALUES (${ns}, ${cron.name}, ${encodePostgresValue(cron)}, ${cron.nextRun}, 0, NULL, ${past})
        `;
        }

        reset();
        expect(await drainDuePostgresCrons(ctx, 103)).toBe(103);
        // Chunk 1 uses MATERIALIZED clock_timestamp; chunk 2 reuses cutoffNow with keyset cursor
        expect(queries.filter((q) => /WITH\s+clock\s+AS\s+MATERIALIZED\b/i.test(q)).length).toBe(1);
        expect(queries.some((q) => /AND\s+\(next_run\s+>\s+\?/i.test(q))).toBe(true);
        expect(await drainDuePostgresCrons(ctx, 10)).toBe(2);
        expect(await drainDuePostgresCrons(ctx, 10)).toBe(0);
      } finally {
        await sql.close({ timeout: 5 });
      }
    });
  }
);
