import { afterAll, describe, expect, test } from 'bun:test';
import { SQL } from 'bun';
import { PostgresQueueManager } from '../src/application/postgresQueueManager';
import type { ConcurrencyOptions } from '../src/client';
import { createJob, generateJobId } from '../src/domain/types/job';
import { PostgresQueueStore } from '../src/infrastructure/persistence/postgres';
import type { PostgresContext } from '../src/infrastructure/persistence/postgres/context';
import { POSTGRES_SCHEMA_VERSION } from '../src/infrastructure/persistence/postgres/schema';
import { initializePostgresSchema } from '../src/infrastructure/persistence/postgres/schemaInitialization';
import { prunePostgresGroupStates } from '../src/infrastructure/persistence/postgres/groupStateRetention';
import type { ResolvedPostgresStorageConfig } from '../src/infrastructure/persistence/postgres/types';
import { cleanupPostgresNamespace } from './support/postgres-event-race';

const postgresUrl = Bun.env.BUNQUEUE_TEST_POSTGRES_URL;
const namespaces: string[] = [];

function nextNamespace(prefix: string): string {
  const ns = `v7-ttl-${prefix}-${Date.now()}-${crypto.randomUUID().slice(0, 8)}`;
  namespaces.push(ns);
  return ns;
}

function makeCtx(sql: SQL, url: string, namespace: string): PostgresContext {
  return {
    sql,
    config: {
      url,
      namespace,
      brokerId: `broker-${namespace}`,
      poolSize: 2,
      leaseDurationMs: 30_000,
      pollIntervalMs: 25,
      maxQueueEvents: 100,
      maxMetricDataPoints: 100,
      maxCompletedJobs: 100,
      maxJobResults: 100,
    } as ResolvedPostgresStorageConfig,
  };
}

async function withIsolatedDatabase(run: (sql: SQL, url: string) => Promise<void>) {
  const admin = new SQL(postgresUrl!, { max: 1 });
  const name = `bq_v29_${Date.now()}_${crypto.randomUUID().replaceAll('-', '').slice(0, 12)}`;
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

describe.skipIf(!postgresUrl)('PostgreSQL v29 ConcurrencyOptions.ttlSeconds', () => {
  test('upgrades a v28 PostgreSQL database cleanly to v29 with all additive columns', async () => {
    expect(POSTGRES_SCHEMA_VERSION).toBeGreaterThanOrEqual(29);
    await withIsolatedDatabase(async (sql, url) => {
      const ctx = makeCtx(sql, url, 'schema-v29');
      await initializePostgresSchema(ctx);

      // Simulate a v28 database lacking the v29 additive columns
      await sql
        .unsafe(
          `
        DELETE FROM bunqueue_schema_migrations WHERE version >= 29;
        INSERT INTO bunqueue_schema_migrations (version, applied_at, min_compatible_version)
        VALUES (28, 1000, 28)
        ON CONFLICT (version) DO NOTHING;
        ALTER TABLE bunqueue_queue_state DROP COLUMN IF EXISTS concurrency_expires_at;
        ALTER TABLE bunqueue_group_state DROP COLUMN IF EXISTS concurrency_expires_at;
        ALTER TABLE bunqueue_group_state DROP COLUMN IF EXISTS last_worker_concurrency;
      `
        )
        .simple();

      // Upgrade v28 -> v29
      await initializePostgresSchema(ctx);

      const [ver] = await sql<{ version: number }[]>`
        SELECT MAX(version) AS version FROM bunqueue_schema_migrations
      `;
      expect(Number(ver.version)).toBe(POSTGRES_SCHEMA_VERSION);

      const cols = await sql<{ table_name: string; column_name: string; data_type: string }[]>`
        SELECT table_name, column_name, data_type
        FROM information_schema.columns
        WHERE table_schema = current_schema()
          AND (
            (table_name = 'bunqueue_queue_state' AND column_name = 'concurrency_expires_at')
            OR (
              table_name = 'bunqueue_group_state'
              AND column_name IN ('concurrency_expires_at', 'last_worker_concurrency')
            )
          )
        ORDER BY table_name, column_name
      `;
      expect([...cols]).toEqual([
        {
          table_name: 'bunqueue_group_state',
          column_name: 'concurrency_expires_at',
          data_type: 'bigint',
        },
        {
          table_name: 'bunqueue_group_state',
          column_name: 'last_worker_concurrency',
          data_type: 'bigint',
        },
        {
          table_name: 'bunqueue_queue_state',
          column_name: 'concurrency_expires_at',
          data_type: 'bigint',
        },
      ]);

      // Second init hits fast path cleanly
      await initializePostgresSchema(ctx);
    });
  }, 30_000);

  test('setGroupConcurrency with ttlSeconds caps concurrency, wakes long-polling pull on expiry, and supports tagged pulls', async () => {
    const ns = nextNamespace('group-ttl');
    // Intentionally large pollIntervalMs so wake-on-expiry is proven, not polling luck!
    const manager = new PostgresQueueManager({
      postgres: {
        url: postgresUrl!,
        namespace: ns,
        brokerId: 'group-ttl-broker',
        pollIntervalMs: 5_000,
      },
    });
    try {
      await manager.waitUntilReady();
      const q = 'pg-group-ttl';

      const startedAt = performance.now();
      await manager.setGroupConcurrency(q, 'g1', 1, { ttlSeconds: 1.2 });
      expect(await manager.getGroupConcurrency(q, 'g1')).toBe(1);

      await manager.push(q, { data: { n: 1 }, groupId: 'g1' });
      await manager.push(q, { data: { n: 2 }, groupId: 'g1' });

      const first = await manager.pull(q, 0, undefined, { concurrency: 4 });
      expect((first?.data as { n: number })?.n).toBe(1);
      expect(await manager.pull(q, 0, undefined, { concurrency: 4 })).toBeNull();

      const second = await manager.pull(q, 4_500, undefined, { concurrency: 4 });
      const elapsedMs = performance.now() - startedAt;

      expect((second?.data as { n: number })?.n).toBe(2);
      expect(elapsedMs).toBeGreaterThanOrEqual(900);
      expect(elapsedMs).toBeLessThan(3_800);
      expect(await manager.getGroupConcurrency(q, 'g1')).toBeNull();
      expect(await manager.removeGroupConcurrency(q, 'g1')).toBe(0);

      // Tagged grouped claim path (claimSelectionTags.ts)
      const qTag = 'pg-group-ttl-tags';
      await manager.setGroupConcurrency(qTag, 'tg', 1, { ttlSeconds: 1.0 });
      await manager.push(qTag, { data: { n: 1 }, groupId: 'tg', tags: ['gpu'] });
      await manager.push(qTag, { data: { n: 2 }, groupId: 'tg', tags: ['gpu'] });

      const t1 = await manager.pull(qTag, 0, undefined, { concurrency: 4 }, { tags: ['gpu'] });
      expect((t1?.data as { n: number })?.n).toBe(1);
      expect(
        await manager.pull(qTag, 0, undefined, { concurrency: 4 }, { tags: ['gpu'] })
      ).toBeNull();

      const t2 = await manager.pull(qTag, 4_000, undefined, { concurrency: 4 }, { tags: ['gpu'] });
      expect((t2?.data as { n: number })?.n).toBe(2);
      expect(await manager.getGroupConcurrency(qTag, 'tg')).toBeNull();
    } finally {
      await manager.shutdownPostgres();
    }
  }, 30_000);

  test('setGroupConcurrency resets expiry and makes permanent when re-called without ttlSeconds', async () => {
    const ns = nextNamespace('group-reset');
    const manager = new PostgresQueueManager({
      postgres: { url: postgresUrl!, namespace: ns, brokerId: 'group-reset-broker' },
    });
    try {
      await manager.waitUntilReady();
      const q = 'pg-group-reset';

      // T0: initial 450ms TTL -> T0+100ms: reset to 900ms (expires ~T0+1000ms) ->
      // T0+550ms (>450ms proves reset took effect, <1000ms leaves 450ms headroom) ->
      // permanent override -> T0+1200ms (>1000ms proves permanent cleared expiry).
      await manager.setGroupConcurrency(q, 'g1', 1, { ttlSeconds: 0.45 });
      await Bun.sleep(100);
      await manager.setGroupConcurrency(q, 'g1', 1, { ttlSeconds: 0.9 });
      await Bun.sleep(450);
      expect(await manager.getGroupConcurrency(q, 'g1')).toBe(1);

      // Permanent override clears expiry
      await manager.setGroupConcurrency(q, 'g1', 2);
      await Bun.sleep(650);
      expect(await manager.getGroupConcurrency(q, 'g1')).toBe(2);
    } finally {
      await manager.shutdownPostgres();
    }
  }, 30_000);

  test('global setConcurrencyDurable with ttlSeconds caps, wakes long-polling pull on expiry, and un-maxes', async () => {
    const ns = nextNamespace('global-ttl');
    // Large pollIntervalMs proves wake-on-expiry instead of poll loop
    const manager = new PostgresQueueManager({
      postgres: {
        url: postgresUrl!,
        namespace: ns,
        brokerId: 'global-ttl-broker',
        pollIntervalMs: 5_000,
      },
    });
    try {
      await manager.waitUntilReady();
      const q = 'pg-global-ttl';

      const startedAt = performance.now();
      await manager.setConcurrencyDurable(q, 1, { ttlSeconds: 1.2 });
      expect(manager.getQueueLimitStatus(q).concurrencyLimit).toBe(1);

      await manager.push(q, { data: { n: 1 } });
      await manager.push(q, { data: { n: 2 } });

      const first = await manager.pull(q, 0);
      expect((first?.data as { n: number })?.n).toBe(1);
      expect(manager.getQueueLimitStatus(q).maxed).toBe(true);
      expect(await manager.pull(q, 0)).toBeNull();

      const second = await manager.pull(q, 4_500);
      const elapsedMs = performance.now() - startedAt;

      expect((second?.data as { n: number })?.n).toBe(2);
      expect(elapsedMs).toBeGreaterThanOrEqual(900);
      expect(elapsedMs).toBeLessThan(3_800);
      expect(manager.getQueueLimitStatus(q).concurrencyLimit).toBeNull();
      expect(manager.getQueueLimitStatus(q).maxed).toBe(false);
      expect(manager.getQueueLimits(q).concurrencyLimit).toBeNull();

      // Re-setting without ttlSeconds makes it permanent
      await manager.setConcurrencyDurable(q, 2, { ttlSeconds: 0.15 });
      await manager.setConcurrencyDurable(q, 3);
      await Bun.sleep(200);
      expect(manager.getQueueLimitStatus(q).concurrencyLimit).toBe(3);
    } finally {
      await manager.shutdownPostgres();
    }
  }, 30_000);

  test('validates ttlSeconds on PostgresQueueManager and prunes expired group concurrency rows', async () => {
    const ns = nextNamespace('val-prune');
    const manager = new PostgresQueueManager({
      postgres: { url: postgresUrl!, namespace: ns, brokerId: 'val-prune-broker' },
    });
    const store = new PostgresQueueStore({
      url: postgresUrl!,
      namespace: ns,
      brokerId: 'val-prune-store',
    });
    const sql = new SQL(postgresUrl!, { max: 1 });
    try {
      await Promise.all([manager.waitUntilReady(), store.initialize()]);
      const q = 'pg-val-prune';

      for (const bad of [
        { ttlSeconds: 0 },
        { ttlSeconds: -1 },
        { ttlSeconds: Number.NaN },
        { ttlSeconds: Number.POSITIVE_INFINITY },
      ]) {
        expect(() => manager.setConcurrency(q, 1, bad as ConcurrencyOptions)).toThrow(
          /ttlSeconds/i
        );
        await expect(
          manager.setConcurrencyDurable(q, 1, bad as ConcurrencyOptions)
        ).rejects.toThrow(/ttlSeconds/i);
        await expect(
          manager.setGroupConcurrency(q, 'g1', 1, bad as ConcurrencyOptions)
        ).rejects.toThrow(/ttlSeconds/i);
      }

      // Expired group concurrency row is lazily ignored on read and reclaimed by prunePostgresGroupStates
      await store.setGroupConcurrency(q, 'g-exp', 1, 100);
      expect(await store.getGroupConcurrency(q, 'g-exp')).toBe(1);
      await Bun.sleep(140);
      expect(await store.getGroupConcurrency(q, 'g-exp')).toBeNull();

      const pruned = await prunePostgresGroupStates(makeCtx(sql, postgresUrl!, ns));
      expect(pruned).toBeGreaterThanOrEqual(1);
      const remaining = await sql<{ group_id: string }[]>`
        SELECT group_id FROM bunqueue_group_state
        WHERE namespace = ${ns} AND queue = ${q} AND group_id = 'g-exp'
      `;
      expect([...remaining]).toEqual([]);

      // Also verify store.getQueueState lazily drops expired global concurrency
      await store.setConcurrency(q, 1, 100);
      expect((await store.getQueueState(q)).concurrencyLimit).toBe(1);
      await Bun.sleep(140);
      expect((await store.getQueueState(q)).concurrencyLimit).toBeNull();
      // And a direct store claim succeeds immediately after expiry
      await store.insert(createJob(generateJobId(), q, { data: { ok: true } }));
      expect(await store.claim(q, 1)).toHaveLength(1);
    } finally {
      await Promise.allSettled([
        manager.shutdownPostgres(),
        store.close(),
        sql.close({ timeout: 5 }),
      ]);
    }
  }, 30_000);

  test('2-broker HA wakes remote long-polling broker on group & global concurrency TTL expiry and remove', async () => {
    const ns = nextNamespace('ha-2broker-ttl');
    const brokerA = new PostgresQueueManager({
      postgres: {
        url: postgresUrl!,
        namespace: ns,
        brokerId: 'ha-broker-a',
        pollIntervalMs: 5_000,
      },
    });
    const brokerB = new PostgresQueueManager({
      postgres: {
        url: postgresUrl!,
        namespace: ns,
        brokerId: 'ha-broker-b',
        pollIntervalMs: 5_000,
      },
    });
    try {
      await Promise.all([brokerA.waitUntilReady(), brokerB.waitUntilReady()]);

      // 1. Remote group concurrency TTL wake-on-expiry (Broker A updates permanent -> TTL while Broker B sleeps)
      const qGroup = 'ha-group-ttl';
      await brokerA.setGroupConcurrency(qGroup, 'g1', 1);
      await brokerA.push(qGroup, { data: { n: 1 }, groupId: 'g1' });
      await brokerA.push(qGroup, { data: { n: 2 }, groupId: 'g1' });

      const g1 = await brokerB.pull(qGroup, 0, undefined, { concurrency: 4 });
      expect((g1?.data as { n: number })?.n).toBe(1);
      const waitingGroupPull = brokerB.pull(qGroup, 4_000, undefined, { concurrency: 4 });
      await Bun.sleep(60);
      const tGroup = performance.now();
      await brokerA.setGroupConcurrency(qGroup, 'g1', 1, { ttlSeconds: 0.6 });

      const g2 = await waitingGroupPull;
      const groupElapsed = performance.now() - tGroup;
      expect((g2?.data as { n: number })?.n).toBe(2);
      expect(groupElapsed).toBeGreaterThanOrEqual(400);
      expect(groupElapsed).toBeLessThan(3_500);
      expect(await brokerB.getGroupConcurrency(qGroup, 'g1')).toBeNull();

      // 2. Remote removeGroupConcurrency wakes Broker B immediately
      await brokerA.setGroupConcurrency(qGroup, 'g2', 1);
      await brokerA.push(qGroup, { data: { n: 10 }, groupId: 'g2' });
      await brokerA.push(qGroup, { data: { n: 20 }, groupId: 'g2' });
      const g2First = await brokerB.pull(qGroup, 0, undefined, { concurrency: 4 });
      expect((g2First?.data as { n: number })?.n).toBe(10);
      const waitingRemovePull = brokerB.pull(qGroup, 4_000, undefined, { concurrency: 4 });
      await Bun.sleep(60);
      const tRemove = performance.now();
      expect(await brokerA.removeGroupConcurrency(qGroup, 'g2')).toBe(1);
      const g2Second = await waitingRemovePull;
      expect((g2Second?.data as { n: number })?.n).toBe(20);
      expect(performance.now() - tRemove).toBeLessThan(1_000);

      // 3. Remote global concurrency TTL wake-on-expiry (Broker A updates permanent -> TTL while Broker B sleeps)
      const qGlobal = 'ha-global-ttl';
      await brokerA.setConcurrencyDurable(qGlobal, 1);
      await brokerA.push(qGlobal, { data: { n: 1 } });
      await brokerA.push(qGlobal, { data: { n: 2 } });

      const j1 = await brokerB.pull(qGlobal, 0);
      expect((j1?.data as { n: number })?.n).toBe(1);
      const waitingGlobalPull = brokerB.pull(qGlobal, 4_000);
      await Bun.sleep(60);
      const tGlobal = performance.now();
      await brokerA.setConcurrencyDurable(qGlobal, 1, { ttlSeconds: 0.6 });

      const j2 = await waitingGlobalPull;
      const globalElapsed = performance.now() - tGlobal;
      expect((j2?.data as { n: number })?.n).toBe(2);
      expect(globalElapsed).toBeGreaterThanOrEqual(400);
      expect(globalElapsed).toBeLessThan(3_500);
    } finally {
      await Promise.allSettled([brokerA.shutdownPostgres(), brokerB.shutdownPostgres()]);
    }
  }, 30_000);

  test('post-restart PostgreSQL broker wakes long-polling pulls on unexpired global and group concurrency TTLs', async () => {
    const ns = nextNamespace('restart-ttl');
    const qGlobal = 'restart-global-ttl';
    const qGroup = 'restart-group-ttl';

    const before = new PostgresQueueManager({
      postgres: {
        url: postgresUrl!,
        namespace: ns,
        brokerId: 'restart-before',
        pollIntervalMs: 5_000,
      },
    });
    try {
      await before.waitUntilReady();
      await before.setConcurrencyDurable(qGlobal, 1, { ttlSeconds: 1.5 });
      await before.push(qGlobal, { data: { n: 1 } });
      await before.push(qGlobal, { data: { n: 2 } });

      await before.setGroupConcurrency(qGroup, 'g1', 1, { ttlSeconds: 1.5 });
      await before.push(qGroup, { data: { n: 1 }, groupId: 'g1' });
      await before.push(qGroup, { data: { n: 2 }, groupId: 'g1' });
    } finally {
      await before.shutdownPostgres();
    }

    const after = new PostgresQueueManager({
      postgres: {
        url: postgresUrl!,
        namespace: ns,
        brokerId: 'restart-after',
        pollIntervalMs: 5_000,
      },
    });
    try {
      await after.waitUntilReady();
      const firstGlobal = await after.pull(qGlobal, 0);
      expect((firstGlobal?.data as { n: number })?.n).toBe(1);
      const firstGroup = await after.pull(qGroup, 0, undefined, { concurrency: 4 });
      expect((firstGroup?.data as { n: number })?.n).toBe(1);

      const startedAt = performance.now();
      const [secondGlobal, secondGroup] = await Promise.all([
        after.pull(qGlobal, 4_500),
        after.pull(qGroup, 4_500, undefined, { concurrency: 4 }),
      ]);
      const elapsed = performance.now() - startedAt;

      expect((secondGlobal?.data as { n: number })?.n).toBe(2);
      expect((secondGroup?.data as { n: number })?.n).toBe(2);
      expect(elapsed).toBeLessThan(3_800);
    } finally {
      await after.shutdownPostgres();
    }
  }, 30_000);
});
