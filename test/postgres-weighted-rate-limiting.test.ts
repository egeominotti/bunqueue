import { afterAll, describe, expect, test } from 'bun:test';
import { SQL } from 'bun';
import { PostgresQueueManager } from '../src/application/postgresQueueManager';
import { POSTGRES_SCHEMA_VERSION } from '../src/infrastructure/persistence/postgres/schema';
import { cleanupPostgresNamespace } from './support/postgres-event-race';

const postgresUrl = Bun.env.BUNQUEUE_TEST_POSTGRES_URL;
const namespaces: string[] = [];

function namespace(label: string): string {
  const value = `test-weight-${label}-${Date.now()}-${crypto.randomUUID()}`;
  namespaces.push(value);
  return value;
}

async function withManager(
  label: string,
  run: (m: PostgresQueueManager, ns: string) => Promise<void>
): Promise<void> {
  const ns = namespace(label);
  const m = new PostgresQueueManager({
    postgres: { url: postgresUrl!, namespace: ns, brokerId: 'a', pollIntervalMs: 30 },
  });
  try {
    await m.waitUntilReady();
    await run(m, ns);
  } finally {
    await m.shutdownPostgres();
  }
}

async function withIsolatedDatabase(run: (sql: SQL, url: string) => Promise<void>): Promise<void> {
  const admin = new SQL(postgresUrl!, { max: 1 });
  const name = `bq_w25_${Date.now()}_${crypto.randomUUID().replaceAll('-', '').slice(0, 12)}`;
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

async function cleanupGroupState(url: string, value: string): Promise<void> {
  const sql = new SQL(url, { max: 1 });
  try {
    await sql`DELETE FROM bunqueue_group_state WHERE namespace = ${value}`;
  } finally {
    await sql.close();
  }
}

afterAll(async () => {
  if (!postgresUrl) return;
  for (const value of namespaces) {
    await cleanupGroupState(postgresUrl, value);
    await cleanupPostgresNamespace(postgresUrl, value);
  }
});

describe.skipIf(!postgresUrl)(
  'PostgreSQL weighted rate limiting (weight / TPM) & schema v25',
  () => {
    test('schema v25 persists job weight, supports BIGINT > 2^31-1 TPM limits, and enforces weighted queue prefix', async () => {
      expect(POSTGRES_SCHEMA_VERSION).toBeGreaterThanOrEqual(25);
      await withManager('queue-tpm', async (m) => {
        // > INT32_MAX (2,147,483,647) verifies BIGINT widening on bunqueue_queue_state
        const hugeLimit = 5_000_000_000;
        await m.setRateLimitDurable('pg-bigint-tpm', hugeLimit, 60_000);
        const b1 = await m.push('pg-bigint-tpm', { data: { n: 1 }, weight: 3_000_000_000 });
        const b2 = await m.push('pg-bigint-tpm', { data: { n: 2 }, weight: 3_000_000_000 });
        const batchBig = await m.pullBatch('pg-bigint-tpm', 5, 0);
        expect(batchBig.map((j) => j.id)).toEqual([b1.id]);
        expect(batchBig[0].weight).toBe(3_000_000_000);
        expect(await m.pull('pg-bigint-tpm', 0)).toBeNull();
        // Reset limit high enough to drain b2
        await m.setRateLimitDurable('pg-bigint-tpm', 10_000_000_000, 60_000);
        expect((await m.pull('pg-bigint-tpm', 0))?.id).toBe(b2.id);

        // Strict head-of-line order + concurrent pull serialization
        await m.setRateLimitDurable('pg-conc-tpm', 1000, 60_000);
        await m.push('pg-conc-tpm', { data: { n: 1 }, priority: 10, weight: 600 });
        await m.push('pg-conc-tpm', { data: { n: 2 }, priority: 9, weight: 600 });
        await m.push('pg-conc-tpm', { data: { n: 3 }, priority: 8, weight: 300 });

        const concurrent = await Promise.all([
          m.pull('pg-conc-tpm', 0),
          m.pull('pg-conc-tpm', 0),
          m.pull('pg-conc-tpm', 0),
        ]);
        const claimed = concurrent.filter((j) => j !== null);
        expect(claimed.length).toBe(1);
        expect(claimed[0]!.weight).toBe(600);
      });
    });

    test('admits oversize job once window resets and blocks subsequent jobs in same window', async () => {
      await withManager('oversize', async (m) => {
        await m.setRateLimitDurable('pg-over', 100, 220);
        const small = await m.push('pg-over', { data: { k: 'small' }, weight: 40 });
        const huge = await m.push('pg-over', { data: { k: 'huge' }, weight: 250 });
        const tail = await m.push('pg-over', { data: { k: 'tail' }, weight: 10 });

        expect((await m.pull('pg-over', 0))?.id).toBe(small.id);
        // Window has rate_count = 40 -> oversize (250) must wait for window reset
        expect(await m.pull('pg-over', 0)).toBeNull();

        await Bun.sleep(260);
        // Empty window -> oversize job admitted once
        expect((await m.pull('pg-over', 0))?.id).toBe(huge.id);
        // Window now over capacity (rate_count = 250 >= 100) -> tail blocked
        expect(await m.pull('pg-over', 0)).toBeNull();

        await Bun.sleep(260);
        expect((await m.pull('pg-over', 0))?.id).toBe(tail.id);
      });
    });

    test('enforces weighted per-group TPM with cross-group fairness and oversize head admission', async () => {
      await withManager('group-tpm', async (m) => {
        const limit = { max: 1000, duration: 300 };
        const a1 = await m.push('pg-grp-w', { data: { g: 'A', n: 1 }, groupId: 'A', weight: 600 });
        const a2 = await m.push('pg-grp-w', { data: { g: 'A', n: 2 }, groupId: 'A', weight: 600 });
        const b1 = await m.push('pg-grp-w', { data: { g: 'B', n: 1 }, groupId: 'B', weight: 300 });

        const batch = await m.pullBatch('pg-grp-w', 5, 0, undefined, { limit });
        expect(batch.map((j) => j.id).sort()).toEqual([a1.id, b1.id].sort());
        // Group A has 400 remaining < 600 -> blocked
        expect(await m.pull('pg-grp-w', 0, undefined, { limit })).toBeNull();

        // Oversize head in fresh Group C admitted once, blocks follow-up C2
        const c1 = await m.push('pg-grp-w', { data: { g: 'C', n: 1 }, groupId: 'C', weight: 2500 });
        await m.push('pg-grp-w', { data: { g: 'C', n: 2 }, groupId: 'C', weight: 10 });
        expect((await m.pull('pg-grp-w', 0, undefined, { limit }))?.id).toBe(c1.id);
        expect(await m.pull('pg-grp-w', 0, undefined, { limit })).toBeNull();

        await Bun.sleep(340);
        const afterReset = await m.pull('pg-grp-w', 0, undefined, { limit });
        expect(afterReset?.id).toBe(a2.id);
      });
    });

    test('upgrades a live v24 database with existing jobs and INTEGER rate columns cleanly to v25', async () => {
      await withIsolatedDatabase(async (sql, isolatedUrl) => {
        const ns = `isolated-v24-upgrade-${Date.now()}`;
        // Bootstrap current schema inside an isolated DB, then downgrade the affected columns to exact v24 shapes
        const bootstrap = new PostgresQueueManager({
          postgres: { url: isolatedUrl, namespace: ns, brokerId: 'boot', pollIntervalMs: 30 },
        });
        await bootstrap.waitUntilReady();
        const legacyJob = await bootstrap.push('legacy-q', { data: { from: 'v24' } });
        await bootstrap.setRateLimitDurable('legacy-q', 500, 60_000);
        await bootstrap.shutdownPostgres();

        await sql`ALTER TABLE bunqueue_jobs DROP COLUMN weight`;
        await sql`ALTER TABLE bunqueue_queue_state ALTER COLUMN rate_limit TYPE INTEGER USING rate_limit::integer`;
        await sql`ALTER TABLE bunqueue_queue_state ALTER COLUMN rate_count TYPE INTEGER USING rate_count::integer`;
        await sql`DELETE FROM bunqueue_schema_migrations WHERE version >= 25`;
        await sql`
          INSERT INTO bunqueue_schema_migrations (version, applied_at, min_compatible_version)
          VALUES (24, ${Date.now()}, 24)
          ON CONFLICT (version) DO NOTHING
        `;

        // Booting a v25 broker migrates non-destructively without losing legacyJob or rate_limit
        const upgraded = new PostgresQueueManager({
          postgres: { url: isolatedUrl, namespace: ns, brokerId: 'v25', pollIntervalMs: 30 },
        });
        try {
          await upgraded.waitUntilReady();
          const [col] = await sql<{ weight: string | number }[]>`
            SELECT weight FROM bunqueue_jobs WHERE namespace = ${ns} AND id = ${String(legacyJob.id)}
          `;
          expect(Number(col.weight)).toBe(1);
          const claimed = await upgraded.pull('legacy-q', 0);
          expect(claimed?.id).toBe(legacyJob.id);
          const [qState] = await sql<
            { rate_limit: string | number; rate_count: string | number }[]
          >`
            SELECT rate_limit, rate_count FROM bunqueue_queue_state
            WHERE namespace = ${ns} AND queue = 'legacy-q'
          `;
          expect(Number(qState.rate_limit)).toBe(500);
          expect(Number(qState.rate_count)).toBe(1);
        } finally {
          await upgraded.shutdownPostgres();
        }
      });
    });

    test('rejects invalid job weight on PostgresQueueManager', async () => {
      await withManager('validation', async (m) => {
        await expect(m.push('pg-val', { data: {}, weight: 0 })).rejects.toThrow(/weight/);
        await expect(m.pushBatch('pg-val', [{ data: {}, weight: -3 }])).rejects.toThrow(/weight/);
      });
    });
  }
);
