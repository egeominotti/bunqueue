import { afterAll, describe, expect, test } from 'bun:test';
import { SQL } from 'bun';
import { PostgresQueueManager } from '../src/application/postgresQueueManager';
import { cleanupPostgresNamespace } from './support/postgres-event-race';

const postgresUrl = Bun.env.BUNQUEUE_TEST_POSTGRES_URL;
const namespaces: string[] = [];

function namespace(label: string): string {
  const value = `test-pull-filter-${label}-${Date.now()}-${crypto.randomUUID()}`;
  namespaces.push(value);
  return value;
}

async function withManager(
  label: string,
  run: (m: PostgresQueueManager) => Promise<void>
): Promise<void> {
  const m = new PostgresQueueManager({
    postgres: { url: postgresUrl!, namespace: namespace(label), brokerId: 'a', pollIntervalMs: 30 },
  });
  try {
    await m.waitUntilReady();
    await run(m);
  } finally {
    await m.shutdownPostgres();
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

describe.skipIf(!postgresUrl)('PostgreSQL minWaitMs and minWaiting pull predicates', () => {
  test('minWaitMs gates fresh and delayed jobs accurately on PostgreSQL', async () => {
    await withManager('minwait', async (m) => {
      const fresh = await m.push('pg-age', { data: { n: 1 } });
      expect(await m.pull('pg-age', 0, undefined, undefined, { minWaitMs: 2_000 })).toBeNull();
      // Fast pull (minWaitMs = 0) claims immediately
      const fast = await m.pull('pg-age', 0);
      expect(fast?.id).toBe(fresh.id);

      // Long-poll waits for minWaitMs maturation; capture t0 before push because run_at is stamped inside push
      const t0 = performance.now();
      const second = await m.push('pg-age', { data: { n: 2 } });
      const matured = await m.pull('pg-age', 2000, undefined, undefined, { minWaitMs: 180 });
      const elapsed = performance.now() - t0;
      expect(matured?.id).toBe(second.id);
      expect(elapsed).toBeGreaterThanOrEqual(140);

      // Delayed job requires delay + minWaitMs
      const t1 = performance.now();
      const delayed = await m.push('pg-delay', { data: { n: 3 }, delay: 120 });
      const claimedDelayed = await m.pull('pg-delay', 2000, undefined, undefined, {
        minWaitMs: 150,
      });
      expect(claimedDelayed?.id).toBe(delayed.id);
      expect(performance.now() - t1).toBeGreaterThanOrEqual(220);
    });
  });

  test('minWaiting counts only ready non-expired rows and composes with minWaitMs via AND', async () => {
    await withManager('minwaiting', async (m) => {
      await m.push('pg-depth', { data: { n: 1 } });
      await m.push('pg-depth', { data: { n: 2 } });
      await m.push('pg-depth', { data: { n: 3 }, delay: 10_000 });
      await m.push('pg-depth', { data: { n: 4 }, delay: 10_000 });

      expect(await m.pull('pg-depth', 0, undefined, undefined, { minWaiting: 3 })).toBeNull();
      expect(await m.pullBatch('pg-depth', 2, 0, undefined, undefined, { minWaiting: 3 })).toEqual(
        []
      );

      await m.push('pg-depth', { data: { n: 5 } });
      // Ready count is 3, but minWaitMs: 2_000 is not yet satisfied even under parallel CI jitter
      expect(
        await m.pullBatch('pg-depth', 2, 0, undefined, undefined, {
          minWaiting: 3,
          minWaitMs: 2_000,
        })
      ).toEqual([]);

      await Bun.sleep(160);
      const batch = await m.pullBatch('pg-depth', 2, 0, undefined, undefined, {
        minWaiting: 3,
        minWaitMs: 120,
      });
      expect(batch.length).toBe(2);
      // Only 1 ready job remains (< 3)
      expect(await m.pull('pg-depth', 0, undefined, undefined, { minWaiting: 3 })).toBeNull();
    });
  });

  test('grouped FIFO queue enforces per-group prefix run_at ordering under minWaitMs', async () => {
    await withManager('grouped', async (m) => {
      const oldB = await m.push('pg-grp', { data: { g: 'B', n: 1 }, groupId: 'B' });
      // Group A gets a lower-priority older job first, then a higher-priority young head!
      await m.push('pg-grp', { data: { g: 'A', n: 2 }, groupId: 'A', priority: 5 });
      await Bun.sleep(450);
      await m.push('pg-grp', { data: { g: 'A', n: 1 }, groupId: 'A', priority: 0 });

      // Mature group B is claimable
      const first = await m.pull('pg-grp', 0, undefined, { concurrency: 2 }, { minWaitMs: 350 });
      expect(first?.id).toBe(oldB.id);

      // Group A's head (priority 0) is young -> MUST NOT jump ahead to claim older priority 5 job!
      const blocked = await m.pull('pg-grp', 0, undefined, { concurrency: 2 }, { minWaitMs: 350 });
      expect(blocked).toBeNull();

      // Fast worker gets Group A's true head (n: 1) first
      const fastA = await m.pull('pg-grp', 0, undefined, { concurrency: 2 });
      expect((fastA?.data as { g: string; n: number }).n).toBe(1);
    });
  });

  test('concurrent PostgreSQL pulls with minWaiting serialize and do not over-drain below threshold', async () => {
    await withManager('conc-minwaiting', async (m) => {
      await m.push('pg-conc-depth', { data: { n: 1 } });
      await m.push('pg-conc-depth', { data: { n: 2 } });
      await m.push('pg-conc-depth', { data: { n: 3 } });

      const results = await Promise.all([
        m.pull('pg-conc-depth', 0, undefined, undefined, { minWaiting: 3 }),
        m.pull('pg-conc-depth', 0, undefined, undefined, { minWaiting: 3 }),
        m.pull('pg-conc-depth', 0, undefined, undefined, { minWaiting: 3 }),
      ]);
      const claimed = results.filter((job) => job !== null);
      expect(claimed.length).toBe(1);

      const remaining = await m.pullBatch('pg-conc-depth', 10, 0);
      expect(remaining.length).toBe(2);
    });
  });

  test('rejects invalid pullFilter values on PostgresQueueManager', async () => {
    await withManager('validation', async (m) => {
      await expect(m.pull('pg-val', 0, undefined, undefined, { minWaitMs: -1 })).rejects.toThrow(
        /minWaitMs/
      );
      await expect(
        m.pullBatchWithLock('pg-val', 2, 'w1', 0, 30_000, undefined, undefined, { minWaiting: 1.5 })
      ).rejects.toThrow(/minWaiting/);
    });
  });
});
