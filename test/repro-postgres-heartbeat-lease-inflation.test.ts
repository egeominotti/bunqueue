/**
 * REPRO — durationless JobHeartbeat / JobHeartbeatB in PostgreSQL mode silently
 * inflated short worker leases up to the broker's `leaseDurationMs` and allowed
 * `updateProgress()` to shrink active lease spans on subsequent heartbeats.
 */
import { afterAll, describe, expect, test } from 'bun:test';
import { SQL } from 'bun';
import { PostgresQueueManager } from '../src/application/postgresQueueManager';
import {
  POSTGRES_NEVER_EXPIRES_MS,
  postgresStoredLeaseMs,
} from '../src/infrastructure/persistence/postgres/leaseDeadline';
import { recoverExpiredPostgresLeases } from '../src/infrastructure/persistence/postgres/recovery';
import { cleanupPostgresNamespace, postgresManagerStore } from './support/postgres-event-race';

const postgresUrl = Bun.env.BUNQUEUE_TEST_POSTGRES_URL;
const namespaces: string[] = [];

function namespace(label: string): string {
  const value = `test-hb-inflate-${label}-${Date.now()}-${crypto.randomUUID()}`;
  namespaces.push(value);
  return value;
}

async function readLeaseRow(
  ns: string,
  id: string
): Promise<{ state: string; leaseUntil: number | null; leaseDurationMs: number | null }> {
  const sql = new SQL(postgresUrl!);
  try {
    const rows = await sql<
      Array<{
        state: string;
        lease_until: string | number | null;
        lease_duration_ms: string | number | null;
      }>
    >`
      SELECT state, lease_until, lease_duration_ms
      FROM bunqueue_jobs
      WHERE namespace = ${ns} AND id = ${id}
    `;
    const row = rows[0];
    return {
      state: row?.state ?? '',
      leaseUntil:
        row?.lease_until === null || row?.lease_until === undefined
          ? null
          : Number(row.lease_until),
      leaseDurationMs:
        row?.lease_duration_ms === null || row?.lease_duration_ms === undefined
          ? null
          : Number(row.lease_duration_ms),
    };
  } finally {
    await sql.close();
  }
}

afterAll(async () => {
  if (!postgresUrl) return;
  for (const value of namespaces) await cleanupPostgresNamespace(postgresUrl, value);
});

describe('postgresStoredLeaseMs clamping', () => {
  test('clamps fractions, non-positive values, and infinities to safe BIGINT bounds', () => {
    expect(postgresStoredLeaseMs(4_000)).toBe(4_000);
    expect(postgresStoredLeaseMs(1_500.2)).toBe(1_501);
    expect(postgresStoredLeaseMs(0)).toBe(1);
    expect(postgresStoredLeaseMs(-500)).toBe(1);
    expect(postgresStoredLeaseMs(Number.NaN)).toBe(1);
    expect(postgresStoredLeaseMs(Number.POSITIVE_INFINITY)).toBe(POSTGRES_NEVER_EXPIRES_MS);
    expect(postgresStoredLeaseMs(Number.MAX_SAFE_INTEGER)).toBe(POSTGRES_NEVER_EXPIRES_MS);
  });
});

describe('PostgreSQL durationless heartbeat preserves exact claimed lease duration', () => {
  test.skipIf(!postgresUrl)(
    'durationless heartbeat does not inflate a 4 s lockDuration to a 30 s broker leaseDurationMs',
    async () => {
      const ns = namespace('short-lease');
      const manager = new PostgresQueueManager({
        postgres: {
          url: postgresUrl!,
          namespace: ns,
          brokerId: 'hb-short-broker',
          poolSize: 4,
          pollIntervalMs: 60_000,
          leaseDurationMs: 30_000,
        },
      });
      try {
        await manager.waitUntilReady();
        const j1 = await manager.push('q-short', { data: { k: 1 }, durable: true });
        const j2 = await manager.push('q-short', { data: { k: 2 }, durable: true });

        const c1 = await manager.pullWithLock('q-short', 'worker-short', 0, 4_000);
        const c2 = await manager.pullWithLock('q-short', 'worker-short', 0, 4_000);
        expect(c1.job?.id).toBe(j1.id);
        expect(c2.job?.id).toBe(j2.id);

        await Bun.sleep(60);
        const store = postgresManagerStore(manager);
        const dbBefore = await store.now();
        expect(await manager.heartbeatDurable(j1.id, c1.token!)).toBe(true);
        expect(await manager.heartbeatBatchDurable([j2.id], [c2.token!])).toBe(1);
        const dbAfter = await store.now();

        const r1 = await readLeaseRow(ns, String(j1.id));
        const r2 = await readLeaseRow(ns, String(j2.id));

        expect(r1.leaseDurationMs).toBe(4_000);
        expect(r2.leaseDurationMs).toBe(4_000);
        expect(r1.leaseUntil! - dbBefore).toBeGreaterThanOrEqual(3_800);
        expect(r1.leaseUntil! - dbAfter).toBeLessThanOrEqual(4_500);
        expect(r2.leaseUntil! - dbBefore).toBeGreaterThanOrEqual(3_800);
        expect(r2.leaseUntil! - dbAfter).toBeLessThanOrEqual(4_500);
        expect(manager.getLockInfo(j1.id)?.ttl).toBe(4_000);
        expect(manager.getLockInfo(j2.id)?.ttl).toBe(4_000);
      } finally {
        await manager.shutdown();
      }
    },
    30_000
  );

  test.skipIf(!postgresUrl)(
    'updateProgress between durationless heartbeats never shrinks the active lease span',
    async () => {
      const ns = namespace('progress-span');
      const manager = new PostgresQueueManager({
        postgres: {
          url: postgresUrl!,
          namespace: ns,
          brokerId: 'hb-progress-broker',
          poolSize: 4,
          pollIntervalMs: 60_000,
          leaseDurationMs: 500,
        },
      });
      try {
        await manager.waitUntilReady();
        const job = await manager.push('q-progress', { data: { k: 1 }, durable: true });
        const claimed = await manager.pullWithLock('q-progress', 'worker-progress', 0, 4_000);
        expect(claimed.job?.id).toBe(job.id);

        await Bun.sleep(800);
        expect(await manager.updateProgress(job.id, 50, 'halfway')).toBe(true);

        const store = postgresManagerStore(manager);
        const dbBefore = await store.now();
        expect(await manager.heartbeatDurable(job.id, claimed.token!)).toBe(true);
        const dbAfter = await store.now();

        const row = await readLeaseRow(ns, String(job.id));
        expect(row.leaseDurationMs).toBe(4_000);
        expect(row.leaseUntil! - dbBefore).toBeGreaterThanOrEqual(3_800);
        expect(row.leaseUntil! - dbAfter).toBeLessThanOrEqual(4_500);
      } finally {
        await manager.shutdown();
      }
    },
    30_000
  );

  test.skipIf(!postgresUrl)(
    'stallTimeout-capped claims expand to the worker claimed lockDuration on durationless heartbeat',
    async () => {
      const ns = namespace('stall-expand');
      const smallNs = `${ns}-small`;
      namespaces.push(smallNs);
      const bigBroker = new PostgresQueueManager({
        postgres: {
          url: postgresUrl!,
          namespace: ns,
          brokerId: 'hb-stall-big',
          poolSize: 4,
          pollIntervalMs: 60_000,
          leaseDurationMs: 30_000,
        },
      });
      const smallBroker = new PostgresQueueManager({
        postgres: {
          url: postgresUrl!,
          namespace: smallNs,
          brokerId: 'hb-stall-small',
          poolSize: 4,
          pollIntervalMs: 60_000,
          leaseDurationMs: 1_500,
        },
      });
      try {
        await Promise.all([bigBroker.waitUntilReady(), smallBroker.waitUntilReady()]);

        const jA = await bigBroker.push('q-stall-a', {
          data: { case: 'a' },
          stallTimeout: 400,
          durable: true,
        });
        const cA = await bigBroker.pullWithLock('q-stall-a', 'w-a', 0, 4_000);
        const beforeA = await postgresManagerStore(bigBroker).now();
        expect(await bigBroker.heartbeatDurable(jA.id, cA.token!)).toBe(true);
        const afterA = await postgresManagerStore(bigBroker).now();
        const rowA = await readLeaseRow(ns, String(jA.id));
        expect(rowA.leaseDurationMs).toBe(4_000);
        expect(rowA.leaseUntil! - beforeA).toBeGreaterThanOrEqual(3_800);
        expect(rowA.leaseUntil! - afterA).toBeLessThanOrEqual(4_500);

        const jB = await smallBroker.push('q-stall-b', {
          data: { case: 'b' },
          stallTimeout: 400,
          durable: true,
        });
        const cB = await smallBroker.pullWithLock('q-stall-b', 'w-b', 0, 12_000);
        const beforeB = await postgresManagerStore(smallBroker).now();
        expect(await smallBroker.heartbeatDurable(jB.id, cB.token!)).toBe(true);
        const afterB = await postgresManagerStore(smallBroker).now();
        const rowB = await readLeaseRow(smallNs, String(jB.id));
        expect(rowB.leaseDurationMs).toBe(12_000);
        expect(rowB.leaseUntil! - beforeB).toBeGreaterThanOrEqual(11_500);
        expect(rowB.leaseUntil! - afterB).toBeLessThanOrEqual(12_500);
      } finally {
        await Promise.all([bigBroker.shutdown(), smallBroker.shutdown()]);
      }
    },
    30_000
  );

  test.skipIf(!postgresUrl)(
    'short lockDuration still expires promptly for stall recovery after a durationless heartbeat',
    async () => {
      const ns = namespace('recovery');
      const manager = new PostgresQueueManager({
        postgres: {
          url: postgresUrl!,
          namespace: ns,
          brokerId: 'hb-recovery-broker',
          poolSize: 4,
          pollIntervalMs: 60_000,
          leaseDurationMs: 30_000,
        },
      });
      try {
        await manager.waitUntilReady();
        const job = await manager.push('q-recover', {
          data: { k: 1 },
          maxAttempts: 3,
          backoff: 0,
          durable: true,
        });
        const claimed = await manager.pullWithLock('q-recover', 'zombie-worker', 0, 800);
        expect(claimed.job?.id).toBe(job.id);
        expect(await manager.heartbeatDurable(job.id, claimed.token!)).toBe(true);

        await Bun.sleep(950);
        const store = postgresManagerStore(manager);
        expect(await recoverExpiredPostgresLeases(store.context)).toBe(1);

        const row = await readLeaseRow(ns, String(job.id));
        expect(row.state).toBe('waiting');
        expect(row.leaseUntil).toBeNull();
        expect(row.leaseDurationMs).toBeNull();
      } finally {
        await manager.shutdown();
      }
    },
    30_000
  );

  test.skipIf(!postgresUrl)(
    'handles extendLock, Infinity TTL, legacy NULL fallback, and clears lease_duration_ms on exit',
    async () => {
      const ns = namespace('edge-cases');
      const manager = new PostgresQueueManager({
        postgres: {
          url: postgresUrl!,
          namespace: ns,
          brokerId: 'hb-edge-broker',
          poolSize: 4,
          pollIntervalMs: 60_000,
          leaseDurationMs: 30_000,
        },
      });
      try {
        await manager.waitUntilReady();
        const store = postgresManagerStore(manager);

        // 1. extendLock(20_000) on 4_000 claim is not shrunk by durationless heartbeat; ack clears NULL
        const jExt = await manager.push('q-edge', { data: { k: 'ext' }, durable: true });
        const cExt = await manager.pullWithLock('q-edge', 'w', 0, 4_000);
        expect(await manager.extendLock(jExt.id, cExt.token!, 20_000)).toBe(true);
        const afterExt = await readLeaseRow(ns, String(jExt.id));
        expect(await manager.heartbeatDurable(jExt.id, cExt.token!)).toBe(true);
        const afterHb = await readLeaseRow(ns, String(jExt.id));
        expect(afterHb.leaseUntil!).toBeGreaterThanOrEqual(afterExt.leaseUntil! - 20);
        expect(afterHb.leaseDurationMs).toBe(4_000);
        await manager.ack(jExt.id, { ok: true }, cExt.token!);
        expect((await readLeaseRow(ns, String(jExt.id))).leaseDurationMs).toBeNull();

        // 2. Infinity claim stores POSTGRES_NEVER_EXPIRES_MS and clears to NULL on moveActiveToWait
        const jInf = await manager.push('q-edge', { data: { k: 'inf' }, durable: true });
        const [cInf] = await store.claim('q-edge', 1, 'w', Number.POSITIVE_INFINITY);
        expect((await readLeaseRow(ns, String(jInf.id))).leaseDurationMs).toBe(
          POSTGRES_NEVER_EXPIRES_MS
        );
        expect(await manager.moveActiveToWait(jInf.id, cInf.token)).toBe(true);
        expect((await readLeaseRow(ns, String(jInf.id))).leaseDurationMs).toBeNull();

        // 3. Legacy v23 row (lease_duration_ms IS NULL) still avoids inflating 4_000 -> 30_000
        const cLeg = await manager.pullWithLock('q-edge', 'w', 0, 4_000);
        await store.context.sql`
          UPDATE bunqueue_jobs SET lease_duration_ms = NULL
          WHERE namespace = ${ns} AND id = ${String(cLeg.job!.id)}
        `;
        const beforeLeg = await store.now();
        expect(await manager.heartbeatDurable(cLeg.job!.id, cLeg.token!)).toBe(true);
        const afterLeg = await store.now();
        const rowLeg = await readLeaseRow(ns, String(cLeg.job!.id));
        expect(rowLeg.leaseUntil! - beforeLeg).toBeGreaterThanOrEqual(3_800);
        expect(rowLeg.leaseUntil! - afterLeg).toBeLessThanOrEqual(4_500);
        await manager.fail(cLeg.job!.id, 'done', cLeg.token!);
        expect((await readLeaseRow(ns, String(cLeg.job!.id))).leaseDurationMs).toBeNull();
      } finally {
        await manager.shutdown();
      }
    },
    30_000
  );
});
