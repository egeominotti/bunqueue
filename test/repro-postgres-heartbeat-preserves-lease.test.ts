/**
 * REPRO — durationless JobHeartbeat / JobHeartbeatB in PostgreSQL mode shortened
 * an active worker lease down to the broker's `leaseDurationMs` instead of
 * preserving the job's longer claimed lease span (SQLite parity).
 *
 * When a broker runs with a short `leaseDurationMs` (e.g. 1,000 ms for rapid
 * crash recovery) while a Worker claims jobs with default `lockDuration: 30_000`
 * and `heartbeatInterval: 10_000`, the first durationless heartbeat at t=10 s
 * overwrote `lease_until = now + 1000`. Because the worker does not heartbeat
 * again for another 10 s, another broker recovered and re-executed the active
 * job 1 s later (`test/postgres-public-api-extreme.test.ts:191`).
 */
import { afterAll, describe, expect, test } from 'bun:test';
import { SQL } from 'bun';
import { PostgresQueueManager } from '../src/application/postgresQueueManager';
import { cleanupPostgresNamespace } from './support/postgres-event-race';

const postgresUrl = Bun.env.BUNQUEUE_TEST_POSTGRES_URL;
const namespaces: string[] = [];

function namespace(label: string): string {
  const value = `test-hb-lease-${label}-${Date.now()}-${crypto.randomUUID()}`;
  namespaces.push(value);
  return value;
}

async function readLeaseUntil(ns: string, id: string): Promise<number> {
  const sql = new SQL(postgresUrl!);
  try {
    const rows = await sql<{ lease_until: string | number | null }[]>`
      SELECT lease_until FROM bunqueue_jobs WHERE namespace = ${ns} AND id = ${id}
    `;
    return Number(rows[0]?.lease_until ?? 0);
  } finally {
    await sql.close();
  }
}

afterAll(async () => {
  if (!postgresUrl) return;
  for (const value of namespaces) await cleanupPostgresNamespace(postgresUrl, value);
});

describe('PostgreSQL durationless heartbeat preserves active lease span', () => {
  test.skipIf(!postgresUrl)(
    'heartbeatDurable and heartbeatBatchDurable never shorten a 30 s claim to a 1 s broker leaseDurationMs',
    async () => {
      const ns = namespace('preserve');
      const manager = new PostgresQueueManager({
        postgres: {
          url: postgresUrl!,
          namespace: ns,
          brokerId: 'hb-preserve-broker',
          poolSize: 4,
          pollIntervalMs: 60_000,
          leaseDurationMs: 1_000,
        },
      });
      try {
        await manager.waitUntilReady();
        const j1 = await manager.push('q-hb', { data: { k: 1 }, durable: true });
        const j2 = await manager.push('q-hb', { data: { k: 2 }, durable: true });

        const c1 = await manager.pullWithLock('q-hb', 'worker-a', 0, 30_000);
        const c2 = await manager.pullWithLock('q-hb', 'worker-a', 0, 30_000);
        expect(c1.job?.id).toBe(j1.id);
        expect(c2.job?.id).toBe(j2.id);

        const lease1Before = await readLeaseUntil(ns, String(j1.id));
        const lease2Before = await readLeaseUntil(ns, String(j2.id));
        await Bun.sleep(50);

        const nowBeforeHb = Date.now();
        expect(await manager.heartbeatDurable(j1.id, c1.token!)).toBe(true);
        expect(await manager.heartbeatBatchDurable([j2.id], [c2.token!])).toBe(1);

        const lease1After = await readLeaseUntil(ns, String(j1.id));
        const lease2After = await readLeaseUntil(ns, String(j2.id));

        expect(lease1After).toBeGreaterThanOrEqual(lease1Before);
        expect(lease2After).toBeGreaterThanOrEqual(lease2Before);
        expect(lease1After - nowBeforeHb).toBeGreaterThanOrEqual(20_000);
        expect(lease2After - nowBeforeHb).toBeGreaterThanOrEqual(20_000);

        const lock1 = manager.getLockInfo(j1.id);
        const lock2 = manager.getLockInfo(j2.id);
        expect(lock1?.expiresAt).toBe(lease1After);
        expect(lock2?.expiresAt).toBe(lease2After);

        // Explicit extendLock still honors an explicit shorter duration.
        expect(await manager.extendLock(j1.id, c1.token!, 500)).toBe(true);
        const lease1Shortened = await readLeaseUntil(ns, String(j1.id));
        expect(lease1Shortened).toBeLessThan(lease1After - 10_000);
      } finally {
        await manager.shutdown();
      }
    },
    30_000
  );

  test.skipIf(!postgresUrl)(
    'durationless heartbeat honors stallTimeout expansion and job timeout ceiling',
    async () => {
      const ns = namespace('caps');
      const manager = new PostgresQueueManager({
        postgres: {
          url: postgresUrl!,
          namespace: ns,
          brokerId: 'hb-caps-broker',
          poolSize: 4,
          pollIntervalMs: 60_000,
          leaseDurationMs: 1_500,
        },
      });
      try {
        await manager.waitUntilReady();
        // stallTimeout shortens initial claim to ~250 ms; renewal restores at least leaseDurationMs (1,500 ms).
        const stalledJob = await manager.push('q-caps', {
          data: { kind: 'stall' },
          stallTimeout: 250,
          durable: true,
        });
        const claimedStall = await manager.pullWithLock('q-caps', 'w', 0, 1_500);
        expect(claimedStall.job?.id).toBe(stalledJob.id);
        const stallBefore = await readLeaseUntil(ns, String(stalledJob.id));
        expect(await manager.heartbeatDurable(stalledJob.id, claimedStall.token!)).toBe(true);
        const stallAfter = await readLeaseUntil(ns, String(stalledJob.id));
        expect(stallAfter - stallBefore).toBeGreaterThanOrEqual(800);

        // job.timeout still caps durationless heartbeat renewals.
        const timedJob = await manager.push('q-caps', {
          data: { kind: 'timeout' },
          timeout: 5_000,
          durable: true,
        });
        const claimedTimed = await manager.pullWithLock('q-caps', 'w', 0, 30_000);
        expect(claimedTimed.job?.id).toBe(timedJob.id);
        const timedBefore = await readLeaseUntil(ns, String(timedJob.id));
        await Bun.sleep(50);
        expect(await manager.heartbeatDurable(timedJob.id, claimedTimed.token!)).toBe(true);
        const timedAfter = await readLeaseUntil(ns, String(timedJob.id));
        expect(timedAfter).toBeLessThanOrEqual(timedBefore + 50);

        // Explicit non-zero duration validates eagerly via assertLockDuration even without a token.
        await expect(manager.heartbeatDurable(timedJob.id, undefined, Number.NaN)).rejects.toThrow(
          'duration must be a finite number'
        );
        await expect(
          manager.heartbeatDurable(timedJob.id, undefined, Number.POSITIVE_INFINITY)
        ).rejects.toThrow('duration must be a finite number');
      } finally {
        await manager.shutdown();
      }
    },
    30_000
  );
});
