/**
 * Regression test for Proxmox Soak v3 Bug #3:
 * 1) Wedged half-open heartbeat sockets time out client-side and recover via a fresh probe.
 * 2) Partition-purged broker sessions with no takeover owner reclaim with a fresh brokerSessionId.
 * 3) Genuine brokerId takeovers and draining/closing brokers remain permanently fenced.
 */
import { afterAll, describe, expect, test } from 'bun:test';
import { SQL } from 'bun';
import { createJob, jobId } from '../src/domain/types/job';
import { createWorker } from '../src/domain/types/worker';
import { PostgresQueueStore } from '../src/infrastructure/persistence/postgres';
import { postgresBrokerHeartbeatTimeoutMs } from '../src/infrastructure/persistence/postgres/brokerHeartbeat';
import {
  PostgresBrokerSessionFencedError,
  purgeStalePostgresBrokers,
  reclaimPurgedPostgresBrokerSession,
} from '../src/infrastructure/persistence/postgres/brokerSessions';
import type { PostgresContext } from '../src/infrastructure/persistence/postgres/context';
import { cleanupPostgresNamespace, deferred } from './support/postgres-event-race';
import { wrapRealPgWithFaultProxy } from './support/real-pg-fault-proxy';

const postgresUrl = Bun.env.BUNQUEUE_TEST_POSTGRES_URL;
const namespaces: string[] = [];

async function waitUntil(predicate: () => Promise<boolean> | boolean, timeoutMs = 6_000) {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    if (await predicate()) return true;
    await Bun.sleep(40);
  }
  return false;
}

describe('PostgreSQL broker heartbeat bounds and reclaim guards (unit)', () => {
  test('postgresBrokerHeartbeatTimeoutMs stays within heartbeat cadence and health stall bounds', () => {
    expect(
      postgresBrokerHeartbeatTimeoutMs({ leaseDurationMs: 30_000, statementTimeoutMs: 30_000 })
    ).toBe(5_000);
    expect(
      postgresBrokerHeartbeatTimeoutMs({ leaseDurationMs: 1_500, statementTimeoutMs: 30_000 })
    ).toBe(1_000);
    expect(
      postgresBrokerHeartbeatTimeoutMs({ leaseDurationMs: 30_000, statementTimeoutMs: 2_000 })
    ).toBe(2_000);
  });

  test.skipIf(!postgresUrl)(
    'reclaimPurgedPostgresBrokerSession refuses immediately when canReclaim is false',
    async () => {
      const namespace = `repro-pg-noreclaim-${Date.now()}-${crypto.randomUUID()}`;
      namespaces.push(namespace);
      const store = makeStore(namespace, 'b1-noreclaim');
      try {
        await store.initialize();
        const originalSessionId = store.config.brokerSessionId;
        let beginCalls = 0;
        const { sql: trackedSql } = wrapRealPgWithFaultProxy(store.context.sql, {
          onBegin: () => {
            beginCalls++;
            return 'forward';
          },
        });
        const ctx: PostgresContext = { ...store.context, sql: trackedSql };

        await expect(
          reclaimPurgedPostgresBrokerSession(ctx, { canReclaim: () => false })
        ).rejects.toBeInstanceOf(PostgresBrokerSessionFencedError);
        expect(beginCalls).toBe(0);
        expect(ctx.config.brokerSessionId).toBe(originalSessionId);
      } finally {
        await store.close();
      }
    },
    15_000
  );
});

function makeStore(namespace: string, brokerId: string): PostgresQueueStore {
  return new PostgresQueueStore({
    url: postgresUrl!,
    namespace,
    brokerId,
    poolSize: 2,
    leaseDurationMs: 1_500,
    pollIntervalMs: 50,
  });
}

describe('PostgreSQL broker partition heartbeat timeout & purged-session self-healing', () => {
  afterAll(async () => {
    if (!postgresUrl) return;
    for (const ns of namespaces) await cleanupPostgresNamespace(postgresUrl, ns);
  });

  test.skipIf(!postgresUrl)(
    'reclaims purged broker session with a fresh brokerSessionId when no replacement took over brokerId',
    async () => {
      const namespace = `repro-pg-reclaim-${Date.now()}-${crypto.randomUUID()}`;
      namespaces.push(namespace);
      const brokerId = 'partitioned-broker-1';
      const broker = makeStore(namespace, brokerId);
      const peer = makeStore(namespace, 'peer-purger');

      try {
        await broker.initialize();
        await peer.initialize();
        const originalSessionId = broker.config.brokerSessionId;
        await broker.saveWorker(createWorker('pre-partition-worker', ['reclaim-q']));
        await broker.insert(createJob(jobId('pre-reclaim-lease'), 'reclaim-q', { data: { k: 0 } }));
        const preClaimed = await broker.claim('reclaim-q', 1, 'pre-partition-worker', 60_000);
        expect(preClaimed.length).toBe(1);

        await peer.context.sql`
          UPDATE bunqueue_brokers SET heartbeat_at = 0
          WHERE namespace = ${namespace} AND broker_id = ${brokerId}
        `;
        expect(await purgeStalePostgresBrokers(peer.context)).toBe(1);

        const recovered = await waitUntil(async () => {
          const rows = await peer.context.sql<Array<{ session_id: string }>>`
            SELECT session_id FROM bunqueue_brokers
            WHERE namespace = ${namespace} AND broker_id = ${brokerId}
          `;
          return (
            rows.length === 1 &&
            rows[0].session_id !== originalSessionId &&
            rows[0].session_id === broker.config.brokerSessionId &&
            broker.health().ok
          );
        }, 5_000);
        expect(recovered).toBe(true);
        expect(broker.config.brokerSessionId).not.toBe(originalSessionId);
        expect(broker.health().ok).toBe(true);

        // Pre-partition worker rows under originalSessionId are cleaned up, while long-TTL
        // active leases remain tracked by countOwnedActiveLeases() for clean shutdown release.
        const staleWorkers = await peer.context.sql<Array<{ id: string }>>`
          SELECT id FROM bunqueue_workers
          WHERE namespace = ${namespace} AND broker_id = ${brokerId}
            AND broker_session_id = ${originalSessionId}
        `;
        expect(staleWorkers.length).toBe(0);
        expect(await broker.countOwnedActiveLeases()).toBe(1);

        await broker.insert(createJob(jobId('post-reclaim-1'), 'reclaim-q', { data: { ok: 1 } }));
        const claimed = await broker.claim('reclaim-q', 1, 'worker-1', 10_000);
        expect(claimed.length).toBe(1);
        const completed = await broker.complete(claimed[0].job.id, claimed[0].token, {
          done: true,
        });
        expect(completed.applied).toBe(true);

        // Idempotent retry when a previous reclaim committed `nextSessionId` before its ack arrived.
        const ambiguousSessionId = Bun.randomUUIDv7();
        await peer.context.sql`
          UPDATE bunqueue_brokers SET session_id = ${ambiguousSessionId}
          WHERE namespace = ${namespace} AND broker_id = ${brokerId}
        `;
        const adopted = await reclaimPurgedPostgresBrokerSession(broker.context, {
          nextSessionId: ambiguousSessionId,
        });
        expect(adopted).toBe(ambiguousSessionId);
        expect(broker.config.brokerSessionId).toBe(ambiguousSessionId);
      } finally {
        await Promise.allSettled([broker.close(), peer.close()]);
      }
    },
    15_000
  );

  test.skipIf(!postgresUrl)(
    'stays permanently fenced when another broker genuinely took over the same brokerId',
    async () => {
      const namespace = `repro-pg-takeover-${Date.now()}-${crypto.randomUUID()}`;
      namespaces.push(namespace);
      const brokerId = 'shared-takeover-id';
      const first = makeStore(namespace, brokerId);
      const second = makeStore(namespace, brokerId);

      try {
        await first.initialize();
        await first.context.sql`
          UPDATE bunqueue_brokers SET heartbeat_at = 0
          WHERE namespace = ${namespace} AND broker_id = ${brokerId}
        `;
        await second.initialize();
        const secondSessionId = second.config.brokerSessionId;

        const firstFenced = await waitUntil(
          () => !first.health().ok && (first.health().error ?? '').includes('has been fenced'),
          5_000
        );
        expect(firstFenced).toBe(true);
        await expect(first.claim('takeover-q', 1, 'zombie', 10_000)).rejects.toThrow(
          'has been fenced'
        );

        const [row] = await second.context.sql<Array<{ session_id: string }>>`
          SELECT session_id FROM bunqueue_brokers
          WHERE namespace = ${namespace} AND broker_id = ${brokerId}
        `;
        expect(row.session_id).toBe(secondSessionId);
        expect(second.health().ok).toBe(true);
      } finally {
        await Promise.allSettled([first.close(), second.close()]);
      }
    },
    15_000
  );

  test.skipIf(!postgresUrl)(
    'draining broker never reclaims a purged broker session',
    async () => {
      const namespace = `repro-pg-drain-noreclaim-${Date.now()}-${crypto.randomUUID()}`;
      namespaces.push(namespace);
      const brokerId = 'draining-broker';
      const broker = makeStore(namespace, brokerId);
      const inspector = new SQL(postgresUrl!, { max: 1 });

      try {
        await broker.initialize();
        broker.beginDrain();
        await inspector`
          DELETE FROM bunqueue_brokers
          WHERE namespace = ${namespace} AND broker_id = ${brokerId}
        `;

        const fenced = await waitUntil(
          () => !broker.health().ok && (broker.health().error ?? '').includes('has been fenced'),
          5_000
        );
        expect(fenced).toBe(true);

        const rows = await inspector<Array<{ broker_id: string }>>`
          SELECT broker_id FROM bunqueue_brokers
          WHERE namespace = ${namespace} AND broker_id = ${brokerId}
        `;
        expect(rows.length).toBe(0);
      } finally {
        await Promise.allSettled([broker.close(), inspector.close({ timeout: 5 })]);
      }
    },
    15_000
  );

  test.skipIf(!postgresUrl)(
    'bounds wedged half-open heartbeat sockets client-side and heals via fresh probe connection',
    async () => {
      const namespace = `repro-pg-hb-timeout-${Date.now()}-${crypto.randomUUID()}`;
      namespaces.push(namespace);
      const brokerId = 'halfopen-broker';
      const broker = makeStore(namespace, brokerId);
      const inspector = new SQL(postgresUrl!, { max: 1 });
      const releaseWedged = deferred<void>();

      let realSql: SQL | null = null;
      try {
        await broker.initialize();
        const [initialRow] = await inspector<Array<{ heartbeat_at: string }>>`
          SELECT heartbeat_at::text AS heartbeat_at FROM bunqueue_brokers
          WHERE namespace = ${namespace} AND broker_id = ${brokerId}
        `;
        const initialHb = Number(initialRow.heartbeat_at);

        realSql = broker.context.sql;
        let wedgedOnce = false;
        broker.context.sql = wrapRealPgWithFaultProxy(realSql, {
          onQuery: (sqlText) => {
            if (!wedgedOnce && sqlText.includes('bunqueue_brokers')) {
              wedgedOnce = true;
              return { beforeWait: releaseWedged.promise };
            }
            return 'forward';
          },
        }).sql;

        const healed = await waitUntil(async () => {
          if (!wedgedOnce) return false;
          const [row] = await inspector<Array<{ heartbeat_at: string }>>`
            SELECT heartbeat_at::text AS heartbeat_at FROM bunqueue_brokers
            WHERE namespace = ${namespace} AND broker_id = ${brokerId}
          `;
          return Boolean(row) && Number(row.heartbeat_at) > initialHb && broker.health().ok;
        }, 5_000);
        expect(wedgedOnce).toBe(true);
        expect(healed).toBe(true);
        expect(broker.health().ok).toBe(true);
      } finally {
        if (realSql) broker.context.sql = realSql;
        releaseWedged.resolve();
        await Promise.allSettled([broker.close(), inspector.close({ timeout: 5 })]);
      }
    },
    15_000
  );
});
