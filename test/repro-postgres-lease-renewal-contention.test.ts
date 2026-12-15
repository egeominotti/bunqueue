/**
 * Regression: PostgreSQL lease renewal retry and non-blocking projection repair.
 * Uncovered at t=558.5m of Proxmox Soak v3 under tc netem on pg-b1.
 */
import { afterAll, describe, expect, test } from 'bun:test';
import type { SQL } from 'bun';
import { PostgresQueueManager } from '../src/application/postgresQueueManager';
import type { PostgresProjectionRefreshes } from '../src/application/postgres-queue-manager/projectionRefreshes';
import type { PostgresQueueSnapshot } from '../src/application/postgres-queue-manager/snapshot';
import { createJob, jobId, type JobId } from '../src/domain/types/job';
import { PostgresQueueStore } from '../src/infrastructure/persistence/postgres';
import type { PostgresContext } from '../src/infrastructure/persistence/postgres/context';
import { renewPostgresLeases } from '../src/infrastructure/persistence/postgres/leaseRenewal';
import {
  cleanupPostgresNamespace,
  deferred,
  eventually,
  pausePostgresEventStream,
  postgresManagerStore,
} from './support/postgres-event-race';
import { createPgError, wrapRealPgWithFaultProxy } from './support/real-pg-fault-proxy';

const postgresUrl = Bun.env.BUNQUEUE_TEST_POSTGRES_URL;
const createdNamespaces: string[] = [];

function makeNamespace(label: string): string {
  const ns = `repro-pg-lease-cont-${label}-${Date.now()}-${crypto.randomUUID().slice(0, 8)}`;
  createdNamespaces.push(ns);
  return ns;
}

function isProjectionLoadQuery(sqlText: string): boolean {
  return (
    sqlText.includes('AS req_id') &&
    sqlText.includes('LEFT JOIN bunqueue_jobs AS job') &&
    !sqlText.includes('FOR UPDATE')
  );
}

afterAll(async () => {
  if (!postgresUrl) return;
  for (const ns of createdNamespaces) {
    await cleanupPostgresNamespace(postgresUrl, ns);
  }
}, 30_000);

describe('PostgreSQL lease renewal contention and non-blocking projection repair', () => {
  test.skipIf(!postgresUrl)(
    'renewPostgresLeases retries transient 55P03 lock_not_available rollback',
    async () => {
      const ns = makeNamespace('55p03');
      const store = new PostgresQueueStore({
        url: postgresUrl!,
        namespace: ns,
        brokerId: 'lease-55p03-b1',
        leaseDurationMs: 30_000,
        pollIntervalMs: 60_000,
      });
      try {
        await store.initialize();
        const id = jobId('repro-lease-55p03');
        await store.insert(createJob(id, 'soak-pro', { data: { kind: 'heartbeat' } }));
        const [claimed] = await store.claim('soak-pro', 1, 'worker-1', 4_000);
        expect(claimed?.job.id).toBe(id);

        let beginAttempts = 0;
        const { sql: faultSql } = wrapRealPgWithFaultProxy(store.context.sql, {
          onBegin: () => {
            beginAttempts++;
            if (beginAttempts === 1) {
              return {
                throwError: createPgError('canceling statement due to lock timeout', '55P03'),
              };
            }
            return 'forward';
          },
        });
        const faultCtx: PostgresContext = { ...store.context, sql: faultSql };

        const renewed = await renewPostgresLeases(faultCtx, [{ id, token: claimed.token }]);
        expect(beginAttempts).toBe(2);
        expect(renewed).toHaveLength(1);
        expect(renewed[0].row.leaseRenewals).toBe(1);
        expect(renewed[0].row.leaseUntil).toBeGreaterThanOrEqual(claimed.leaseUntil);
      } finally {
        await store.close();
      }
    },
    20_000
  );

  test.skipIf(!postgresUrl)(
    'renewLeaseBatch does not block JobHeartbeat on synchronous refreshJobs when a renewed lease ticket was superseded by concurrent progress/event',
    async () => {
      const ns = makeNamespace('nonblocking-repair');
      const manager = new PostgresQueueManager({
        postgres: {
          url: postgresUrl!,
          namespace: ns,
          brokerId: 'lease-nb-b1',
          pollIntervalMs: 60_000,
        },
      });
      const loadGate = deferred<void>();
      let origSql: SQL | null = null;
      try {
        await manager.waitUntilReady();
        const job = await manager.push('soak-pro', { data: { kind: 'heartbeat' } });
        const claimed = await manager.pullWithLock('soak-pro', 'worker-1', 0, 4_000);
        expect(claimed.job?.id).toBe(job.id);

        const store = postgresManagerStore(manager);
        const snapshot = Reflect.get(manager, 'postgresSnapshot') as PostgresQueueSnapshot;
        const projectionRefreshes = Reflect.get(
          manager,
          'projectionRefreshes'
        ) as PostgresProjectionRefreshes;
        origSql = store.context.sql;

        let backgroundLoads = 0;
        store.context.sql = wrapRealPgWithFaultProxy(origSql, {
          onQuery: (sqlText) => {
            if (sqlText.includes('lease_renewals = job.lease_renewals + 1')) {
              // Simulate concurrent updateProgress()/event invalidating our direct ticket mid-flight.
              projectionRefreshes.supersede(job.id);
              return 'forward';
            }
            if (isProjectionLoadQuery(sqlText)) {
              backgroundLoads++;
              return { beforeWait: loadGate.promise };
            }
            return 'forward';
          },
        }).sql;

        const heartbeatPromise = manager.heartbeatDurable(job.id, claimed.token!);

        const outcome = await Promise.race([
          heartbeatPromise.then((ok) => ({ settled: true, ok })),
          Bun.sleep(250).then(() => ({ settled: false, ok: false })),
        ]);

        // Must settle immediately without waiting for loadGate (no synchronous refreshJobs block).
        expect(outcome).toEqual({ settled: true, ok: true });

        // Background coalesced repair should have been scheduled and converge once released.
        loadGate.resolve();
        expect(await eventually(() => snapshot.get(job.id)?.leaseRenewals === 1, 5_000)).toBe(true);
        await projectionRefreshes.drain();
        expect(backgroundLoads).toBeGreaterThanOrEqual(1);
        expect(snapshot.get(job.id)?.leaseRenewals).toBe(1);
      } finally {
        loadGate.resolve();
        if (origSql) postgresManagerStore(manager).context.sql = origSql;
        await manager.shutdownPostgres();
      }
    },
    20_000
  );

  test.skipIf(!postgresUrl)(
    'renewLeaseBatch synchronously repairs stale entries and deduplicates mixed/duplicate-id batches',
    async () => {
      const ns = makeNamespace('mixed-batch');
      const manager = new PostgresQueueManager({
        postgres: {
          url: postgresUrl!,
          namespace: ns,
          brokerId: 'lease-mixed-b1',
          pollIntervalMs: 60_000,
        },
      });
      let origSql: SQL | null = null;
      try {
        await manager.waitUntilReady();
        const j1 = await manager.push('soak-pro', { data: { k: 1 } });
        const j2 = await manager.push('soak-pro', { data: { k: 2 } });
        const c1 = await manager.pullWithLock('soak-pro', 'worker-1', 0, 10_000);
        const c2 = await manager.pullWithLock('soak-pro', 'worker-1', 0, 10_000);
        expect(c1.job?.id).toBe(j1.id);
        expect(c2.job?.id).toBe(j2.id);
        const tok1 = c1.token!;
        const tok2 = c2.token!;

        const store = postgresManagerStore(manager);
        const snapshot = Reflect.get(manager, 'postgresSnapshot') as PostgresQueueSnapshot;
        const activeTokens = Reflect.get(manager, 'activeTokens') as Map<JobId, string>;
        const projectionRefreshes = Reflect.get(
          manager,
          'projectionRefreshes'
        ) as PostgresProjectionRefreshes;
        origSql = store.context.sql;

        // Settle all setup NOTIFY/event-stream deliveries before counting heartbeatBatchDurable projection loads.
        await pausePostgresEventStream(manager);
        await projectionRefreshes.drain();

        // Rotate j2's lease_token directly in PostgreSQL so manager's local tok2 is genuinely stale.
        await origSql`
          UPDATE bunqueue_jobs
          SET lease_token = 'tok-taken-over'
          WHERE namespace = ${ns} AND id = ${String(j2.id)}
        `;

        let projectionLoadQueries = 0;
        store.context.sql = wrapRealPgWithFaultProxy(origSql, {
          onQuery: (sqlText) => {
            if (sqlText.includes('lease_renewals = job.lease_renewals + 1')) {
              // Supersede j1 so it enters deferredRepairs, then gets deduplicated by stale duplicate j1.
              projectionRefreshes.supersede(j1.id);
              return 'forward';
            }
            if (isProjectionLoadQuery(sqlText)) {
              projectionLoadQueries++;
            }
            return 'forward';
          },
        }).sql;

        const count = await manager.heartbeatBatchDurable(
          [j1.id, j1.id, j2.id],
          [tok1, 'tok-stale-dup', tok2]
        );
        await Bun.sleep(40);
        await projectionRefreshes.drain();

        expect(count).toBe(1);
        // Single deduplicated synchronous refreshJobs([j1.id, j2.id]) query — no duplicate background load!
        expect(projectionLoadQueries).toBe(1);
        expect(activeTokens.get(j1.id)).toBe(tok1);
        expect(activeTokens.has(j2.id)).toBe(false);
        expect(snapshot.get(j1.id)?.leaseRenewals).toBe(1);
        expect(snapshot.get(j2.id)?.token).toBe('tok-taken-over');
      } finally {
        if (origSql) postgresManagerStore(manager).context.sql = origSql;
        await manager.shutdownPostgres();
      }
    },
    20_000
  );
});
