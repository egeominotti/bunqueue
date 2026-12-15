import { afterAll, describe, expect, test } from 'bun:test';
import type { SQL } from 'bun';
import { PostgresQueueManager } from '../src/application/postgresQueueManager';
import type { PostgresProjectionRefreshes } from '../src/application/postgres-queue-manager/projectionRefreshes';
import type { JobId } from '../src/domain/types/job';
import { readinessEndpoint } from '../src/infrastructure/server/httpEndpoints';
import {
  cleanupPostgresNamespace,
  eventually,
  postgresManagerStore,
} from './support/postgres-event-race';
import { createPgError, wrapRealPgWithFaultProxy } from './support/real-pg-fault-proxy';

const postgresUrl = Bun.env.BUNQUEUE_TEST_POSTGRES_URL;
const QUEUE = 'direct-health';
const createdNamespaces: string[] = [];

function makeNamespace(label: string): string {
  const ns = `repro-pg-direct-health-${label}-${Date.now()}-${crypto.randomUUID().slice(0, 8)}`;
  createdNamespaces.push(ns);
  return ns;
}

function pendingRetries(refreshes: PostgresProjectionRefreshes): number {
  return (Reflect.get(refreshes, 'pending') as Map<JobId, unknown>).size;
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

describe('PostgreSQL direct projection health recovery', () => {
  test.skipIf(!postgresUrl)(
    'a consumed direct lease renewal clears the failed refresh it superseded',
    async () => {
      const ns = makeNamespace('direct-renewal');
      const manager = new PostgresQueueManager({
        postgres: {
          url: postgresUrl!,
          namespace: ns,
          brokerId: 'direct-renewal-b1',
          pollIntervalMs: 60_000,
        },
      });
      let origSql: SQL | null = null;
      try {
        await manager.waitUntilReady();
        const job = await manager.push(QUEUE, { data: { k: 1 } });
        const claimed = await manager.pullWithLock(QUEUE, 'w-renew', 0, 30_000);
        expect(claimed.job?.id).toBe(job.id);

        const store = postgresManagerStore(manager);
        const refreshes = Reflect.get(
          manager,
          'projectionRefreshes'
        ) as PostgresProjectionRefreshes;
        origSql = store.context.sql;
        let projectionAttempts = 0;
        store.context.sql = wrapRealPgWithFaultProxy(origSql, {
          onQuery: (sqlText) => {
            if (isProjectionLoadQuery(sqlText)) {
              projectionAttempts++;
              return { throwError: createPgError('transient projection outage', '08006') };
            }
            return 'forward';
          },
        }).sql;

        refreshes.request(job.id, QUEUE);
        expect(await eventually(() => projectionAttempts >= 1)).toBe(true);
        await refreshes.drain();
        expect(pendingRetries(refreshes)).toBe(1);
        expect(store.health().error).toContain('transient projection outage');
        expect(readinessEndpoint(manager).status).toBe(503);

        // Direct lease renewal succeeds against real PG and clears the superseded failed refresh.
        expect(await manager.heartbeatDurable(job.id, claimed.token!)).toBe(true);
        expect(pendingRetries(refreshes)).toBe(0);
        expect(store.health().error).toBeNull();
        expect(readinessEndpoint(manager).status).toBe(200);
      } finally {
        if (origSql) postgresManagerStore(manager).context.sql = origSql;
        await manager.shutdownPostgres();
      }
    },
    20_000
  );

  test.skipIf(!postgresUrl)(
    'storage readiness recovers after the direct transaction applies authoritative state',
    async () => {
      const ns = makeNamespace('direct-readiness');
      const manager = new PostgresQueueManager({
        postgres: {
          url: postgresUrl!,
          namespace: ns,
          brokerId: 'direct-readiness-b1',
          pollIntervalMs: 60_000,
        },
      });
      let origSql: SQL | null = null;
      try {
        await manager.waitUntilReady();
        const job = await manager.push(QUEUE, { data: { k: 2 } });
        const claimed = await manager.pullWithLock(QUEUE, 'w-ack', 0, 30_000);
        expect(claimed.job?.id).toBe(job.id);

        const store = postgresManagerStore(manager);
        const refreshes = Reflect.get(
          manager,
          'projectionRefreshes'
        ) as PostgresProjectionRefreshes;
        origSql = store.context.sql;
        let projectionAttempts = 0;
        store.context.sql = wrapRealPgWithFaultProxy(origSql, {
          onQuery: (sqlText) => {
            if (isProjectionLoadQuery(sqlText)) {
              projectionAttempts++;
              return { throwError: createPgError('transient projection outage', '08006') };
            }
            return 'forward';
          },
        }).sql;

        refreshes.request(job.id, QUEUE);
        expect(await eventually(() => projectionAttempts >= 1)).toBe(true);
        await refreshes.drain();
        expect(readinessEndpoint(manager).status).toBe(503);

        await manager.ack(job.id, { ok: true }, claimed.token!);

        const response = readinessEndpoint(manager);
        expect(response.status).toBe(200);
        expect(((await response.json()) as { ready: boolean }).ready).toBe(true);
        expect(store.health().error).toBeNull();
      } finally {
        if (origSql) postgresManagerStore(manager).context.sql = origSql;
        await manager.shutdownPostgres();
      }
    },
    20_000
  );

  test.skipIf(!postgresUrl)(
    'an authoritative queue refresh clears the failed refresh it superseded',
    async () => {
      const ns = makeNamespace('queue-supersede');
      const manager = new PostgresQueueManager({
        postgres: {
          url: postgresUrl!,
          namespace: ns,
          brokerId: 'queue-supersede-b1',
          pollIntervalMs: 60_000,
        },
      });
      let origSql: SQL | null = null;
      try {
        await manager.waitUntilReady();
        const job = await manager.push(QUEUE, { data: { k: 3 } });

        const store = postgresManagerStore(manager);
        const refreshes = Reflect.get(
          manager,
          'projectionRefreshes'
        ) as PostgresProjectionRefreshes;
        origSql = store.context.sql;
        let projectionAttempts = 0;
        store.context.sql = wrapRealPgWithFaultProxy(origSql, {
          onQuery: (sqlText) => {
            if (isProjectionLoadQuery(sqlText)) {
              projectionAttempts++;
              return { throwError: createPgError('transient projection outage', '08006') };
            }
            return 'forward';
          },
        }).sql;

        refreshes.request(job.id, QUEUE);
        expect(await eventually(() => projectionAttempts >= 1)).toBe(true);
        await refreshes.drain();
        expect(pendingRetries(refreshes)).toBe(1);
        expect(readinessEndpoint(manager).status).toBe(503);

        // pauseDurable() runs an authoritative queue read-model refresh which supersedes queue projection retries.
        await manager.pauseDurable(QUEUE, false);

        expect(pendingRetries(refreshes)).toBe(0);
        expect(store.health().error).toBeNull();
        expect(readinessEndpoint(manager).status).toBe(200);
      } finally {
        if (origSql) postgresManagerStore(manager).context.sql = origSql;
        await manager.shutdownPostgres();
      }
    },
    20_000
  );

  test.skipIf(!postgresUrl)(
    'a local claim clears the failed refresh it superseded',
    async () => {
      const ns = makeNamespace('claim-supersede');
      const manager = new PostgresQueueManager({
        postgres: {
          url: postgresUrl!,
          namespace: ns,
          brokerId: 'claim-supersede-b1',
          pollIntervalMs: 60_000,
        },
      });
      let origSql: SQL | null = null;
      try {
        await manager.waitUntilReady();
        const job = await manager.push(QUEUE, { data: { k: 4 } });

        const store = postgresManagerStore(manager);
        const refreshes = Reflect.get(
          manager,
          'projectionRefreshes'
        ) as PostgresProjectionRefreshes;
        origSql = store.context.sql;
        let projectionAttempts = 0;
        store.context.sql = wrapRealPgWithFaultProxy(origSql, {
          onQuery: (sqlText) => {
            if (isProjectionLoadQuery(sqlText)) {
              projectionAttempts++;
              return { throwError: createPgError('transient projection outage', '08006') };
            }
            return 'forward';
          },
        }).sql;

        refreshes.request(job.id, QUEUE);
        expect(await eventually(() => projectionAttempts >= 1)).toBe(true);
        await refreshes.drain();
        expect(pendingRetries(refreshes)).toBe(1);
        expect(readinessEndpoint(manager).status).toBe(503);

        const claimed = await manager.pullWithLock(QUEUE, 'w-claim', 0, 30_000);
        expect(claimed.job?.id).toBe(job.id);

        expect(pendingRetries(refreshes)).toBe(0);
        expect(store.health().error).toBeNull();
        expect(readinessEndpoint(manager).status).toBe(200);
      } finally {
        if (origSql) postgresManagerStore(manager).context.sql = origSql;
        await manager.shutdownPostgres();
      }
    },
    20_000
  );

  test.skipIf(!postgresUrl)(
    'a cancelled direct mutation leaves the error visible for its repair refresh',
    async () => {
      const ns = makeNamespace('direct-cancel');
      const manager = new PostgresQueueManager({
        postgres: {
          url: postgresUrl!,
          namespace: ns,
          brokerId: 'direct-cancel-b1',
          pollIntervalMs: 60_000,
        },
      });
      let origSql: SQL | null = null;
      try {
        await manager.waitUntilReady();
        const job = await manager.push(QUEUE, { data: { k: 5 } });
        const claimed = await manager.pullWithLock(QUEUE, 'w-cancel', 0, 30_000);
        expect(claimed.job?.id).toBe(job.id);

        const store = postgresManagerStore(manager);
        const refreshes = Reflect.get(
          manager,
          'projectionRefreshes'
        ) as PostgresProjectionRefreshes;
        origSql = store.context.sql;
        let projectionAttempts = 0;
        let failProjectionLoads = true;
        let failLeaseUpdate = false;
        store.context.sql = wrapRealPgWithFaultProxy(origSql, {
          onQuery: (sqlText) => {
            if (failProjectionLoads && isProjectionLoadQuery(sqlText)) {
              projectionAttempts++;
              return { throwError: createPgError('transient projection outage', '08006') };
            }
            if (failLeaseUpdate && sqlText.includes('lease_renewals = job.lease_renewals + 1')) {
              return { throwError: createPgError('transient lease update error', '08006') };
            }
            return 'forward';
          },
        }).sql;

        refreshes.request(job.id, QUEUE);
        expect(await eventually(() => projectionAttempts >= 1)).toBe(true);
        await refreshes.drain();
        expect(readinessEndpoint(manager).status).toBe(503);

        // Failing direct lease renewal cancels the direct ticket and leaves health degraded.
        failLeaseUpdate = true;
        await expect(manager.heartbeatDurable(job.id, claimed.token!)).rejects.toThrow();
        expect(readinessEndpoint(manager).status).toBe(503);
        expect(store.health().error).toBeTruthy();

        // Once DB recovers, repair refresh clears health cleanly.
        failLeaseUpdate = false;
        failProjectionLoads = false;
        await refreshes.refreshManyNow([{ id: job.id, queue: QUEUE }]);
        expect(store.health().error).toBeNull();
        expect(readinessEndpoint(manager).status).toBe(200);
      } finally {
        if (origSql) postgresManagerStore(manager).context.sql = origSql;
        await manager.shutdownPostgres();
      }
    },
    20_000
  );

  test.skipIf(!postgresUrl)(
    'a fenced-out direct ticket leaves health to the newer projection generation',
    async () => {
      const ns = makeNamespace('direct-fenced');
      const manager = new PostgresQueueManager({
        postgres: {
          url: postgresUrl!,
          namespace: ns,
          brokerId: 'direct-fenced-b1',
          pollIntervalMs: 50,
        },
      });
      let origSql: SQL | null = null;
      try {
        await manager.waitUntilReady();
        const job = await manager.push(QUEUE, { data: { k: 6 } });
        const claimed = await manager.pullWithLock(QUEUE, 'w-fenced', 0, 30_000);
        expect(claimed.job?.id).toBe(job.id);

        const store = postgresManagerStore(manager);
        const refreshes = Reflect.get(
          manager,
          'projectionRefreshes'
        ) as PostgresProjectionRefreshes;
        origSql = store.context.sql;
        let projectionAttempts = 0;
        let failProjectionLoads = true;
        let fenceNextRenewal = false;
        store.context.sql = wrapRealPgWithFaultProxy(origSql, {
          onQuery: (sqlText) => {
            if (failProjectionLoads && isProjectionLoadQuery(sqlText)) {
              projectionAttempts++;
              return { throwError: createPgError('transient projection outage', '08006') };
            }
            if (fenceNextRenewal && sqlText.includes('lease_renewals = job.lease_renewals + 1')) {
              fenceNextRenewal = false;
              // Simulate a concurrent event requesting a newer projection generation mid-renewal.
              refreshes.request(job.id, QUEUE);
            }
            return 'forward';
          },
        }).sql;

        refreshes.request(job.id, QUEUE);
        expect(await eventually(() => projectionAttempts >= 1)).toBe(true);
        await refreshes.drain();
        expect(readinessEndpoint(manager).status).toBe(503);

        fenceNextRenewal = true;
        expect(await manager.heartbeatDurable(job.id, claimed.token!)).toBe(true);
        // Because the direct ticket was fenced out, storage readiness MUST remain degraded until the newer refresh succeeds.
        expect(readinessEndpoint(manager).status).toBe(503);
        expect(store.health().error).toContain('transient projection outage');

        failProjectionLoads = false;
        expect(await eventually(() => store.health().error === null, 5_000)).toBe(true);
        expect(readinessEndpoint(manager).status).toBe(200);
      } finally {
        if (origSql) postgresManagerStore(manager).context.sql = origSql;
        await manager.shutdownPostgres();
      }
    },
    20_000
  );
});
